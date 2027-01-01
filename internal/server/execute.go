package server

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	repb "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/google/uuid"
	errdetails "google.golang.org/genproto/googleapis/rpc/errdetails"
	rpcstatus "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"cleanroom/internal/cas"
	"cleanroom/internal/feed"
	"cleanroom/internal/pool"
	runnerv1 "cleanroom/internal/runnerpb/cleanroom/v1"
)

// Platform properties an action may give. The image is named as other remote execution services
// name it; the size is cleanroom's own.
const (
	imageProperty  = "container-image"
	cpusProperty   = "cleanroom-cpus"
	memoryProperty = "cleanroom-memory"
)

// specOf reads the machine an action asks for from its platform properties. The action's own
// platform wins over the command's, as the API says.
func (s *Server) specOf(cmd *repb.Command, act *repb.Action) (pool.Spec, error) {
	spec := pool.Spec{Image: s.cfg.DefaultImage}
	for _, p := range append(cmd.GetPlatform().GetProperties(), act.GetPlatform().GetProperties()...) {
		switch p.Name {
		case imageProperty:
			if p.Value != "" {
				spec.Image = strings.TrimPrefix(p.Value, "docker://")
			}
		case cpusProperty:
			n, err := strconv.ParseUint(p.Value, 10, 32)
			if err != nil || n < 1 || n > 64 {
				return spec, status.Errorf(codes.InvalidArgument, "%s %q is not a number of processors from 1 to 64", cpusProperty, p.Value)
			}
			spec.CPUs = uint32(n)
		case memoryProperty:
			n, err := ParseBytes(p.Value)
			if err != nil || n < 256<<20 || n > 256<<30 {
				return spec, status.Errorf(codes.InvalidArgument, "%s %q is not a size from 256MiB to 256GiB", memoryProperty, p.Value)
			}
			spec.Memory = n
		}
	}
	if spec.Image == "" {
		return spec, status.Error(codes.InvalidArgument, "the action names no container-image and cleanroomd has no default image")
	}
	spec = s.pool.Default(spec)
	if cpus, memory := s.pool.Most(); spec.CPUs > cpus || spec.Memory > memory {
		return spec, status.Errorf(codes.InvalidArgument, "the action asks for %s, and build machines grow to %d cpu and %d MiB at most", spec, cpus, memory>>20)
	}
	return spec, nil
}

// ParseBytes reads a size such as "2GiB", "512MiB", "4G" or a number of bytes.
func ParseBytes(s string) (uint64, error) {
	units := []struct {
		suffix string
		mult   uint64
	}{{"GiB", 1 << 30}, {"MiB", 1 << 20}, {"G", 1 << 30}, {"M", 1 << 20}}
	for _, u := range units {
		if n, ok := strings.CutSuffix(s, u.suffix); ok {
			v, err := strconv.ParseUint(n, 10, 64)
			if err != nil {
				return 0, fmt.Errorf("%q is not a size", s)
			}
			return v * u.mult, nil
		}
	}
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%q is not a size", s)
	}
	return v, nil
}

// operation is one Execute call, which WaitExecution can join.
type operation struct {
	name   string
	action *repb.Digest

	mu      sync.Mutex
	last    *longrunningpb.Operation
	waiters map[chan *longrunningpb.Operation]bool
	done    bool
}

func (o *operation) publish(op *longrunningpb.Operation) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.last = op
	o.done = op.Done
	for ch := range o.waiters {
		select {
		case ch <- op:
		default:
		}
		if op.Done {
			close(ch)
			delete(o.waiters, ch)
		}
	}
}

func (o *operation) watch() (*longrunningpb.Operation, chan *longrunningpb.Operation) {
	o.mu.Lock()
	defer o.mu.Unlock()
	ch := make(chan *longrunningpb.Operation, 16)
	if !o.done {
		o.waiters[ch] = true
	} else {
		close(ch)
	}
	return o.last, ch
}

func (s *Server) stage(o *operation, st repb.ExecutionStage_Value) {
	meta, _ := anypb.New(&repb.ExecuteOperationMetadata{Stage: st, ActionDigest: o.action})
	o.publish(&longrunningpb.Operation{Name: o.name, Metadata: meta})
}

func (s *Server) finish(o *operation, resp *repb.ExecuteResponse) {
	meta, _ := anypb.New(&repb.ExecuteOperationMetadata{Stage: repb.ExecutionStage_COMPLETED, ActionDigest: o.action})
	result, _ := anypb.New(resp)
	o.publish(&longrunningpb.Operation{Name: o.name, Metadata: meta, Done: true, Result: &longrunningpb.Operation_Response{Response: result}})
	go func() {
		// A client that lost its stream may join again for a while.
		time.Sleep(10 * time.Minute)
		s.opsMu.Lock()
		delete(s.ops, o.name)
		s.opsMu.Unlock()
	}()
}

// Execute runs an action in a fresh virtax machine, unless its result is already kept.
func (s *Server) Execute(req *repb.ExecuteRequest, stream repb.Execution_ExecuteServer) error {
	if err := checkFunction(req.DigestFunction); err != nil {
		return err
	}
	if err := checkDigest(req.ActionDigest); err != nil {
		return err
	}
	o := &operation{name: "operations/" + uuid.NewString(), action: req.ActionDigest, waiters: map[chan *longrunningpb.Operation]bool{}}
	s.opsMu.Lock()
	s.ops[o.name] = o
	s.opsMu.Unlock()
	_, updates := o.watch()

	go s.execute(context.WithoutCancel(stream.Context()), req, o)
	for op := range updates {
		if err := stream.Send(op); err != nil {
			// The action runs on: the client can join it with WaitExecution.
			return err
		}
	}
	return nil
}

// WaitExecution joins an operation that Execute started.
func (s *Server) WaitExecution(req *repb.WaitExecutionRequest, stream repb.Execution_WaitExecutionServer) error {
	s.opsMu.Lock()
	o := s.ops[req.Name]
	s.opsMu.Unlock()
	if o == nil {
		return status.Errorf(codes.NotFound, "no operation %s", req.Name)
	}
	last, updates := o.watch()
	if last != nil {
		if err := stream.Send(last); err != nil {
			return err
		}
		if last.Done {
			return nil
		}
	}
	for op := range updates {
		if err := stream.Send(op); err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) execute(ctx context.Context, req *repb.ExecuteRequest, o *operation) {
	queued := time.Now()
	s.stage(o, repb.ExecutionStage_CACHE_CHECK)
	key := cas.Key(req.ActionDigest)

	if !req.SkipCacheLookup {
		if r, err := s.store.Result(req.ActionDigest); err == nil && s.resultWhole(r) {
			s.feed.Say(feed.Event{Kind: "cached", Action: key})
			s.finish(o, &repb.ExecuteResponse{Result: r, CachedResult: true, Status: &rpcstatus.Status{}})
			return
		}
	}

	resp, err := s.run(ctx, req, o, queued)
	if err != nil {
		st, _ := status.FromError(err)
		s.feed.Say(feed.Event{Kind: "error", Action: key, Text: st.Message()})
		s.finish(o, &repb.ExecuteResponse{Status: st.Proto()})
		return
	}
	s.finish(o, resp)
}

// missing is the failure the API asks for when a client must upload blobs first.
func missing(digests ...*repb.Digest) error {
	pf := &errdetails.PreconditionFailure{}
	for _, d := range digests {
		pf.Violations = append(pf.Violations, &errdetails.PreconditionFailure_Violation{
			Type: "MISSING", Subject: "blobs/" + cas.Key(d), Description: "the blob is not in the store",
		})
	}
	st, _ := status.New(codes.FailedPrecondition, "blobs are missing").WithDetails(pf)
	return st.Err()
}

func (s *Server) load(d *repb.Digest, m proto.Message) ([]byte, error) {
	data, err := s.store.Get(d)
	if errors.Is(err, cas.ErrMissing) {
		return nil, missing(d)
	}
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if err := proto.Unmarshal(data, m); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%s does not decode: %v", cas.Key(d), err)
	}
	return data, nil
}

// Inputs no larger than this go to the machine in the call itself.
const (
	inlineEach  = 16 << 10
	inlineTotal = 1 << 20
)

func (s *Server) run(ctx context.Context, req *repb.ExecuteRequest, o *operation, queued time.Time) (*repb.ExecuteResponse, error) {
	key := cas.Key(req.ActionDigest)
	act := &repb.Action{}
	actionRaw, err := s.load(req.ActionDigest, act)
	if err != nil {
		return nil, err
	}
	cmd := &repb.Command{}
	commandRaw, err := s.load(act.CommandDigest, cmd)
	if err != nil {
		return nil, err
	}
	dirs, raws, err := s.loadTree(act.InputRootDigest)
	if err != nil {
		return nil, err
	}

	// Every file of the input root: the small ones travel in the call, the rest the machine
	// reads from the cache on its worker, which lets it read those and no others.
	inline := map[string][]byte{}
	var inlined int64
	var reads []string
	var absent []*repb.Digest
	seenFile := map[string]bool{}
	for _, d := range dirs {
		for _, f := range d.Files {
			k := cas.Key(f.Digest)
			if seenFile[k] || f.Digest.SizeBytes == 0 {
				continue
			}
			seenFile[k] = true
			if !s.store.Has(f.Digest) {
				absent = append(absent, f.Digest)
				continue
			}
			if f.Digest.SizeBytes <= inlineEach && inlined+f.Digest.SizeBytes <= inlineTotal {
				if data, err := s.store.Get(f.Digest); err == nil {
					inline[k] = data
					inlined += f.Digest.SizeBytes
					continue
				}
			}
			reads = append(reads, k)
		}
	}
	if len(absent) > 0 {
		return nil, missing(absent...)
	}

	spec, err := s.specOf(cmd, act)
	if err != nil {
		return nil, err
	}

	timeout := act.Timeout.AsDuration()
	if timeout <= 0 {
		timeout = s.cfg.DefaultTimeout
	}
	s.stage(o, repb.ExecutionStage_QUEUED)

	// An action is hermetic, so one whose machine failed under it runs again in a new machine.
	// A command that ran and failed is a result, and is not run again.
	var (
		m      *pool.Machine
		ans    *runnerv1.RunAnswer
		waited time.Duration
		t0     time.Time
	)
	for attempt := 1; ; attempt++ {
		var retry bool
		m, ans, waited, t0, retry, err = s.attempt(ctx, o, spec, key, timeout, &runnerv1.RunRequest{
			ActionDigest: key,
			Action:       actionRaw,
			Command:      commandRaw,
			Directories:  raws,
			Cache:        s.cfg.CacheURL,
			InlineFiles:  inline,
		}, reads, describe(cmd))
		if err == nil {
			// A command the machine's kernel killed for lack of memory runs again with twice the
			// memory, in a machine from the same point, grown while it runs.
			_, most := s.pool.Most()
			if (ans.OomKills == 0 && !ans.Thrashed) || attempt >= s.cfg.Attempts || spec.Memory >= most || resultExit(ans) == 0 {
				break
			}
			from := spec.Memory
			spec.Memory = min(spec.Memory*2, most)
			why := "the kernel killed the command for lack of memory"
			if ans.Thrashed {
				why = "the command ran the machine out of memory"
			}
			s.feed.Say(feed.Event{Kind: "grow", Machine: m.ID, Action: key, Text: fmt.Sprintf("%s: running it again with %d MiB in place of %d MiB", why, spec.Memory>>20, from>>20)})
			continue
		}
		if !retry || attempt >= s.cfg.Attempts || ctx.Err() != nil {
			return nil, err
		}
		s.feed.Say(feed.Event{Kind: "retry", Action: key, Text: fmt.Sprintf("attempt %d failed, running it again in a new machine: %v", attempt, status.Convert(err).Message())})
	}

	result := &repb.ActionResult{}
	if err := proto.Unmarshal(ans.Result, result); err != nil {
		return nil, status.Errorf(codes.Internal, "the result does not decode: %v", err)
	}
	if result.ExecutionMetadata == nil {
		result.ExecutionMetadata = &repb.ExecutedActionMetadata{}
	}
	result.ExecutionMetadata.QueuedTimestamp = timestamppb.New(queued)
	result.ExecutionMetadata.Worker = m.ID

	s.feed.Say(feed.Event{Kind: "done", Machine: m.ID, Action: key, Millis: ms(time.Since(t0)), Fields: map[string]string{
		"exit":    fmt.Sprint(result.ExitCode),
		"fork_ms": fmt.Sprintf("%.1f", ms(m.Forked)),
		"wait_ms": fmt.Sprintf("%.1f", ms(waited)),
		"fetch":   fmt.Sprintf("%.1f", float64(ans.FetchNanos)/1e6),
		"run":     fmt.Sprintf("%.1f", float64(ans.RunNanos)/1e6),
		"upload":  fmt.Sprintf("%.1f", float64(ans.UploadNanos)/1e6),
		"files":   fmt.Sprint(ans.FetchedFiles),
	}})
	s.count(result.ExitCode == 0, time.Since(t0), m.Forked)

	resp := &repb.ExecuteResponse{Result: result, Status: &rpcstatus.Status{}}
	if ans.Failure == "timed out" {
		resp.Status = &rpcstatus.Status{Code: int32(codes.DeadlineExceeded), Message: "the action ran past its timeout"}
		return resp, nil
	}
	if result.ExitCode == 0 && !act.DoNotCache {
		if err := s.store.KeepResult(req.ActionDigest, result); err != nil {
			resp.Message = "the result could not be kept: " + err.Error()
		}
	}
	return resp, nil
}

// attempt runs the action once in a machine of its own, and answers whether a failure is the
// machine's, worth trying again in another.
func (s *Server) attempt(ctx context.Context, o *operation, spec pool.Spec, key string, timeout time.Duration, req *runnerv1.RunRequest, reads []string, what string) (m *pool.Machine, ans *runnerv1.RunAnswer, waited time.Duration, t0 time.Time, retry bool, err error) {
	waitStart := time.Now()
	m, err = s.pool.Take(ctx, spec)
	if err != nil {
		return nil, nil, 0, t0, true, status.Errorf(codes.Unavailable, "no build machine for %s: %v", spec, err)
	}
	defer s.pool.Done(m)
	if err := s.pool.Fit(ctx, m, spec); err != nil {
		return m, nil, waited, t0, true, status.Errorf(codes.Unavailable, "%v", err)
	}
	waited = time.Since(waitStart)
	s.stage(o, repb.ExecutionStage_EXECUTING)

	g := s.grants.Give(m.ID, key, reads, timeout+5*time.Minute)
	defer s.grants.TakeBack(g.Token)
	req.Grant = g.Token
	raw, err := proto.Marshal(req)
	if err != nil {
		return m, nil, waited, t0, false, status.Error(codes.Internal, err.Error())
	}
	s.feed.Say(feed.Event{Kind: "run", Machine: m.ID, Action: key, Text: what, Millis: ms(waited),
		Fields: map[string]string{"inline": fmt.Sprint(len(req.InlineFiles)), "cached_reads": fmt.Sprint(len(reads))}})
	callCtx, cancel := context.WithTimeout(ctx, timeout+time.Minute)
	defer cancel()
	t0 = time.Now()
	got, err := s.vx.Call(callCtx, m.ID, pool.Service, pool.MethodRun, raw)
	if err != nil {
		return m, nil, waited, t0, true, status.Errorf(codes.Unavailable, "calling the runner in %s: %v", m.ID, err)
	}
	ans = &runnerv1.RunAnswer{}
	if err := proto.Unmarshal(got, ans); err != nil {
		return m, nil, waited, t0, true, status.Errorf(codes.Internal, "the runner's answer does not decode: %v", err)
	}
	if len(ans.Result) == 0 {
		return m, nil, waited, t0, true, status.Errorf(codes.Internal, "the runner in %s could not run the action: %s", m.ID, ans.Failure)
	}
	return m, ans, waited, t0, false, nil
}

func resultExit(ans *runnerv1.RunAnswer) int32 {
	r := &repb.ActionResult{}
	if proto.Unmarshal(ans.Result, r) != nil {
		return -1
	}
	return r.ExitCode
}

func describe(cmd *repb.Command) string {
	args := cmd.Arguments
	for _, a := range args {
		if strings.HasSuffix(a, ".cc") || strings.HasSuffix(a, ".c") || strings.HasSuffix(a, ".cpp") {
			return "compile " + a
		}
	}
	if len(cmd.OutputPaths) == 1 {
		return args[0] + " → " + cmd.OutputPaths[0]
	}
	if len(cmd.OutputFiles) == 1 {
		return args[0] + " → " + cmd.OutputFiles[0]
	}
	if len(args) > 0 {
		return args[0]
	}
	return "action"
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
