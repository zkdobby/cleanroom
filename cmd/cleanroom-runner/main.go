// cleanroom-runner is the guest service inside every build machine. Init starts it and hands it a
// socket. On that socket it answers init (Configure and Hook) and cleanroomd, which reaches it
// through the control API: Ping, Warm and Run.
//
// Run lays out one action's input root, fetching files from the cleanroom-cache host service on
// the machine's own worker, runs the command, uploads the outputs to the same cache and answers
// the action's result.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	repb "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"cleanroom/internal/action"
	"cleanroom/internal/cas"
	"cleanroom/internal/grant"
	runnerv1 "cleanroom/internal/runnerpb/cleanroom/v1"
	initpb "cleanroom/internal/vxpb/virtax/init"
)

type config struct {
	// Where the input roots are laid out.
	Work string `json:"work"`
	// How many files are fetched at once.
	Parallel int `json:"parallel"`
}

type runner struct {
	initpb.UnimplementedGuestServer
	runnerv1.UnimplementedRunnerServer

	started time.Time
	mu      sync.Mutex
	machine string
	cfg     config
	told    []string
	ran     atomic.Int64
	http    *http.Client
}

func main() {
	log.SetFlags(log.Lmicroseconds)
	if len(os.Args) >= 2 && os.Args[1] == "idle" {
		// The template machine's own command: it keeps the machine up and does nothing else. The
		// image's own arguments, such as bash, may follow: they are not run.
		stop := make(chan os.Signal, 1)
		signal.Notify(stop, syscall.SIGTERM, syscall.SIGINT)
		<-stop
		return
	}
	if len(os.Args) < 2 {
		log.Fatal("init gives the socket's path as the last argument")
	}
	socket := os.Args[len(os.Args)-1]
	// Only a socket left from an earlier start is removed, never a file of the image.
	if info, err := os.Lstat(socket); err == nil {
		if info.Mode()&os.ModeSocket == 0 {
			log.Fatalf("%s is not a socket: init gives a socket path as the last argument", socket)
		}
		os.Remove(socket)
	}
	lis, err := net.Listen("unix", socket)
	if err != nil {
		log.Fatal(err)
	}
	r := &runner{
		started: time.Now(),
		cfg:     config{Work: "/tmp/cleanroom", Parallel: 32},
		http: &http.Client{Transport: &http.Transport{
			MaxIdleConnsPerHost: 64,
			IdleConnTimeout:     30 * time.Second,
			// A machine started from a point carries connections its source opened; none of them
			// can be used again from a new address, so each call that fails is tried once anew.
			DisableKeepAlives: false,
		}},
	}
	s := grpc.NewServer(grpc.MaxRecvMsgSize(64<<20), grpc.MaxSendMsgSize(64<<20))
	initpb.RegisterGuestServer(s, r)
	runnerv1.RegisterRunnerServer(s, r)
	log.Printf("cleanroom-runner listening on %s", socket)
	if err := s.Serve(lis); err != nil {
		log.Fatal(err)
	}
}

func (r *runner) Configure(_ context.Context, req *initpb.ConfigureRequest) (*initpb.ConfigureAnswer, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.machine = req.Machine
	if req.Config != "" && req.Config != "null" {
		cfg := r.cfg
		if err := json.Unmarshal([]byte(req.Config), &cfg); err != nil {
			return nil, fmt.Errorf("the config is not the runner's: %w", err)
		}
		r.cfg = cfg
	}
	log.Printf("configured for %s (%s): %+v", req.Machine, req.Why, r.cfg)
	return &initpb.ConfigureAnswer{Configured: true}, nil
}

func (r *runner) Hook(_ context.Context, req *initpb.HookRequest) (*initpb.HookAnswer, error) {
	r.mu.Lock()
	r.told = append(r.told, req.Moment.String())
	r.mu.Unlock()
	switch req.Moment {
	case initpb.Hook_HOOK_BEFORE_CAPTURE:
		// What warming wrote reaches the disk before the point is taken.
		syncDisks()
	case initpb.Hook_HOOK_AFTER_START_FROM_POINT:
		// Connections from the source's address are dead in the copy: drop them.
		if t, ok := r.http.Transport.(*http.Transport); ok {
			t.CloseIdleConnections()
		}
	}
	log.Printf("told %s", req.Moment)
	return &initpb.HookAnswer{Done: true}, nil
}

func syncDisks() {
	if f, err := os.Open("/"); err == nil {
		f.Sync()
		f.Close()
	}
}

func (r *runner) Ping(context.Context, *runnerv1.PingRequest) (*runnerv1.PingAnswer, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return &runnerv1.PingAnswer{Machine: r.machine, Told: append([]string(nil), r.told...), UpNanos: int64(time.Since(r.started))}, nil
}

func (r *runner) Warm(ctx context.Context, req *runnerv1.WarmRequest) (*runnerv1.WarmAnswer, error) {
	if len(req.Command) == 0 {
		return &runnerv1.WarmAnswer{}, nil
	}
	c := exec.CommandContext(ctx, req.Command[0], req.Command[1:]...)
	c.Env = []string{"PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin", "HOME=/root"}
	out, err := c.CombinedOutput()
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) {
		return nil, err
	}
	code := int32(0)
	if exit != nil {
		code = int32(exit.ExitCode())
	}
	if len(out) > 64<<10 {
		out = out[len(out)-64<<10:]
	}
	return &runnerv1.WarmAnswer{ExitCode: code, Output: out}, nil
}

func (r *runner) Run(ctx context.Context, req *runnerv1.RunRequest) (*runnerv1.RunAnswer, error) {
	n := r.ran.Add(1)
	answer, err := r.run(ctx, req, n)
	if err != nil {
		log.Printf("action %s failed to run: %v", req.ActionDigest, err)
		return &runnerv1.RunAnswer{Failure: err.Error()}, nil
	}
	return answer, nil
}

func (r *runner) run(ctx context.Context, req *runnerv1.RunRequest, n int64) (*runnerv1.RunAnswer, error) {
	r.mu.Lock()
	cfg, machine := r.cfg, r.machine
	r.mu.Unlock()

	act := &repb.Action{}
	if err := proto.Unmarshal(req.Action, act); err != nil {
		return nil, fmt.Errorf("the action does not decode: %w", err)
	}
	cmd := &repb.Command{}
	if err := proto.Unmarshal(req.Command, cmd); err != nil {
		return nil, fmt.Errorf("the command does not decode: %w", err)
	}
	dirs, err := action.ParseDirectories(req.Directories)
	if err != nil {
		return nil, err
	}
	meta := &repb.ExecutedActionMetadata{Worker: machine, WorkerStartTimestamp: timestamppb.Now()}
	root := fmt.Sprintf("%s/%d", cfg.Work, n)
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, err
	}
	cache := &cacheClient{base: req.Cache, grant: req.Grant, http: r.http}
	meta.InputFetchStartTimestamp = timestamppb.Now()
	// The files the call did not carry come from the cache in a few batches, before the input
	// root is laid out. A file a batch could not give is fetched alone.
	fetched := cache.prefetch(ctx, filesToFetch(dirs, req.InlineFiles), cfg.Parallel)
	fetch := func(ctx context.Context, d *repb.Digest) ([]byte, error) {
		if b, ok := req.InlineFiles[cas.Key(d)]; ok {
			return b, nil
		}
		if b, ok := fetched.Load(cas.Key(d)); ok {
			return b.([]byte), nil
		}
		return cache.get(ctx, d)
	}

	var stats action.Stats
	if err := action.Materialize(ctx, root, act.InputRootDigest, dirs, fetch, cfg.Parallel, &stats); err != nil {
		return nil, err
	}
	if err := action.PrepareOutputs(root, cmd); err != nil {
		return nil, err
	}
	meta.InputFetchCompletedTimestamp = timestamppb.Now()

	oomBefore := vmstat("oom_kill")
	memory := memTotal()
	meta.ExecutionStartTimestamp = timestamppb.Now()
	ran, err := action.Run(ctx, root, cmd, act.Timeout.AsDuration(), thrashWatch())
	if err != nil {
		return nil, err
	}
	meta.ExecutionCompletedTimestamp = timestamppb.Now()
	oomKills := vmstat("oom_kill") - oomBefore
	if ran.Stopped != "" {
		log.Printf("action %s ended by the watchdog: %s", req.ActionDigest, ran.Stopped)
		ran.Stderr = append(ran.Stderr, []byte("cleanroom: "+ran.Stopped+"\n")...)
	}

	meta.OutputUploadStartTimestamp = timestamppb.Now()
	result := &repb.ActionResult{ExitCode: ran.ExitCode}
	blobs, err := action.Collect(root, cmd, result)
	if err != nil {
		return nil, err
	}
	stdout, stderr := cas.Of(ran.Stdout), cas.Of(ran.Stderr)
	result.StdoutDigest, result.StderrDigest = stdout, stderr
	blobs = append(blobs, action.Blob{Digest: stdout, Data: ran.Stdout}, action.Blob{Digest: stderr, Data: ran.Stderr})
	if err := cache.putAll(ctx, blobs, cfg.Parallel); err != nil {
		return nil, err
	}
	meta.OutputUploadCompletedTimestamp = timestamppb.Now()
	meta.WorkerCompletedTimestamp = timestamppb.Now()
	result.ExecutionMetadata = meta
	if ran.TimedOut {
		result.ExitCode = 124
	}
	raw, err := proto.Marshal(result)
	if err != nil {
		return nil, err
	}
	answer := &runnerv1.RunAnswer{
		Result:       raw,
		FetchNanos:   int64(meta.InputFetchCompletedTimestamp.AsTime().Sub(meta.InputFetchStartTimestamp.AsTime())),
		RunNanos:     int64(meta.ExecutionCompletedTimestamp.AsTime().Sub(meta.ExecutionStartTimestamp.AsTime())),
		UploadNanos:  int64(meta.OutputUploadCompletedTimestamp.AsTime().Sub(meta.OutputUploadStartTimestamp.AsTime())),
		FetchedBytes: stats.Bytes.Load(),
		FetchedFiles: stats.Files.Load(),
		OomKills:     oomKills,
		Thrashed:     ran.Stopped != "",
		MemoryTotal:  memory,
	}
	if ran.TimedOut {
		answer.Failure = "timed out"
	}
	return answer, nil
}

// thrashWatch ends a command that has run the machine out of memory without being killed: the
// kernel then evicts and reads back the same file pages, and the command makes almost no
// progress. It is told when, for 15 seconds in a row, less than 3% of memory is available and
// more than 300 pages a second are read back from disk.
func thrashWatch() action.Watchdog {
	last := vmstat("pgmajfault")
	bad := 0
	return func() string {
		now := vmstat("pgmajfault")
		rate := now - last
		last = now
		avail, total := memAvailable(), memTotal()
		if total > 0 && avail*100 < total*3 && rate > 300 {
			bad++
		} else {
			bad = 0
		}
		if bad >= 15 {
			return fmt.Sprintf("ended: the machine ran out of memory (%d MiB available of %d MiB, %d pages a second read back)", avail>>20, total>>20, rate)
		}
		return ""
	}
}

// memAvailable is the memory the kernel says it can give without swapping, in bytes, or 0.
func memAvailable() int64 { return meminfo("MemAvailable:") }

// vmstat reads one counter of /proc/vmstat, or 0.
func vmstat(name string) int64 {
	raw, err := os.ReadFile("/proc/vmstat")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if k, v, ok := strings.Cut(line, " "); ok && k == name {
			n, _ := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
			return n
		}
	}
	return 0
}

// memTotal is the memory the kernel sees, in bytes, or 0.
func memTotal() int64 { return meminfo("MemTotal:") }

func meminfo(key string) int64 {
	raw, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if v, ok := strings.CutPrefix(line, key); ok {
			n, _ := strconv.ParseInt(strings.TrimSuffix(strings.TrimSpace(v), " kB"), 10, 64)
			return n << 10
		}
	}
	return 0
}

// cacheClient talks to the cleanroom-cache host service, which every machine reaches at the same
// address on its own worker.
type cacheClient struct {
	base  string
	grant string
	http  *http.Client
}

func (c *cacheClient) do(ctx context.Context, method string, d *repb.Digest, body []byte) ([]byte, error) {
	var last error
	for try := 0; try < 3; try++ {
		var rd io.Reader
		if body != nil {
			rd = bytes.NewReader(body)
		}
		req, err := http.NewRequestWithContext(ctx, method, c.base+"/cas/"+cas.Key(d), rd)
		if err != nil {
			return nil, err
		}
		req.Header.Set(grant.Header, c.grant)
		resp, err := c.http.Do(req)
		if err != nil {
			last = err
			continue
		}
		data, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			last = err
			continue
		}
		switch {
		case resp.StatusCode/100 == 2:
			return data, nil
		case resp.StatusCode >= 500:
			last = fmt.Errorf("the cache answered %s: %s", resp.Status, bytes.TrimSpace(data))
			time.Sleep(time.Duration(try+1) * 50 * time.Millisecond)
		default:
			return nil, fmt.Errorf("the cache answered %s: %s", resp.Status, bytes.TrimSpace(data))
		}
	}
	return nil, last
}

// filesToFetch lists every file of the input root the call did not carry, each once.
func filesToFetch(dirs action.Directories, inline map[string][]byte) []*repb.Digest {
	seen := map[string]bool{}
	var out []*repb.Digest
	for _, d := range dirs {
		for _, f := range d.Files {
			k := cas.Key(f.Digest)
			if f.Digest.SizeBytes == 0 || seen[k] || inline[k] != nil {
				continue
			}
			seen[k] = true
			out = append(out, f.Digest)
		}
	}
	return out
}

// prefetch asks the cache for the files in batches of at most 512 files and 8 MiB, a few
// batches at once. Files larger than 4 MiB are left to be fetched alone.
func (c *cacheClient) prefetch(ctx context.Context, files []*repb.Digest, parallel int) *sync.Map {
	got := &sync.Map{}
	var batches [][]*repb.Digest
	var cur []*repb.Digest
	var size int64
	for _, d := range files {
		if d.SizeBytes > 4<<20 {
			continue
		}
		if len(cur) == 512 || size+d.SizeBytes > 8<<20 {
			batches = append(batches, cur)
			cur, size = nil, 0
		}
		cur = append(cur, d)
		size += d.SizeBytes
	}
	if len(cur) > 0 {
		batches = append(batches, cur)
	}
	var wg sync.WaitGroup
	sem := make(chan struct{}, max(1, min(4, parallel)))
	for _, b := range batches {
		wg.Add(1)
		sem <- struct{}{}
		go func(b []*repb.Digest) {
			defer wg.Done()
			defer func() { <-sem }()
			blobs, err := c.batch(ctx, b)
			if err != nil {
				log.Printf("a batch of %d files: %v", len(b), err)
				return
			}
			for i, d := range b {
				got.Store(cas.Key(d), blobs[i])
			}
		}(b)
	}
	wg.Wait()
	return got
}

func (c *cacheClient) batch(ctx context.Context, digests []*repb.Digest) ([][]byte, error) {
	var body bytes.Buffer
	if err := cas.WriteBatchRequest(&body, digests); err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+"/cas/batch", &body)
	if err != nil {
		return nil, err
	}
	req.Header.Set(grant.Header, c.grant)
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("the cache answered %s: %s", resp.Status, bytes.TrimSpace(msg))
	}
	return cas.ReadBatchAnswer(resp.Body, digests)
}

func (c *cacheClient) get(ctx context.Context, d *repb.Digest) ([]byte, error) {
	data, err := c.do(ctx, http.MethodGet, d, nil)
	if err != nil {
		return nil, err
	}
	if got := cas.Of(data); got.Hash != d.Hash || got.SizeBytes != d.SizeBytes {
		return nil, fmt.Errorf("the cache gave bytes with the digest %s for %s", cas.Key(got), cas.Key(d))
	}
	return data, nil
}

func (c *cacheClient) putAll(ctx context.Context, blobs []action.Blob, parallel int) error {
	seen := map[string]bool{}
	var todo []action.Blob
	for _, b := range blobs {
		k := cas.Key(b.Digest)
		if seen[k] || b.Digest.Hash == cas.EmptyHash {
			continue
		}
		seen[k] = true
		todo = append(todo, b)
	}
	if parallel < 1 {
		parallel = 1
	}
	var (
		wg   sync.WaitGroup
		next atomic.Int64
		mu   sync.Mutex
		errs []error
	)
	for w := 0; w < parallel && w < len(todo); w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1)) - 1
				if i >= len(todo) {
					return
				}
				if _, err := c.do(ctx, http.MethodPut, todo[i].Digest, todo[i].Data); err != nil {
					mu.Lock()
					errs = append(errs, fmt.Errorf("uploading %s: %w", cas.Key(todo[i].Digest), err))
					mu.Unlock()
					return
				}
			}
		}()
	}
	wg.Wait()
	return errors.Join(errs...)
}
