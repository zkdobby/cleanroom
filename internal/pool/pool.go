// Package pool keeps build machines ready on virtax. For each toolchain image it makes one
// template: a machine from the image with the cleanroom-runner guest service, warmed and then
// captured as a point. Every build machine is started from that point, so it starts with the
// runner and the toolchain already in memory. Each machine runs one action and is removed.
package pool

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"cleanroom/internal/feed"
	runnerv1 "cleanroom/internal/runnerpb/cleanroom/v1"
	"cleanroom/internal/vx"
	clusterpb "cleanroom/internal/vxpb/virtax/cluster"
	guestservicepb "cleanroom/internal/vxpb/virtax/control/guestservice"
	machinepb "cleanroom/internal/vxpb/virtax/control/machine"
	pointpb "cleanroom/internal/vxpb/virtax/control/point"
	modelpb "cleanroom/internal/vxpb/virtax/machine"
)

// Service is the guest service's name in cluster.toml.
const Service = "cleanroom-runner"

// Method paths of the runner.
const (
	MethodPing = "/cleanroom.v1.Runner/Ping"
	MethodWarm = "/cleanroom.v1.Runner/Warm"
	MethodRun  = "/cleanroom.v1.Runner/Run"
)

// Config says how build machines are made.
type Config struct {
	Network string // the network every build machine joins, with no egress
	CPUs    uint32
	Memory  uint64 // bytes
	// What a build machine may grow to while it runs, for actions that ask for more.
	MostCPUs   uint32
	MostMemory uint64
	Warm       int // machines kept started and idle for each image
	Max        int // machines at most, idle and busy, over every image
	// The command the template machine runs, to keep it up. Empty: the runner's own "idle" mode.
	Keepalive []string
	// A command the template runs before its point is captured, to bring the toolchain into memory.
	WarmCommand []string
	Pin         bool // pin each template point to every worker
	// The runner's config, as JSON.
	RunnerConfig string
}

// Machine is a build machine, idle or running an action.
type Machine struct {
	ID      string
	Name    string
	Image   string
	Forked  time.Duration // from asking for it to its runner answering
	started time.Time
}

// Spec is the image and the size of a build machine. Each spec gets a template of its own.
type Spec struct {
	Image  string
	CPUs   uint32
	Memory uint64 // bytes
}

func (s Spec) String() string {
	return fmt.Sprintf("%s (%d cpu, %d MiB)", s.Image, s.CPUs, s.Memory>>20)
}

type image struct {
	ref   string
	spec  Spec
	short string
	once  sync.Once
	done  chan struct{}
	point *modelpb.Point
	err   error
	idle  chan *Machine
	want  atomic.Int64 // forks under way for the idle queue
}

// Pool hands out build machines.
type Pool struct {
	vx    *vx.Client
	cfg   Config
	feed  *feed.Feed
	slots chan struct{}

	mu      sync.Mutex
	images  map[string]*image
	network string
	runner  string // the runner's image, as the cluster offers the guest service
	busy    atomic.Int64
	forks   atomic.Int64
	// How often a fork found no worker with room and waited.
	roomWaits atomic.Int64
	ctx       context.Context
}

// New makes a pool. Nothing is made on virtax until the first image is asked for.
func New(ctx context.Context, c *vx.Client, cfg Config, f *feed.Feed) (*Pool, error) {
	if cfg.Max < 1 {
		return nil, errors.New("the pool needs room for one machine at least")
	}
	cfg.MostCPUs = max(cfg.MostCPUs, cfg.CPUs)
	cfg.MostMemory = max(cfg.MostMemory, cfg.Memory)
	n, err := c.EnsureNetwork(ctx, cfg.Network)
	if err != nil {
		return nil, fmt.Errorf("the network %s: %w", cfg.Network, err)
	}
	svc, err := c.GuestService.Get(c.Ctx(ctx), &guestservicepb.GetRequest{Service: Service})
	if err != nil {
		return nil, fmt.Errorf("the cluster offers no guest service %s (add it to cluster.toml): %w", Service, err)
	}
	p := &Pool{vx: c, cfg: cfg, feed: f, slots: make(chan struct{}, cfg.Max), images: map[string]*image{}, network: n.Id, runner: svc.Image, ctx: ctx}
	return p, nil
}

// Sweep removes build machines a cleanroomd before this one left behind.
func (p *Pool) Sweep(ctx context.Context) (int, error) {
	list, err := p.vx.Machine.List(p.vx.Ctx(ctx), &machinepb.ListRequest{Matching: &modelpb.Matching{Labels: map[string]string{"cleanroom": "runner"}}})
	if err != nil {
		return 0, err
	}
	var errs []error
	for _, m := range list.Machines {
		if err := p.vx.Discard(ctx, m.Id); err != nil {
			errs = append(errs, err)
		}
	}
	return len(list.Machines), errors.Join(errs...)
}

func shortOf(ref string) string {
	sum := sha256.Sum256([]byte(ref))
	return hex.EncodeToString(sum[:])[:10]
}

// Default fills in the pool's own size where a spec gives none.
func (p *Pool) Default(s Spec) Spec {
	if s.CPUs == 0 {
		s.CPUs = p.cfg.CPUs
	}
	if s.Memory == 0 {
		s.Memory = p.cfg.Memory
	}
	return s
}

// Most is the largest machine a build machine can grow to without a restart.
func (p *Pool) Most() (cpus uint32, memory uint64) { return p.cfg.MostCPUs, p.cfg.MostMemory }

// One template serves every size: its machine is made with room to grow, and every machine
// started from its point is resized to what its action asks for.
func (p *Pool) image(spec Spec) *image {
	ref := spec.Image
	p.mu.Lock()
	defer p.mu.Unlock()
	im := p.images[ref]
	if im == nil {
		im = &image{ref: ref, spec: Spec{Image: ref, CPUs: p.cfg.CPUs, Memory: p.cfg.Memory}, short: shortOf(ref), done: make(chan struct{}), idle: make(chan *Machine, p.cfg.Max)}
		p.images[ref] = im
	}
	return im
}

// Prepare makes the template of an image, once, and starts filling its idle queue.
func (p *Pool) Prepare(ctx context.Context, spec Spec) (*modelpb.Point, error) {
	im := p.image(spec)
	ref := im.ref
	im.once.Do(func() {
		go func() {
			defer close(im.done)
			// A worker that is starting or full answers again soon: try for a few minutes.
			for wait := time.Second; ; wait = min(wait*2, 20*time.Second) {
				im.point, im.err = p.template(p.ctx, im)
				code := status.Code(errors.Unwrap(im.err))
				if im.err == nil || (code != codes.ResourceExhausted && code != codes.Unavailable) || p.ctx.Err() != nil || wait >= 20*time.Second {
					break
				}
				p.feed.Say(feed.Event{Kind: "template", Image: ref, Text: "trying again: " + im.err.Error()})
				time.Sleep(wait)
			}
			if im.err != nil {
				p.feed.Say(feed.Event{Kind: "error", Image: ref, Text: im.err.Error()})
				// The next action for the image tries again from the start.
				p.mu.Lock()
				if p.images[ref] == im {
					delete(p.images, ref)
				}
				p.mu.Unlock()
				return
			}
			p.refill(im)
		}()
	})
	select {
	case <-im.done:
		return im.point, im.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// template finds the image's point from an earlier run, or makes it.
func (p *Pool) template(ctx context.Context, im *image) (*modelpb.Point, error) {
	labels := map[string]string{"cleanroom": "template", "image": im.short}
	list, err := p.vx.Point.List(p.vx.Ctx(ctx), &pointpb.ListRequest{Matching: &modelpb.Matching{Labels: labels}})
	if err != nil {
		return nil, err
	}
	for _, pt := range list.Points {
		if pt.Ready && pt.Failed == nil && pt.Labels["config"] == p.configKey(im.spec) {
			p.feed.Say(feed.Event{Kind: "template", Image: im.ref, Text: "using point " + pt.Id + " from an earlier run"})
			return pt, nil
		}
	}

	t0 := time.Now()
	p.feed.Say(feed.Event{Kind: "template", Image: im.ref, Text: "making a disk from the image"})
	disk, err := p.vx.DiskFromImage(ctx, im.spec.Image, "cleanroom-image-"+im.short, map[string]string{"cleanroom": "image", "image": im.short})
	if err != nil {
		return nil, err
	}
	keepalive := p.cfg.Keepalive
	if len(keepalive) == 0 {
		keepalive = []string{"/virtax/services/" + Service + "/cleanroom-runner", "idle"}
	}
	runnerCfg := p.cfg.RunnerConfig
	name := "cleanroom-template-" + im.short
	m, err := p.vx.Machine.Create(p.vx.Ctx(ctx), &machinepb.CreateRequest{
		Start: &modelpb.Start{From: &modelpb.Start_Oci{Oci: &modelpb.FromOci{
			Disk: disk.Id,
			Size: p.size(im.spec),
			Inside: &modelpb.Inside{
				Run:      &modelpb.Run{Command: keepalive},
				Services: []*modelpb.UsesService{{Service: Service, Config: &runnerCfg}},
			},
		}}},
		Described: vx.Described(name, map[string]string{"cleanroom": "template-source", "image": im.short}),
		Devices:   []*modelpb.Device{vx.Net(p.network, vx.NoEgress())},
	})
	if err != nil {
		return nil, fmt.Errorf("starting the template machine: %w", err)
	}
	defer func() {
		// The point outlives its machine. The machine's disks stay: the point is made from them.
		force := true
		p.vx.Machine.Stop(p.vx.Ctx(context.WithoutCancel(ctx)), &machinepb.StopRequest{Machine: m.Id, Force: &force})
		for try := 0; try < 100; try++ {
			if _, err := p.vx.Machine.Remove(p.vx.Ctx(context.WithoutCancel(ctx)), &machinepb.RemoveRequest{Machine: m.Id}); err == nil {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
	}()
	wait, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	if _, err := p.vx.WaitPhase(wait, m.Id, modelpb.Phase_PHASE_RUNNING, 50*time.Millisecond); err != nil {
		return nil, err
	}
	if err := p.ping(wait, m.Id, 2*time.Minute); err != nil {
		return nil, fmt.Errorf("the runner in the template machine: %w", err)
	}
	if len(p.cfg.WarmCommand) > 0 {
		p.feed.Say(feed.Event{Kind: "template", Image: im.ref, Machine: m.Id, Text: "warming: " + strings.Join(p.cfg.WarmCommand, " ")})
		raw, _ := proto.Marshal(&runnerv1.WarmRequest{Command: p.cfg.WarmCommand})
		got, err := p.vx.Call(wait, m.Id, Service, MethodWarm, raw)
		if err != nil {
			return nil, fmt.Errorf("warming the template: %w", err)
		}
		ans := &runnerv1.WarmAnswer{}
		if err := proto.Unmarshal(got, ans); err != nil {
			return nil, err
		}
		if ans.ExitCode != 0 {
			return nil, fmt.Errorf("the warm command ended with %d: %s", ans.ExitCode, ans.Output)
		}
	}
	captured := time.Now()
	labels["config"] = p.configKey(im.spec)
	pt, err := p.vx.Machine.Capture(p.vx.Ctx(ctx), &machinepb.CaptureRequest{Machine: m.Id, Described: vx.Described("cleanroom-template-"+im.short, labels)})
	if err != nil {
		return nil, fmt.Errorf("capturing the template: %w", err)
	}
	pt, err = p.vx.Point.Ready(p.vx.Ctx(wait), &pointpb.ReadyRequest{Point: pt.Id})
	if err != nil {
		return nil, fmt.Errorf("waiting for the template point: %w", err)
	}
	if pt.Failed != nil {
		return nil, fmt.Errorf("the template point failed: %s", *pt.Failed)
	}
	if p.cfg.Pin {
		if _, err := p.vx.Point.Pin(p.vx.Ctx(ctx), &pointpb.PinRequest{Point: pt.Id}); err != nil {
			p.feed.Say(feed.Event{Kind: "error", Image: im.ref, Text: "pinning the template: " + err.Error()})
		}
	}
	p.feed.Say(feed.Event{Kind: "template", Image: im.ref, Machine: m.Id, Millis: ms(time.Since(t0)),
		Text: fmt.Sprintf("point %s ready, captured in %.0f ms", pt.Id, ms(time.Since(captured)))})
	return pt, nil
}

// configKey changes when the shape of the template changes, so an old point is not used.
// size is the template's size, with room to grow to the pool's most.
func (p *Pool) size(spec Spec) *modelpb.Size {
	size := &modelpb.Size{Cpus: spec.CPUs, Memory: spec.Memory}
	if p.cfg.MostCPUs > spec.CPUs || p.cfg.MostMemory > spec.Memory {
		most := &modelpb.MostGiven{}
		if p.cfg.MostCPUs > spec.CPUs {
			most.Cpus = &p.cfg.MostCPUs
		}
		if p.cfg.MostMemory > spec.Memory {
			most.Memory = &p.cfg.MostMemory
		}
		size.Most = most
	}
	return size
}

// Fit resizes a build machine, while it runs, to the processors and memory its action asks for.
func (p *Pool) Fit(ctx context.Context, m *Machine, spec Spec) error {
	spec = p.Default(spec)
	if spec.CPUs == p.cfg.CPUs && spec.Memory == p.cfg.Memory {
		return nil
	}
	if spec.CPUs > p.cfg.MostCPUs || spec.Memory > p.cfg.MostMemory {
		return fmt.Errorf("%s is larger than build machines grow (%d cpu, %d MiB)", spec, p.cfg.MostCPUs, p.cfg.MostMemory>>20)
	}
	t0 := time.Now()
	cpus, memory := spec.CPUs, spec.Memory
	if _, err := p.vx.Machine.Resize(p.vx.Ctx(ctx), &machinepb.ResizeRequest{Machine: m.ID, Cpus: &cpus, Memory: &memory}); err != nil {
		return fmt.Errorf("resizing %s to %s: %w", m.ID, spec, err)
	}
	p.feed.Say(feed.Event{Kind: "resize", Machine: m.ID, Millis: ms(time.Since(t0)), Text: fmt.Sprintf("%d cpu, %d MiB", cpus, memory>>20)})
	return nil
}

func (p *Pool) configKey(spec Spec) string {
	b, _ := json.Marshal([]any{spec.CPUs, spec.Memory, p.cfg.MostCPUs, p.cfg.MostMemory, p.cfg.Keepalive, p.cfg.WarmCommand, p.cfg.RunnerConfig, p.runner})
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])[:12]
}

func (p *Pool) ping(ctx context.Context, machine string, within time.Duration) error {
	deadline := time.Now().Add(within)
	var last error
	for time.Now().Before(deadline) {
		c, cancel := context.WithTimeout(ctx, 10*time.Second)
		_, err := p.vx.Call(c, machine, Service, MethodPing, nil)
		cancel()
		if err == nil {
			return nil
		}
		last = err
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
	return last
}

// fork starts one build machine from the image's point. It holds a slot of the pool until the
// machine is discarded.
func (p *Pool) fork(ctx context.Context, im *image) (*Machine, error) {
	select {
	case p.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	t0 := time.Now()
	n := p.forks.Add(1)
	name := fmt.Sprintf("cleanroom-%s-%d-%s", im.short[:6], n, randomSuffix())
	var m *clusterpb.Placed
	var err error
	// A worker that has no room yet gets it back as machines of finished actions are removed:
	// the fork waits for that, rather than failing the action.
	for wait := 50 * time.Millisecond; ; wait = min(wait*2, 2*time.Second) {
		m, err = p.vx.Fork(ctx, im.point, name, map[string]string{"cleanroom": "runner", "image": im.short}, []*modelpb.Device{vx.Net(p.network, vx.NoEgress())})
		if err == nil || status.Code(errors.Unwrap(err)) != codes.ResourceExhausted || time.Since(t0) > 10*time.Minute {
			break
		}
		p.roomWaits.Add(1)
		select {
		case <-ctx.Done():
			<-p.slots
			return nil, ctx.Err()
		case <-time.After(wait):
		}
	}
	if err != nil {
		<-p.slots
		return nil, err
	}
	created := time.Now()
	wait, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	if _, err := p.vx.WaitPhase(wait, m.Id, modelpb.Phase_PHASE_RUNNING, 5*time.Millisecond); err != nil {
		p.discard(m.Id)
		return nil, err
	}
	running := time.Now()
	if err := p.ping(wait, m.Id, 30*time.Second); err != nil {
		p.discard(m.Id)
		return nil, fmt.Errorf("the runner in %s: %w", m.Id, err)
	}
	took := time.Since(t0)
	p.feed.Say(feed.Event{Kind: "fork", Machine: m.Id, Image: im.ref, Millis: ms(took), Text: name, Fields: map[string]string{
		"copy_and_create_ms": fmt.Sprintf("%.1f", ms(created.Sub(t0))),
		"to_running_ms":      fmt.Sprintf("%.1f", ms(running.Sub(created))),
		"runner_answers_ms":  fmt.Sprintf("%.1f", ms(time.Since(running))),
	}})
	return &Machine{ID: m.Id, Name: name, Image: im.ref, Forked: took, started: time.Now()}, nil
}

func randomSuffix() string {
	sum := sha256.Sum256([]byte(fmt.Sprint(time.Now().UnixNano())))
	return hex.EncodeToString(sum[:3])
}

// refill keeps the image's idle queue at its size.
func (p *Pool) refill(im *image) {
	for {
		have := int64(len(im.idle)) + im.want.Load()
		if have >= int64(p.cfg.Warm) {
			return
		}
		im.want.Add(1)
		go func() {
			defer im.want.Add(-1)
			m, err := p.fork(p.ctx, im)
			if err != nil {
				if p.ctx.Err() == nil {
					p.feed.Say(feed.Event{Kind: "error", Image: im.ref, Text: "forking: " + err.Error()})
					time.Sleep(time.Second)
				}
				return
			}
			im.idle <- m
		}()
	}
}

// Take answers a build machine for the image: an idle one when there is one, else a new fork.
func (p *Pool) Take(ctx context.Context, spec Spec) (*Machine, error) {
	if _, err := p.Prepare(ctx, spec); err != nil {
		return nil, err
	}
	im := p.image(spec)
	defer p.refill(im)
	select {
	case m := <-im.idle:
		p.busy.Add(1)
		return m, nil
	default:
	}
	// No idle machine: fork one for this action, unless an idle one comes first.
	got := make(chan *Machine, 1)
	errc := make(chan error, 1)
	forkCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		m, err := p.fork(forkCtx, im)
		if err != nil {
			errc <- err
			return
		}
		got <- m
	}()
	select {
	case m := <-got:
		p.busy.Add(1)
		return m, nil
	case m := <-im.idle:
		// The fork under way goes to the idle queue when it is done.
		go func() {
			select {
			case m2 := <-got:
				im.idle <- m2
			case <-errc:
			}
		}()
		p.busy.Add(1)
		return m, nil
	case err := <-errc:
		return nil, err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Done discards a machine once its action has run.
func (p *Pool) Done(m *Machine) {
	p.busy.Add(-1)
	go p.discard(m.ID)
}

func (p *Pool) discard(id string) {
	t0 := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	err := p.vx.Discard(ctx, id)
	<-p.slots
	if err != nil {
		p.feed.Say(feed.Event{Kind: "error", Machine: id, Text: "discarding: " + err.Error()})
		return
	}
	p.feed.Say(feed.Event{Kind: "discard", Machine: id, Millis: ms(time.Since(t0))})
}

// Stats is the pool at one moment.
type Stats struct {
	Busy  int64          `json:"busy"`
	Idle  map[string]int `json:"idle"`
	Slots int            `json:"slots_used"`
	Max   int            `json:"max"`
	Forks int64          `json:"forks"`
	// Forks that found no worker with room and waited for one.
	RoomWaits int64             `json:"room_waits"`
	Ready     map[string]bool   `json:"templates_ready"`
	Point     map[string]string `json:"template_points"`
}

// Stats answers the pool's counts.
func (p *Pool) Stats() Stats {
	s := Stats{Busy: p.busy.Load(), Idle: map[string]int{}, Slots: len(p.slots), Max: p.cfg.Max, Forks: p.forks.Load(), RoomWaits: p.roomWaits.Load(), Ready: map[string]bool{}, Point: map[string]string{}}
	p.mu.Lock()
	defer p.mu.Unlock()
	for ref, im := range p.images {
		s.Idle[ref] = len(im.idle)
		select {
		case <-im.done:
			s.Ready[ref] = im.err == nil
			if im.point != nil {
				s.Point[ref] = im.point.Id
			}
		default:
			s.Ready[ref] = false
		}
	}
	return s
}

// Drain discards every idle machine, for a clean stop.
func (p *Pool) Drain() {
	p.mu.Lock()
	images := make([]*image, 0, len(p.images))
	for _, im := range p.images {
		images = append(images, im)
	}
	p.mu.Unlock()
	var wg sync.WaitGroup
	for _, im := range images {
		for {
			select {
			case m := <-im.idle:
				wg.Add(1)
				go func() { defer wg.Done(); p.discard(m.ID) }()
				continue
			default:
			}
			break
		}
	}
	wg.Wait()
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
