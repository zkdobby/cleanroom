package pool

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"

	runnerv1 "cleanroom/internal/runnerpb/cleanroom/v1"
	"cleanroom/internal/vx"
	diskpb "cleanroom/internal/vxpb/virtax/control/disk"
	machinepb "cleanroom/internal/vxpb/virtax/control/machine"
	modelpb "cleanroom/internal/vxpb/virtax/machine"
)

// Trial is one machine made for a benchmark: how long it took to answer, then to run a command.
type Trial struct {
	Machine string
	Ready   time.Duration // from asking for the machine to its runner answering
	Command time.Duration // the command, run in the machine through the runner
	Exit    int32
}

// ColdTrial starts a machine the way a pool without points would: from a copy of the image's
// disk, booted, with the runner started by init. Then it runs the command once and removes the
// machine.
func (p *Pool) ColdTrial(ctx context.Context, spec Spec, command []string) (*Trial, error) {
	if _, err := p.Prepare(ctx, spec); err != nil {
		return nil, err
	}
	im := p.image(spec)
	disks, err := p.vx.Disk.List(p.vx.Ctx(ctx), &diskpb.ListRequest{Matching: &modelpb.Matching{Labels: map[string]string{"cleanroom": "image", "image": im.short}}})
	if err != nil {
		return nil, err
	}
	var image string
	for _, d := range disks.Disks {
		if d.Ready {
			image = d.Id
		}
	}
	if image == "" {
		return nil, fmt.Errorf("no disk of %s is ready", spec.Image)
	}
	select {
	case p.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	t0 := time.Now()
	name := fmt.Sprintf("cleanroom-cold-%s-%s", im.short[:6], randomSuffix())
	copied, err := p.vx.Disk.Copy(p.vx.Ctx(ctx), &diskpb.CopyRequest{Disk: image, Described: vx.Described(name+"-boot", map[string]string{"cleanroom": "runner"})})
	if err != nil {
		<-p.slots
		return nil, err
	}
	keepalive := p.cfg.Keepalive
	if len(keepalive) == 0 {
		keepalive = []string{"/virtax/services/" + Service + "/cleanroom-runner", "idle"}
	}
	runnerCfg := p.cfg.RunnerConfig
	m, err := p.vx.Machine.Create(p.vx.Ctx(ctx), &machinepb.CreateRequest{
		Start: &modelpb.Start{From: &modelpb.Start_Oci{Oci: &modelpb.FromOci{
			Disk: copied.Id,
			Size: p.size(im.spec),
			Inside: &modelpb.Inside{
				Run:      &modelpb.Run{Command: keepalive},
				Services: []*modelpb.UsesService{{Service: Service, Config: &runnerCfg}},
			},
		}}},
		Described: vx.Described(name, map[string]string{"cleanroom": "runner", "image": im.short}),
		Devices:   []*modelpb.Device{vx.Net(p.network, vx.NoEgress())},
	})
	if err != nil {
		<-p.slots
		return nil, err
	}
	defer p.discard(m.Id)
	if _, err := p.vx.WaitPhase(ctx, m.Id, modelpb.Phase_PHASE_RUNNING, 5*time.Millisecond); err != nil {
		return nil, err
	}
	if err := p.ping(ctx, m.Id, time.Minute); err != nil {
		return nil, err
	}
	return p.trial(ctx, m.Id, time.Since(t0), command)
}

// WarmTrial starts a machine from the image's template point, as the pool does for every action,
// runs the command once and removes the machine.
func (p *Pool) WarmTrial(ctx context.Context, spec Spec, command []string) (*Trial, error) {
	if _, err := p.Prepare(ctx, spec); err != nil {
		return nil, err
	}
	im := p.image(spec)
	t0 := time.Now()
	m, err := p.fork(ctx, im)
	if err != nil {
		return nil, err
	}
	defer p.discard(m.ID)
	return p.trial(ctx, m.ID, time.Since(t0), command)
}

func (p *Pool) trial(ctx context.Context, machine string, ready time.Duration, command []string) (*Trial, error) {
	raw, _ := proto.Marshal(&runnerv1.WarmRequest{Command: command})
	t1 := time.Now()
	got, err := p.vx.Call(ctx, machine, Service, MethodWarm, raw)
	if err != nil {
		return nil, err
	}
	took := time.Since(t1)
	ans := &runnerv1.WarmAnswer{}
	if err := proto.Unmarshal(got, ans); err != nil {
		return nil, err
	}
	return &Trial{Machine: machine, Ready: ready, Command: took, Exit: ans.ExitCode}, nil
}
