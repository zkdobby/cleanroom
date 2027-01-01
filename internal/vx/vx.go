// Package vx is the part of the virtax control API that cleanroom uses: disks from images,
// machines, points and calls into a machine's guest service.
package vx

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	clusterpb "cleanroom/internal/vxpb/virtax/cluster"
	diskpb "cleanroom/internal/vxpb/virtax/control/disk"
	guestservicepb "cleanroom/internal/vxpb/virtax/control/guestservice"
	insidepb "cleanroom/internal/vxpb/virtax/control/inside"
	machinepb "cleanroom/internal/vxpb/virtax/control/machine"
	networkpb "cleanroom/internal/vxpb/virtax/control/network"
	pointpb "cleanroom/internal/vxpb/virtax/control/point"
	modelpb "cleanroom/internal/vxpb/virtax/machine"
)

// Client holds one connection to a control node.
type Client struct {
	conn    *grpc.ClientConn
	key     string
	Disk    diskpb.DiskClient
	Machine machinepb.MachineClient
	Point   pointpb.PointClient
	Network networkpb.NetworkClient
	Inside  insidepb.InsideClient

	GuestService guestservicepb.GuestServiceClient
}

// Dial connects as vx does: "https://name" is TLS on port 443, anything else is a control node's
// address, plain gRPC on port 7400 unless the address names a port. caFile, when given, is the
// authority that signed the cluster's certificate.
func Dial(api, key, caFile string) (*Client, error) {
	var target string
	var creds credentials.TransportCredentials
	if rest, ok := strings.CutPrefix(api, "https://"); ok {
		target = rest
		if !strings.Contains(rest, ":") {
			target = rest + ":443"
		}
		cfg := &tls.Config{MinVersion: tls.VersionTLS12}
		if caFile != "" {
			pem, err := os.ReadFile(caFile)
			if err != nil {
				return nil, err
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pem) {
				return nil, fmt.Errorf("%s holds no certificate", caFile)
			}
			cfg.RootCAs = pool
		}
		creds = credentials.NewTLS(cfg)
	} else {
		target = api
		if !strings.Contains(api, ":") {
			target = api + ":7400"
		}
		creds = insecure.NewCredentials()
	}
	conn, err := grpc.NewClient(target,
		grpc.WithTransportCredentials(creds),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(64<<20)))
	if err != nil {
		return nil, err
	}
	return &Client{
		conn:    conn,
		key:     key,
		Disk:    diskpb.NewDiskClient(conn),
		Machine: machinepb.NewMachineClient(conn),
		Point:   pointpb.NewPointClient(conn),
		Network: networkpb.NewNetworkClient(conn),
		Inside:  insidepb.NewInsideClient(conn),

		GuestService: guestservicepb.NewGuestServiceClient(conn),
	}, nil
}

// Close ends the connection.
func (c *Client) Close() error { return c.conn.Close() }

// Ctx carries the API key on every call made with the context it answers.
func (c *Client) Ctx(ctx context.Context) context.Context {
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+c.key)
}

// Described names a resource and labels it.
func Described(name string, labels map[string]string) *modelpb.Described {
	d := &modelpb.Described{Name: &name}
	if len(labels) > 0 {
		d.Labels = &modelpb.Labels{Labels: labels}
	}
	return d
}

// DiskFromImage makes a disk from an OCI image and waits until it is ready.
func (c *Client) DiskFromImage(ctx context.Context, image, name string, labels map[string]string) (*modelpb.Disk, error) {
	made, err := c.Disk.FromImage(c.Ctx(ctx), &diskpb.FromImageRequest{Image: image, Described: Described(name, labels)})
	if err != nil {
		return nil, fmt.Errorf("making a disk from %s: %w", image, err)
	}
	ready, err := c.Disk.Ready(c.Ctx(ctx), &diskpb.ReadyRequest{Disk: made.Id})
	if err != nil {
		return nil, fmt.Errorf("waiting for disk %s: %w", made.Id, err)
	}
	if ready.Failed != nil {
		return nil, fmt.Errorf("disk %s from %s failed: %s", made.Id, image, *ready.Failed)
	}
	return ready, nil
}

// EnsureNetwork finds the network with this name, or makes it.
func (c *Client) EnsureNetwork(ctx context.Context, name string) (*modelpb.Network, error) {
	list, err := c.Network.List(c.Ctx(ctx), &networkpb.ListRequest{Matching: &modelpb.Matching{Name: &name}})
	if err != nil {
		return nil, err
	}
	for _, n := range list.Networks {
		if n.Name == name {
			return n, nil
		}
	}
	return c.Network.Create(c.Ctx(ctx), &networkpb.CreateRequest{Described: Described(name, map[string]string{"cleanroom": "network"})})
}

// NoEgress lets a net device send to nothing outside its network, as `vx machine egress --none`
// does. Host services stay reachable.
func NoEgress() *modelpb.Egress {
	return &modelpb.Egress{Egress: &modelpb.Egress_Everything{Everything: false}}
}

// Net is one net device on a network.
func Net(network string, egress *modelpb.Egress) *modelpb.Device {
	return &modelpb.Device{Kind: &modelpb.Device_Net{Net: &modelpb.NetDevice{Name: "eth0", Network: network, Egress: egress}}}
}

// WaitPhase polls the machine until it reaches the phase, or the cluster stops wanting it.
func (c *Client) WaitPhase(ctx context.Context, machine string, phase modelpb.Phase, every time.Duration) (*clusterpb.Placed, error) {
	for {
		got, err := c.Machine.Get(c.Ctx(ctx), &machinepb.GetRequest{Machine: machine})
		if err != nil {
			return nil, err
		}
		if got.Phase == phase {
			return got, nil
		}
		if got.Wanted != phase {
			return got, fmt.Errorf("machine %s is wanted %s while waiting for %s", machine, got.Wanted, phase)
		}
		if got.CalledOff != nil {
			return got, fmt.Errorf("machine %s: the cluster called off %v", machine, got.CalledOff)
		}
		select {
		case <-ctx.Done():
			return got, fmt.Errorf("machine %s not %s in time (waiting: %s): %w", machine, phase, got.GetWaiting(), ctx.Err())
		case <-time.After(every):
		}
	}
}

// Fork starts a new machine from a point: an instant copy of the point's boot disk, then a
// machine from the point and the copy, with its own net device.
func (c *Client) Fork(ctx context.Context, point *modelpb.Point, name string, labels map[string]string, devices []*modelpb.Device) (*clusterpb.Placed, error) {
	var boot string
	for _, d := range point.Disks {
		if d.Name == "boot" {
			boot = d.Disk
		}
	}
	if boot == "" && len(point.Disks) > 0 {
		boot = point.Disks[0].Disk
	}
	if boot == "" {
		return nil, fmt.Errorf("point %s has no boot disk", point.Id)
	}
	// 1. An instant copy-on-write copy of the point's boot disk.
	copied, err := c.Disk.Copy(c.Ctx(ctx), &diskpb.CopyRequest{
		Disk:      boot,
		Described: Described(name+"-boot", labels),
	})
	if err != nil {
		return nil, fmt.Errorf("copying the boot disk of %s: %w", point.Id, err)
	}
	// 2. A machine from the point and the copy: it starts with the point's memory.
	from := &modelpb.FromPoint{Point: point.Id, Disk: copied.Id}
	m, err := c.Machine.Create(c.Ctx(ctx), &machinepb.CreateRequest{
		Start:     &modelpb.Start{From: &modelpb.Start_Point{Point: from}},
		Described: Described(name, labels),
		Devices:   devices,
	})
	if err != nil {
		keep := context.WithoutCancel(ctx)
		c.Disk.Remove(c.Ctx(keep), &diskpb.RemoveRequest{Disk: copied.Id})
		return nil, fmt.Errorf("starting a machine from %s: %w", point.Id, err)
	}
	return m, nil
}

// Discard stops a machine at once, removes it and removes the disks it leaves.
func (c *Client) Discard(ctx context.Context, machine string) error {
	force := true
	if _, err := c.Machine.Stop(c.Ctx(ctx), &machinepb.StopRequest{Machine: machine, Force: &force}); err != nil && status.Code(err) != codes.NotFound {
		return fmt.Errorf("stopping %s: %w", machine, err)
	}
	var removed *machinepb.RemoveAnswer
	var err error
	for try := 0; try < 200; try++ {
		removed, err = c.Machine.Remove(c.Ctx(ctx), &machinepb.RemoveRequest{Machine: machine})
		if err == nil || status.Code(err) == codes.NotFound {
			break
		}
		if status.Code(err) != codes.FailedPrecondition {
			return fmt.Errorf("removing %s: %w", machine, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return nil
		}
		return fmt.Errorf("removing %s: %w", machine, err)
	}
	var errs []error
	for _, d := range removed.GetLeft() {
		if _, err := c.Disk.Remove(c.Ctx(ctx), &diskpb.RemoveRequest{Disk: d}); err != nil && status.Code(err) != codes.NotFound {
			errs = append(errs, fmt.Errorf("removing disk %s: %w", d, err))
		}
	}
	return errors.Join(errs...)
}

// Call sends one message to a guest service of a machine and answers the one message it
// answers with.
func (c *Client) Call(ctx context.Context, machine, service, method string, request []byte) ([]byte, error) {
	stream, err := c.Inside.Call(c.Ctx(ctx))
	if err != nil {
		return nil, err
	}
	if err := stream.Send(&insidepb.CallRequest{Request: &insidepb.CallRequest_Start{Start: &insidepb.CallStart{Machine: machine, Service: service, Method: method}}}); err != nil {
		return nil, err
	}
	if request == nil {
		request = []byte{}
	}
	if err := stream.Send(&insidepb.CallRequest{Request: &insidepb.CallRequest_Chunk{Chunk: &insidepb.Chunk{Bytes: request}}}); err != nil {
		return nil, err
	}
	if err := stream.CloseSend(); err != nil {
		return nil, err
	}
	var answer []byte
	got := false
	for {
		chunk, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if !got {
			answer = chunk.Bytes
			got = true
		}
	}
	if !got {
		return nil, fmt.Errorf("the guest service %s of %s answered no message", service, machine)
	}
	return answer, nil
}
