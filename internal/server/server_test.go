package server

import (
	"context"
	"net"
	"testing"

	repb "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	bspb "google.golang.org/genproto/googleapis/bytestream"
	errdetails "google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	"cleanroom/internal/cas"
	"cleanroom/internal/feed"
)

// serve starts the storage and execution services on an in-memory listener, with no pool: the
// tests below never reach a build machine.
func serve(t *testing.T) *grpc.ClientConn {
	t.Helper()
	store, err := cas.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	f := feed.New(10)
	f.Quiet = true
	s := New(Config{DefaultImage: "example/image"}, store, nil, nil, f)
	lis := bufconn.Listen(1 << 20)
	g := grpc.NewServer()
	s.Register(g)
	go g.Serve(lis)
	t.Cleanup(g.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

func TestBlobsGoInAndComeOut(t *testing.T) {
	conn := serve(t)
	ctx := context.Background()
	c := repb.NewContentAddressableStorageClient(conn)
	data := []byte("int main() { return 0; }\n")
	d := cas.Of(data)

	missing, err := c.FindMissingBlobs(ctx, &repb.FindMissingBlobsRequest{BlobDigests: []*repb.Digest{d}})
	if err != nil || len(missing.MissingBlobDigests) != 1 {
		t.Fatalf("before upload: %v, %v", missing, err)
	}
	up, err := c.BatchUpdateBlobs(ctx, &repb.BatchUpdateBlobsRequest{Requests: []*repb.BatchUpdateBlobsRequest_Request{
		{Digest: d, Data: data},
		{Digest: cas.Of([]byte("other")), Data: data},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if up.Responses[0].Status.Code != 0 || up.Responses[1].Status.Code == 0 {
		t.Errorf("statuses %v and %v: the second blob has the wrong digest", up.Responses[0].Status, up.Responses[1].Status)
	}
	read, err := c.BatchReadBlobs(ctx, &repb.BatchReadBlobsRequest{Digests: []*repb.Digest{d}})
	if err != nil || string(read.Responses[0].Data) != string(data) {
		t.Errorf("read back %q, %v", read.Responses[0].Data, err)
	}
}

func TestTheByteStreamTakesPiecesAndReadsAtAnOffset(t *testing.T) {
	conn := serve(t)
	ctx := context.Background()
	bs := bspb.NewByteStreamClient(conn)
	data := make([]byte, 3<<20)
	for i := range data {
		data[i] = byte(i * 7)
	}
	d := cas.Of(data)
	w, err := bs.Write(ctx)
	if err != nil {
		t.Fatal(err)
	}
	name := "main/uploads/1d6a2c8e-0000-4000-8000-000000000000/blobs/" + cas.Key(d)
	for off := 0; off < len(data); off += 1 << 20 {
		end := min(off+1<<20, len(data))
		if err := w.Send(&bspb.WriteRequest{ResourceName: name, WriteOffset: int64(off), Data: data[off:end], FinishWrite: end == len(data)}); err != nil {
			t.Fatal(err)
		}
	}
	resp, err := w.CloseAndRecv()
	if err != nil || resp.CommittedSize != int64(len(data)) {
		t.Fatalf("committed %v, %v", resp, err)
	}
	r, err := bs.Read(ctx, &bspb.ReadRequest{ResourceName: "main/blobs/" + cas.Key(d), ReadOffset: 1 << 20, ReadLimit: 10})
	if err != nil {
		t.Fatal(err)
	}
	piece, err := r.Recv()
	if err != nil || string(piece.Data) != string(data[1<<20:1<<20+10]) {
		t.Errorf("read %v, %v", piece, err)
	}
}

func TestTheActionCacheAnswersWhatItKeeps(t *testing.T) {
	conn := serve(t)
	ctx := context.Background()
	ac := repb.NewActionCacheClient(conn)
	action := cas.Of([]byte("an action"))
	_, err := ac.GetActionResult(ctx, &repb.GetActionResultRequest{ActionDigest: action})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("an unknown action gave %v", err)
	}
	if _, err := ac.UpdateActionResult(ctx, &repb.UpdateActionResultRequest{ActionDigest: action, ActionResult: &repb.ActionResult{ExitCode: 0}}); err != nil {
		t.Fatal(err)
	}
	got, err := ac.GetActionResult(ctx, &repb.GetActionResultRequest{ActionDigest: action})
	if err != nil || got.ExitCode != 0 {
		t.Errorf("got %v, %v", got, err)
	}
}

func TestExecuteNamesTheBlobsTheClientMustUpload(t *testing.T) {
	conn := serve(t)
	ctx := context.Background()
	cmd := &repb.Command{Arguments: []string{"true"}}
	cmdRaw, _ := proto.Marshal(cmd)
	act := &repb.Action{CommandDigest: cas.Of(cmdRaw), InputRootDigest: cas.Of([]byte("not uploaded"))}
	actRaw, _ := proto.Marshal(act)
	c := repb.NewContentAddressableStorageClient(conn)
	if _, err := c.BatchUpdateBlobs(ctx, &repb.BatchUpdateBlobsRequest{Requests: []*repb.BatchUpdateBlobsRequest_Request{
		{Digest: cas.Of(actRaw), Data: actRaw}, {Digest: cas.Of(cmdRaw), Data: cmdRaw},
	}}); err != nil {
		t.Fatal(err)
	}
	stream, err := repb.NewExecutionClient(conn).Execute(ctx, &repb.ExecuteRequest{ActionDigest: cas.Of(actRaw), SkipCacheLookup: true})
	if err != nil {
		t.Fatal(err)
	}
	var last *repb.ExecuteResponse
	for {
		op, err := stream.Recv()
		if err != nil {
			break
		}
		if op.Done {
			last = &repb.ExecuteResponse{}
			if err := op.GetResponse().UnmarshalTo(last); err != nil {
				t.Fatal(err)
			}
		}
	}
	if last == nil {
		t.Fatal("the operation never finished")
	}
	st := status.FromProto(last.Status)
	if st.Code() != codes.FailedPrecondition {
		t.Fatalf("status %v", st)
	}
	var subjects []string
	for _, d := range st.Details() {
		if pf, ok := d.(*errdetails.PreconditionFailure); ok {
			for _, v := range pf.Violations {
				subjects = append(subjects, v.Type+" "+v.Subject)
			}
		}
	}
	want := "MISSING blobs/" + cas.Key(act.InputRootDigest)
	if len(subjects) != 1 || subjects[0] != want {
		t.Errorf("violations %v, want %q", subjects, want)
	}
}

func TestAnUnknownPlatformSizeIsRefused(t *testing.T) {
	s := &Server{cfg: Config{DefaultImage: "x"}}
	for _, p := range []*repb.Platform_Property{{Name: cpusProperty, Value: "0"}, {Name: memoryProperty, Value: "a lot"}} {
		_, err := s.specOf(&repb.Command{Platform: &repb.Platform{Properties: []*repb.Platform_Property{p}}}, &repb.Action{})
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s=%s gave %v", p.Name, p.Value, err)
		}
	}
}

func TestParseBytes(t *testing.T) {
	for s, want := range map[string]uint64{"2GiB": 2 << 30, "512MiB": 512 << 20, "4G": 4 << 30, "1024": 1024} {
		if got, err := ParseBytes(s); err != nil || got != want {
			t.Errorf("%s gave %d, %v", s, got, err)
		}
	}
}
