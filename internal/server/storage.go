package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	repb "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	smpb "github.com/bazelbuild/remote-apis/build/bazel/semver"
	bspb "google.golang.org/genproto/googleapis/bytestream"
	rpcstatus "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"cleanroom/internal/cas"
)

// The most bytes a batch call carries, as we tell clients.
const maxBatch = 4 << 20

// GetCapabilities says what cleanroomd serves: SHA-256 digests, a writable action cache and
// remote execution.
func (s *Server) GetCapabilities(context.Context, *repb.GetCapabilitiesRequest) (*repb.ServerCapabilities, error) {
	return &repb.ServerCapabilities{
		CacheCapabilities: &repb.CacheCapabilities{
			DigestFunctions:                 []repb.DigestFunction_Value{repb.DigestFunction_SHA256},
			ActionCacheUpdateCapabilities:   &repb.ActionCacheUpdateCapabilities{UpdateEnabled: true},
			MaxBatchTotalSizeBytes:          maxBatch,
			SymlinkAbsolutePathStrategy:     repb.SymlinkAbsolutePathStrategy_ALLOWED,
			SupportedCompressors:            nil,
			SupportedBatchUpdateCompressors: nil,
		},
		ExecutionCapabilities: &repb.ExecutionCapabilities{
			DigestFunction:  repb.DigestFunction_SHA256,
			DigestFunctions: []repb.DigestFunction_Value{repb.DigestFunction_SHA256},
			ExecEnabled:     true,
		},
		LowApiVersion:  &smpb.SemVer{Major: 2},
		HighApiVersion: &smpb.SemVer{Major: 2, Minor: 3},
	}, nil
}

func checkDigest(d *repb.Digest) error {
	if d == nil {
		return status.Error(codes.InvalidArgument, "no digest")
	}
	if err := cas.CheckHash(d.Hash); err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	if d.SizeBytes < 0 {
		return status.Error(codes.InvalidArgument, "a digest with a negative size")
	}
	return nil
}

func checkFunction(f repb.DigestFunction_Value) error {
	if f != repb.DigestFunction_UNKNOWN && f != repb.DigestFunction_SHA256 {
		return status.Errorf(codes.InvalidArgument, "only SHA-256 digests are served, not %s", f)
	}
	return nil
}

// FindMissingBlobs answers the digests the store does not hold.
func (s *Server) FindMissingBlobs(_ context.Context, req *repb.FindMissingBlobsRequest) (*repb.FindMissingBlobsResponse, error) {
	if err := checkFunction(req.DigestFunction); err != nil {
		return nil, err
	}
	resp := &repb.FindMissingBlobsResponse{}
	for _, d := range req.BlobDigests {
		if err := checkDigest(d); err != nil {
			return nil, err
		}
		if !s.store.Has(d) {
			resp.MissingBlobDigests = append(resp.MissingBlobDigests, d)
		}
	}
	return resp, nil
}

// BatchUpdateBlobs keeps small blobs, each checked against its digest.
func (s *Server) BatchUpdateBlobs(_ context.Context, req *repb.BatchUpdateBlobsRequest) (*repb.BatchUpdateBlobsResponse, error) {
	if err := checkFunction(req.DigestFunction); err != nil {
		return nil, err
	}
	resp := &repb.BatchUpdateBlobsResponse{}
	for _, r := range req.Requests {
		if err := checkDigest(r.Digest); err != nil {
			return nil, err
		}
		if r.Compressor != repb.Compressor_IDENTITY {
			resp.Responses = append(resp.Responses, &repb.BatchUpdateBlobsResponse_Response{Digest: r.Digest,
				Status: &rpcstatus.Status{Code: int32(codes.InvalidArgument), Message: "compressed blobs are not taken"}})
			continue
		}
		st := &rpcstatus.Status{}
		if err := s.store.Put(r.Digest, r.Data); err != nil {
			st = &rpcstatus.Status{Code: int32(codes.InvalidArgument), Message: err.Error()}
		}
		resp.Responses = append(resp.Responses, &repb.BatchUpdateBlobsResponse_Response{Digest: r.Digest, Status: st})
	}
	return resp, nil
}

// BatchReadBlobs answers small blobs.
func (s *Server) BatchReadBlobs(_ context.Context, req *repb.BatchReadBlobsRequest) (*repb.BatchReadBlobsResponse, error) {
	if err := checkFunction(req.DigestFunction); err != nil {
		return nil, err
	}
	resp := &repb.BatchReadBlobsResponse{}
	var total int64
	for _, d := range req.Digests {
		if err := checkDigest(d); err != nil {
			return nil, err
		}
		total += d.SizeBytes
		if total > maxBatch {
			return nil, status.Error(codes.InvalidArgument, "the batch asks for more than 4 MiB")
		}
		data, err := s.store.Get(d)
		st := &rpcstatus.Status{}
		switch {
		case errors.Is(err, cas.ErrMissing):
			st = &rpcstatus.Status{Code: int32(codes.NotFound), Message: "not in the store"}
		case err != nil:
			st = &rpcstatus.Status{Code: int32(codes.Internal), Message: err.Error()}
		}
		resp.Responses = append(resp.Responses, &repb.BatchReadBlobsResponse_Response{Digest: d, Data: data, Status: st})
	}
	return resp, nil
}

// GetTree answers every directory below a root, a page at a time.
func (s *Server) GetTree(req *repb.GetTreeRequest, stream repb.ContentAddressableStorage_GetTreeServer) error {
	if err := checkDigest(req.RootDigest); err != nil {
		return err
	}
	dirs, _, err := s.loadTree(req.RootDigest)
	if err != nil {
		return err
	}
	const page = 1000
	for i := 0; i < len(dirs); i += page {
		end := min(i+page, len(dirs))
		if err := stream.Send(&repb.GetTreeResponse{Directories: dirs[i:end]}); err != nil {
			return err
		}
	}
	return nil
}

// loadTree reads a directory and every directory below it, each once, with the bytes each was
// stored as.
func (s *Server) loadTree(root *repb.Digest) ([]*repb.Directory, [][]byte, error) {
	var out []*repb.Directory
	var raws [][]byte
	seen := map[string]bool{}
	queue := []*repb.Digest{root}
	for len(queue) > 0 {
		d := queue[0]
		queue = queue[1:]
		if seen[cas.Key(d)] {
			continue
		}
		seen[cas.Key(d)] = true
		if d.SizeBytes == 0 {
			out = append(out, &repb.Directory{})
			raws = append(raws, nil)
			continue
		}
		raw, err := s.store.Get(d)
		if errors.Is(err, cas.ErrMissing) {
			return nil, nil, missing(d)
		}
		if err != nil {
			return nil, nil, status.Error(codes.Internal, err.Error())
		}
		dir := &repb.Directory{}
		if err := proto.Unmarshal(raw, dir); err != nil {
			return nil, nil, status.Errorf(codes.InvalidArgument, "directory %s does not decode: %v", cas.Key(d), err)
		}
		out = append(out, dir)
		raws = append(raws, raw)
		for _, sub := range dir.Directories {
			queue = append(queue, sub.Digest)
		}
	}
	return out, raws, nil
}

// GetActionResult answers the result kept for an action, once every blob it names is still held.
func (s *Server) GetActionResult(_ context.Context, req *repb.GetActionResultRequest) (*repb.ActionResult, error) {
	if err := checkDigest(req.ActionDigest); err != nil {
		return nil, err
	}
	r, err := s.store.Result(req.ActionDigest)
	if errors.Is(err, cas.ErrMissing) {
		return nil, status.Error(codes.NotFound, "no result for the action")
	}
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if !s.resultWhole(r) {
		return nil, status.Error(codes.NotFound, "the result names blobs no longer held")
	}
	s.feed.Say(feedEvent("cached", "", cas.Key(req.ActionDigest), "an action cache hit"))
	return r, nil
}

func (s *Server) resultWhole(r *repb.ActionResult) bool {
	for _, f := range r.OutputFiles {
		if !s.store.Has(f.Digest) {
			return false
		}
	}
	for _, d := range r.OutputDirectories {
		if !s.store.Has(d.TreeDigest) {
			return false
		}
	}
	for _, d := range []*repb.Digest{r.StdoutDigest, r.StderrDigest} {
		if d != nil && !s.store.Has(d) {
			return false
		}
	}
	return true
}

// UpdateActionResult keeps a result a client ran itself.
func (s *Server) UpdateActionResult(_ context.Context, req *repb.UpdateActionResultRequest) (*repb.ActionResult, error) {
	if err := checkDigest(req.ActionDigest); err != nil {
		return nil, err
	}
	if err := s.store.KeepResult(req.ActionDigest, req.ActionResult); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return req.ActionResult, nil
}

// parseResource reads "{instance}/blobs/{hash}/{size}" or
// "{instance}/uploads/{uuid}/blobs/{hash}/{size}", with an optional compressor part, which
// cleanroomd refuses.
func parseResource(name string, upload bool) (*repb.Digest, error) {
	parts := strings.Split(name, "/")
	for i := range parts {
		if parts[i] != "blobs" {
			continue
		}
		if upload && (i < 2 || parts[i-2] != "uploads") {
			continue
		}
		if i+2 >= len(parts) {
			break
		}
		size, err := strconv.ParseInt(parts[i+2], 10, 64)
		if err != nil {
			break
		}
		d := &repb.Digest{Hash: parts[i+1], SizeBytes: size}
		if err := checkDigest(d); err != nil {
			return nil, err
		}
		return d, nil
	}
	if strings.Contains(name, "compressed-blobs") {
		return nil, status.Error(codes.InvalidArgument, "compressed blobs are not served")
	}
	return nil, status.Errorf(codes.InvalidArgument, "%q names no blob", name)
}

// Read streams a blob of any size.
func (s *Server) Read(req *bspb.ReadRequest, stream bspb.ByteStream_ReadServer) error {
	d, err := parseResource(req.ResourceName, false)
	if err != nil {
		return err
	}
	if d.Hash == cas.EmptyHash {
		return nil
	}
	f, err := s.store.OpenBlob(d)
	if errors.Is(err, cas.ErrMissing) {
		return status.Error(codes.NotFound, "not in the store")
	}
	if err != nil {
		return status.Error(codes.Internal, err.Error())
	}
	defer f.Close()
	if req.ReadOffset < 0 || req.ReadOffset > d.SizeBytes {
		return status.Error(codes.OutOfRange, "the offset is past the blob")
	}
	if _, err := f.Seek(req.ReadOffset, io.SeekStart); err != nil {
		return status.Error(codes.Internal, err.Error())
	}
	var r io.Reader = f
	if req.ReadLimit > 0 {
		r = io.LimitReader(f, req.ReadLimit)
	}
	buf := make([]byte, 1<<20)
	for {
		n, err := r.Read(buf)
		if n > 0 {
			if err := stream.Send(&bspb.ReadResponse{Data: buf[:n]}); err != nil {
				return err
			}
		}
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return status.Error(codes.Internal, err.Error())
		}
	}
}

// Write takes a blob in pieces and keeps it once whole and checked.
func (s *Server) Write(stream bspb.ByteStream_WriteServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	d, err := parseResource(first.ResourceName, true)
	if err != nil {
		return err
	}
	if s.store.Has(d) {
		// The client may stop sending once told the blob is already here.
		return stream.SendAndClose(&bspb.WriteResponse{CommittedSize: d.SizeBytes})
	}
	pr, pw := io.Pipe()
	done := make(chan error, 1)
	go func() { done <- s.store.PutFrom(d, pr) }()
	msg := first
	var written int64
	for {
		if msg.WriteOffset != written {
			pw.CloseWithError(fmt.Errorf("a piece at %d, after %d bytes", msg.WriteOffset, written))
			<-done
			return status.Error(codes.InvalidArgument, "pieces out of order")
		}
		if _, err := pw.Write(msg.Data); err != nil {
			<-done
			return status.Error(codes.InvalidArgument, err.Error())
		}
		written += int64(len(msg.Data))
		if msg.FinishWrite {
			break
		}
		msg, err = stream.Recv()
		if err != nil {
			pw.CloseWithError(err)
			<-done
			return err
		}
	}
	pw.Close()
	if err := <-done; err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	return stream.SendAndClose(&bspb.WriteResponse{CommittedSize: written})
}

// QueryWriteStatus says a blob is whole once the store has it. Pieces are not kept between calls.
func (s *Server) QueryWriteStatus(_ context.Context, req *bspb.QueryWriteStatusRequest) (*bspb.QueryWriteStatusResponse, error) {
	d, err := parseResource(req.ResourceName, true)
	if err != nil {
		return nil, err
	}
	if s.store.Has(d) {
		return &bspb.QueryWriteStatusResponse{CommittedSize: d.SizeBytes, Complete: true}, nil
	}
	return &bspb.QueryWriteStatusResponse{}, nil
}
