package cas

import (
	"bytes"
	"errors"
	"testing"

	repb "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
)

func TestPutChecksTheDigest(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("hello")
	d := Of(data)
	if err := s.Put(&repb.Digest{Hash: d.Hash, SizeBytes: 4}, data); err == nil {
		t.Error("a blob with the wrong size was kept")
	}
	if err := s.PutFrom(Of([]byte("other")), bytes.NewReader(data)); err == nil {
		t.Error("a blob with the wrong hash was kept")
	}
	if s.Has(d) {
		t.Error("a refused blob is in the store")
	}
	if err := s.Put(d, data); err != nil {
		t.Fatal(err)
	}
	got, err := s.Get(d)
	if err != nil || string(got) != "hello" {
		t.Errorf("got %q, %v", got, err)
	}
}

func TestTheEmptyBlobIsAlwaysHeld(t *testing.T) {
	s, _ := Open(t.TempDir())
	if !s.Has(&repb.Digest{Hash: EmptyHash}) {
		t.Error("the empty blob is missing")
	}
}

func TestMissingAndBadHashes(t *testing.T) {
	s, _ := Open(t.TempDir())
	if _, err := s.Get(Of([]byte("never put"))); !errors.Is(err, ErrMissing) {
		t.Errorf("a missing blob gave %v", err)
	}
	for _, bad := range []string{"../../etc/passwd", "ABCDEF", ""} {
		if _, err := ParseKey(bad + "/1"); err == nil {
			t.Errorf("%q was taken as a hash", bad)
		}
	}
}

func TestResultsAreKept(t *testing.T) {
	s, _ := Open(t.TempDir())
	action := Of([]byte("an action"))
	if _, err := s.Result(action); !errors.Is(err, ErrMissing) {
		t.Fatalf("an unknown action gave %v", err)
	}
	if err := s.KeepResult(action, &repb.ActionResult{ExitCode: 7}); err != nil {
		t.Fatal(err)
	}
	r, err := s.Result(action)
	if err != nil || r.ExitCode != 7 {
		t.Errorf("got %v, %v", r, err)
	}
}

func TestBatchRoundTrip(t *testing.T) {
	s, _ := Open(t.TempDir())
	var digests []*repb.Digest
	for _, b := range []string{"one", "", "three", "one"} {
		d := Of([]byte(b))
		if err := s.Put(d, []byte(b)); err != nil {
			t.Fatal(err)
		}
		digests = append(digests, d)
	}
	var req bytes.Buffer
	if err := WriteBatchRequest(&req, digests); err != nil {
		t.Fatal(err)
	}
	asked, err := ReadBatchRequest(&req)
	if err != nil || len(asked) != len(digests) {
		t.Fatalf("read %d digests back: %v", len(asked), err)
	}
	var answer bytes.Buffer
	if err := s.WriteBatchAnswer(&answer, asked); err != nil {
		t.Fatal(err)
	}
	blobs, err := ReadBatchAnswer(&answer, asked)
	if err != nil {
		t.Fatal(err)
	}
	if string(blobs[0]) != "one" || string(blobs[1]) != "" || string(blobs[2]) != "three" || string(blobs[3]) != "one" {
		t.Errorf("got %q", blobs)
	}
	bad := bytes.NewBufferString("onX")
	if _, err := ReadBatchAnswer(bad, digests[:1]); err == nil {
		t.Error("bytes with the wrong digest were taken")
	}
}
