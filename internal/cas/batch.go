package cas

import (
	"bufio"
	"fmt"
	"io"
	"strings"

	repb "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
)

// A batch asks for many blobs at once. The request is one "hash/size" per line. The answer is the
// blobs' bytes one after another, in the order asked, and the sizes say where each ends.

// MaxBatch is the most digests one batch may ask for, and MaxBatchBytes the most bytes.
const (
	MaxBatch      = 4096
	MaxBatchBytes = 64 << 20
)

// WriteBatchRequest writes the digests as a batch request.
func WriteBatchRequest(w io.Writer, digests []*repb.Digest) error {
	var b strings.Builder
	for _, d := range digests {
		b.WriteString(Key(d))
		b.WriteByte('\n')
	}
	_, err := io.WriteString(w, b.String())
	return err
}

// ReadBatchRequest reads a batch request, refusing one past the limits.
func ReadBatchRequest(r io.Reader) ([]*repb.Digest, error) {
	var out []*repb.Digest
	var total int64
	sc := bufio.NewScanner(io.LimitReader(r, MaxBatch*90))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		d, err := ParseKey(line)
		if err != nil {
			return nil, err
		}
		total += d.SizeBytes
		if len(out) == MaxBatch || total > MaxBatchBytes {
			return nil, fmt.Errorf("a batch of more than %d blobs or %d bytes", MaxBatch, MaxBatchBytes)
		}
		out = append(out, d)
	}
	return out, sc.Err()
}

// ReadBatchAnswer splits a batch answer into the blobs asked for, checking each digest.
func ReadBatchAnswer(r io.Reader, digests []*repb.Digest) ([][]byte, error) {
	out := make([][]byte, len(digests))
	for i, d := range digests {
		data := make([]byte, d.SizeBytes)
		if _, err := io.ReadFull(r, data); err != nil {
			return nil, fmt.Errorf("the batch ended before %s: %w", Key(d), err)
		}
		if got := Of(data); got.Hash != d.Hash {
			return nil, fmt.Errorf("the batch gave bytes with the digest %s for %s", Key(got), Key(d))
		}
		out[i] = data
	}
	return out, nil
}

// WriteBatchAnswer writes the blobs from the store one after another.
func (s *Store) WriteBatchAnswer(w io.Writer, digests []*repb.Digest) error {
	for _, d := range digests {
		if d.SizeBytes == 0 {
			continue
		}
		f, err := s.OpenBlob(d)
		if err != nil {
			return fmt.Errorf("%s: %w", Key(d), err)
		}
		n, err := io.Copy(w, f)
		f.Close()
		if err != nil {
			return err
		}
		if n != d.SizeBytes {
			return fmt.Errorf("%s has %d bytes, not %d", Key(d), n, d.SizeBytes)
		}
	}
	return nil
}
