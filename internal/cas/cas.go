// Package cas keeps blobs on disk by their SHA-256 digest, and the results of actions by the
// digest of the action.
package cas

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"

	repb "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"google.golang.org/protobuf/proto"
)

// EmptyHash is the SHA-256 of no bytes. Every store has the empty blob without keeping it.
const EmptyHash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

// ErrMissing says the store does not hold the blob.
var ErrMissing = errors.New("blob not in the store")

// Digest of some bytes.
func Of(data []byte) *repb.Digest {
	sum := sha256.Sum256(data)
	return &repb.Digest{Hash: hex.EncodeToString(sum[:]), SizeBytes: int64(len(data))}
}

// Key writes a digest as "hash/size", the form used in URLs and maps.
func Key(d *repb.Digest) string {
	return d.GetHash() + "/" + strconv.FormatInt(d.GetSizeBytes(), 10)
}

// ParseKey reads "hash/size".
func ParseKey(s string) (*repb.Digest, error) {
	hash, size, ok := strings.Cut(s, "/")
	if !ok {
		return nil, fmt.Errorf("%q is not hash/size", s)
	}
	n, err := strconv.ParseInt(size, 10, 64)
	if err != nil || n < 0 {
		return nil, fmt.Errorf("%q has no size", s)
	}
	if err := CheckHash(hash); err != nil {
		return nil, err
	}
	return &repb.Digest{Hash: hash, SizeBytes: n}, nil
}

// CheckHash refuses anything but 64 lowercase hex digits, so a hash is always safe in a path.
func CheckHash(hash string) error {
	if len(hash) != 64 {
		return fmt.Errorf("hash %q is not 64 hex digits", hash)
	}
	for _, c := range hash {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return fmt.Errorf("hash %q is not lowercase hex", hash)
		}
	}
	return nil
}

// Store is a directory of blobs, named by hash, and of action results.
type Store struct {
	root    string
	written atomic.Int64
	read    atomic.Int64
}

// Open makes the directories the store needs under root.
func Open(root string) (*Store, error) {
	for _, d := range []string{"blobs", "actions", "tmp"} {
		if err := os.MkdirAll(filepath.Join(root, d), 0o755); err != nil {
			return nil, err
		}
	}
	return &Store{root: root}, nil
}

func (s *Store) path(hash string) string {
	return filepath.Join(s.root, "blobs", hash[:2], hash)
}

// Has says whether the store holds the blob with this digest.
func (s *Store) Has(d *repb.Digest) bool {
	if d.GetHash() == EmptyHash {
		return true
	}
	if CheckHash(d.GetHash()) != nil {
		return false
	}
	info, err := os.Stat(s.path(d.GetHash()))
	return err == nil && info.Size() == d.GetSizeBytes()
}

// Get reads a whole blob.
func (s *Store) Get(d *repb.Digest) ([]byte, error) {
	if d.GetHash() == EmptyHash {
		return nil, nil
	}
	if err := CheckHash(d.GetHash()); err != nil {
		return nil, err
	}
	data, err := os.ReadFile(s.path(d.GetHash()))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, ErrMissing
	}
	if err != nil {
		return nil, err
	}
	if int64(len(data)) != d.GetSizeBytes() {
		return nil, fmt.Errorf("blob %s has %d bytes, not %d", d.GetHash(), len(data), d.GetSizeBytes())
	}
	s.read.Add(int64(len(data)))
	return data, nil
}

// Open opens a blob to read it in pieces.
func (s *Store) OpenBlob(d *repb.Digest) (*os.File, error) {
	if err := CheckHash(d.GetHash()); err != nil {
		return nil, err
	}
	f, err := os.Open(s.path(d.GetHash()))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, ErrMissing
	}
	return f, err
}

// Put keeps data, after checking that it has the digest.
func (s *Store) Put(d *repb.Digest, data []byte) error {
	got := Of(data)
	if got.Hash != d.GetHash() || got.SizeBytes != d.GetSizeBytes() {
		return fmt.Errorf("the bytes have the digest %s, not %s", Key(got), Key(d))
	}
	if s.Has(d) {
		return nil
	}
	return s.write(d.GetHash(), func(w io.Writer) error {
		_, err := w.Write(data)
		return err
	})
}

// PutFrom keeps what r gives, checking the digest as it reads.
func (s *Store) PutFrom(d *repb.Digest, r io.Reader) error {
	if err := CheckHash(d.GetHash()); err != nil {
		return err
	}
	return s.write(d.GetHash(), func(w io.Writer) error {
		h := sha256.New()
		n, err := io.Copy(io.MultiWriter(w, h), r)
		if err != nil {
			return err
		}
		if hex.EncodeToString(h.Sum(nil)) != d.GetHash() || n != d.GetSizeBytes() {
			return fmt.Errorf("the bytes do not have the digest %s", Key(d))
		}
		return nil
	})
}

// write puts a blob in place only once it is whole: a temporary file, then a rename.
func (s *Store) write(hash string, fill func(io.Writer) error) error {
	if err := os.MkdirAll(filepath.Dir(s.path(hash)), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Join(s.root, "tmp"), hash[:8]+"-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if err := fill(tmp); err != nil {
		tmp.Close()
		return err
	}
	info, _ := tmp.Stat()
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), s.path(hash)); err != nil {
		return err
	}
	if info != nil {
		s.written.Add(info.Size())
	}
	return nil
}

// GetProto reads a blob and decodes it into m.
func (s *Store) GetProto(d *repb.Digest, m proto.Message) error {
	data, err := s.Get(d)
	if err != nil {
		return err
	}
	return proto.Unmarshal(data, m)
}

// PutProto encodes m and keeps it, answering its digest.
func (s *Store) PutProto(m proto.Message) (*repb.Digest, error) {
	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(m)
	if err != nil {
		return nil, err
	}
	d := Of(data)
	return d, s.Put(d, data)
}

// Result reads the result kept for an action.
func (s *Store) Result(action *repb.Digest) (*repb.ActionResult, error) {
	if err := CheckHash(action.GetHash()); err != nil {
		return nil, err
	}
	data, err := os.ReadFile(filepath.Join(s.root, "actions", action.GetHash()))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, ErrMissing
	}
	if err != nil {
		return nil, err
	}
	r := &repb.ActionResult{}
	return r, proto.Unmarshal(data, r)
}

// KeepResult keeps the result of an action.
func (s *Store) KeepResult(action *repb.Digest, r *repb.ActionResult) error {
	if err := CheckHash(action.GetHash()); err != nil {
		return err
	}
	data, err := proto.Marshal(r)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Join(s.root, "tmp"), "ac-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), filepath.Join(s.root, "actions", action.GetHash()))
}

// Counts answers the bytes written to and read from the store since it opened.
func (s *Store) Counts() (written, read int64) {
	return s.written.Load(), s.read.Load()
}
