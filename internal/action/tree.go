// Package action lays out an action's input root on disk, runs its command and gathers its
// outputs, as the remote execution API describes them.
package action

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	repb "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"google.golang.org/protobuf/proto"

	"cleanroom/internal/cas"
)

// Fetcher answers the bytes of a file of the input root.
type Fetcher func(ctx context.Context, d *repb.Digest) ([]byte, error)

// Directories indexes the serialized directories of an input root by digest.
type Directories map[string]*repb.Directory

// ParseDirectories reads directories serialized one by one and keys them by digest.
func ParseDirectories(raw [][]byte) (Directories, error) {
	dirs := make(Directories, len(raw))
	for _, b := range raw {
		d := &repb.Directory{}
		if err := proto.Unmarshal(b, d); err != nil {
			return nil, fmt.Errorf("a directory of the input root does not decode: %w", err)
		}
		dirs[cas.Key(cas.Of(b))] = d
	}
	return dirs, nil
}

// Stats counts what Materialize fetched.
type Stats struct {
	Files atomic.Int64
	Bytes atomic.Int64
}

type fileJob struct {
	path       string
	digest     *repb.Digest
	executable bool
}

// Materialize writes the input root whose digest is root under dir: its directories, files and
// symlinks. Files are fetched with up to `parallel` requests at once. A path that would leave
// dir is refused.
func Materialize(ctx context.Context, dir string, root *repb.Digest, dirs Directories, fetch Fetcher, parallel int, stats *Stats) error {
	var jobs []fileJob
	var walk func(at string, d *repb.Digest, depth int) error
	walk = func(at string, d *repb.Digest, depth int) error {
		if depth > 256 {
			return errors.New("the input root is nested more than 256 deep")
		}
		node, ok := dirs[cas.Key(d)]
		if !ok {
			if d.GetSizeBytes() == 0 {
				node = &repb.Directory{}
			} else {
				return fmt.Errorf("the input root lacks the directory %s", cas.Key(d))
			}
		}
		if err := os.MkdirAll(at, 0o755); err != nil {
			return err
		}
		for _, f := range node.Files {
			p, err := child(at, f.Name)
			if err != nil {
				return err
			}
			jobs = append(jobs, fileJob{path: p, digest: f.Digest, executable: f.IsExecutable})
		}
		for _, s := range node.Symlinks {
			p, err := child(at, s.Name)
			if err != nil {
				return err
			}
			if err := os.Symlink(s.Target, p); err != nil {
				return err
			}
		}
		for _, sub := range node.Directories {
			p, err := child(at, sub.Name)
			if err != nil {
				return err
			}
			if err := walk(p, sub.Digest, depth+1); err != nil {
				return err
			}
		}
		return nil
	}
	if err := walk(dir, root, 0); err != nil {
		return err
	}
	if parallel < 1 {
		parallel = 1
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		wg    sync.WaitGroup
		once  sync.Once
		first error
		next  atomic.Int64
	)
	for w := 0; w < parallel && w < len(jobs); w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1)) - 1
				if i >= len(jobs) || ctx.Err() != nil {
					return
				}
				j := jobs[i]
				if err := writeFile(ctx, j, fetch, stats); err != nil {
					once.Do(func() { first = err; cancel() })
					return
				}
			}
		}()
	}
	wg.Wait()
	return first
}

func writeFile(ctx context.Context, j fileJob, fetch Fetcher, stats *Stats) error {
	var data []byte
	if j.digest.GetSizeBytes() > 0 {
		var err error
		data, err = fetch(ctx, j.digest)
		if err != nil {
			return fmt.Errorf("fetching %s for %s: %w", cas.Key(j.digest), j.path, err)
		}
	}
	mode := os.FileMode(0o644)
	if j.executable {
		mode = 0o755
	}
	if err := os.WriteFile(j.path, data, mode); err != nil {
		return err
	}
	if stats != nil {
		stats.Files.Add(1)
		stats.Bytes.Add(int64(len(data)))
	}
	return nil
}

// child joins a name to a directory, refusing names that are empty, "." or "..", or that hold a
// slash.
func child(dir, name string) (string, error) {
	if name == "" || name == "." || name == ".." || strings.ContainsRune(name, '/') {
		return "", fmt.Errorf("%q is not a name the input root may hold", name)
	}
	return filepath.Join(dir, name), nil
}

// Inside joins a relative path of the command to the input root and refuses one that leaves it.
func Inside(root, rel string) (string, error) {
	if filepath.IsAbs(rel) {
		return "", fmt.Errorf("%q is not relative to the input root", rel)
	}
	p := filepath.Join(root, rel)
	if p != root && !strings.HasPrefix(p, root+string(filepath.Separator)) {
		return "", fmt.Errorf("%q leaves the input root", rel)
	}
	return p, nil
}
