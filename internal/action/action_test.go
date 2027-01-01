package action

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	repb "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"google.golang.org/protobuf/proto"

	"cleanroom/internal/cas"
)

// tree builds an input root: src/a.c, src/run.sh (executable), a symlink and an empty directory.
func tree(t *testing.T) (*repb.Digest, Directories, map[string][]byte) {
	t.Helper()
	blobs := map[string][]byte{}
	put := func(b []byte) *repb.Digest {
		d := cas.Of(b)
		blobs[cas.Key(d)] = b
		return d
	}
	dirs := Directories{}
	putDir := func(d *repb.Directory) *repb.Digest {
		raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(d)
		if err != nil {
			t.Fatal(err)
		}
		dg := cas.Of(raw)
		dirs[cas.Key(dg)] = d
		return dg
	}
	empty := putDir(&repb.Directory{})
	src := putDir(&repb.Directory{
		Files: []*repb.FileNode{
			{Name: "a.c", Digest: put([]byte("int main(void) { return 0; }\n"))},
			{Name: "run.sh", Digest: put([]byte("#!/bin/sh\necho ran > out/result.txt\n")), IsExecutable: true},
		},
		Symlinks: []*repb.SymlinkNode{{Name: "link.c", Target: "a.c"}},
	})
	root := putDir(&repb.Directory{Directories: []*repb.DirectoryNode{{Name: "src", Digest: src}, {Name: "empty", Digest: empty}}})
	return root, dirs, blobs
}

func TestMaterializeWritesTheWholeTree(t *testing.T) {
	root, dirs, blobs := tree(t)
	dir := t.TempDir()
	var stats Stats
	fetch := func(_ context.Context, d *repb.Digest) ([]byte, error) { return blobs[cas.Key(d)], nil }
	if err := Materialize(context.Background(), dir, root, dirs, fetch, 4, &stats); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(filepath.Join(dir, "src/a.c")); string(got) != "int main(void) { return 0; }\n" {
		t.Errorf("src/a.c holds %q", got)
	}
	info, err := os.Stat(filepath.Join(dir, "src/run.sh"))
	if err != nil || info.Mode()&0o111 == 0 {
		t.Errorf("src/run.sh is not executable: %v %v", info, err)
	}
	if target, err := os.Readlink(filepath.Join(dir, "src/link.c")); err != nil || target != "a.c" {
		t.Errorf("src/link.c points at %q: %v", target, err)
	}
	if info, err := os.Stat(filepath.Join(dir, "empty")); err != nil || !info.IsDir() {
		t.Errorf("the empty directory is missing: %v", err)
	}
	if stats.Files.Load() != 2 {
		t.Errorf("fetched %d files, want 2", stats.Files.Load())
	}
}

func TestMaterializeRefusesNamesThatLeaveTheRoot(t *testing.T) {
	for _, name := range []string{"..", "a/b", "", "."} {
		bad := &repb.Directory{Files: []*repb.FileNode{{Name: name, Digest: cas.Of([]byte("x"))}}}
		raw, _ := proto.Marshal(bad)
		d := cas.Of(raw)
		err := Materialize(context.Background(), t.TempDir(), d, Directories{cas.Key(d): bad},
			func(context.Context, *repb.Digest) ([]byte, error) { return []byte("x"), nil }, 1, nil)
		if err == nil {
			t.Errorf("a file named %q was written", name)
		}
	}
}

func TestInsideRefusesEscapes(t *testing.T) {
	for _, rel := range []string{"../x", "/etc/passwd", "a/../../x"} {
		if _, err := Inside("/work/1", rel); err == nil {
			t.Errorf("%q was taken as inside the root", rel)
		}
	}
	if p, err := Inside("/work/1", "a/b/../c"); err != nil || p != "/work/1/a/c" {
		t.Errorf("a/b/../c gave %q, %v", p, err)
	}
}

func TestRunCollectsFilesDirectoriesAndExitCode(t *testing.T) {
	root, dirs, blobs := tree(t)
	dir := t.TempDir()
	fetch := func(_ context.Context, d *repb.Digest) ([]byte, error) { return blobs[cas.Key(d)], nil }
	if err := Materialize(context.Background(), dir, root, dirs, fetch, 2, nil); err != nil {
		t.Fatal(err)
	}
	cmd := &repb.Command{
		Arguments:            []string{"sh", "-c", "./run.sh && mkdir -p out/d && echo x > out/d/f && echo to-stderr >&2 && exit 3"},
		WorkingDirectory:     "src",
		EnvironmentVariables: []*repb.Command_EnvironmentVariable{{Name: "PATH", Value: "/bin:/usr/bin"}},
		OutputPaths:          []string{"out/result.txt", "out/d", "out/absent"},
	}
	if err := PrepareOutputs(dir, cmd); err != nil {
		t.Fatal(err)
	}
	ran, err := Run(context.Background(), dir, cmd, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if ran.ExitCode != 3 || string(ran.Stderr) != "to-stderr\n" {
		t.Fatalf("exit %d, stderr %q", ran.ExitCode, ran.Stderr)
	}
	result := &repb.ActionResult{}
	blobsOut, err := Collect(dir, cmd, result)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.OutputFiles) != 1 || result.OutputFiles[0].Path != "out/result.txt" {
		t.Errorf("output files: %v", result.OutputFiles)
	}
	if len(result.OutputDirectories) != 1 || result.OutputDirectories[0].Path != "out/d" {
		t.Errorf("output directories: %v", result.OutputDirectories)
	}
	have := map[string]bool{}
	for _, b := range blobsOut {
		have[cas.Key(b.Digest)] = true
	}
	if !have[cas.Key(result.OutputFiles[0].Digest)] || !have[cas.Key(result.OutputDirectories[0].TreeDigest)] {
		t.Error("a blob the result names is not among the blobs to upload")
	}
}

func TestRunKillsTheCommandAtItsTimeout(t *testing.T) {
	dir := t.TempDir()
	start := time.Now()
	ran, err := Run(context.Background(), dir, &repb.Command{Arguments: []string{"/bin/sh", "-c", "sleep 30 & sleep 30"}}, 200*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if !ran.TimedOut || time.Since(start) > 5*time.Second {
		t.Errorf("timed out %v after %v", ran.TimedOut, time.Since(start))
	}
}

func TestRunUsesTheCommandsPathOnly(t *testing.T) {
	ran, err := Run(context.Background(), t.TempDir(), &repb.Command{
		Arguments:            []string{"sh", "-c", "echo $PATH"},
		EnvironmentVariables: []*repb.Command_EnvironmentVariable{{Name: "PATH", Value: "/usr/bin:/bin"}},
	}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if string(ran.Stdout) != "/usr/bin:/bin\n" {
		t.Errorf("the command saw PATH %q", ran.Stdout)
	}
}

func TestTheWatchdogEndsTheCommand(t *testing.T) {
	calls := 0
	start := time.Now()
	ran, err := Run(context.Background(), t.TempDir(), &repb.Command{Arguments: []string{"/bin/sh", "-c", "sleep 30"}}, time.Minute,
		func() string {
			calls++
			if calls >= 2 {
				return "ended by the test"
			}
			return ""
		})
	if err != nil {
		t.Fatal(err)
	}
	if ran.Stopped != "ended by the test" || ran.TimedOut || time.Since(start) > 10*time.Second {
		t.Errorf("stopped %q, timed out %v, after %v", ran.Stopped, ran.TimedOut, time.Since(start))
	}
}
