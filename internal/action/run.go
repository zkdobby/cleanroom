package action

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	repb "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"google.golang.org/protobuf/proto"

	"cleanroom/internal/cas"
)

// Ran is what running a command gave.
type Ran struct {
	ExitCode int32
	Stdout   []byte
	Stderr   []byte
	TimedOut bool
	// Why the watchdog ended the command, when it did.
	Stopped string
}

// Watchdog is asked every second while a command runs. A reason it answers ends the command.
type Watchdog func() string

// Run runs the command in the input root at root, with exactly the command's environment, and
// kills the whole process group when the timeout passes or the watchdog answers a reason.
func Run(ctx context.Context, root string, cmd *repb.Command, timeout time.Duration, watch ...Watchdog) (*Ran, error) {
	if len(cmd.Arguments) == 0 {
		return nil, errors.New("the command has no arguments")
	}
	wd, err := Inside(root, cmd.WorkingDirectory)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(wd, 0o755); err != nil {
		return nil, err
	}
	env := make([]string, 0, len(cmd.EnvironmentVariables))
	path := "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
	for _, v := range cmd.EnvironmentVariables {
		env = append(env, v.Name+"="+v.Value)
		if v.Name == "PATH" {
			path = v.Value
		}
	}
	program := cmd.Arguments[0]
	if !strings.ContainsRune(program, '/') {
		found, err := lookPath(program, path)
		if err != nil {
			return &Ran{ExitCode: 127, Stderr: []byte(err.Error() + "\n")}, nil
		}
		program = found
	} else if !filepath.IsAbs(program) {
		program = filepath.Join(wd, program)
	}
	if timeout <= 0 {
		timeout = time.Hour
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	c := exec.Command(program, cmd.Arguments[1:]...)
	c.Args[0] = cmd.Arguments[0]
	c.Dir = wd
	c.Env = env
	var stdout, stderr bytes.Buffer
	c.Stdout = &stdout
	c.Stderr = &stderr
	c.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := c.Start(); err != nil {
		return &Ran{ExitCode: 127, Stderr: []byte(err.Error() + "\n")}, nil
	}
	done := make(chan error, 1)
	go func() { done <- c.Wait() }()
	ran := &Ran{}
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
wait:
	for {
		select {
		case err = <-done:
			break wait
		case <-ctx.Done():
			syscall.Kill(-c.Process.Pid, syscall.SIGKILL)
			err = <-done
			ran.TimedOut = true
			break wait
		case <-tick.C:
			for _, w := range watch {
				if why := w(); why != "" {
					syscall.Kill(-c.Process.Pid, syscall.SIGKILL)
					err = <-done
					ran.Stopped = why
					break wait
				}
			}
		}
	}
	// Whatever the command left running in its group ends with it.
	syscall.Kill(-c.Process.Pid, syscall.SIGKILL)
	ran.Stdout, ran.Stderr = stdout.Bytes(), stderr.Bytes()
	var exit *exec.ExitError
	switch {
	case err == nil:
	case errors.As(err, &exit):
		ran.ExitCode = int32(exit.ExitCode())
		if ran.ExitCode < 0 {
			ran.ExitCode = 128 + int32(exit.Sys().(syscall.WaitStatus).Signal())
		}
	default:
		return nil, err
	}
	return ran, nil
}

func lookPath(name, path string) (string, error) {
	for _, dir := range filepath.SplitList(path) {
		if dir == "" {
			dir = "."
		}
		p := filepath.Join(dir, name)
		if info, err := os.Stat(p); err == nil && !info.IsDir() && info.Mode()&0o111 != 0 {
			return p, nil
		}
	}
	return "", fmt.Errorf("%s is not on PATH %s", name, path)
}

// PrepareOutputs makes the parent directory of every output the command names, as the API asks
// of the server.
func PrepareOutputs(root string, cmd *repb.Command) error {
	wd, err := Inside(root, cmd.WorkingDirectory)
	if err != nil {
		return err
	}
	for _, p := range outputPaths(cmd) {
		full, err := Inside(wd, p)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			return err
		}
	}
	for _, p := range cmd.OutputDirectories {
		full, err := Inside(wd, p)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(full, 0o755); err != nil {
			return err
		}
	}
	return nil
}

func outputPaths(cmd *repb.Command) []string {
	if len(cmd.OutputPaths) > 0 {
		return cmd.OutputPaths
	}
	return append(append([]string{}, cmd.OutputFiles...), cmd.OutputDirectories...)
}

// Blob is one blob an action's result names, to be uploaded.
type Blob struct {
	Digest *repb.Digest
	Path   string // a file to read the bytes from, or empty when Data holds them
	Data   []byte
}

// Collect reads the command's outputs from the input root and answers the result's output
// fields with every blob they name.
func Collect(root string, cmd *repb.Command, result *repb.ActionResult) ([]Blob, error) {
	wd, err := Inside(root, cmd.WorkingDirectory)
	if err != nil {
		return nil, err
	}
	var blobs []Blob
	addFile := func(rel, full string, info fs.FileInfo) error {
		data, err := os.ReadFile(full)
		if err != nil {
			return err
		}
		d := cas.Of(data)
		blobs = append(blobs, Blob{Digest: d, Data: data})
		result.OutputFiles = append(result.OutputFiles, &repb.OutputFile{Path: rel, Digest: d, IsExecutable: info.Mode()&0o111 != 0})
		return nil
	}
	addDir := func(rel, full string) error {
		tree, treeBlobs, err := treeOf(full)
		if err != nil {
			return err
		}
		blobs = append(blobs, treeBlobs...)
		data, err := proto.MarshalOptions{Deterministic: true}.Marshal(tree)
		if err != nil {
			return err
		}
		d := cas.Of(data)
		blobs = append(blobs, Blob{Digest: d, Data: data})
		result.OutputDirectories = append(result.OutputDirectories, &repb.OutputDirectory{Path: rel, TreeDigest: d, IsTopologicallySorted: false})
		return nil
	}
	addLink := func(rel, full string, asFile bool) error {
		target, err := os.Readlink(full)
		if err != nil {
			return err
		}
		link := &repb.OutputSymlink{Path: rel, Target: target}
		if len(cmd.OutputPaths) > 0 {
			result.OutputSymlinks = append(result.OutputSymlinks, link)
		} else if asFile {
			result.OutputFileSymlinks = append(result.OutputFileSymlinks, link)
		} else {
			result.OutputDirectorySymlinks = append(result.OutputDirectorySymlinks, link)
		}
		return nil
	}
	seen := map[string]bool{}
	visit := func(rel string, asFile bool) error {
		if seen[rel] {
			return nil
		}
		seen[rel] = true
		full, err := Inside(wd, rel)
		if err != nil {
			return err
		}
		info, err := os.Lstat(full)
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		switch {
		case info.Mode()&fs.ModeSymlink != 0:
			return addLink(rel, full, asFile)
		case info.IsDir():
			return addDir(rel, full)
		default:
			return addFile(rel, full, info)
		}
	}
	if len(cmd.OutputPaths) > 0 {
		for _, p := range cmd.OutputPaths {
			if err := visit(p, true); err != nil {
				return nil, err
			}
		}
	} else {
		for _, p := range cmd.OutputFiles {
			if err := visit(p, true); err != nil {
				return nil, err
			}
		}
		for _, p := range cmd.OutputDirectories {
			if err := visit(p, false); err != nil {
				return nil, err
			}
		}
	}
	return blobs, nil
}

// treeOf builds the Tree of a directory, with every file's blob.
func treeOf(dir string) (*repb.Tree, []Blob, error) {
	var blobs []Blob
	var children []*repb.Directory
	byKey := map[string]bool{}
	var build func(at string) (*repb.Directory, error)
	build = func(at string) (*repb.Directory, error) {
		entries, err := os.ReadDir(at)
		if err != nil {
			return nil, err
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
		node := &repb.Directory{}
		for _, e := range entries {
			full := filepath.Join(at, e.Name())
			info, err := os.Lstat(full)
			if err != nil {
				return nil, err
			}
			switch {
			case info.Mode()&fs.ModeSymlink != 0:
				target, err := os.Readlink(full)
				if err != nil {
					return nil, err
				}
				node.Symlinks = append(node.Symlinks, &repb.SymlinkNode{Name: e.Name(), Target: target})
			case info.IsDir():
				sub, err := build(full)
				if err != nil {
					return nil, err
				}
				data, err := proto.MarshalOptions{Deterministic: true}.Marshal(sub)
				if err != nil {
					return nil, err
				}
				d := cas.Of(data)
				if !byKey[cas.Key(d)] {
					byKey[cas.Key(d)] = true
					children = append(children, sub)
				}
				node.Directories = append(node.Directories, &repb.DirectoryNode{Name: e.Name(), Digest: d})
			default:
				data, err := os.ReadFile(full)
				if err != nil {
					return nil, err
				}
				d := cas.Of(data)
				blobs = append(blobs, Blob{Digest: d, Data: data})
				node.Files = append(node.Files, &repb.FileNode{Name: e.Name(), Digest: d, IsExecutable: info.Mode()&0o111 != 0})
			}
		}
		return node, nil
	}
	root, err := build(dir)
	if err != nil {
		return nil, nil, err
	}
	return &repb.Tree{Root: root, Children: children}, blobs, nil
}
