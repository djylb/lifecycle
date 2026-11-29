package rt_test

import (
	"errors"
	"io"
	"io/fs"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/djylb/lifecycle/rt"
)

const (
	oldData     = "old"
	stepClose   = "close"
	stepRemove  = "remove"
	stepCreate  = "create"
	stepReplace = "replace"
	stepWrite   = "write"
	stepSync    = "sync"
	stepSyncDir = "syncdir"
)

type testFS interface {
	rt.FS
	MkdirAll(name string, perm fs.FileMode) error
}

func TestFilesystems(t *testing.T) {
	t.Run("memory", func(t *testing.T) { checkFS(t, &rt.MemoryFS{}) })
	t.Run("os", func(t *testing.T) {
		fsys, err := rt.OpenOSFS(t.TempDir())
		check(t, err)
		t.Cleanup(func() { check(t, fsys.Close()) })
		checkFS(t, fsys)
	})
}

func checkFS(t *testing.T, f testFS) {
	t.Helper()
	check(t, f.MkdirAll("dir", 0o700))
	check(t, f.WriteFile("dir/target", []byte(oldData), 0o600))
	if file, err := f.Create("dir/target", 0o600); file != nil || !errors.Is(err, fs.ErrExist) {
		t.Fatalf("duplicate Create = %v, %v", file, err)
	}
	old, err := f.Open("dir/target")
	check(t, err)
	if runtime.GOOS == "windows" {
		check(t, old.Close())
	} else {
		defer func() { check(t, old.Close()) }()
	}
	check(t, rt.Publish(f, "dir/target", strings.NewReader("new"), 0o600))
	assertFile(t, f, "dir/target", "new")
	if runtime.GOOS != "windows" {
		got, readErr := io.ReadAll(old)
		check(t, readErr)
		if string(got) != oldData {
			t.Fatalf("open handle reads %q after replacement", got)
		}
	}
	check(t, f.WriteFile("dir/source", []byte("source"), 0o600))
	if gotErr := f.Replace("dir/missing", "dir/target"); !errors.Is(gotErr, fs.ErrNotExist) {
		t.Fatalf("Replace with missing source = %v", gotErr)
	}
	assertFile(t, f, "dir/target", "new")
	if gotErr := f.Replace("dir/source", "missing/target"); !errors.Is(gotErr, fs.ErrNotExist) {
		t.Fatalf("Replace with missing parent = %v", gotErr)
	}
	check(t, f.MkdirAll("dir/directory", 0o700))
	if replaceErr := f.Replace("dir/source", "dir/directory"); replaceErr == nil {
		t.Fatal("Replace replaced a directory with a file")
	}
	assertFile(t, f, "dir/source", "source")
	dir, err := f.Stat("dir/directory")
	check(t, err)
	if !dir.IsDir() {
		t.Fatal("failed Replace altered the destination")
	}
	check(t, f.Remove("dir/directory"))
	check(t, f.Replace("dir/source", "dir/absent"))
	assertFile(t, f, "dir/absent", "source")
	if file, gotErr := f.Open("dir/source"); file != nil || !errors.Is(gotErr, fs.ErrNotExist) {
		t.Fatalf("Open consumed source = %v, %v", file, gotErr)
	}
	matches, err := f.Glob("dir/*")
	check(t, err)
	if want := []string{"dir/absent", "dir/target"}; !slices.Equal(matches, want) {
		t.Fatalf("Glob = %v, want %v", matches, want)
	}
	if _, gotErr := f.ReadFile("../outside"); !errors.Is(gotErr, fs.ErrInvalid) {
		t.Fatalf("parent traversal = %v", gotErr)
	}
	lock, err := f.Lock("dir/lock")
	if runtime.GOOS == "js" && errors.Is(err, errors.ErrUnsupported) {
		return
	}
	check(t, err)
	defer func() { _ = lock.Close() }()
	if _, gotErr := f.Lock("dir/lock"); !errors.Is(gotErr, fs.ErrExist) {
		t.Fatalf("contended lock = %v", gotErr)
	}
	check(t, lock.Close())
	next, err := f.Lock("dir/lock")
	check(t, err)
	defer func() { check(t, next.Close()) }()
	if err := lock.Close(); !errors.Is(err, fs.ErrClosed) {
		t.Fatalf("double close = %v", err)
	}
	if _, gotErr := f.Lock("dir/lock"); !errors.Is(gotErr, fs.ErrExist) {
		t.Fatalf("old closer released a new lock: %v", gotErr)
	}
}

func assertFile(t *testing.T, f rt.FS, name, want string) {
	t.Helper()
	got, err := f.ReadFile(name)
	check(t, err)
	if string(got) != want {
		t.Fatalf("ReadFile(%q) = %q, want %q", name, got, want)
	}
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type traceFS struct {
	rt.FS
	steps   *[]string
	failErr error
	failAt  string
}

func (f traceFS) record(step string) error {
	*f.steps = append(*f.steps, step)
	if step == f.failAt {
		return f.failErr
	}
	return nil
}

func (f traceFS) Create(name string, perm fs.FileMode) (rt.WriteFileHandle, error) {
	if err := f.record(stepCreate); err != nil {
		return nil, err
	}
	file, err := f.FS.Create(name, perm)
	if err != nil {
		return nil, err
	}
	return traceFile{WriteFileHandle: file, fsys: f}, nil
}

func (f traceFS) Remove(name string) error {
	_ = f.record(stepRemove)
	return f.FS.Remove(name)
}

func (f traceFS) Replace(oldname, newname string) error {
	if err := f.record(stepReplace); err != nil {
		return err
	}
	return f.FS.Replace(oldname, newname)
}

func (f traceFS) SyncDir(name string) error {
	if err := f.record(stepSyncDir); err != nil {
		return err
	}
	return f.FS.SyncDir(name)
}

type traceFile struct {
	rt.WriteFileHandle
	fsys traceFS
}

func (f traceFile) Write(p []byte) (int, error) {
	if err := f.fsys.record(stepWrite); err != nil {
		return 0, err
	}
	return f.WriteFileHandle.Write(p)
}

func (f traceFile) Sync() error {
	return errors.Join(f.fsys.record(stepSync), f.WriteFileHandle.Sync())
}

func (f traceFile) Close() error {
	return errors.Join(f.fsys.record(stepClose), f.WriteFileHandle.Close())
}

func TestPublishOrder(t *testing.T) {
	for _, tt := range []struct {
		failAt string
		want   string
		steps  []string
	}{
		{want: "new", steps: []string{stepCreate, stepWrite, stepSync, stepClose, stepReplace, stepSyncDir}},
		{failAt: stepWrite, want: oldData, steps: []string{stepCreate, stepWrite, stepClose, stepRemove}},
		{failAt: stepSync, want: oldData, steps: []string{stepCreate, stepWrite, stepSync, stepClose, stepRemove}},
		{failAt: stepClose, want: oldData, steps: []string{stepCreate, stepWrite, stepSync, stepClose, stepRemove}},
		{failAt: stepReplace, want: oldData, steps: []string{stepCreate, stepWrite, stepSync, stepClose, stepReplace, stepRemove}},
		{failAt: stepSyncDir, want: "new", steps: []string{stepCreate, stepWrite, stepSync, stepClose, stepReplace, stepSyncDir}},
	} {
		t.Run("fail_at_"+tt.failAt, func(t *testing.T) {
			f := &rt.MemoryFS{}
			check(t, f.WriteFile("target", []byte(oldData), 0o600))
			var steps []string
			var wantErr error
			if tt.failAt != "" {
				wantErr = errors.New("injected error")
			}
			traced := traceFS{FS: f, steps: &steps, failAt: tt.failAt, failErr: wantErr}
			err := rt.Publish(traced, "target", strings.NewReader("new"), 0o600)
			if !errors.Is(err, wantErr) {
				t.Fatalf("Publish = %v, want %v", err, wantErr)
			}
			if !slices.Equal(steps, tt.steps) {
				t.Fatalf("steps = %v, want %v", steps, tt.steps)
			}
			assertFile(t, f, "target", tt.want)
			matches, err := f.Glob("*")
			check(t, err)
			if !slices.Equal(matches, []string{"target"}) {
				t.Fatalf("temporary file leaked: %v", matches)
			}
		})
	}
}
