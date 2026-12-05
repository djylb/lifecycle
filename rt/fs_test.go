package rt_test

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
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
	checkNoReplace(t, f)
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
	checkLockAbsent(t, f, "dir/lock")
	next, err := f.Lock("dir/lock")
	check(t, err)
	defer func() { _ = next.Close() }()
	if err := lock.Close(); !errors.Is(err, fs.ErrClosed) {
		t.Fatalf("double close = %v", err)
	}
	if _, gotErr := f.Lock("dir/lock"); !errors.Is(gotErr, fs.ErrExist) {
		t.Fatalf("old closer released a new lock: %v", gotErr)
	}
	check(t, next.Close())
	checkLockAbsent(t, f, "dir/lock")
}

func checkNoReplace(t *testing.T, f testFS) {
	t.Helper()
	check(t, f.MkdirAll("nr", 0o700))
	check(t, f.WriteFile("nr/target", []byte(oldData), 0o600))
	check(t, f.WriteFile("nr/source", []byte("new"), 0o600))
	if err := f.RenameNoReplace("nr/source", "nr/target"); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("RenameNoReplace onto existing = %v", err)
	}
	assertFile(t, f, "nr/target", oldData)
	assertFile(t, f, "nr/source", "new")
	if err := f.RenameNoReplace("nr/missing", "nr/absent"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("RenameNoReplace with missing source = %v", err)
	}
	check(t, f.RenameNoReplace("nr/source", "nr/absent"))
	assertFile(t, f, "nr/absent", "new")
	if _, err := f.Stat("nr/source"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("RenameNoReplace kept source: %v", err)
	}
	if err := rt.PublishNew(f, "nr/target", strings.NewReader("lost"), 0o600); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("PublishNew onto existing = %v", err)
	}
	assertFile(t, f, "nr/target", oldData)

	const writers = 8
	var wg sync.WaitGroup
	var won atomic.Int32
	for i := range writers {
		wg.Go(func() {
			err := rt.PublishNew(f, "nr/race", strings.NewReader(strconv.Itoa(i)), 0o600)
			switch {
			case err == nil:
				won.Add(1)
			case !errors.Is(err, fs.ErrExist):
				t.Errorf("PublishNew race = %v", err)
			}
		})
	}
	wg.Wait()
	if won.Load() != 1 {
		t.Fatalf("PublishNew winners = %d, want 1", won.Load())
	}
	matches, err := f.Glob("nr/*")
	check(t, err)
	if want := []string{"nr/absent", "nr/race", "nr/target"}; !slices.Equal(matches, want) {
		t.Fatalf("Glob after PublishNew = %v, want %v", matches, want)
	}
	for _, name := range matches {
		check(t, f.Remove(name))
	}
	check(t, f.Remove("nr"))
}

func checkLockAbsent(t *testing.T, f rt.FS, name string) {
	t.Helper()
	if _, err := f.Stat(name); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Stat(%q) after release = %v, want fs.ErrNotExist", name, err)
	}
}

func TestLockContention(t *testing.T) {
	dir := t.TempDir()
	f, err := rt.OpenOSFS(dir)
	check(t, err)
	t.Cleanup(func() { check(t, f.Close()) })
	first, err := f.Lock("lock")
	if errors.Is(err, errors.ErrUnsupported) {
		t.Skip(err)
	}
	check(t, err)
	check(t, first.Close())

	const workers, iterations = 8, 250
	var active atomic.Int32
	var group sync.WaitGroup
	start := make(chan struct{})
	var contenders [workers]*rt.OSFS
	for i := range contenders {
		other, err := rt.OpenOSFS(dir)
		check(t, err)
		t.Cleanup(func() { check(t, other.Close()) })
		contenders[i] = other
	}
	for _, other := range contenders {
		group.Go(func() {
			<-start
			for range iterations {
				lock, err := other.Lock("lock")
				switch {
				case errors.Is(err, fs.ErrExist):
				case err != nil:
					t.Error(err)
					return
				default:
					if active.Add(1) != 1 {
						t.Error("concurrent lock holders")
					}
					runtime.Gosched()
					active.Add(-1)
					if err := lock.Close(); err != nil {
						t.Error(err)
						return
					}
				}
				runtime.Gosched()
			}
		})
	}
	close(start)
	group.Wait()
	checkLockAbsent(t, f, "lock")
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
			if errors.Is(err, rt.ErrNotDurable) != (tt.failAt == stepSyncDir) {
				t.Fatalf("Publish durability error = %v", err)
			}
			assertFile(t, f, "target", tt.want)
			matches, err := f.Glob("*")
			check(t, err)
			if !slices.Equal(matches, []string{"target"}) {
				t.Fatalf("temporary file leaked: %v", matches)
			}
			f.Crash()
			if tt.failAt != "" {
				assertFile(t, f, "target", oldData)
			} else {
				assertFile(t, f, "target", tt.want)
			}
		})
	}
}

func TestOSFSReadOnly(t *testing.T) {
	dir := t.TempDir()
	writable, err := rt.OpenOSFS(dir)
	check(t, err)
	t.Cleanup(func() { check(t, writable.Close()) })
	if writeErr := writable.WriteFile("missing/file", nil, 0o600); !errors.Is(writeErr, fs.ErrNotExist) {
		t.Fatalf("WriteFile without parent = %v", writeErr)
	}
	check(t, writable.WriteFile("target", []byte(oldData), 0o600))

	f, err := rt.OpenOSFSReadOnly(dir)
	check(t, err)
	t.Cleanup(func() { check(t, f.Close()) })
	assertFile(t, f, "target", oldData)
	file, err := f.Open("target")
	check(t, err)
	check(t, file.Close())
	_, err = f.Stat("target")
	check(t, err)
	_, err = f.Glob("*")
	check(t, err)

	_, createErr := f.Create("source", 0o600)
	_, lockErr := f.Lock("lock")
	for _, err := range []error{
		createErr, lockErr, f.Rename("target", "source"), f.Replace("target", "source"), f.RenameNoReplace("target", "source"),
		f.Remove("target"), f.WriteFile("target", nil, 0o600), f.SyncDir("."),
		f.MkdirAll("dir", 0o700), rt.Publish(f, "target", strings.NewReader("new"), 0o600),
	} {
		if !errors.Is(err, fs.ErrPermission) {
			t.Fatalf("write operation on read-only FS = %v", err)
		}
	}
	assertFile(t, f, "target", oldData)
}

func TestMemoryFSCrash(t *testing.T) {
	f := &rt.MemoryFS{}
	check(t, f.MkdirAll("dir", 0o700))
	check(t, f.SyncDir("."))
	w, err := f.Create("dir/file", 0o600)
	check(t, err)
	_, err = io.WriteString(w, oldData)
	check(t, err)
	check(t, w.Sync())
	_, err = io.WriteString(w, " unsynced")
	check(t, err)
	empty, err := f.Create("dir/empty", 0o600)
	check(t, err)
	_, err = io.WriteString(empty, "unsynced")
	check(t, err)
	check(t, empty.Close())
	check(t, f.SyncDir("dir"))
	check(t, f.Rename("dir", "moved"))
	check(t, f.MkdirAll("lost", 0o700))
	check(t, f.WriteFile("lost/file", []byte("unreachable"), 0o600))
	f.Crash()

	assertFile(t, f, "dir/file", oldData)
	assertFile(t, f, "dir/empty", "")
	for _, name := range []string{"moved", "lost"} {
		if _, statErr := f.Stat(name); !errors.Is(statErr, fs.ErrNotExist) {
			t.Fatalf("Stat(%q) after crash = %v", name, statErr)
		}
	}
	if _, writeErr := io.WriteString(w, "stale"); !errors.Is(writeErr, fs.ErrClosed) {
		t.Fatalf("stale handle Write = %v", writeErr)
	}
	check(t, w.Close())

	check(t, f.Rename("dir", "moved"))
	check(t, f.SyncDir("."))
	lock, err := f.Lock("moved/lock")
	check(t, err)
	check(t, f.SyncDir("moved"))
	f.Crash()
	assertFile(t, f, "moved/file", oldData)
	nextLock, err := f.Lock("moved/lock")
	check(t, err)
	defer func() { check(t, nextLock.Close()) }()
	check(t, lock.Close())
	if _, err := f.Lock("moved/lock"); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("stale closer released current lock: %v", err)
	}
}

func TestLockOutlivesFilesystem(t *testing.T) {
	dir := t.TempDir()
	check(t, os.Mkdir(filepath.Join(dir, "sub"), 0o700))
	fsys, err := rt.OpenOSFS(dir)
	check(t, err)
	lock, err := fsys.Lock("sub/lock")
	if errors.Is(err, errors.ErrUnsupported) {
		check(t, fsys.Close())
		t.Skip("no OS file locks on this platform")
	}
	check(t, err)
	check(t, fsys.Close())
	check(t, lock.Close())
	if _, err := os.Stat(filepath.Join(dir, "sub", "lock")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("lock file after release: %v", err)
	}
}
