package rt

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path"
	"runtime"
	"strings"
	"sync/atomic"
)

// PathError operations of Replace and RenameNoReplace.
const (
	opReplace   = "replace"
	opNoReplace = "renamenoreplace"
)

// ReadFileHandle is an open readable, seekable file.
type ReadFileHandle interface {
	io.ReadSeekCloser
	Sync() error
}

// WriteFileHandle is an open writable file.
type WriteFileHandle interface {
	io.WriteCloser
	Sync() error
}

// FS provides file operations rooted in a directory. Names use slash-separated
// fs.ValidPath syntax, with "." denoting the root. Backslash and colon are
// reserved. FS methods may be called concurrently; file handles may require
// serialized use.
//
//nolint:interfacebloat // The filesystem contract includes both streaming and whole-file operations.
type FS interface {
	Open(name string) (ReadFileHandle, error)
	// Create opens a new file exclusively. An existing entry yields fs.ErrExist.
	Create(name string, perm fs.FileMode) (WriteFileHandle, error)
	Stat(name string) (fs.FileInfo, error)
	Rename(oldname, newname string) error
	Remove(name string) error
	// Replace atomically moves a file to newname, which may already exist.
	// On failure both entries are preserved. On success oldname is consumed.
	Replace(oldname, newname string) error
	// RenameNoReplace atomically moves an entry to newname only if newname
	// does not exist; an existing entry yields fs.ErrExist and both entries
	// are preserved. On success oldname is consumed.
	RenameNoReplace(oldname, newname string) error
	ReadFile(name string) ([]byte, error)
	// WriteFile uses Publish to replace a file atomically.
	WriteFile(name string, data []byte, perm fs.FileMode) error
	// SyncDir requests persistence of a directory's entries.
	SyncDir(name string) error
	Glob(pattern string) ([]string, error)
	// Lock reserves a name exclusively until the returned closer is closed.
	// Contention yields fs.ErrExist. The lock file is intended to exist only
	// while the lock is held. Release attempts removal before unlocking and
	// ignores removal errors. Reserve the path exclusively for locking.
	Lock(name string) (io.Closer, error)
}

const lockOp = "lock"

func checkName(op, name string) error {
	if !fs.ValidPath(name) || strings.ContainsAny(name, "\\:\x00") {
		return &fs.PathError{Op: op, Path: name, Err: fs.ErrInvalid}
	}
	return nil
}

// ErrNotDurable indicates that a publication took effect but syncing its
// parent directory failed.
var ErrNotDurable = errors.New("replacement is not durable")

// Publish streams data from r into a temporary file beside name. It syncs and
// closes the temporary file, replaces name, then syncs its parent directory.
// If directory sync fails, the returned error wraps ErrNotDurable and the
// sync error.
func Publish(fsys FS, name string, r io.Reader, perm fs.FileMode) error {
	return publish(fsys, name, r, perm, fsys.Replace)
}

// PublishNew is Publish for a name that must not exist yet: the file
// appears complete or not at all, and an existing entry yields fs.ErrExist
// and is left untouched. Concurrent PublishNew calls for one name have
// exactly one winner. Where RenameNoReplace falls back to a hard link, a
// failure to remove the temporary name is reported although name is already
// published.
func PublishNew(fsys FS, name string, r io.Reader, perm fs.FileMode) error {
	return publish(fsys, name, r, perm, fsys.RenameNoReplace)
}

func publish(fsys FS, name string, r io.Reader, perm fs.FileMode, move func(oldname, newname string) error) (err error) {
	if err = checkName("publish", name); err != nil {
		return err
	}
	if name == "." {
		return &fs.PathError{Op: "publish", Path: name, Err: fs.ErrInvalid}
	}
	dir := path.Dir(name)
	temp, file, err := createTemp(fsys, dir, name, perm)
	if err != nil {
		return err
	}
	pending := true
	defer func() {
		if pending {
			err = errors.Join(err, fsys.Remove(temp))
		}
	}()
	_, err = io.Copy(file, r)
	if err == nil {
		err = file.Sync()
	}
	if err = errors.Join(err, file.Close()); err != nil {
		return err
	}
	if err = move(temp, name); err != nil {
		return err
	}
	pending = false
	if err = fsys.SyncDir(dir); err != nil {
		return fmt.Errorf("%w: %w", ErrNotDurable, err)
	}
	return nil
}

func createTemp(fsys FS, dir, name string, perm fs.FileMode) (string, WriteFileHandle, error) {
	for {
		temp := path.Join(dir, ".publish-"+rand.Text())
		if temp != name {
			file, err := fsys.Create(temp, perm)
			if !errors.Is(err, fs.ErrExist) {
				return temp, file, err
			}
		}
		runtime.Gosched()
	}
}

type fileLock struct {
	release func() error
	closed  atomic.Bool
}

func (l *fileLock) Close() error {
	if l.closed.Swap(true) {
		return fs.ErrClosed
	}
	return l.release()
}

func checkReplace(op, oldname, newname string) error {
	if err := checkName(op, oldname); err != nil {
		return err
	}
	if err := checkName(op, newname); err != nil {
		return err
	}
	if oldname == newname || oldname == "." || newname == "." {
		return &fs.PathError{Op: op, Path: oldname, Err: fs.ErrInvalid}
	}
	return nil
}

func glob(fsys fs.FS, pattern string) ([]string, error) {
	if err := checkName("glob", pattern); err != nil {
		return nil, err
	}
	return fs.Glob(fsys, pattern)
}
