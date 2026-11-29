package rt

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
)

// OSFS implements FS using an open directory root. OpenOSFS constructs a
// usable instance. The caller must Close it after all operations are done.
type OSFS struct {
	root *os.Root
	dir  string
}

// OpenOSFS opens dir as the root of a filesystem.
func OpenOSFS(dir string) (*OSFS, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, errors.Join(err, root.Close())
	}
	return &OSFS{root: root, dir: abs}, nil
}

// Close releases the root directory handle.
func (f *OSFS) Close() error { return f.root.Close() }

// Open opens a file for reading.
func (f *OSFS) Open(name string) (ReadFileHandle, error) {
	if err := checkName("open", name); err != nil {
		return nil, err
	}
	file, err := f.root.Open(name)
	if err != nil {
		return nil, err
	}
	return file, nil
}

// Create opens a new file exclusively.
func (f *OSFS) Create(name string, perm fs.FileMode) (WriteFileHandle, error) {
	const op = "create"
	if err := checkName(op, name); err != nil {
		return nil, err
	}
	file, err := f.root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm)
	if err != nil {
		if !errors.Is(err, fs.ErrExist) {
			if _, statErr := f.root.Lstat(name); statErr == nil {
				err = &fs.PathError{Op: op, Path: name, Err: fs.ErrExist}
			}
		}
		return nil, err
	}
	return file, nil
}

// Stat describes an entry.
func (f *OSFS) Stat(name string) (fs.FileInfo, error) {
	if err := checkName("stat", name); err != nil {
		return nil, err
	}
	return f.root.Stat(name)
}

// Rename moves an entry within the root.
func (f *OSFS) Rename(oldname, newname string) error {
	if err := checkName("rename", oldname); err != nil {
		return err
	}
	if err := checkName("rename", newname); err != nil {
		return err
	}
	return f.root.Rename(oldname, newname)
}

// Replace atomically moves a file within the root, replacing any
// destination. On Windows the move is written through to disk before it
// returns, since directories there cannot be synced separately.
func (f *OSFS) Replace(oldname, newname string) error {
	if err := checkReplace(oldname, newname); err != nil {
		return err
	}
	// Some filesystems treat an aliased rename as a successful no-op.
	oldInfo, err := f.root.Lstat(oldname)
	if err != nil {
		return err
	}
	if newInfo, err := f.root.Lstat(newname); err == nil && os.SameFile(oldInfo, newInfo) {
		return &fs.PathError{Op: opReplace, Path: oldname, Err: fs.ErrInvalid}
	}
	return f.replace(oldname, newname)
}

// Remove removes a file or empty directory.
func (f *OSFS) Remove(name string) error {
	if err := checkName("remove", name); err != nil {
		return err
	}
	return f.root.Remove(name)
}

// ReadFile reads a file in full.
func (f *OSFS) ReadFile(name string) ([]byte, error) {
	if err := checkName("read", name); err != nil {
		return nil, err
	}
	return f.root.ReadFile(name)
}

// WriteFile atomically publishes data using Publish.
func (f *OSFS) WriteFile(name string, data []byte, perm fs.FileMode) error {
	return Publish(f, name, bytes.NewReader(data), perm)
}

// SyncDir syncs a directory. On Windows it only validates the directory:
// Windows has no directory flush, and Replace already writes its move
// through to disk.
func (f *OSFS) SyncDir(name string) error {
	if err := checkName("sync", name); err != nil {
		return err
	}
	dir, err := f.root.Open(name)
	if err != nil {
		return err
	}
	info, err := dir.Stat()
	if err == nil && !info.IsDir() {
		err = &fs.PathError{Op: "sync", Path: name, Err: fs.ErrInvalid}
	}
	if err == nil && runtime.GOOS != "windows" {
		err = dir.Sync()
	}
	return errors.Join(err, dir.Close())
}

// Glob returns sorted slash-separated names matching a path.Match pattern.
func (f *OSFS) Glob(pattern string) ([]string, error) {
	return glob(f.root.FS(), pattern)
}

// Lock acquires a nonblocking, exclusive operating-system lock. The file
// remains after release. Platforms without a supported lock return
// errors.ErrUnsupported.
func (f *OSFS) Lock(name string) (io.Closer, error) {
	if err := checkName("lock", name); err != nil {
		return nil, err
	}
	return lockOS(f.root, name)
}

// MkdirAll creates a directory and any missing parents within the root.
func (f *OSFS) MkdirAll(name string, perm fs.FileMode) error {
	if err := checkName("mkdir", name); err != nil {
		return err
	}
	return f.root.MkdirAll(name, perm)
}
