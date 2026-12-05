package rt

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"os"
	"runtime"
)

// OSFS implements FS using an open directory root. OpenOSFS constructs a
// usable instance. The caller must Close it after all operations are done.
type OSFS struct {
	root     *os.Root
	readOnly bool
}

// OpenOSFS opens dir as the root of a filesystem.
func OpenOSFS(dir string) (*OSFS, error) {
	return openOSFS(dir, false)
}

// OpenOSFSReadOnly opens dir as the root of a read-only filesystem.
// Mutating operations, locking and SyncDir return fs.ErrPermission.
func OpenOSFSReadOnly(dir string) (*OSFS, error) {
	return openOSFS(dir, true)
}

func openOSFS(dir string, readOnly bool) (*OSFS, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	return &OSFS{root: root, readOnly: readOnly}, nil
}

func (f *OSFS) checkWrite(op, name string) error {
	if f.readOnly {
		return &fs.PathError{Op: op, Path: name, Err: fs.ErrPermission}
	}
	return checkName(op, name)
}

// Close releases the root directory handle.
func (f *OSFS) Close() error { return f.root.Close() }

// Open opens a file for reading.
func (f *OSFS) Open(name string) (ReadFileHandle, error) {
	if err := checkName("open", name); err != nil {
		return nil, err
	}
	// On Windows os.Root opens with FILE_SHARE_DELETE, so readers can
	// keep their handles across a replacement.
	file, err := f.root.Open(name)
	if err != nil {
		return nil, err
	}
	return file, nil
}

// Create opens a new file exclusively.
func (f *OSFS) Create(name string, perm fs.FileMode) (WriteFileHandle, error) {
	const op = "create"
	if err := f.checkWrite(op, name); err != nil {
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
	if err := f.checkWrite("rename", oldname); err != nil {
		return err
	}
	if err := checkName("rename", newname); err != nil {
		return err
	}
	return f.root.Rename(oldname, newname)
}

// Replace atomically moves a file within the root, replacing any
// destination.
func (f *OSFS) Replace(oldname, newname string) error {
	if f.readOnly {
		return &fs.PathError{Op: opReplace, Path: oldname, Err: fs.ErrPermission}
	}
	if err := checkReplace(opReplace, oldname, newname); err != nil {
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

// RenameNoReplace atomically moves an entry within the root only if newname
// does not exist. It uses renameat2 RENAME_NOREPLACE on Linux,
// renameatx_np RENAME_EXCL on macOS and MoveFileEx without
// MOVEFILE_REPLACE_EXISTING on Windows. Where the kernel or filesystem lacks
// that primitive, a regular file is linked to newname and then oldname is
// removed; if that removal fails, newname is already in place and oldname
// remains as a second link. A filesystem without either primitive yields an
// error wrapping errors.ErrUnsupported. The caller syncs the parent
// directory for durability.
func (f *OSFS) RenameNoReplace(oldname, newname string) error {
	if f.readOnly {
		return &fs.PathError{Op: opNoReplace, Path: oldname, Err: fs.ErrPermission}
	}
	if err := checkReplace(opNoReplace, oldname, newname); err != nil {
		return err
	}
	if err := f.renameNoReplace(oldname, newname); err != nil {
		return &fs.PathError{Op: opNoReplace, Path: oldname, Err: err}
	}
	return nil
}

// Remove removes a file or empty directory.
func (f *OSFS) Remove(name string) error {
	if err := f.checkWrite("remove", name); err != nil {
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
	if err := f.checkWrite("write", name); err != nil {
		return err
	}
	return Publish(f, name, bytes.NewReader(data), perm)
}

// SyncDir syncs a directory. On Windows it only validates the directory:
// Windows does not expose directory sync through os.File.Sync.
func (f *OSFS) SyncDir(name string) error {
	if err := f.checkWrite("sync", name); err != nil {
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

// Lock acquires a nonblocking, exclusive operating-system lock. The lock file
// is intended to exist only while held. Release removes it before unlocking
// when possible. A file left behind is reused by the next acquisition.
// Use a dedicated path and leave it in place while the lock is held.
// Platforms without a supported lock return errors.ErrUnsupported.
func (f *OSFS) Lock(name string) (io.Closer, error) {
	if err := f.checkWrite(lockOp, name); err != nil {
		return nil, err
	}
	return lockOS(f.root, name)
}

// MkdirAll creates a directory and any missing parents within the root.
func (f *OSFS) MkdirAll(name string, perm fs.FileMode) error {
	if err := f.checkWrite("mkdir", name); err != nil {
		return err
	}
	return f.root.MkdirAll(name, perm)
}
