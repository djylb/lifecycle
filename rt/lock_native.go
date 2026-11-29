//go:build aix || darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd || solaris || windows

package rt

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"runtime"
)

var errLockPathChanged = errors.New("lock path changed during acquisition")

func lockOS(root *os.Root, name string) (io.Closer, error) {
	const attempts = 16
	for range attempts {
		file, err := openLockFile(root, name)
		if errors.Is(err, errLockPathChanged) {
			runtime.Gosched()
			continue
		}
		if err != nil {
			return nil, err
		}
		release, retry, err := lockOpenedFile(root, name, file)
		if err != nil {
			return nil, &fs.PathError{Op: lockOp, Path: name, Err: err}
		}
		if !retry {
			return &fileLock{release: func() error {
				// Unlink while the old file is still locked. A contender
				// that opened it earlier must verify its identity. On
				// Windows, Root.Remove prefers POSIX deletion and falls
				// back to ordinary deletion on unsupported filesystems.
				_ = root.Remove(name)
				return release()
			}}, nil
		}
		runtime.Gosched()
	}
	return nil, &fs.PathError{Op: lockOp, Path: name, Err: fs.ErrExist}
}

// lockOpenedFile consumes file. On success, release owns the handle.
func lockOpenedFile(root *os.Root, name string, file *os.File) (release func() error, retry bool, err error) {
	info, err := file.Stat()
	if err != nil {
		return nil, false, errors.Join(err, file.Close())
	}
	if !info.Mode().IsRegular() {
		return nil, false, errors.Join(fs.ErrInvalid, file.Close())
	}

	release, err = acquireOSLock(file, info)
	if err != nil {
		return nil, false, err
	}
	current, err := lockPathInfo(root, name)
	switch {
	case errors.Is(err, fs.ErrNotExist), errors.Is(err, errLockPathChanged):
		return nil, true, release()
	case err != nil:
		return nil, false, errors.Join(err, release())
	case !os.SameFile(info, current):
		return nil, true, release()
	default:
		return release, false, nil
	}
}
