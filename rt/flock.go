//go:build darwin || dragonfly || freebsd || (linux && !lifecycle_test_fcntl) || netbsd || openbsd

package rt

import (
	"errors"
	"io/fs"
	"os"
	"syscall"
)

func openLockFile(root *os.Root, name string) (*os.File, error) {
	return root.OpenFile(name, os.O_RDWR|os.O_CREATE, 0o600)
}

func acquireOSLock(file *os.File, _ fs.FileInfo) (func() error, error) {
	err := flock(file, syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		err = errors.Join(fs.ErrExist, err)
	}
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	return func() error {
		return errors.Join(flock(file, syscall.LOCK_UN), file.Close())
	}, nil
}

func flock(file *os.File, how int) error {
	raw, err := file.SyscallConn()
	if err != nil {
		return err
	}
	var lockErr error
	err = raw.Control(func(fd uintptr) {
		lockErr = syscall.Flock(int(fd), how)
	})
	return errors.Join(err, lockErr)
}
