//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package rt

import (
	"errors"
	"io/fs"
	"os"
	"syscall"
)

func acquireLock(file *os.File) error {
	err := flock(file, syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		return errors.Join(fs.ErrExist, err)
	}
	return err
}

// Closing the descriptor releases the lock.
func releaseLock(_ *os.File) error { return nil }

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
