package rt

import (
	"errors"
	"io/fs"
	"os"
	"syscall"
)

//nolint:gochecknoglobals // Share the loaded system procedures across lock operations.
var (
	kernel32   = syscall.NewLazyDLL("kernel32.dll")
	lockFile   = kernel32.NewProc("LockFile")
	unlockFile = kernel32.NewProc("UnlockFile")
)

func acquireLock(file *os.File) error {
	const lockViolation = syscall.Errno(33)
	err := callLock(file, lockFile)
	if errors.Is(err, lockViolation) {
		return errors.Join(fs.ErrExist, err)
	}
	return err
}

func releaseLock(file *os.File) error { return callLock(file, unlockFile) }

func callLock(file *os.File, proc *syscall.LazyProc) error {
	raw, err := file.SyscallConn()
	if err != nil {
		return err
	}
	var lockErr error
	err = raw.Control(func(fd uintptr) {
		// Reserve one byte at offset zero. The byte can lie beyond EOF.
		if ok, _, callErr := proc.Call(fd, 0, 0, 1, 0); ok == 0 {
			lockErr = callErr
		}
	})
	return errors.Join(err, lockErr)
}
