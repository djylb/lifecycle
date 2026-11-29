package rt

import (
	"errors"
	"io/fs"
	"os"
	"syscall"
	"unsafe"
)

//nolint:gochecknoglobals // Share the loaded system procedures across lock operations.
var (
	kernel32     = syscall.NewLazyDLL("kernel32.dll")
	lockFileEx   = kernel32.NewProc("LockFileEx")
	unlockFileEx = kernel32.NewProc("UnlockFileEx")
)

func openLockFile(root *os.Root, name string) (*os.File, error) {
	return root.OpenFile(name, os.O_RDWR|os.O_CREATE, 0o600)
}

// os.Root opens handles with FILE_SHARE_DELETE and Remove requests POSIX
// deletion semantics, so the path can be unlinked before this handle closes.
func acquireOSLock(file *os.File, _ fs.FileInfo) (func() error, error) {
	const lockViolation = syscall.Errno(33)
	if err := callLock(file, true); err != nil {
		if errors.Is(err, lockViolation) {
			err = errors.Join(fs.ErrExist, err)
		}
		return nil, errors.Join(err, file.Close())
	}
	return func() error {
		return errors.Join(callLock(file, false), file.Close())
	}, nil
}

func callLock(file *os.File, acquire bool) error {
	const (
		failImmediately = 1
		exclusive       = 2
	)
	raw, err := file.SyscallConn()
	if err != nil {
		return err
	}
	var lockErr error
	err = raw.Control(func(fd uintptr) {
		// Reserve one byte at offset zero, including on empty files.
		var offset syscall.Overlapped
		var ok uintptr
		var callErr error
		if acquire {
			ok, _, callErr = lockFileEx.Call(fd, failImmediately|exclusive, 0, 1, 0, uintptr(unsafe.Pointer(&offset))) //nolint:gosec // The Windows API takes an OVERLAPPED pointer.
		} else {
			ok, _, callErr = unlockFileEx.Call(fd, 0, 1, 0, uintptr(unsafe.Pointer(&offset))) //nolint:gosec // The Windows API takes an OVERLAPPED pointer.
		}
		if ok == 0 {
			lockErr = callErr
		}
	})
	return errors.Join(err, lockErr)
}
