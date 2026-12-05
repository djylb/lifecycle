//go:build darwin || linux

package rt

import (
	"errors"
	"path"
	"runtime"
	"syscall"
	"unsafe"
)

// renameNoReplace uses the kernel's exclusive rename and falls back to a hard
// link when the kernel or filesystem does not support it.
func (f *OSFS) renameNoReplace(oldname, newname string) error {
	err := f.renameExclusive(oldname, newname)
	if !noReplaceUnsupported(err) {
		return err
	}
	// EINVAL also refuses a directory moved into itself; the link fallback
	// cannot move directories, so keep the kernel's answer for them.
	if info, statErr := f.root.Lstat(oldname); statErr == nil && info.IsDir() {
		return err
	}
	return linkNoReplace(f.root, oldname, newname)
}

func (f *OSFS) renameExclusive(oldname, newname string) error {
	trap, ok := noReplaceSyscall()
	if !ok {
		return syscall.ENOSYS
	}
	fromDir, err := f.root.Open(path.Dir(oldname))
	if err != nil {
		return err
	}
	defer func() { _ = fromDir.Close() }()
	toDir, err := f.root.Open(path.Dir(newname))
	if err != nil {
		return err
	}
	defer func() { _ = toDir.Close() }()
	from, err := syscall.BytePtrFromString(path.Base(oldname))
	if err != nil {
		return err
	}
	to, err := syscall.BytePtrFromString(path.Base(newname))
	if err != nil {
		return err
	}
	//nolint:gosec // G103: Both strings live across the system call.
	_, _, errno := syscall.Syscall6(trap, fromDir.Fd(), uintptr(unsafe.Pointer(from)),
		toDir.Fd(), uintptr(unsafe.Pointer(to)), noReplaceFlag, 0)
	runtime.KeepAlive(from)
	runtime.KeepAlive(to)
	if errno != 0 {
		return errno
	}
	return nil
}

// noReplaceUnsupported reports whether the exclusive rename is unavailable
// rather than refused: an old kernel, or a filesystem without the flag.
func noReplaceUnsupported(err error) bool {
	return errors.Is(err, syscall.ENOSYS) || errors.Is(err, syscall.EINVAL) || errors.Is(err, errors.ErrUnsupported)
}
