package rt

import (
	"errors"
	"io/fs"
	"os"
	"path"
	"syscall"
	"unsafe"
)

//nolint:gochecknoglobals // Share the loaded system procedures across lock operations.
var (
	kernel32     = syscall.NewLazyDLL("kernel32.dll")
	lockFileEx   = kernel32.NewProc("LockFileEx")
	unlockFileEx = kernel32.NewProc("UnlockFileEx")
	ntOpenFile   = syscall.NewLazyDLL("ntdll.dll").NewProc("NtOpenFile")
)

const fileNonDirectoryFile = 0x40

func openLockFile(root *os.Root, name string) (*os.File, error) {
	file, err := root.OpenFile(name, os.O_RDWR|os.O_CREATE, 0o600)
	if errors.Is(err, syscall.ERROR_ACCESS_DENIED) && lockPathChanged(root, name, syscall.GENERIC_READ|syscall.GENERIC_WRITE, fileNonDirectoryFile) {
		return nil, errLockPathChanged
	}
	return file, err
}

func lockPathInfo(root *os.Root, name string) (fs.FileInfo, error) {
	info, err := root.Lstat(name)
	const statAccess = 0x00120088 // SYNCHRONIZE, READ_CONTROL, FILE_READ_ATTRIBUTES, FILE_READ_EA.
	if errors.Is(err, syscall.ERROR_ACCESS_DENIED) && lockPathChanged(root, name, statAccess, 0) {
		return nil, errLockPathChanged
	}
	return info, err
}

type lockUnicodeString struct {
	length, maximumLength uint16
	buffer                *uint16
}

type lockObjectAttributes struct { //nolint:govet // The field order is fixed by the Windows OBJECT_ATTRIBUTES ABI.
	length             uint32
	root               syscall.Handle
	name               *lockUnicodeString
	attributes         uint32
	securityDescriptor uintptr
	securityQoS        uintptr
}

// os.Root maps STATUS_DELETE_PENDING and STATUS_ACCESS_DENIED to the same
// Win32 error. Probe the final component relative to the rooted parent and
// keep the original error if the probe also denies access.
func lockPathChanged(root *os.Root, name string, access, options uint32) bool {
	parent, err := root.Open(path.Dir(name))
	if err != nil {
		return false
	}
	defer func() { _ = parent.Close() }()
	raw, err := parent.SyscallConn()
	if err != nil {
		return false
	}
	component, err := syscall.UTF16FromString(path.Base(name))
	if err != nil || len(component) > 0xffff/2 {
		return false
	}
	const (
		objCaseInsensitive       = 0x40
		fileOpenForBackupIntent  = 0x4000
		fileOpenReparsePoint     = 0x200000
		statusObjectNameNotFound = 0xc0000034
		statusDeletePending      = 0xc0000056
	)
	var status uintptr
	var reopened bool
	err = raw.Control(func(fd uintptr) {
		base := lockUnicodeString{
			length:        uint16((len(component) - 1) * 2), //nolint:gosec // The length is bounded by the native field width above.
			maximumLength: uint16(len(component) * 2),       //nolint:gosec // The length is bounded by the native field width above.
			buffer:        &component[0],
		}
		attrs := lockObjectAttributes{
			length:     uint32(unsafe.Sizeof(lockObjectAttributes{})),
			root:       syscall.Handle(fd),
			name:       &base,
			attributes: objCaseInsensitive,
		}
		var handle syscall.Handle
		var ioStatus [2]uintptr
		result, _, _ := ntOpenFile.Call(
			uintptr(unsafe.Pointer(&handle)), uintptr(access), //nolint:gosec // The Windows API takes an output handle pointer.
			uintptr(unsafe.Pointer(&attrs)), uintptr(unsafe.Pointer(&ioStatus)), //nolint:gosec // The Windows API takes attribute and status pointers.
			syscall.FILE_SHARE_READ|syscall.FILE_SHARE_WRITE|syscall.FILE_SHARE_DELETE,
			uintptr(options|fileOpenForBackupIntent|fileOpenReparsePoint),
		)
		status = result & 0xffffffff
		if status == 0 {
			var info syscall.ByHandleFileInformation
			reopened = syscall.GetFileInformationByHandle(handle, &info) == nil &&
				info.FileAttributes&syscall.FILE_ATTRIBUTE_REPARSE_POINT == 0
			_ = syscall.CloseHandle(handle)
		}
	})
	// A successful reopen with the same access or a vanished name means
	// the delete-pending window may have ended before the probe ran.
	return err == nil && (reopened || status == statusObjectNameNotFound || status == statusDeletePending)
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
