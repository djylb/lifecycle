package rt

import (
	"errors"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"syscall"
	"unsafe"
)

//nolint:gochecknoglobals // Share the loaded system procedures across file operations.
var (
	moveFileEx         = kernel32.NewProc("MoveFileExW")
	setFileInformation = kernel32.NewProc("SetFileInformationByHandle")
	getFinalPath       = kernel32.NewProc("GetFinalPathNameByHandleW")
)

const (
	shareAll                  = syscall.FILE_SHARE_READ | syscall.FILE_SHARE_WRITE | syscall.FILE_SHARE_DELETE
	deleteAccess              = 0x10000
	moveFileReplaceExisting   = 0x1
	moveFileWriteThrough      = 0x8
	fileRenameInfoEx          = 22
	fileRenameReplaceExisting = 0x1
	fileRenamePOSIX           = 0x2
)

func (f *OSFS) replace(oldname, newname string) error {
	if !filepath.IsLocal(filepath.FromSlash(newname)) {
		return &fs.PathError{Op: opReplace, Path: newname, Err: fs.ErrInvalid}
	}
	from, err := f.resolve(oldname)
	if err != nil {
		return &fs.PathError{Op: opReplace, Path: oldname, Err: err}
	}
	to, err := f.resolve(newname)
	if err != nil {
		return &fs.PathError{Op: opReplace, Path: newname, Err: err}
	}
	if err := renamePOSIX(from, to); err != nil {
		return &fs.PathError{Op: opReplace, Path: oldname, Err: err}
	}
	return nil
}

func (f *OSFS) renameNoReplace(oldname, newname string) error {
	if !filepath.IsLocal(filepath.FromSlash(newname)) {
		return fs.ErrInvalid
	}
	from, err := f.resolve(oldname)
	if err != nil {
		return err
	}
	to, err := f.resolve(newname)
	if err != nil {
		return err
	}
	// Without MOVEFILE_REPLACE_EXISTING the move fails on an existing
	// destination, which errors.Is reports as fs.ErrExist.
	//nolint:gosec // G103: Both UTF-16 strings live across the Win32 call.
	ok, _, err := moveFileEx.Call(uintptr(unsafe.Pointer(&from[0])), uintptr(unsafe.Pointer(&to[0])), moveFileWriteThrough)
	if ok == 0 {
		return err
	}
	return nil
}

// resolve opens the parent of name within the root and returns the
// extended-length path of name.
func (f *OSFS) resolve(name string) ([]uint16, error) {
	dir, err := f.root.Open(path.Dir(name))
	if err != nil {
		return nil, err
	}
	defer func() { _ = dir.Close() }()
	return renamePath(dir, name)
}

// renamePath gets the resolved parent with the extended-length prefix,
// including the extended UNC form for network paths.
func renamePath(dir *os.File, name string) ([]uint16, error) {
	buf := make([]uint16, syscall.MAX_PATH)
	for {
		//nolint:gosec // G103: The buffer lives across the Win32 call.
		n, _, err := getFinalPath.Call(dir.Fd(), uintptr(unsafe.Pointer(&buf[0])), uintptr(len(buf)), 0)
		if n == 0 {
			return nil, err
		}
		if n < uintptr(len(buf)) {
			return syscall.UTF16FromString(filepath.Join(syscall.UTF16ToString(buf[:n]), path.Base(name)))
		}
		buf = make([]uint16, n)
	}
}

type renameInfo struct {
	flags  uint32
	root   syscall.Handle
	length uint32
	name   uint16
}

func renamePOSIX(from, to []uint16) error {
	handle, err := syscall.CreateFile(&from[0], deleteAccess|syscall.SYNCHRONIZE, shareAll, nil, syscall.OPEN_EXISTING,
		syscall.FILE_FLAG_OPEN_REPARSE_POINT|syscall.FILE_FLAG_BACKUP_SEMANTICS, 0)
	if err != nil {
		return err
	}

	err = setRenameInfo(handle, to)
	_ = syscall.CloseHandle(handle)
	const (
		invalidFunction    = syscall.Errno(1)
		notSupported       = syscall.Errno(50)
		invalidParameter   = syscall.Errno(87)
		callNotImplemented = syscall.Errno(120)
		invalidLevel       = syscall.Errno(124)
	)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, invalidFunction), errors.Is(err, notSupported), errors.Is(err, invalidParameter),
		errors.Is(err, callNotImplemented), errors.Is(err, invalidLevel):
		//nolint:gosec // G103: Both UTF-16 strings live across the Win32 call.
		ok, _, moveErr := moveFileEx.Call(uintptr(unsafe.Pointer(&from[0])), uintptr(unsafe.Pointer(&to[0])), moveFileReplaceExisting|moveFileWriteThrough)
		if ok == 0 {
			return moveErr
		}
		return nil
	default:
		return err
	}
}

//nolint:gosec // G103, G115: The UTF-16 name is bounded by the Windows path limit; the Win32 layout includes padding.
func setRenameInfo(handle syscall.Handle, to []uint16) error {
	if len(to) > 32768 {
		return syscall.ENAMETOOLONG
	}
	if err := setFileInformation.Find(); err != nil {
		return syscall.Errno(120)
	}
	var layout renameInfo
	const offset = unsafe.Offsetof(layout.name)
	size := max(unsafe.Sizeof(layout), offset+uintptr(len(to))*2)
	// Use native-word storage so the header and filename are aligned.
	storage := make([]uintptr, (size+unsafe.Sizeof(uintptr(0))-1)/unsafe.Sizeof(uintptr(0)))
	ptr := unsafe.Pointer(&storage[0])
	info := (*renameInfo)(ptr)
	info.flags = fileRenameReplaceExisting | fileRenamePOSIX
	info.length = uint32((len(to) - 1) * 2)
	copy(unsafe.Slice((*uint16)(unsafe.Add(ptr, offset)), len(to)), to)
	ok, _, err := setFileInformation.Call(uintptr(handle), fileRenameInfoEx, uintptr(ptr), size)
	if ok == 0 {
		return err
	}
	return nil
}
