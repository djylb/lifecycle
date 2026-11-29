package rt

import (
	"io/fs"
	"path/filepath"
	"syscall"
	"unsafe"
)

//nolint:gochecknoglobals // Share the loaded system procedure across replacements.
var moveFileEx = kernel32.NewProc("MoveFileExW")

const (
	moveFileReplaceExisting = 0x1
	moveFileWriteThrough    = 0x8
)

// replace moves the file with MoveFileExW so that the rename is on disk when
// it returns. Names are already checked to stay within the root.
func (f *OSFS) replace(oldname, newname string) error {
	from, err := syscall.UTF16PtrFromString(filepath.Join(f.dir, filepath.FromSlash(oldname)))
	if err != nil {
		return &fs.PathError{Op: opReplace, Path: oldname, Err: err}
	}
	to, err := syscall.UTF16PtrFromString(filepath.Join(f.dir, filepath.FromSlash(newname)))
	if err != nil {
		return &fs.PathError{Op: opReplace, Path: newname, Err: err}
	}
	//nolint:gosec // G103: MoveFileExW takes UTF-16 string pointers; both live across the call.
	r, _, callErr := moveFileEx.Call(uintptr(unsafe.Pointer(from)), uintptr(unsafe.Pointer(to)), moveFileReplaceExisting|moveFileWriteThrough)
	if r == 0 {
		return &fs.PathError{Op: opReplace, Path: oldname, Err: callErr}
	}
	return nil
}
