package rt //nolint:testpackage // Exercise the Windows lock while a native handle keeps deletion pending.

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"unsafe"
)

func TestLockDeletePending(t *testing.T) {
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	checkNativeLock(t, err)
	t.Cleanup(func() { checkNativeLock(t, root.Close()) })

	const name = "nested/lock"
	checkNativeLock(t, root.Mkdir("nested", 0o700))
	lockPath, err := syscall.UTF16PtrFromString(filepath.Join(dir, name))
	checkNativeLock(t, err)
	const deleteAccess = 0x10000
	handle, err := syscall.CreateFile(lockPath, deleteAccess,
		syscall.FILE_SHARE_READ|syscall.FILE_SHARE_WRITE|syscall.FILE_SHARE_DELETE,
		nil, syscall.CREATE_NEW, syscall.FILE_ATTRIBUTE_NORMAL, 0)
	checkNativeLock(t, err)

	func() {
		defer func() { checkNativeLock(t, syscall.CloseHandle(handle)) }()
		// Force ordinary deletion even on a filesystem that supports POSIX deletion.
		const fileDispositionInfo = 4
		remove := byte(1)
		ok, _, callErr := kernel32.NewProc("SetFileInformationByHandle").Call(
			uintptr(handle), fileDispositionInfo, uintptr(unsafe.Pointer(&remove)), unsafe.Sizeof(remove)) //nolint:gosec // The Windows API takes a disposition pointer.
		if ok == 0 {
			t.Fatal(callErr)
		}
		probe, openErr := root.OpenFile(name, os.O_RDWR|os.O_CREATE, 0o600)
		if openErr == nil {
			checkNativeLock(t, probe.Close())
			t.Skip("ordinary deletion still permits reopening the name")
		}
		if !errors.Is(openErr, syscall.ERROR_ACCESS_DENIED) {
			t.Fatalf("opening a delete-pending file = %v, want ERROR_ACCESS_DENIED", openErr)
		}
		lock, lockErr := lockOS(root, name)
		if lock != nil {
			checkNativeLock(t, lock.Close())
		}
		if !errors.Is(lockErr, fs.ErrExist) || errors.Is(lockErr, syscall.ERROR_ACCESS_DENIED) {
			t.Fatalf("Lock during pending deletion = %v, want fs.ErrExist only", lockErr)
		}
	}()

	assertLockAbsent(t, root, name)
	lock, err := lockOS(root, name)
	checkNativeLock(t, err)
	checkNativeLock(t, lock.Close())
	assertLockAbsent(t, root, name)
}
