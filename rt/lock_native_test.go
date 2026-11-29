//go:build aix || darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd || solaris || windows

package rt //nolint:testpackage // Exercise the identity check after a stale handle is locked.

import (
	"errors"
	"io/fs"
	"os"
	"testing"
)

func TestLockOpenedStaleFile(t *testing.T) {
	for _, replace := range []bool{false, true} {
		dir := t.TempDir()
		root, err := os.OpenRoot(dir)
		checkNativeLock(t, err)
		t.Cleanup(func() { checkNativeLock(t, root.Close()) })
		stale, err := openLockFile(root, "lock")
		checkNativeLock(t, err)
		t.Cleanup(func() { _ = stale.Close() })
		// Model the old holder having unlinked the file before this
		// descriptor obtains its lock.
		checkNativeLock(t, root.Remove("lock"))
		if _, statErr := lockPathInfo(root, "lock"); errors.Is(statErr, errLockPathChanged) {
			// Ordinary Windows deletion keeps the name pending until
			// the last open handle closes.
			checkNativeLock(t, stale.Close())
			assertLockAbsent(t, root, "lock")
			continue
		}
		assertLockAbsent(t, root, "lock")
		if replace {
			next, nextErr := lockOS(root, "lock")
			checkNativeLock(t, nextErr)
			t.Cleanup(func() { checkNativeLock(t, next.Close()) })
		}
		release, retry, err := lockOpenedFile(root, "lock", stale)
		if release != nil {
			checkNativeLock(t, release())
		}
		if !retry || err != nil || release != nil {
			t.Fatalf("stale file (replacement %t): release set=%t, retry=%t, err=%v", replace, release != nil, retry, err)
		}
	}
}

func assertLockAbsent(t *testing.T, root *os.Root, name string) {
	t.Helper()
	if _, err := root.Lstat(name); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Lstat(%q) after release = %v, want fs.ErrNotExist", name, err)
	}
}

func checkNativeLock(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
