//go:build lifecycle_test_fcntl

package rt //nolint:testpackage // Exercise the private Linux test backend and the post-open race.

import (
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

const recordProbeDir = "LIFECYCLE_RECORD_LOCK_PROBE_DIR"

func TestRecordLock(t *testing.T) {
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	mustLockTest(t, err)
	t.Cleanup(func() { mustLockTest(t, root.Close()) })

	// Open the contender before acquisition to exercise the post-open race.
	second, err := root.OpenFile("lock", os.O_CREATE|os.O_RDWR, 0o600)
	mustLockTest(t, err)
	defer func() { _ = second.Close() }()

	lock, err := lockOS(root, "lock")
	mustLockTest(t, err)
	defer func() { _ = lock.Close() }()

	mustLockTest(t, os.Link(filepath.Join(dir, "lock"), filepath.Join(dir, "alias")))
	other, err := os.OpenRoot(dir)
	mustLockTest(t, err)
	t.Cleanup(func() { mustLockTest(t, other.Close()) })
	if next, lockErr := lockOS(other, "alias"); !errors.Is(lockErr, fs.ErrExist) {
		if next != nil {
			mustLockTest(t, next.Close())
		}
		t.Fatalf("lock via alias = %v, want fs.ErrExist", lockErr)
	}
	if next, retry, lockErr := lockOpenedFile(root, "lock", second); retry || !errors.Is(lockErr, fs.ErrExist) {
		if next != nil {
			mustLockTest(t, next())
		}
		t.Fatalf("lock via racing descriptor = %v, want fs.ErrExist", lockErr)
	}

	probeRecordLock(t, dir, "held")
	mustLockTest(t, lock.Close())
	assertLockAbsent(t, root, "lock")
	probeRecordLock(t, dir, "released")
	next, err := lockOS(other, "alias")
	mustLockTest(t, err)
	mustLockTest(t, next.Close())
	assertLockAbsent(t, root, "alias")
}

func probeRecordLock(t *testing.T, dir, state string) {
	t.Helper()
	binary, err := os.Executable()
	mustLockTest(t, err)
	cmd := exec.CommandContext(t.Context(), binary, "-test.run=^TestRecordLockProbe$", "-test.timeout=10s")
	cmd.Env = append(os.Environ(), recordProbeDir+"="+dir, "LIFECYCLE_RECORD_LOCK_PROBE_STATE="+state)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("probe %s: %v\n%s", state, err, output)
	}
}

func TestRecordLockProbe(t *testing.T) {
	dir := os.Getenv(recordProbeDir)
	if dir == "" {
		t.Skip("record lock subprocess")
	}
	root, err := os.OpenRoot(dir)
	mustLockTest(t, err)
	t.Cleanup(func() { mustLockTest(t, root.Close()) })
	lock, err := lockOS(root, "lock")
	if lock != nil {
		mustLockTest(t, lock.Close())
	}
	if os.Getenv("LIFECYCLE_RECORD_LOCK_PROBE_STATE") == "held" {
		if !errors.Is(err, fs.ErrExist) {
			t.Fatalf("lock held by parent = %v, want fs.ErrExist", err)
		}
		return
	}
	mustLockTest(t, err)
}

func mustLockTest(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
