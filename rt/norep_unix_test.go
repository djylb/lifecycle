//go:build darwin || linux

package rt //nolint:testpackage // Exercise the kernel primitive without the fallback.

import (
	"errors"
	"io/fs"
	"runtime"
	"testing"
)

func TestRenameExclusive(t *testing.T) {
	f, err := OpenOSFS(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	for _, name := range []string{srcName, dstName} {
		if writeErr := f.root.WriteFile(name, []byte(name), 0o600); writeErr != nil {
			t.Fatal(writeErr)
		}
	}
	err = f.renameExclusive(srcName, dstName)
	if noReplaceUnsupported(err) && runtime.GOOS == "linux" && runtime.GOARCH != "amd64" && runtime.GOARCH != "arm64" {
		t.Skipf("exclusive rename unsupported here: %v", err)
	}
	if !errors.Is(err, fs.ErrExist) {
		t.Fatalf("exclusive rename onto existing = %v", err)
	}
	if err := f.renameExclusive(srcName, "absent"); err != nil {
		t.Fatal(err)
	}
	if b, err := f.root.ReadFile("absent"); err != nil || string(b) != srcName {
		t.Fatalf("moved file = %q, %v", b, err)
	}
}
