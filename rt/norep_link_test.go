//go:build !windows && !plan9

package rt //nolint:testpackage // Exercise the hard-link fallback directly.

import (
	"errors"
	"io/fs"
	"os"
	"testing"
)

const (
	srcName = "source"
	dstName = "target"
)

func TestLinkNoReplace(t *testing.T) {
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	for _, name := range []string{srcName, dstName} {
		if err := root.WriteFile(name, []byte(name), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := linkNoReplace(root, srcName, dstName); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("link onto existing = %v", err)
	}
	if err := linkNoReplace(root, srcName, "absent"); err != nil {
		t.Fatal(err)
	}
	if b, err := root.ReadFile("absent"); err != nil || string(b) != srcName {
		t.Fatalf("moved file = %q, %v", b, err)
	}
	if _, err := root.Lstat(srcName); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("source after link = %v", err)
	}
	if b, err := root.ReadFile(dstName); err != nil || string(b) != dstName {
		t.Fatalf("target = %q, %v", b, err)
	}
}
