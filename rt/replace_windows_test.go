package rt_test

import (
	"io"
	"strings"
	"testing"

	"github.com/djylb/lifecycle/rt"
)

func TestWindowsReplaceSharedRead(t *testing.T) {
	dir := t.TempDir()
	f, err := rt.OpenOSFS(dir)
	check(t, err)
	t.Cleanup(func() { check(t, f.Close()) })
	reader, err := rt.OpenOSFSReadOnly(dir)
	check(t, err)
	t.Cleanup(func() { check(t, reader.Close()) })
	// Exercise Win32 extended-length paths and a non-ASCII filename.
	nested := strings.Repeat(strings.Repeat("d", 80)+"/", 4)
	check(t, f.MkdirAll(strings.TrimSuffix(nested, "/"), 0o700))
	target := nested + "café"
	source := nested + "source"
	check(t, f.WriteFile(target, []byte(oldData), 0o600))
	check(t, f.WriteFile(source, []byte("new"), 0o600))
	old, err := reader.Open(target)
	check(t, err)
	defer func() { check(t, old.Close()) }()
	oldWritableFS, err := f.Open(target)
	check(t, err)
	defer func() { check(t, oldWritableFS.Close()) }()
	check(t, f.Replace(source, target))
	assertFile(t, reader, target, "new")
	for _, file := range []rt.ReadFileHandle{old, oldWritableFS} {
		got, err := io.ReadAll(file)
		check(t, err)
		if string(got) != oldData {
			t.Fatalf("open handle after Replace = %q, want %q", got, oldData)
		}
	}
}
