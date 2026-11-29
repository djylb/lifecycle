//go:build !darwin && !dragonfly && !freebsd && !linux && !netbsd && !openbsd && !windows && !solaris && !illumos && !aix

package rt

import (
	"errors"
	"io"
	"io/fs"
	"os"
)

func lockOS(_ *os.Root, name string) (io.Closer, error) {
	return nil, &fs.PathError{Op: "lock", Path: name, Err: errors.ErrUnsupported}
}
