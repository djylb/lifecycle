//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd || windows

package rt

import (
	"errors"
	"io"
	"io/fs"
	"os"
)

func lockOS(root *os.Root, name string) (io.Closer, error) {
	file, err := root.OpenFile(name, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err == nil {
		if info.Mode().IsRegular() {
			err = acquireLock(file)
		} else {
			err = fs.ErrInvalid
		}
	}
	if err != nil {
		return nil, &fs.PathError{Op: "lock", Path: name, Err: errors.Join(err, file.Close())}
	}
	return &fileLock{release: func() error {
		return errors.Join(releaseLock(file), file.Close())
	}}, nil
}
