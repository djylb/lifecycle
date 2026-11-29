//go:build aix || illumos || solaris || (linux && lifecycle_test_fcntl)

package rt

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"sync"
	"syscall"
)

type lockIdentity struct {
	device uint64
	inode  uint64
}

func recordLockIdentity(info fs.FileInfo) (lockIdentity, bool) {
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || !info.Mode().IsRegular() {
		return lockIdentity{}, false
	}
	return lockIdentity{device: uint64(stat.Dev), inode: stat.Ino}, true //nolint:unconvert // Dev is uint32 on Linux MIPS.
}

//nolint:gochecknoglobals // POSIX record locks are shared across all roots in the process.
var recordLocks = struct {
	held map[lockIdentity]*recordLock
	mu   sync.Mutex
}{held: make(map[lockIdentity]*recordLock)}

type recordLock struct {
	// Closing any descriptor for this inode releases the process lock.
	// Keep descriptors opened by racing acquisitions until release.
	extra []*os.File
}

func lockRecord(root *os.Root, name string) (io.Closer, error) {
	if info, err := root.Stat(name); err == nil {
		if id, ok := recordLockIdentity(info); ok {
			recordLocks.mu.Lock()
			_, held := recordLocks.held[id]
			recordLocks.mu.Unlock()
			if held {
				return nil, recordLockError(name, fs.ErrExist)
			}
		}
	}

	file, err := root.OpenFile(name, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	lock, err := lockRecordFile(file)
	if err != nil {
		return nil, recordLockError(name, err)
	}
	return lock, nil
}

func recordLockError(name string, err error) error {
	return &fs.PathError{Op: "lock", Path: name, Err: err}
}

// lockRecordFile consumes file, including on failure.
func lockRecordFile(file *os.File) (*fileLock, error) {
	info, err := file.Stat()
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	id, ok := recordLockIdentity(info)
	if !ok {
		return nil, errors.Join(fs.ErrInvalid, file.Close())
	}
	recordLocks.mu.Lock()
	if held := recordLocks.held[id]; held != nil {
		held.extra = append(held.extra, file)
		recordLocks.mu.Unlock()
		return nil, fs.ErrExist
	}
	entry := &recordLock{}
	recordLocks.held[id] = entry
	recordLocks.mu.Unlock()

	release := func() error {
		err := file.Close()
		for {
			recordLocks.mu.Lock()
			extra := entry.extra
			if len(extra) == 0 {
				delete(recordLocks.held, id)
				recordLocks.mu.Unlock()
				return err
			}
			entry.extra = nil
			recordLocks.mu.Unlock()
			for _, file := range extra {
				err = errors.Join(err, file.Close())
			}
		}
	}
	if err := setRecordLock(file); err != nil {
		return nil, errors.Join(err, release())
	}
	return &fileLock{release: release}, nil
}

func setRecordLock(file *os.File) error {
	raw, err := file.SyscallConn()
	if err != nil {
		return err
	}
	var lockErr error
	err = raw.Control(func(fd uintptr) {
		lock := syscall.Flock_t{Type: syscall.F_WRLCK}
		lockErr = syscall.FcntlFlock(fd, syscall.F_SETLK, &lock)
	})
	if errors.Is(lockErr, syscall.EACCES) || errors.Is(lockErr, syscall.EAGAIN) {
		lockErr = errors.Join(fs.ErrExist, lockErr)
	}
	return errors.Join(err, lockErr)
}
