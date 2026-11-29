//go:build aix || illumos || solaris || (linux && lifecycle_test_fcntl)

package rt

import (
	"errors"
	"io/fs"
	"os"
	"runtime"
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

func openLockFile(root *os.Root, name string) (*os.File, error) {
	// Refuse known local contention without opening a descriptor that would
	// have to stay open until release. The post-open guard still handles races.
	if info, err := root.Stat(name); err == nil {
		if id, ok := recordLockIdentity(info); ok {
			recordLocks.mu.Lock()
			held := recordLocks.held[id] != nil
			recordLocks.mu.Unlock()
			if held {
				return nil, &fs.PathError{Op: lockOp, Path: name, Err: fs.ErrExist}
			}
		}
	}
	return root.OpenFile(name, os.O_RDWR|os.O_CREATE, 0o600)
}

// acquireOSLock consumes file, including on failure.
func acquireOSLock(file *os.File, info fs.FileInfo) (func() error, error) {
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

	closeFiles := func() error {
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
			runtime.Gosched()
		}
	}
	if err := setRecordLock(file, syscall.F_WRLCK); err != nil {
		if errors.Is(err, syscall.EACCES) || errors.Is(err, syscall.EAGAIN) {
			err = errors.Join(fs.ErrExist, err)
		}
		return nil, errors.Join(err, closeFiles())
	}
	return func() error {
		return errors.Join(setRecordLock(file, syscall.F_UNLCK), closeFiles())
	}, nil
}

func setRecordLock(file *os.File, kind int16) error {
	raw, err := file.SyscallConn()
	if err != nil {
		return err
	}
	var lockErr error
	err = raw.Control(func(fd uintptr) {
		lock := syscall.Flock_t{Type: kind}
		lockErr = syscall.FcntlFlock(fd, syscall.F_SETLK, &lock)
	})
	return errors.Join(err, lockErr)
}
