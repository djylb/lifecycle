package rt

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"path"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/djylb/timeshim"
)

// MemoryFS implements a rooted filesystem in memory. Its zero value contains
// an empty root directory. It is safe for concurrent use and must not be
// copied after first use. Names are case-sensitive and times are always zero.
type MemoryFS struct {
	entries     map[string]*memoryEntry
	rootEntries map[string]*memoryEntry
	generation  uint64
	mu          sync.RWMutex
}

type memoryEntry struct {
	children map[string]*memoryEntry
	data     []byte
	synced   []byte
	mode     fs.FileMode
	locked   bool
}

var (
	errNotDir   = errors.New("not a directory")
	errIsDir    = errors.New("is a directory")
	errNotEmpty = errors.New("directory not empty")
)

// NewMemoryEnv returns an environment with a clock that starts at now and
// advances only when instructed, a seeded random source, an empty filesystem,
// an unconfigured NetFuncs, and a discard logger.
func NewMemoryEnv(now time.Time, seed [32]byte) Env {
	return Env{Clock: timeshim.NewFake(now), Rand: NewSeededRand(seed), FS: &MemoryFS{}, Net: NetFuncs{}, Log: slog.New(slog.DiscardHandler)}
}

func (f *MemoryFS) entry(name string) *memoryEntry {
	if name == "." {
		return &memoryEntry{mode: fs.ModeDir | 0o755}
	}
	return f.entries[name]
}

func (f *MemoryFS) put(name string, entry *memoryEntry) {
	if f.entries == nil {
		f.entries = make(map[string]*memoryEntry)
	}
	f.entries[name] = entry
}

func (f *MemoryFS) directory(name string) error {
	entry := f.entry(name)
	if entry == nil {
		return fs.ErrNotExist
	}
	if !entry.mode.IsDir() {
		return errNotDir
	}
	return nil
}

// Open opens a file for reading.
func (f *MemoryFS) Open(name string) (ReadFileHandle, error) {
	file, err := f.open(name)
	if err != nil {
		return nil, err
	}
	return file, nil
}

func (f *MemoryFS) open(name string) (*memoryFile, error) {
	if err := checkName("open", name); err != nil {
		return nil, err
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	entry := f.entry(name)
	if entry == nil {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
	}
	return &memoryFile{fsys: f, entry: entry, name: name, generation: f.generation}, nil
}

// Create opens a new file exclusively.
func (f *MemoryFS) Create(name string, perm fs.FileMode) (WriteFileHandle, error) {
	const op = "create"
	if err := checkName(op, name); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.entry(name) != nil {
		return nil, &fs.PathError{Op: op, Path: name, Err: fs.ErrExist}
	}
	if err := f.directory(path.Dir(name)); err != nil {
		return nil, &fs.PathError{Op: op, Path: name, Err: err}
	}
	entry := &memoryEntry{mode: perm.Perm()}
	f.put(name, entry)
	return &memoryFile{fsys: f, entry: entry, name: name, generation: f.generation, writable: true}, nil
}

// Stat describes an entry.
func (f *MemoryFS) Stat(name string) (fs.FileInfo, error) {
	if err := checkName("stat", name); err != nil {
		return nil, err
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	if entry := f.entry(name); entry != nil {
		return entry.info(name), nil
	}
	return nil, &fs.PathError{Op: "stat", Path: name, Err: fs.ErrNotExist}
}

// Rename moves an entry within the root.
func (f *MemoryFS) Rename(oldname, newname string) error {
	if err := checkName("rename", oldname); err != nil {
		return err
	}
	if err := checkName("rename", newname); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.rename(oldname, newname); err != nil {
		return &fs.PathError{Op: "rename", Path: oldname, Err: err}
	}
	return nil
}

func (f *MemoryFS) rename(oldname, newname string) error {
	entry := f.entry(oldname)
	if entry == nil {
		return fs.ErrNotExist
	}
	if oldname == newname {
		return nil
	}
	if oldname == "." || newname == "." || strings.HasPrefix(newname, oldname+"/") {
		return fs.ErrInvalid
	}
	if err := f.directory(path.Dir(newname)); err != nil {
		return err
	}
	if target := f.entry(newname); target != nil {
		if entry.mode.IsDir() != target.mode.IsDir() {
			return fs.ErrInvalid
		}
		if target.mode.IsDir() && f.hasChildren(newname) {
			return errNotEmpty
		}
	}
	if entry.mode.IsDir() {
		// The source and destination subtrees are disjoint after validation.
		for name, child := range f.entries {
			if suffix, ok := strings.CutPrefix(name, oldname+"/"); ok {
				f.put(newname+"/"+suffix, child)
				delete(f.entries, name)
			}
		}
	}
	f.put(newname, entry)
	delete(f.entries, oldname)
	return nil
}

// Replace atomically moves a file, replacing any destination.
func (f *MemoryFS) Replace(oldname, newname string) error {
	if err := checkReplace(opReplace, oldname, newname); err != nil {
		return err
	}
	return f.Rename(oldname, newname)
}

// RenameNoReplace atomically moves an entry only if newname does not exist.
func (f *MemoryFS) RenameNoReplace(oldname, newname string) error {
	if err := checkReplace(opNoReplace, oldname, newname); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	err := fs.ErrExist
	if f.entry(newname) == nil {
		err = f.rename(oldname, newname)
	}
	if err != nil {
		return &fs.PathError{Op: opNoReplace, Path: oldname, Err: err}
	}
	return nil
}

// Remove removes a file or empty directory.
func (f *MemoryFS) Remove(name string) error {
	const op = "remove"
	if err := checkName(op, name); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	entry := f.entry(name)
	switch {
	case entry == nil:
		return &fs.PathError{Op: op, Path: name, Err: fs.ErrNotExist}
	case name == ".":
		return &fs.PathError{Op: op, Path: name, Err: fs.ErrInvalid}
	case entry.mode.IsDir() && f.hasChildren(name):
		return &fs.PathError{Op: op, Path: name, Err: errNotEmpty}
	}
	delete(f.entries, name)
	return nil
}

func (f *MemoryFS) hasChildren(name string) bool {
	for candidate := range f.entries {
		if strings.HasPrefix(candidate, name+"/") {
			return true
		}
	}
	return false
}

// ReadFile returns a copy of a file's contents.
func (f *MemoryFS) ReadFile(name string) ([]byte, error) {
	if err := checkName("read", name); err != nil {
		return nil, err
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	entry := f.entry(name)
	switch {
	case entry == nil:
		return nil, &fs.PathError{Op: "read", Path: name, Err: fs.ErrNotExist}
	case entry.mode.IsDir():
		return nil, &fs.PathError{Op: "read", Path: name, Err: errIsDir}
	}
	return slices.Clone(entry.data), nil
}

// WriteFile atomically publishes data using Publish.
func (f *MemoryFS) WriteFile(name string, data []byte, perm fs.FileMode) error {
	return Publish(f, name, bytes.NewReader(data), perm)
}

// SyncDir persists the directory's immediate entries. File contents are
// persisted separately by syncing the file.
func (f *MemoryFS) SyncDir(name string) error {
	if err := checkName("sync", name); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.directory(name); err != nil {
		return &fs.PathError{Op: "sync", Path: name, Err: err}
	}
	children := make(map[string]*memoryEntry)
	for candidate, entry := range f.entries {
		if path.Dir(candidate) == name {
			children[path.Base(candidate)] = entry
		}
	}
	if name == "." {
		f.rootEntries = children
	} else {
		f.entries[name].children = children
	}
	return nil
}

// Crash restores the last synced entries of directories reachable from the
// root and the last synced contents of their files. Open handles are
// invalidated and locks are released.
func (f *MemoryFS) Crash() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.generation++
	clear(f.entries)
	f.restore(".", f.rootEntries, make(map[*memoryEntry]bool))
}

func (f *MemoryFS) restore(dir string, children map[string]*memoryEntry, ancestors map[*memoryEntry]bool) {
	for base, entry := range children {
		// Independently syncing directories during moves can persist a cycle.
		if ancestors[entry] {
			continue
		}
		name := path.Join(dir, base)
		f.put(name, entry)
		entry.data = slices.Clip(entry.synced)
		entry.locked = false
		if len(entry.children) != 0 {
			ancestors[entry] = true
			f.restore(name, entry.children, ancestors)
			delete(ancestors, entry)
		}
	}
}

// Glob returns sorted slash-separated names matching a path.Match pattern.
func (f *MemoryFS) Glob(pattern string) ([]string, error) {
	return glob(memoryView{f}, pattern)
}

// Lock acquires a nonblocking, exclusive lock and removes its file on release.
func (f *MemoryFS) Lock(name string) (io.Closer, error) {
	if err := checkName(lockOp, name); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	entry := f.entry(name)
	if entry == nil {
		if err := f.directory(path.Dir(name)); err != nil {
			return nil, &fs.PathError{Op: lockOp, Path: name, Err: err}
		}
		entry = &memoryEntry{mode: 0o600}
		f.put(name, entry)
	}
	if entry.mode.IsDir() {
		return nil, &fs.PathError{Op: lockOp, Path: name, Err: errIsDir}
	}
	if entry.locked {
		return nil, &fs.PathError{Op: lockOp, Path: name, Err: fs.ErrExist}
	}
	entry.locked = true
	generation := f.generation
	return &fileLock{release: func() error {
		f.mu.Lock()
		if generation == f.generation {
			if f.entry(name) == entry {
				delete(f.entries, name)
			}
			entry.locked = false
		}
		f.mu.Unlock()
		return nil
	}}, nil
}

// MkdirAll creates a directory and any missing parents.
func (f *MemoryFS) MkdirAll(name string, perm fs.FileMode) error {
	if err := checkName("mkdir", name); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var dir string
	for element := range strings.SplitSeq(name, "/") {
		dir = path.Join(dir, element)
		err := f.directory(dir)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			f.put(dir, &memoryEntry{mode: fs.ModeDir | perm.Perm()})
		case err == nil:
		default:
			return &fs.PathError{Op: "mkdir", Path: dir, Err: err}
		}
	}
	return nil
}

type memoryView struct{ fsys *MemoryFS }

func (v memoryView) Open(name string) (fs.File, error) {
	file, err := v.fsys.open(name)
	if err != nil {
		return nil, err
	}
	return file, nil
}

func (v memoryView) ReadDir(name string) ([]fs.DirEntry, error) {
	v.fsys.mu.RLock()
	defer v.fsys.mu.RUnlock()
	if err := v.fsys.directory(name); err != nil {
		return nil, &fs.PathError{Op: "readdir", Path: name, Err: err}
	}
	var entries []fs.DirEntry
	for candidate, entry := range v.fsys.entries {
		if path.Dir(candidate) == name {
			entries = append(entries, fs.FileInfoToDirEntry(entry.info(candidate)))
		}
	}
	slices.SortFunc(entries, func(a, b fs.DirEntry) int { return strings.Compare(a.Name(), b.Name()) })
	return entries, nil
}

func (v memoryView) Stat(name string) (fs.FileInfo, error) { return v.fsys.Stat(name) }

type memoryInfo struct {
	name string
	size int64
	mode fs.FileMode
}

func (e *memoryEntry) info(name string) memoryInfo {
	return memoryInfo{name: path.Base(name), size: int64(len(e.data)), mode: e.mode}
}

func (i memoryInfo) Name() string      { return i.name }
func (i memoryInfo) Size() int64       { return i.size }
func (i memoryInfo) Mode() fs.FileMode { return i.mode }
func (memoryInfo) ModTime() time.Time  { return time.Time{} }
func (i memoryInfo) IsDir() bool       { return i.mode.IsDir() }
func (memoryInfo) Sys() any            { return nil }

type memoryFile struct {
	fsys       *MemoryFS
	entry      *memoryEntry
	name       string
	offset     int64
	generation uint64
	writable   bool
	closed     bool
}

func (f *memoryFile) Read(p []byte) (int, error) {
	f.fsys.mu.RLock()
	defer f.fsys.mu.RUnlock()
	if err := f.check("read"); err != nil {
		return 0, err
	}
	if f.offset >= int64(len(f.entry.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.entry.data[f.offset:])
	f.offset += int64(n)
	return n, nil
}

func (f *memoryFile) Write(p []byte) (int, error) {
	f.fsys.mu.Lock()
	defer f.fsys.mu.Unlock()
	if err := f.check("write"); err != nil {
		return 0, err
	}
	if !f.writable {
		return 0, &fs.PathError{Op: "write", Path: f.name, Err: fs.ErrPermission}
	}
	f.entry.data = append(f.entry.data, p...)
	return len(p), nil
}

func (f *memoryFile) Seek(offset int64, whence int) (int64, error) {
	f.fsys.mu.RLock()
	defer f.fsys.mu.RUnlock()
	if err := f.check("seek"); err != nil {
		return 0, err
	}
	r := bytes.NewReader(f.entry.data)
	_, _ = r.Seek(f.offset, io.SeekStart)
	next, err := r.Seek(offset, whence)
	if err == nil {
		f.offset = next
	}
	return next, err
}

func (f *memoryFile) Stat() (fs.FileInfo, error) {
	f.fsys.mu.RLock()
	defer f.fsys.mu.RUnlock()
	if f.closed || f.generation != f.fsys.generation {
		return nil, &fs.PathError{Op: "stat", Path: f.name, Err: fs.ErrClosed}
	}
	return f.entry.info(f.name), nil
}

func (f *memoryFile) check(op string) error {
	switch {
	case f.closed || f.generation != f.fsys.generation:
		return &fs.PathError{Op: op, Path: f.name, Err: fs.ErrClosed}
	case f.entry.mode.IsDir():
		return &fs.PathError{Op: op, Path: f.name, Err: errIsDir}
	}
	return nil
}

func (f *memoryFile) Sync() error {
	f.fsys.mu.Lock()
	defer f.fsys.mu.Unlock()
	if err := f.check("sync"); err != nil {
		return err
	}
	// Writes only append, so this prefix stays immutable.
	f.entry.synced = f.entry.data
	return nil
}

func (f *memoryFile) Close() error {
	if f.closed {
		return &fs.PathError{Op: "close", Path: f.name, Err: fs.ErrClosed}
	}
	f.closed = true
	return nil
}
