//go:build !windows

package rt

func (f *OSFS) replace(oldname, newname string) error {
	return f.root.Rename(oldname, newname)
}
