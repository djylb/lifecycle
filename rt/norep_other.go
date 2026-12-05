//go:build !darwin && !linux && !windows

package rt

func (f *OSFS) renameNoReplace(oldname, newname string) error {
	return linkNoReplace(f.root, oldname, newname)
}
