//go:build !windows

package rt

import (
	"errors"
	"os"
)

// linkNoReplace emulates an exclusive rename: link fails if newname exists,
// and oldname is removed only after newname is in place.
func linkNoReplace(root *os.Root, oldname, newname string) error {
	if err := root.Link(oldname, newname); err != nil {
		if errors.Is(err, errors.ErrUnsupported) {
			return errors.Join(errors.ErrUnsupported, err)
		}
		return err
	}
	return root.Remove(oldname)
}
