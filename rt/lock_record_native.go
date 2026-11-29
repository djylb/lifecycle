//go:build aix || illumos || solaris

package rt

import (
	"io"
	"os"
)

func lockOS(root *os.Root, name string) (io.Closer, error) {
	return lockRecord(root, name)
}
