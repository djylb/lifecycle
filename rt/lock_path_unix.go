//go:build aix || darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd || solaris

package rt

import (
	"io/fs"
	"os"
)

func lockPathInfo(root *os.Root, name string) (fs.FileInfo, error) {
	return root.Lstat(name)
}
