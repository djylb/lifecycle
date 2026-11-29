//go:build !windows && !plan9

package rt

import "syscall"

const errNativeAddrInUse = syscall.EADDRINUSE
