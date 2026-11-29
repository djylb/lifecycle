package rt

import "syscall"

const errNativeAddrInUse = syscall.Errno(10048) // WSAEADDRINUSE
