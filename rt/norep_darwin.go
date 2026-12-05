package rt

// renameatx_np(2) with RENAME_EXCL, called by number through libc syscall().
// Should a future release refuse it, ENOSYS selects the link fallback.
const noReplaceFlag = 0x4

func noReplaceSyscall() (uintptr, bool) { return 488, true }
