package rt

import "runtime"

// renameat2(2) with RENAME_NOREPLACE; numbers follow the kernel syscall
// tables. A zero trap selects the link fallback.
const noReplaceFlag = 0x1

//nolint:gochecknoglobals // The system call number depends on the architecture.
var noReplaceTrap = renameat2Trap(runtime.GOARCH)

func renameat2Trap(arch string) uintptr {
	switch arch {
	case "amd64":
		return 316
	case "386":
		return 353
	case "arm":
		return 382
	case "arm64", "riscv64", "loong64":
		return 276
	case "ppc64", "ppc64le":
		return 357
	case "s390x":
		return 347
	case "mips", "mipsle":
		return 4351
	case "mips64", "mips64le":
		return 5311
	default:
		return 0
	}
}
