package rt

import "runtime"

// renameat2(2) with RENAME_NOREPLACE; numbers follow the kernel syscall
// tables. An architecture without a known number selects the link fallback.
const noReplaceFlag = 0x1

func noReplaceSyscall() (uintptr, bool) {
	trap := renameat2Trap(runtime.GOARCH)
	return trap, trap != 0
}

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
