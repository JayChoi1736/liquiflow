package budget

import (
	"os"
	"runtime/debug"
)

// GoMemory is the memory limit of the Go runtime with which a gateway for
// 10,000 clients stays below 4 GiB. docs/capacity-10k.md has the calculation.
const GoMemory = 2304 << 20

// LimitGo sets GoMemory as the limit, unless the environment has GOMEMLIMIT.
// The limit is soft: near it, the garbage collector runs more often.
func LimitGo() {
	if os.Getenv("GOMEMLIMIT") == "" {
		debug.SetMemoryLimit(GoMemory)
	}
}
