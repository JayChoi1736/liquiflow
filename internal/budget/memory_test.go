package budget

import (
	"runtime/debug"
	"testing"
)

func TestLimitGo(t *testing.T) {
	before := debug.SetMemoryLimit(-1) // reads it
	defer debug.SetMemoryLimit(before)

	t.Setenv("GOMEMLIMIT", "1GiB") // the runtime has read the real one at its start
	LimitGo()
	if got := debug.SetMemoryLimit(-1); got != before {
		t.Errorf("limit %d, want the one of the environment, %d", got, before)
	}
	t.Setenv("GOMEMLIMIT", "")
	LimitGo()
	if got := debug.SetMemoryLimit(-1); got != 2304<<20 {
		t.Errorf("limit %d, want 2304 MiB", got)
	}
}
