package agent

import (
	"fmt"
	"math"
	"os"
	"runtime"
	"runtime/debug"
)

const (
	// DefaultMemoryLimitMB is the default soft Go runtime memory limit
	// (GOMEMLIMIT) for the agent process. It keeps idle and post-burst memory
	// compact while leaving enough headroom for file transfer chunks and large
	// task output without GC thrashing.
	DefaultMemoryLimitMB = 24

	// defaultGCPercent lowers Go's default heap growth target (100 -> 50) when
	// GOGC is not explicitly configured by the operator.
	defaultGCPercent = 50

	// defaultMaxProcs caps per-P runtime overhead (mcache, GC mark workers, OS
	// threads) on multi-core hosts when GOMAXPROCS is not explicitly set.
	// runtime.NumCPU() still reports the host's true logical CPU count.
	defaultMaxProcs = 2
)

// RuntimeTuningResult summarizes the Go runtime memory settings applied at
// agent startup.
type RuntimeTuningResult struct {
	MaxProcs           int
	MaxProcsChanged    bool
	GCPercent          int
	GCPercentChanged   bool
	MemoryLimitBytes   int64
	MemoryLimitChanged bool
}

// ConfigureRuntimeMemory applies low-memory Go runtime defaults for the agent
// process while always respecting explicit operator overrides:
//   - GOMAXPROCS env var wins over the default cap (min(NumCPU, 2)).
//   - GOGC env var wins over defaultGCPercent (50).
//   - If memLimitExplicit is true, memLimitMB is applied (0 removes any limit);
//     otherwise GOMEMLIMIT env var wins, falling back to memLimitMB.
func ConfigureRuntimeMemory(memLimitMB int, memLimitExplicit bool) (RuntimeTuningResult, error) {
	if memLimitMB < 0 {
		return RuntimeTuningResult{}, fmt.Errorf("invalid mem-limit-mb %d: must be >= 0", memLimitMB)
	}

	var res RuntimeTuningResult

	if os.Getenv("GOMAXPROCS") == "" {
		want := min(runtime.NumCPU(), defaultMaxProcs)
		if want > 0 && runtime.GOMAXPROCS(0) > want {
			runtime.GOMAXPROCS(want)
			res.MaxProcs = want
			res.MaxProcsChanged = true
		}
	}
	if !res.MaxProcsChanged {
		res.MaxProcs = runtime.GOMAXPROCS(0)
	}

	if os.Getenv("GOGC") == "" {
		debug.SetGCPercent(defaultGCPercent)
		res.GCPercent = defaultGCPercent
		res.GCPercentChanged = true
	}

	if memLimitExplicit {
		if memLimitMB == 0 {
			debug.SetMemoryLimit(math.MaxInt64)
			res.MemoryLimitBytes = math.MaxInt64
			res.MemoryLimitChanged = true
		} else {
			limit := int64(memLimitMB) << 20
			debug.SetMemoryLimit(limit)
			res.MemoryLimitBytes = limit
			res.MemoryLimitChanged = true
		}
	} else if os.Getenv("GOMEMLIMIT") == "" && memLimitMB > 0 {
		limit := int64(memLimitMB) << 20
		debug.SetMemoryLimit(limit)
		res.MemoryLimitBytes = limit
		res.MemoryLimitChanged = true
	}

	return res, nil
}
