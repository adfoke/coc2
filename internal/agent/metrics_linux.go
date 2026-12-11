//go:build linux

package agent

import (
	"io"
	"os"
)

// processMemoryBytes returns the kernel-reported resident set size (VmRSS)
// from /proc/self/statm, falling back to Go's runtime/metrics estimate if
// procfs is unavailable (e.g. a restricted container).
func processMemoryBytes() uint64 {
	f, err := os.Open("/proc/self/statm")
	if err == nil {
		var buf [128]byte
		n, readErr := f.Read(buf[:])
		_ = f.Close()
		if (readErr == nil || readErr == io.EOF) && n > 0 {
			if rss, ok := parseProcStatmRSS(buf[:n], os.Getpagesize()); ok {
				return rss
			}
		}
	}
	return goResidentMemoryBytes()
}
