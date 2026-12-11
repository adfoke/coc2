package agent

import (
	"runtime"
	rtmetrics "runtime/metrics"
	"strconv"
	"strings"
	"syscall"
	"time"

	"coc2/internal/protocol"
)

func (c *Client) collectMetrics() (protocol.MetricsReport, error) {
	var total uint64
	var free uint64
	var stat syscall.Statfs_t
	if err := syscall.Statfs("/", &stat); err == nil && stat.Bsize > 0 {
		bsize := uint64(stat.Bsize)
		if stat.Blocks > 0 {
			total = uint64(stat.Blocks) * bsize
		}
		if stat.Bavail > 0 {
			free = uint64(stat.Bavail) * bsize
		}
	}

	return protocol.MetricsReport{
		AgentID:            c.agentID,
		Timestamp:          time.Now().UTC(),
		UptimeSecs:         int64(time.Since(c.startedAt).Seconds()),
		CPUCount:           runtime.NumCPU(),
		Goroutines:         runtime.NumGoroutine(),
		ProcessMemoryBytes: processMemoryBytes(),
		RootDiskTotalBytes: total,
		RootDiskFreeBytes:  free,
	}, nil
}

// goResidentMemoryBytes reads Go's non-released runtime memory footprint
// without triggering the stop-the-world pause of runtime.ReadMemStats. Unlike
// MemStats.Sys, it drops once freed heap spans are scavenged back to the OS.
func goResidentMemoryBytes() uint64 {
	samples := [2]rtmetrics.Sample{
		{Name: "/memory/classes/total:bytes"},
		{Name: "/memory/classes/heap/released:bytes"},
	}
	rtmetrics.Read(samples[:])
	if samples[0].Value.Kind() != rtmetrics.KindUint64 {
		return 0
	}
	total := samples[0].Value.Uint64()
	var released uint64
	if samples[1].Value.Kind() == rtmetrics.KindUint64 {
		released = samples[1].Value.Uint64()
	}
	if total <= released {
		return 0
	}
	return total - released
}

// parseProcStatmRSS extracts resident memory in bytes from Linux
// /proc/self/statm ("size resident shared text lib data dt").
func parseProcStatmRSS(data []byte, pageSize int) (uint64, bool) {
	if pageSize <= 0 {
		return 0, false
	}
	fields := strings.Fields(string(data))
	if len(fields) < 2 {
		return 0, false
	}
	pages, err := strconv.ParseUint(fields[1], 10, 64)
	if err != nil {
		return 0, false
	}
	return pages * uint64(pageSize), true
}
