package agent

import (
	"runtime"
	"syscall"
	"time"

	"coc2/internal/protocol"
)

func (c *Client) collectMetrics() (protocol.MetricsReport, error) {
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)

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
		ProcessMemoryBytes: mem.Sys,
		RootDiskTotalBytes: total,
		RootDiskFreeBytes:  free,
	}, nil
}
