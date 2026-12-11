package agent

import (
	"fmt"
	"math"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"
	"time"

	"coc2/internal/protocol"
)

func TestCappedBufferBoundedCapacityAndTakeString(t *testing.T) {
	b := &cappedBuffer{limit: maxTaskOutputBytes}
	chunk := []byte(strings.Repeat("x", 32<<10))
	for i := 0; i < 64; i++ { // 2 MiB > 1 MiB limit
		if _, err := b.Write(chunk); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}

	maxAllowedCap := maxTaskOutputBytes + len(truncationMarker)
	if cap(b.buf) > maxAllowedCap {
		t.Fatalf("cappedBuffer over-allocated capacity: got %d, want <= %d", cap(b.buf), maxAllowedCap)
	}

	got := b.takeString()
	if b.buf != nil {
		t.Fatal("takeString must release internal buffer reference")
	}
	wantLen := maxTaskOutputBytes + len(truncationMarker)
	if len(got) != wantLen {
		t.Fatalf("takeString len = %d, want %d", len(got), wantLen)
	}
	if !strings.HasSuffix(got, truncationMarker) {
		t.Fatalf("missing truncation marker suffix")
	}
}

func TestCappedBufferSmallOutputStaysCompact(t *testing.T) {
	b := &cappedBuffer{limit: maxTaskOutputBytes}
	if _, err := b.Write([]byte("ok\n")); err != nil {
		t.Fatalf("write: %v", err)
	}
	if cap(b.buf) > 512 {
		t.Fatalf("small write allocated %d bytes capacity, want <= 512", cap(b.buf))
	}
	if got := b.takeString(); got != "ok\n" {
		t.Fatalf("got %q, want %q", got, "ok\n")
	}

	zero := &cappedBuffer{limit: 0}
	_, _ = zero.Write([]byte("discarded"))
	if got := zero.takeString(); got != "[output truncated]" {
		t.Fatalf("zero-limit truncated got %q, want %q", got, "[output truncated]")
	}
}

func TestPendingResultsRespectsByteBudget(t *testing.T) {
	c := &Client{
		agentID:        "agent-1",
		results:        make(map[string]cachedTaskResult),
		pendingResults: make(map[string]protocol.TaskResult),
	}

	big := strings.Repeat("y", 2<<20)
	base := time.Now().UTC()
	for i := range 8 {
		c.deliverTaskResult(nil, protocol.TaskResult{
			TaskID:      fmt.Sprintf("pending-%02d", i),
			AgentID:     "agent-1",
			Status:      "success",
			Stdout:      big,
			CompletedAt: base.Add(time.Duration(i) * time.Second),
		})
	}

	c.pendingMu.Lock()
	defer c.pendingMu.Unlock()
	total := 0
	for _, r := range c.pendingResults {
		total += resultByteSize(r)
	}
	if total > maxPendingResultBytes {
		t.Fatalf("pendingResults byte size = %d, exceeds cap %d", total, maxPendingResultBytes)
	}
	if _, ok := c.pendingResults["pending-07"]; !ok {
		t.Fatal("most recent pending result must be retained")
	}
	if _, ok := c.pendingResults["pending-00"]; ok {
		t.Fatal("oldest large pending result should have been evicted")
	}
}

func TestPruneCachedResultsReclaimsExpiredEntries(t *testing.T) {
	c := &Client{
		results: map[string]cachedTaskResult{
			"old-big": {
				result:   protocol.TaskResult{TaskID: "old-big", Stdout: strings.Repeat("z", 1<<20)},
				cachedAt: time.Now().Add(-cachedResultTTL - time.Second),
			},
		},
	}

	reclaimed := c.pruneCachedResults()
	if reclaimed < 1<<20 {
		t.Fatalf("reclaimed = %d, want >= 1 MiB", reclaimed)
	}
	c.resultMu.Lock()
	remaining := len(c.results)
	c.resultMu.Unlock()
	if remaining != 0 {
		t.Fatalf("expected all expired results pruned, got %d", remaining)
	}
}

func TestParseProcStatmRSS(t *testing.T) {
	rss, ok := parseProcStatmRSS([]byte("5432 1024 312 10 0 800 0\n"), 4096)
	if !ok || rss != 1024*4096 {
		t.Fatalf("parseProcStatmRSS = (%d, %v), want (%d, true)", rss, ok, 1024*4096)
	}
	if _, ok := parseProcStatmRSS([]byte("onlyonefield\n"), 4096); ok {
		t.Fatal("expected failure on truncated statm")
	}
	if _, ok := parseProcStatmRSS([]byte("10 notanumber\n"), 4096); ok {
		t.Fatal("expected failure on non-numeric statm")
	}
	if _, ok := parseProcStatmRSS([]byte("10 20\n"), 0); ok {
		t.Fatal("expected failure on invalid page size")
	}
}

func TestCollectMetricsReportsResidentMemory(t *testing.T) {
	c := &Client{agentID: "agent-metrics", startedAt: time.Now().Add(-5 * time.Second)}
	m, err := c.collectMetrics()
	if err != nil {
		t.Fatalf("collectMetrics: %v", err)
	}
	if m.ProcessMemoryBytes == 0 {
		t.Fatal("expected non-zero ProcessMemoryBytes")
	}
	if goResidentMemoryBytes() == 0 {
		t.Fatal("expected non-zero goResidentMemoryBytes")
	}
}

func TestConfigureRuntimeMemory(t *testing.T) {
	origProcs := runtime.GOMAXPROCS(0)
	origGOGC := debug.SetGCPercent(-1)
	debug.SetGCPercent(origGOGC)
	origMemLimit := debug.SetMemoryLimit(-1)
	t.Cleanup(func() {
		runtime.GOMAXPROCS(origProcs)
		debug.SetGCPercent(origGOGC)
		debug.SetMemoryLimit(origMemLimit)
	})

	if _, err := ConfigureRuntimeMemory(-1, true); err == nil {
		t.Fatal("negative mem-limit-mb must error")
	}

	// Respect GOMEMLIMIT / GOGC / GOMAXPROCS env vars when flag is not explicit.
	t.Setenv("GOMEMLIMIT", "64MiB")
	t.Setenv("GOGC", "80")
	t.Setenv("GOMAXPROCS", "4")
	res, err := ConfigureRuntimeMemory(DefaultMemoryLimitMB, false)
	if err != nil {
		t.Fatalf("ConfigureRuntimeMemory with env: %v", err)
	}
	if res.MemoryLimitChanged || res.GCPercentChanged || res.MaxProcsChanged {
		t.Fatalf("env overrides should not be overwritten: %+v", res)
	}

	// Explicit -mem-limit-mb=0 removes the limit even when GOMEMLIMIT is set.
	res, err = ConfigureRuntimeMemory(0, true)
	if err != nil {
		t.Fatalf("ConfigureRuntimeMemory explicit 0: %v", err)
	}
	if !res.MemoryLimitChanged || res.MemoryLimitBytes != math.MaxInt64 {
		t.Fatalf("explicit 0 should disable limit: %+v", res)
	}

	// Default policy applies when env vars are unset.
	t.Setenv("GOMEMLIMIT", "")
	t.Setenv("GOGC", "")
	t.Setenv("GOMAXPROCS", "")
	res, err = ConfigureRuntimeMemory(16, false)
	if err != nil {
		t.Fatalf("ConfigureRuntimeMemory defaults: %v", err)
	}
	if !res.GCPercentChanged || res.GCPercent != defaultGCPercent {
		t.Fatalf("expected default GOGC=%d, got %+v", defaultGCPercent, res)
	}
	if !res.MemoryLimitChanged || res.MemoryLimitBytes != 16<<20 {
		t.Fatalf("expected 16 MiB limit, got %+v", res)
	}
	if got := debug.SetMemoryLimit(-1); got != 16<<20 {
		t.Fatalf("runtime memory limit = %d, want %d", got, 16<<20)
	}
}
