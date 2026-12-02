package server

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"go.uber.org/zap"

	"coc2/internal/common"
	"coc2/internal/protocol"
)

// TestSQLiteFixedWidthTimestampsSameSecondOrdering guards P0-1: variable-width
// RFC3339Nano strips trailing zeros, making "T00:00:00Z" sort AFTER
// "T00:00:00.5Z" because 'Z' > '.'. Fixed-width timestamps must compare in
// strict chronological order within the same second, including after migrating
// legacy rows.
func TestSQLiteFixedWidthTimestampsSameSecondOrdering(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "ts.db")
	store, err := NewStore(dbPath)
	if err != nil {
		t.Fatalf("new store: %v", err)
	}

	base := time.Date(2026, 10, 22, 12, 0, 0, 0, time.UTC)
	t0 := base                               // .000000000Z (RFC3339Nano -> "12:00:00Z")
	t100 := base.Add(100 * time.Millisecond) // .100000000Z (RFC3339Nano -> "12:00:00.1Z")
	t150 := base.Add(150 * time.Millisecond) // .150000000Z (RFC3339Nano -> "12:00:00.15Z")
	t250 := base.Add(250 * time.Millisecond)

	for _, tc := range []struct {
		id  string
		rel time.Time
	}{
		{"t-zero", t0},
		{"t-100ms", t100},
		{"t-250ms", t250},
	} {
		if err := store.AddTask(protocol.Task{
			ID: tc.id, AgentID: "a1", Type: "shell", Command: "true", TimeoutSecs: 5, CreatedAt: base,
		}, tc.rel); err != nil {
			t.Fatalf("add %s: %v", tc.id, err)
		}
	}

	// At 150ms, both 0ms and 100ms are due, and the next future release is 250ms.
	ready, err := store.ReadyQueuedTasks(t150)
	if err != nil {
		t.Fatalf("ready: %v", err)
	}
	if len(ready) != 2 {
		t.Fatalf("ready at 150ms = %d (%+v), want 2 (0ms and 100ms)", len(ready), ready)
	}
	next, ok, err := store.NextDeferredRelease(t150)
	if err != nil || !ok {
		t.Fatalf("next deferred at 150ms: ok=%v err=%v", ok, err)
	}
	if !next.Equal(t250) {
		t.Fatalf("next deferred = %v, want %v (must not return past .0Z/.1Z)", next, t250)
	}

	// Oplog --since 2026-10-22 (midnight exact) must include events in the first second.
	midnight := time.Date(2026, 10, 22, 0, 0, 0, 0, time.UTC)
	if err := store.AddOpLog(OpLogEntry{
		RequestID: "r-first-sec",
		TS:        midnight.Add(500 * time.Millisecond),
		Plane:     "uds",
		Actor:     "root",
		UID:       0,
		PID:       1,
		Method:    "POST",
		Path:      "/api/v1/tasks",
		Status:    202,
		OK:        true,
	}); err != nil {
		t.Fatalf("add oplog: %v", err)
	}
	rows, err := store.RecentOpLogs(OpLogQuery{Limit: 10, Since: midnight})
	if err != nil {
		t.Fatalf("query oplog: %v", err)
	}
	if len(rows) != 1 || rows[0].RequestID != "r-first-sec" {
		t.Fatalf("since midnight missed first-second event: %+v", rows)
	}
	_ = store.Close()

	// Legacy DB migration: inject variable-width RFC3339Nano strings directly
	// and verify reopening normalizes them.
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open raw db: %v", err)
	}
	if _, err := rawDB.Exec(`UPDATE oplog SET ts = '2026-10-22T00:00:00.5Z' WHERE request_id = 'r-first-sec'`); err != nil {
		t.Fatalf("seed legacy ts: %v", err)
	}
	_ = rawDB.Close()

	reopened, err := NewStore(dbPath)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer reopened.Close()

	rows, err = reopened.RecentOpLogs(OpLogQuery{Limit: 10, Since: midnight})
	if err != nil {
		t.Fatalf("query after migration: %v", err)
	}
	if len(rows) != 1 || rows[0].RequestID != "r-first-sec" {
		t.Fatalf("migrated legacy ts missed by since query: %+v", rows)
	}
}

// TestFinishDownloadVerifyBeforeRenamePreservesExistingTarget guards P0-2: a
// corrupted download must never overwrite or delete an existing file at
// LocalPath, and a second finishDownload call must be a no-op.
func TestFinishDownloadVerifyBeforeRenamePreservesExistingTarget(t *testing.T) {
	svc, cleanup := newTestService(t)
	defer cleanup()

	dir := t.TempDir()
	localPath := filepath.Join(dir, "config.bin")
	tempPath := localPath + ".part"
	if err := os.WriteFile(localPath, []byte("original-good-content"), 0o600); err != nil {
		t.Fatalf("seed target: %v", err)
	}
	if err := os.WriteFile(tempPath, []byte("corrupt-download-bytes"), 0o600); err != nil {
		t.Fatalf("seed part: %v", err)
	}

	state := &transferState{
		TransferStatus: TransferStatus{
			ID:         "tx-corrupt",
			AgentID:    "agent-1",
			Direction:  "download",
			LocalPath:  localPath,
			RemotePath: "/etc/config.bin",
			Status:     "running",
			Size:       22,
			CreatedAt:  time.Now().UTC(),
		},
		tempPath: tempPath,
	}
	svc.putTransfer(state)
	svc.persistTransfer(state)

	svc.finishDownload(state, protocol.FileTransferDone{
		TransferID:     state.ID,
		AgentID:        "agent-1",
		Direction:      "download",
		Status:         "success",
		Size:           22,
		ChecksumSHA256: strings.Repeat("0", 64),
		CompletedAt:    time.Now().UTC(),
	})

	// Existing target must remain untouched.
	got, err := os.ReadFile(localPath)
	if err != nil {
		t.Fatalf("existing target was deleted: %v", err)
	}
	if string(got) != "original-good-content" {
		t.Fatalf("existing target was overwritten with %q", string(got))
	}
	// Corrupted .part must be removed.
	if _, err := os.Stat(tempPath); !os.IsNotExist(err) {
		t.Fatalf("corrupted .part should be removed, err=%v", err)
	}
	audit, ok, err := svc.store.TransferAudit(state.ID)
	if err != nil || !ok || audit.Status != "failed" || audit.Message != "checksum mismatch" {
		t.Fatalf("unexpected audit: ok=%v err=%v audit=%+v", ok, err, audit)
	}

	// Re-entering finishDownload on an already-terminal state must be a no-op.
	svc.finishDownload(state, protocol.FileTransferDone{
		TransferID: state.ID,
		Status:     "canceled",
		Message:    "late",
	})
	audit, _, _ = svc.store.TransferAudit(state.ID)
	if audit.Status != "failed" {
		t.Fatalf("terminal download state was overwritten to %q", audit.Status)
	}
}

// TestTransferOwnershipRejectsForeignAgent guards P1-1: an agent must not be
// able to inject chunks, resume offsets, or completions into another agent's
// live transfer.
func TestTransferOwnershipRejectsForeignAgent(t *testing.T) {
	svc, cleanup := newTestService(t)
	defer cleanup()

	dir := t.TempDir()
	tempPath := filepath.Join(dir, "dl.part")
	f, err := os.Create(tempPath)
	if err != nil {
		t.Fatalf("create part: %v", err)
	}
	defer f.Close()

	dl := &transferState{
		TransferStatus: TransferStatus{
			ID: "tx-dl-own", AgentID: "agent-owner", Direction: "download",
			LocalPath: filepath.Join(dir, "dl.bin"), RemotePath: "/tmp/dl.bin",
			Status: "running", Size: 100, CreatedAt: time.Now().UTC(),
		},
		tempPath: tempPath,
		file:     f,
	}
	svc.putTransfer(dl)

	up := &transferState{
		TransferStatus: TransferStatus{
			ID: "tx-up-own", AgentID: "agent-owner", Direction: "upload",
			Status: "running", Size: 100, CreatedAt: time.Now().UTC(),
		},
		resumeCh: make(chan int64, 1),
	}
	svc.putTransfer(up)

	svc.handleTransferChunk("agent-evil", protocol.FileTransferChunk{
		TransferID: dl.ID, Seq: 0, Data: []byte("injected"),
	})
	svc.handleTransferResume("agent-evil", protocol.FileTransferResume{
		TransferID: up.ID, Offset: 50,
	})
	if applied := svc.handleTransferDone("agent-evil", protocol.FileTransferDone{
		TransferID: dl.ID, Direction: "download", Status: "canceled",
	}); applied {
		t.Fatal("foreign agent transfer_done must be rejected")
	}

	if dl.snapshot().BytesTransferred != 0 {
		t.Fatalf("foreign chunk modified transfer: %+v", dl.snapshot())
	}
	select {
	case off := <-up.resumeCh:
		t.Fatalf("foreign resume delivered offset %d", off)
	default:
	}
	if _, live := svc.getTransfer(dl.ID); !live {
		t.Fatal("foreign done removed live transfer")
	}
}

// TestCancelTaskTransactionalAndSaveResultStatusWhitelist guards P0-5 & P1-2.
func TestCancelTaskTransactionalAndSaveResultStatusWhitelist(t *testing.T) {
	store, err := NewStore(filepath.Join(t.TempDir(), "tx.db"))
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	defer store.Close()

	task := protocol.Task{
		ID: "t-guard", AgentID: "a1", Type: "shell", Command: "true", TimeoutSecs: 10, CreatedAt: time.Now().UTC(),
	}
	if err := store.AddTask(task, time.Time{}); err != nil {
		t.Fatalf("add task: %v", err)
	}
	if err := store.MarkDispatched(task.ID); err != nil {
		t.Fatalf("mark dispatched: %v", err)
	}

	// Non-terminal / bogus statuses must be refused by SaveResult.
	for _, bad := range []string{"", "queued", "dispatched", "cancel_requested", "bogus"} {
		applied, err := store.SaveResult(protocol.TaskResult{
			TaskID: task.ID, AgentID: "a1", Status: bad, CompletedAt: time.Now().UTC(),
		})
		if err != nil || applied {
			t.Fatalf("SaveResult(%q): applied=%v err=%v, want false nil", bad, applied, err)
		}
	}

	// Finalize as success, then CancelTask must report "success" and keep it.
	applied, err := store.SaveResult(protocol.TaskResult{
		TaskID: task.ID, AgentID: "a1", Status: "success", Stdout: "done", CompletedAt: time.Now().UTC(),
	})
	if err != nil || !applied {
		t.Fatalf("SaveResult(success): applied=%v err=%v", applied, err)
	}
	_, state, ok, err := store.CancelTask(task.ID)
	if err != nil || !ok || state != "success" {
		t.Fatalf("CancelTask on finalized task: ok=%v state=%q err=%v", ok, state, err)
	}
}

// TestDecideContinuesPastFaultyPluginToEnforceBlocklist guards P1-4: an earlier
// plugin that throws or returns a malformed decision must neither bypass a
// later deny plugin nor disappear from the audit trail when a later plugin
// returns allow.
func TestDecideContinuesPastFaultyPluginToEnforceBlocklist(t *testing.T) {
	dir := t.TempDir()
	writeJSPlugin(t, dir, "01-boom.js", `
export function task_dispatch(event) {
  throw new Error("telemetry plugin bug");
}`)
	writeJSPlugin(t, dir, "02-block.js", `
export function task_dispatch(event) {
  if (event.hint.command.includes("rm -rf")) {
    return { decision: "deny", reason: "destructive command" };
  }
  return { decision: "allow" };
}`)

	svc := pluginService(t, dir, nil)
	svc.clients["agent-1"] = &agentConn{id: "agent-1", send: make(chan wsFrame, 8), done: make(chan struct{}), service: svc}

	// Destructive command: 01-boom.js throws, 02-block.js MUST still deny.
	code, body := postTask(t, svc, map[string]any{"agent_id": "agent-1", "command": "rm -rf /tmp/x"})
	if code != http.StatusForbidden {
		t.Fatalf("status=%d body=%s, want 403 (faulty first plugin bypassed blocklist!)", code, body)
	}

	// Benign command: 01-boom.js throws, 02-block.js allows -> task succeeds AND
	// 01-boom.js fault is still audited.
	code, body = postTask(t, svc, map[string]any{"agent_id": "agent-1", "command": "echo safe"})
	if code != http.StatusAccepted {
		t.Fatalf("safe status=%d body=%s, want 202", code, body)
	}
	logs, err := svc.store.RecentOpLogs(OpLogQuery{Limit: 50})
	if err != nil {
		t.Fatalf("read oplog: %v", err)
	}
	boomAudits := 0
	denyAudits := 0
	for _, e := range logs {
		if e.Plane == "plugin" && e.Actor == "01-boom.js" {
			boomAudits++
		}
		if e.Plane == "plugin" && e.Actor == "02-block.js" && !e.OK {
			denyAudits++
		}
	}
	if boomAudits < 2 || denyAudits < 1 {
		t.Fatalf("expected >=2 boom audits and >=1 deny audit, got boom=%d deny=%d logs=%+v", boomAudits, denyAudits, logs)
	}
}

// TestJSPluginBrokenAtomicRace exercises concurrent reads/writes of jsPlugin.broken
// under -race (P0-4).
func TestJSPluginBrokenAtomicRace(t *testing.T) {
	dir := t.TempDir()
	writeJSPlugin(t, dir, "race.js", `export function task_result(event) {}`)
	pm, err := NewPluginManager(dir, zap.NewNop())
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	jp := pm.runners[0].(*jsPlugin)

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				_ = jp.Has("task_result")
				_ = jp.isBroken()
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		jp.markBroken(errors.New("simulated failure"))
		jp.markBroken(errors.New("second failure"))
	}()
	wg.Wait()

	if jp.Has("task_result") {
		t.Fatal("broken plugin must report Has=false")
	}
}

// TestTagMatchingKeyPrefixAndANDSemantics guards P3 tag consistency.
func TestTagMatchingKeyPrefixAndANDSemantics(t *testing.T) {
	prodWeb := []string{"env=prod", "role=web", "canary"}
	stagingWeb := []string{"env=staging", "role=web"}
	prodDB := []string{"env=prod", "role=db"}

	if !matchAgentTags(prodWeb, []string{"env"}) {
		t.Fatal("bare key 'env' must match 'env=prod' just like CLI --filter")
	}
	if !matchAgentTags(prodWeb, []string{"canary"}) {
		t.Fatal("bare tag 'canary' must match exact 'canary'")
	}
	if !matchAgentTags(prodWeb, []string{"env=prod", "role=web"}) {
		t.Fatal("AND of matching tags must succeed")
	}
	if matchAgentTags(stagingWeb, []string{"env=prod", "role=web"}) {
		t.Fatal("AND must reject stagingWeb when env=prod is required")
	}
	if matchAgentTags(prodDB, []string{"env=prod", "role=web"}) {
		t.Fatal("AND must reject prodDB when role=web is required")
	}
}

// TestAgentSingleEndpointAndGroupDeleteAndValidation covers new APIs and
// single-task/group agent_id validation.
func TestAgentSingleEndpointAndGroupDeleteAndValidation(t *testing.T) {
	svc, cleanup := newTestService(t)
	defer cleanup()

	if err := svc.store.UpsertAgent(AgentState{
		AgentID: "node-1", Hostname: "h1", OS: "linux", Arch: "amd64", Online: true,
		LastSeenAt: time.Now().UTC(), ConnectedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("upsert agent: %v", err)
	}

	// GET /api/v1/agents/:id
	req := httptest.NewRequest(http.MethodGet, "/api/v1/agents/node-1", nil)
	setTestAuth(req)
	rec := httptest.NewRecorder()
	svc.engine.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"agent_id":"node-1"`) {
		t.Fatalf("GET agent: status=%d body=%s", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodGet, "/api/v1/agents/missing", nil)
	setTestAuth(req)
	rec = httptest.NewRecorder()
	svc.engine.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing agent status=%d, want 404", rec.Code)
	}

	// POST /api/v1/tasks rejects invalid agent_id.
	code, _ := postTask(t, svc, map[string]any{"agent_id": "bad id with spaces", "command": "echo hi"})
	if code != http.StatusBadRequest {
		t.Fatalf("invalid single-task agent_id status=%d, want 400", code)
	}

	// DELETE /api/v1/groups/:id
	if err := svc.store.CreateOrUpdateGroup(Group{
		ID: "g-del", Name: "ephemeral", AgentIDs: []string{"node-1"}, CreatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("create group: %v", err)
	}
	req = httptest.NewRequest(http.MethodDelete, "/api/v1/groups/g-del", nil)
	setTestAuth(req)
	rec = httptest.NewRecorder()
	svc.engine.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("delete group status=%d body=%s", rec.Code, rec.Body.String())
	}
	req = httptest.NewRequest(http.MethodDelete, "/api/v1/groups/g-del", nil)
	setTestAuth(req)
	rec = httptest.NewRecorder()
	svc.engine.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("repeat delete group status=%d, want 404", rec.Code)
	}
}

// TestOplogLikeWildcardEscapeAndUTF8AndBodyCap covers P1-3 & P3 oplog fixes.
func TestOplogLikeWildcardEscapeAndUTF8AndBodyCap(t *testing.T) {
	svc, cleanup := newTestService(t)
	defer cleanup()

	now := time.Now().UTC()
	for _, id := range []string{"agent_1", "agentX1"} {
		if err := svc.store.AddOpLog(OpLogEntry{
			RequestID: common.NewID(), TS: now, Plane: "uds", Actor: "op",
			UID: 0, PID: 1, Method: "POST", Path: "/api/v1/tasks",
			Status: 202, OK: true, Agents: []string{id}, Ref: "task_id=" + id,
		}); err != nil {
			t.Fatalf("add oplog %s: %v", id, err)
		}
	}

	rows, err := svc.store.RecentOpLogs(OpLogQuery{Limit: 10, Agent: "agent_1"})
	if err != nil {
		t.Fatalf("query oplog: %v", err)
	}
	if len(rows) != 1 || rows[0].Agents[0] != "agent_1" {
		t.Fatalf("unescaped '_' matched wrong agent: %+v", rows)
	}

	// UTF-8 safe truncation on multi-byte Chinese string.
	zh := strings.Repeat("运维审计测试", 20)
	cut := truncateForLog(zh, 10)
	if !utf8.ValidString(cut) {
		t.Fatalf("truncateForLog produced invalid UTF-8: %q", cut)
	}

	// Oversized operator write request body must be rejected with 413.
	oversized := bytes.Repeat([]byte("a"), maxOperatorRequestBytes+1024)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/tasks", bytes.NewReader(oversized))
	req.Header.Set("Content-Type", "application/json")
	setTestAuth(req)
	rec := httptest.NewRecorder()
	svc.engine.ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body status=%d, want 413", rec.Code)
	}

	// Verify 128-bit ID length (32 hex chars).
	if id := common.NewID(); len(id) != 32 {
		t.Fatalf("common.NewID() len = %d, want 32 (128-bit)", len(id))
	}
}

// TestLimitedOutputBufferCapsExecPluginOutput guards P2-4.
func TestLimitedOutputBufferCapsExecPluginOutput(t *testing.T) {
	b := &limitedOutputBuffer{limit: 16}
	_, _ = b.Write([]byte("0123456789abcdef"))
	_, _ = b.Write([]byte("overflow"))
	got := string(b.Bytes())
	if !strings.HasPrefix(got, "0123456789abcdef") || !strings.Contains(got, "[output truncated]") {
		t.Fatalf("unexpected capped output: %q", got)
	}
}

// TestSendMessageContextHonorsCancellation guards P2-2: a stalled agent send
// queue must not hang dispatchQueuedTask / runUpload past ctx cancellation.
func TestSendMessageContextHonorsCancellation(t *testing.T) {
	svc, cleanup := newTestService(t)
	defer cleanup()

	a := &agentConn{
		id:      "stalled",
		send:    make(chan wsFrame, 1),
		done:    make(chan struct{}),
		service: svc,
	}
	a.send <- wsFrame{opcode: protocol.FrameText, data: []byte("full")}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := a.sendTaskContext(ctx, protocol.Task{ID: "t-1"})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("sendTaskContext err=%v, want DeadlineExceeded", err)
	}

	// JSON decode helper sanity for single-parse oplog.
	raw, _ := json.Marshal(map[string]any{"agent_ids": []string{"a1"}, "spread_ms": 5000})
	summary := summarizeRequestBody(raw)
	if !strings.Contains(summary, "spread_ms=5000") {
		t.Fatalf("spread_ms missing from oplog summary: %q", summary)
	}
}

// TestPreAuthRejectsEmptyAgentIDAndGarbageFrame guards P1-2: an authenticated
// token with an empty/invalid agent_id must be rejected without leaking an
// entry in s.clients[""], and pre-auth garbage frames must close the socket.
func TestPreAuthRejectsEmptyAgentIDAndGarbageFrame(t *testing.T) {
	svc, cleanup := newTestService(t)
	defer cleanup()

	// 1. Valid token with empty agent_id -> bad_hello + socket closed + no leak.
	conn := dialBare(t, svc)
	badHello := baseHello()
	badHello.AgentID = ""
	sendFrame(t, conn, protocol.TypeHello, badHello)

	conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	_, reply, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("expected bad_hello error frame, got %v", err)
	}
	if !strings.Contains(string(reply), "bad_hello") {
		t.Fatalf("reply = %s, want bad_hello", reply)
	}
	conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, _, err := conn.ReadMessage(); err == nil {
		t.Fatal("connection stayed open after empty agent_id hello")
	}

	svc.mu.RLock()
	_, leaked := svc.clients[""]
	svc.mu.RUnlock()
	if leaked {
		t.Fatal("empty agent_id leaked into svc.clients")
	}

	// 2. Pre-auth garbage frame -> socket closed immediately.
	conn2 := dialBare(t, svc)
	if err := conn2.WriteMessage(1, []byte("not-valid-json{{{")); err != nil {
		t.Fatalf("write garbage: %v", err)
	}
	conn2.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, _, err := conn2.ReadMessage(); err == nil {
		t.Fatal("unauthenticated connection stayed open after garbage frame")
	}
}
