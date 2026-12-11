// Package agent implements the CoC2 agent: a long-lived client that connects
// back to the server, executes shell tasks, reports heartbeat and metrics, and
// handles file transfers.
package agent

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"

	"github.com/gorilla/websocket"
	"go.uber.org/zap"

	"coc2/internal/common"
	"coc2/internal/protocol"
)

const (
	// maxTaskOutputBytes and maxConcurrentTasks are the operator-visible task
	// limits; they live in internal/common because `coc2 schema` publishes
	// them, and the published number must be the enforced one.
	maxTaskOutputBytes = common.MaxTaskOutputBytes
	maxConcurrentTasks = common.MaxConcurrentTasks

	maxCachedResults      = 64
	maxCachedResultBytes  = 4 << 20
	maxPendingResultBytes = 4 << 20
	cachedResultTTL       = 5 * time.Minute

	// maxRetainedIOBufBytes caps how large a reusable WebSocket read/write
	// scratch buffer stays across idle periods. Larger buffers are reused while
	// transfers are active and released once idle.
	maxRetainedIOBufBytes = 64 << 10

	// freeOSMemoryThreshold and freeOSMemoryCooldown bound proactive
	// debug.FreeOSMemory calls after large tasks, transfers, or bulk cache
	// evictions so RSS drops back quickly without thrashing GC.
	freeOSMemoryThreshold = 512 << 10
	freeOSMemoryCooldown  = 15 * time.Second

	truncationMarker = "\n[output truncated]"

	// taskWaitDelay bounds how long cmd.Wait waits for stdout/stderr pipes to
	// reach EOF after the task process exits or its process group is killed.
	// Without it, a child that escapes the group via setsid and inherits the
	// pipes hangs cmd.Wait forever and leaks a concurrency slot.
	taskWaitDelay = 2 * time.Second

	// maxInboundFrameBytes bounds a single frame from the server. The server
	// already caps what it sends; this is the agent's own defence so a
	// hostile or buggy peer cannot make it allocate without limit. It matches
	// the server's own SetReadLimit.
	maxInboundFrameBytes = 16 << 20

	// agentWriteTimeout bounds one websocket write. Generous enough for a
	// 256 KiB chunk over a slow link, short enough that a dead peer cannot
	// hold writeMu indefinitely.
	agentWriteTimeout = 30 * time.Second

	// shutdownGrace bounds how long Run waits for in-flight tasks to tear
	// their process groups down once the context is cancelled. Those tasks
	// derive from the same context, so cancelling has already asked them to
	// kill; the wait only covers delivering the signal. Exiting the process
	// first would orphan their children, which is exactly what the
	// process-group kill exists to prevent.
	shutdownGrace = 5 * time.Second
)

// errTooManyTasks is reported back for a dispatch that arrived while
// maxConcurrentTasks were already running.
var errTooManyTasks = errors.New("agent is already running the maximum number of tasks")

type Client struct {
	cfg       Config
	logger    *zap.Logger
	host      common.HostInfo
	agentID   string
	startedAt time.Time
	dialer    *websocket.Dialer
	writeMu   sync.Mutex
	writeBuf  []byte
	connMu    sync.RWMutex
	// activeConn is the live authenticated WebSocket session (nil while
	// disconnected). Task goroutines deliver their results through it rather
	// than through a stale connection captured at dispatch time.
	activeConn *websocket.Conn
	// binaryOut flips once hello_ack arrives as a binary frame, proving the
	// server completed the protobuf negotiation; every message after it is
	// sent protobuf-encoded. Reads always accept both framings by opcode.
	binaryOut atomic.Bool
	// sessionEstablished flips to true on hello_ack so Run resets reconnect
	// backoff after a healthy session instead of staying pinned at MaxBackoff.
	sessionEstablished atomic.Bool
	taskMu             sync.Mutex
	running            map[string]context.CancelFunc
	// taskWG tracks the task goroutines so shutdown can wait for them to
	// finish killing their process groups instead of exiting on top of them.
	taskWG   sync.WaitGroup
	resultMu sync.Mutex
	results  map[string]cachedTaskResult
	// pendingResults holds completed task results that could not yet be sent
	// (e.g. a task finished while the link was reconnecting) and are flushed
	// right after hello_ack on the next session.
	pendingMu       sync.Mutex
	pendingResults  map[string]protocol.TaskResult
	uploadMu        sync.Mutex
	uploads         map[string]*uploadState
	activeUploads   atomic.Int32
	downloadMu      sync.Mutex
	activeDownloads atomic.Int32
	// downloads holds the cancel func of every in-flight sendFile pump so a
	// server-initiated file_transfer_cancel can stop an agent->server push.
	downloads map[string]context.CancelFunc

	lastFreeOSUnixNano atomic.Int64
}

type cachedTaskResult struct {
	result   protocol.TaskResult
	cachedAt time.Time
}

type uploadState struct {
	remotePath string
	tempPath   string
	file       *os.File
	size       int64
	received   int64

	assembler      *common.ChunkAssembler
	expectedChunks int
}

type cappedBuffer struct {
	buf       []byte
	limit     int
	truncated bool
}

func New(cfg Config, logger *zap.Logger) (*Client, error) {
	if cfg.ServerURL == "" {
		return nil, errors.New("server url is required")
	}
	if cfg.Token == "" {
		return nil, errors.New("token is required")
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = 30 * time.Second
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = 30 * time.Second
	}

	if !strings.HasPrefix(cfg.ServerURL, "wss://") {
		logger.Warn("agent is connecting over an unencrypted websocket; the token and all traffic are sent in plaintext. Use a wss:// server URL with TLS for production.")
	}

	host := common.CollectHostInfo()
	agentID := cfg.AgentID
	if agentID == "" {
		agentID = host.Hostname
		if agentID == "" {
			agentID = common.NewID()
		}
	}

	tlsCfg, err := buildClientTLSConfig(cfg)
	if err != nil {
		return nil, err
	}

	return &Client{
		cfg:       cfg,
		logger:    logger,
		host:      host,
		agentID:   agentID,
		startedAt: time.Now(),
		dialer: &websocket.Dialer{
			Proxy:            http.ProxyFromEnvironment,
			HandshakeTimeout: 10 * time.Second,
			TLSClientConfig:  tlsCfg,
			ReadBufferSize:   4096,
			WriteBufferSize:  4096,
			WriteBufferPool:  &sync.Pool{},
		},
		running:        make(map[string]context.CancelFunc),
		results:        make(map[string]cachedTaskResult),
		pendingResults: make(map[string]protocol.TaskResult),
		uploads:        make(map[string]*uploadState),
		downloads:      make(map[string]context.CancelFunc),
	}, nil
}

func (c *Client) Run(ctx context.Context) error {
	backoff := time.Second

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		c.sessionEstablished.Store(false)
		err := c.runOnce(ctx)
		if ctx.Err() != nil {
			// Shutting down: let the task goroutines finish killing their
			// process groups before this process disappears from under them.
			c.waitRunningTasks(shutdownGrace)
			return ctx.Err()
		}
		if err != nil {
			c.logger.Warn("agent session ended", zap.Error(err))
		}
		if c.sessionEstablished.Load() {
			// A healthy session completed hello_ack: reset backoff so a brief
			// glitch after days of uptime reconnects promptly.
			backoff = time.Second
		}

		sleep := backoff + time.Duration(rand.IntN(500))*time.Millisecond
		timer := time.NewTimer(sleep)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}

		backoff *= 2
		if backoff > c.cfg.MaxBackoff {
			backoff = c.cfg.MaxBackoff
		}
	}
}

func (c *Client) runOnce(ctx context.Context) error {
	conn, _, err := c.dialer.DialContext(ctx, c.cfg.ServerURL, nil)
	if err != nil {
		return err
	}
	sessionCtx, sessionCancel := context.WithCancel(ctx)
	defer func() {
		sessionCancel()
		c.clearActiveConn(conn)
		c.cleanupSessionUploads()
		_ = conn.Close()
	}()

	// Mirror the server's read limit: a single frame larger than this is a
	// protocol violation, not something to buffer.
	conn.SetReadLimit(maxInboundFrameBytes)

	// Bound read liveness so silent half-open TCP blackholes fail over in
	// ~3x heartbeat instead of waiting on OS TCP retransmission timeout (~15m).
	readTimeout := max(3*c.cfg.HeartbeatInterval, 90*time.Second)
	_ = conn.SetReadDeadline(time.Now().Add(readTimeout))
	conn.SetPingHandler(func(appData string) error {
		_ = conn.SetReadDeadline(time.Now().Add(readTimeout))
		return conn.WriteControl(websocket.PongMessage, []byte(appData), time.Now().Add(agentWriteTimeout))
	})

	// Closing the socket when ctx is cancelled unblocks ReadMessage so SIGTERM
	// unwinds runOnce cleanly instead of leaving a zombie session.
	stopWatch := make(chan struct{})
	defer close(stopWatch)
	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-stopWatch:
		}
	}()

	// Fresh connection: fall back to legacy framing until the peer proves
	// protobuf support, then upgrade mid-session at hello_ack.
	c.binaryOut.Store(false)

	if err := c.send(conn, protocol.TypeHello, protocol.AgentHello{
		AgentID:      c.agentID,
		Token:        c.cfg.Token,
		Hostname:     c.host.Hostname,
		OS:           c.host.OS,
		Arch:         c.host.Arch,
		IPAddrs:      c.host.IPAddrs,
		Tags:         c.cfg.Tags,
		Fingerprint:  c.host.Fingerprint,
		Version:      common.Version,
		ConnectedAt:  time.Now().UTC(),
		ProtoVersion: protocol.BinaryWireVersion,
	}); err != nil {
		return err
	}

	heartbeatDone := make(chan struct{})
	go c.heartbeatLoop(sessionCtx, conn, heartbeatDone)
	defer close(heartbeatDone)

	var readBuf bytes.Buffer
	for {
		opcode, raw, err := readFrame(conn, &readBuf)
		if err != nil {
			return err
		}
		_ = conn.SetReadDeadline(time.Now().Add(readTimeout))
		in, err := protocol.DecodeFrameBorrowed(opcode, raw)
		if err != nil {
			c.logger.Warn("bad frame", zap.Int("opcode", opcode), zap.Error(err))
			if readBuf.Cap() > maxRetainedIOBufBytes && c.activeUploads.Load() == 0 {
				readBuf = bytes.Buffer{}
			}
			continue
		}

		err = c.dispatchFrame(ctx, sessionCtx, conn, in)
		if readBuf.Cap() > maxRetainedIOBufBytes && c.activeUploads.Load() == 0 {
			readBuf = bytes.Buffer{}
		}
		if err != nil {
			return err
		}
	}
}

// readFrame reads one complete WebSocket message into buf, reusing its backing
// array across frames to avoid io.ReadAll's repeated slice-doubling churn on
// large file chunks.
func readFrame(conn *websocket.Conn, buf *bytes.Buffer) (int, []byte, error) {
	opcode, r, err := conn.NextReader()
	if err != nil {
		return 0, nil, err
	}
	buf.Reset()
	if _, err := buf.ReadFrom(r); err != nil {
		return 0, nil, err
	}
	return opcode, buf.Bytes(), nil
}

func (c *Client) dispatchFrame(ctx, sessionCtx context.Context, conn *websocket.Conn, in protocol.Inbound) error {
	switch in.MsgType {
	case protocol.TypeHelloAck:
		ack, err := protocol.PayloadOf[protocol.HelloAck](in)
		if err != nil {
			return err
		}
		// The server switches its own outbound at hello regardless of
		// what the agent advertised; mirror that decision from the
		// frame we just received so a mismatch is self-healing.
		c.binaryOut.Store(in.Opcode == protocol.FrameBinary)
		c.sessionEstablished.Store(true)
		c.setActiveConn(conn)
		c.flushPendingResults(conn)
		c.logger.Info("connected",
			zap.String("agent_id", ack.AgentID),
			zap.Int("pending", len(ack.PendingTasks)),
			zap.String("wire", wireName(in.Opcode)))
	case protocol.TypeTaskDispatch:
		task, err := protocol.PayloadOf[protocol.Task](in)
		if err != nil {
			return err
		}
		if err := c.ackTask(conn, task.ID); err != nil {
			return err
		}
		if result, ok := c.cachedResult(task.ID); ok {
			if err := c.send(conn, protocol.TypeTaskResult, result); err != nil {
				return err
			}
			return nil
		}
		if c.taskRunning(task.ID) {
			return nil
		}
		if !c.startTask(ctx, conn, task) {
			// Refusing silently would leave the server waiting for a
			// result that never comes; report why instead.
			result := protocol.TaskResult{
				TaskID:      task.ID,
				AgentID:     c.agentID,
				Status:      "failed",
				ExitCode:    -1,
				Stderr:      errTooManyTasks.Error(),
				CompletedAt: time.Now().UTC(),
			}
			c.cacheResult(result)
			if err := c.send(conn, protocol.TypeTaskResult, result); err != nil {
				return err
			}
		}
	case protocol.TypeTaskCancel:
		cancelMsg, err := protocol.PayloadOf[protocol.TaskCancel](in)
		if err != nil {
			return err
		}
		c.cancelTask(cancelMsg.TaskID)
	case protocol.TypeFileTransferStart:
		start, err := protocol.PayloadOf[protocol.FileTransferStart](in)
		if err != nil {
			return err
		}
		c.handleTransferStart(sessionCtx, conn, start)
	case protocol.TypeFileTransferChunk:
		chunk, err := protocol.PayloadOf[protocol.FileTransferChunk](in)
		if err != nil {
			return err
		}
		c.handleTransferChunk(conn, chunk)
	case protocol.TypeFileTransferCancel:
		cancelMsg, err := protocol.PayloadOf[protocol.FileTransferCancel](in)
		if err != nil {
			return err
		}
		c.handleTransferCancel(conn, cancelMsg)
	case protocol.TypeFileTransferDone:
		done, err := protocol.PayloadOf[protocol.FileTransferDone](in)
		if err != nil {
			return err
		}
		c.handleTransferDone(conn, done)
	case protocol.TypeError:
		msg, err := protocol.PayloadOf[protocol.ErrorMessage](in)
		if err != nil {
			return err
		}
		return fmt.Errorf("%s: %s", msg.Code, msg.Message)
	}
	return nil
}

func (c *Client) heartbeatLoop(ctx context.Context, conn *websocket.Conn, done <-chan struct{}) {
	ticker := time.NewTicker(c.cfg.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-done:
			return
		case <-ticker.C:
			if reclaimed := c.pruneCachedResults(); reclaimed >= freeOSMemoryThreshold {
				c.maybeReleaseOSMemory()
			}
			_ = c.send(conn, protocol.TypeHeartbeat, protocol.Heartbeat{
				AgentID:   c.agentID,
				Timestamp: time.Now().UTC(),
			})
			if metrics, err := c.collectMetrics(); err == nil {
				_ = c.send(conn, protocol.TypeMetricsReport, metrics)
			}
		}
	}
}

// taskAdmission is the outcome of trying to reserve a slot for a dispatch.
type taskAdmission int

const (
	// taskReserved: the caller owns a slot and must run the task.
	taskReserved taskAdmission = iota
	// taskDuplicate: this task id is already running; the dispatch is a
	// retransmission and must be ignored, not answered.
	taskDuplicate
	// taskAtCapacity: maxConcurrentTasks are already running.
	taskAtCapacity
)

// tryReserveTask claims a concurrency slot for task under taskMu. It reports
// why admission was refused so the caller can distinguish a retransmission
// from genuine overload. On success the returned cancel func is already
// registered, so unregisterTask is the only cleanup needed.
func (c *Client) tryReserveTask(task protocol.Task, cancel context.CancelFunc) taskAdmission {
	c.taskMu.Lock()
	defer c.taskMu.Unlock()

	if _, running := c.running[task.ID]; running {
		return taskDuplicate
	}
	if len(c.running) >= maxConcurrentTasks {
		return taskAtCapacity
	}
	c.running[task.ID] = cancel
	return taskReserved
}

// startTask launches a task unless the concurrency cap is already reached. It
// reports whether the task was started; a false return means the caller must
// answer the dispatch itself.
func (c *Client) startTask(ctx context.Context, conn *websocket.Conn, task protocol.Task) bool {
	timeoutSecs := task.TimeoutSecs
	if timeoutSecs <= 0 {
		timeoutSecs = 60
	}
	runCtx, cancel := context.WithTimeout(ctx, time.Duration(timeoutSecs)*time.Second)

	if admission := c.tryReserveTask(task, cancel); admission != taskReserved {
		cancel()
		if admission == taskAtCapacity {
			c.logger.Warn("task refused: concurrency limit reached",
				zap.String("task_id", task.ID), zap.Int("limit", maxConcurrentTasks))
			return false
		}
		// Duplicate: the running copy already owns the slot. Nothing to do.
		return true
	}

	// Registered before the goroutine starts, and Done runs last (defers are
	// LIFO), so waitRunningTasks sees the slot released only once the process
	// group has been reaped. The read loop is the only Add site and it has
	// already exited by the time anyone waits, so there is no Add/Wait race.
	c.taskWG.Add(1)
	go func() {
		defer c.taskWG.Done()
		var largeOutput bool
		defer func() {
			if largeOutput && ctx.Err() == nil {
				c.maybeReleaseOSMemory()
			}
		}()
		defer cancel()
		defer c.unregisterTask(task.ID)

		result := c.runCommand(runCtx, task)
		largeOutput = len(result.Stdout)+len(result.Stderr) >= freeOSMemoryThreshold
		c.cacheResult(result)
		c.deliverTaskResult(conn, result)
	}()
	return true
}

func (c *Client) setActiveConn(conn *websocket.Conn) {
	c.connMu.Lock()
	c.activeConn = conn
	c.connMu.Unlock()
}

func (c *Client) clearActiveConn(conn *websocket.Conn) {
	c.connMu.Lock()
	if c.activeConn == conn {
		c.activeConn = nil
	}
	c.connMu.Unlock()
}

func (c *Client) currentConn() *websocket.Conn {
	c.connMu.RLock()
	conn := c.activeConn
	c.connMu.RUnlock()
	return conn
}

// deliverTaskResult persists result in pendingResults before attempting to
// send it on the active session (falling back to dispatchConn when startTask
// is invoked directly in unit tests). If the link dropped mid-task, the
// queued result will be flushed right after hello_ack on the next session.
func (c *Client) deliverTaskResult(dispatchConn *websocket.Conn, result protocol.TaskResult) {
	c.pendingMu.Lock()
	if c.pendingResults == nil {
		c.pendingResults = make(map[string]protocol.TaskResult)
	}
	c.pendingResults[result.TaskID] = result
	totalBytes := 0
	for _, r := range c.pendingResults {
		totalBytes += resultByteSize(r)
	}
	for len(c.pendingResults) > maxCachedResults || (len(c.pendingResults) > 1 && totalBytes > maxPendingResultBytes) {
		var oldestID string
		var oldestAt time.Time
		for id, r := range c.pendingResults {
			if id == result.TaskID && len(c.pendingResults) > 1 {
				continue
			}
			if oldestID == "" || r.CompletedAt.Before(oldestAt) {
				oldestID = id
				oldestAt = r.CompletedAt
			}
		}
		if oldestID == "" {
			break
		}
		totalBytes -= resultByteSize(c.pendingResults[oldestID])
		delete(c.pendingResults, oldestID)
	}
	c.pendingMu.Unlock()

	target := c.currentConn()
	if target == nil {
		target = dispatchConn
	}
	if target == nil {
		return
	}
	if err := c.send(target, protocol.TypeTaskResult, result); err != nil {
		if c.logger != nil {
			c.logger.Warn("send result (queued for reconnect)", zap.String("task_id", result.TaskID), zap.Error(err))
		}
		return
	}

	c.pendingMu.Lock()
	delete(c.pendingResults, result.TaskID)
	if len(c.pendingResults) == 0 {
		c.pendingResults = nil
	}
	c.pendingMu.Unlock()
}

func (c *Client) flushPendingResults(conn *websocket.Conn) {
	c.pendingMu.Lock()
	if len(c.pendingResults) == 0 {
		c.pendingMu.Unlock()
		return
	}
	batch := make([]protocol.TaskResult, 0, len(c.pendingResults))
	for _, r := range c.pendingResults {
		batch = append(batch, r)
	}
	c.pendingMu.Unlock()

	for _, result := range batch {
		if err := c.send(conn, protocol.TypeTaskResult, result); err != nil {
			if c.logger != nil {
				c.logger.Warn("flush pending result", zap.String("task_id", result.TaskID), zap.Error(err))
			}
			return
		}
		c.pendingMu.Lock()
		delete(c.pendingResults, result.TaskID)
		if len(c.pendingResults) == 0 {
			c.pendingResults = nil
		}
		c.pendingMu.Unlock()
	}
}

// waitRunningTasks blocks until every in-flight task goroutine has exited, or
// until timeout elapses. Only Run calls it, on the way out, after the read
// loop is done — so no new task can be admitted while it waits.
func (c *Client) waitRunningTasks(timeout time.Duration) {
	done := make(chan struct{})
	go func() {
		c.taskWG.Wait()
		close(done)
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		c.logger.Warn("shutdown grace elapsed with tasks still running",
			zap.Duration("grace", timeout))
	}
}

// runCommand executes a single shell task and returns its result. The shell is
// started in its own process group so that timeout or cancel kills the whole
// process tree, not just the shell.
func (c *Client) runCommand(ctx context.Context, task protocol.Task) protocol.TaskResult {
	start := time.Now()
	result := protocol.TaskResult{
		TaskID:  task.ID,
		AgentID: c.agentID,
		Status:  "success",
	}

	cmd := exec.Command("/bin/sh", "-c", task.Command)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.WaitDelay = taskWaitDelay

	stdoutBuffer := &cappedBuffer{limit: maxTaskOutputBytes}
	stderrBuffer := &cappedBuffer{limit: maxTaskOutputBytes}
	cmd.Stdout = stdoutBuffer
	cmd.Stderr = stderrBuffer

	if err := cmd.Start(); err != nil {
		result.Status = "failed"
		result.ExitCode = -1
		result.Stderr = err.Error()
		result.CompletedAt = time.Now().UTC()
		result.DurationMS = time.Since(start).Milliseconds()
		return result
	}

	waitCh := make(chan error, 1)
	go func() { waitCh <- cmd.Wait() }()

	var runErr error
	select {
	case <-ctx.Done():
		c.killProcessGroup(cmd)
		runErr = <-waitCh
	case runErr = <-waitCh:
	}

	result.Stdout = stdoutBuffer.takeString()
	result.Stderr = stderrBuffer.takeString()
	result.CompletedAt = time.Now().UTC()
	result.DurationMS = time.Since(start).Milliseconds()

	if runErr != nil {
		result.Status = "failed"
		switch ctx.Err() {
		case context.DeadlineExceeded:
			result.Status = "timeout"
		case context.Canceled:
			result.Status = "canceled"
		}
		if exitErr := new(exec.ExitError); errors.As(runErr, &exitErr) {
			result.ExitCode = exitErr.ExitCode()
		} else if result.Status == "failed" {
			result.Stderr = strings.TrimSpace(result.Stderr + "\n" + runErr.Error())
		}
	}

	return result
}

func (c *Client) killProcessGroup(cmd *exec.Cmd) {
	if cmd == nil || cmd.Process == nil {
		return
	}
	// A negative pid targets the whole process group created via Setpgid.
	if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL); err != nil {
		_ = cmd.Process.Kill()
	}
}

func (c *Client) cancelTask(taskID string) {
	c.taskMu.Lock()
	cancel := c.running[taskID]
	c.taskMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (c *Client) unregisterTask(taskID string) {
	c.taskMu.Lock()
	defer c.taskMu.Unlock()
	delete(c.running, taskID)
}

func (c *Client) taskRunning(taskID string) bool {
	c.taskMu.Lock()
	defer c.taskMu.Unlock()
	_, ok := c.running[taskID]
	return ok
}

func (c *Client) cacheResult(result protocol.TaskResult) {
	c.resultMu.Lock()
	defer c.resultMu.Unlock()
	if c.results == nil {
		c.results = make(map[string]cachedTaskResult)
	}
	now := time.Now()
	c.pruneResultsLocked(now)
	c.results[result.TaskID] = cachedTaskResult{
		result:   result,
		cachedAt: now,
	}
	totalBytes := 0
	for _, cached := range c.results {
		totalBytes += resultByteSize(cached.result)
	}
	for len(c.results) > maxCachedResults || (len(c.results) > 1 && totalBytes > maxCachedResultBytes) {
		oldestID := ""
		var oldestAt time.Time
		for taskID, cached := range c.results {
			if taskID == result.TaskID && len(c.results) > 1 {
				continue
			}
			if oldestID == "" || cached.cachedAt.Before(oldestAt) {
				oldestID = taskID
				oldestAt = cached.cachedAt
			}
		}
		if oldestID == "" {
			break
		}
		totalBytes -= resultByteSize(c.results[oldestID].result)
		delete(c.results, oldestID)
	}
}

func resultByteSize(r protocol.TaskResult) int {
	return len(r.Stdout) + len(r.Stderr) + len(r.TaskID) + len(r.AgentID) + 128
}

func (c *Client) cachedResult(taskID string) (protocol.TaskResult, bool) {
	c.resultMu.Lock()
	defer c.resultMu.Unlock()
	c.pruneResultsLocked(time.Now())
	cached, ok := c.results[taskID]
	if !ok {
		return protocol.TaskResult{}, false
	}
	return cached.result, true
}

func (c *Client) ackTask(conn *websocket.Conn, taskID string) error {
	return c.send(conn, protocol.TypeTaskAck, protocol.TaskAck{
		TaskID:     taskID,
		AgentID:    c.agentID,
		ReceivedAt: time.Now().UTC(),
	})
}

func (c *Client) handleTransferStart(ctx context.Context, conn *websocket.Conn, start protocol.FileTransferStart) {
	switch start.Direction {
	case "upload":
		c.beginUpload(conn, start)
	case "download":
		// The pump runs on its own goroutine (so the readLoop stays free
		// to process a file_transfer_cancel); register a cancel func for
		// it under the session context.
		dctx, cancel := context.WithCancel(ctx)
		c.downloadMu.Lock()
		c.downloads[start.TransferID] = cancel
		c.activeDownloads.Store(int32(len(c.downloads)))
		c.downloadMu.Unlock()
		go c.sendFile(dctx, conn, start)
	}
}

// handleTransferCancel stops an in-flight transfer at the operator's
// request and confirms with FileTransferDone{canceled} — the server keeps
// the authoritative audit row.
//
// Both directions converge here: an agent->server push is running in
// sendFile's goroutine (cancelled via its registered cancel func; the pump
// sends the confirmation itself); a server->agent upload is buffered in
// uploads and is aborted synchronously, keeping the .part so a retry can
// resume. Unknown ids are ignored: the transfer already reached a terminal
// state and the server has the outcome.
func (c *Client) handleTransferCancel(conn *websocket.Conn, msg protocol.FileTransferCancel) {
	c.uploadMu.Lock()
	up := c.uploads[msg.TransferID]
	if up != nil {
		delete(c.uploads, msg.TransferID)
		c.activeUploads.Store(int32(len(c.uploads)))
	}
	c.uploadMu.Unlock()

	if up != nil {
		if up.file != nil {
			_ = up.file.Close()
		}
		c.sendTransferDone(conn, protocol.FileTransferDone{
			TransferID:  msg.TransferID,
			AgentID:     c.agentID,
			Direction:   "upload",
			Status:      "canceled",
			Message:     "canceled by operator",
			Size:        up.received,
			CompletedAt: time.Now().UTC(),
		})
		return
	}

	c.downloadMu.Lock()
	cancel := c.downloads[msg.TransferID]
	c.downloadMu.Unlock()
	if cancel != nil {
		// The sendFile pump observes the closed ctx at its next chunk
		// boundary, sends the canceled done, and deregisters itself.
		cancel()
	}
}

func (c *Client) beginUpload(conn *websocket.Conn, start protocol.FileTransferStart) {
	if err := os.MkdirAll(filepath.Dir(start.RemotePath), 0o755); err != nil {
		c.sendTransferDone(conn, protocol.FileTransferDone{
			TransferID:  start.TransferID,
			AgentID:     c.agentID,
			Direction:   start.Direction,
			Status:      "failed",
			Message:     err.Error(),
			CompletedAt: time.Now().UTC(),
		})
		return
	}

	chunkSize := start.ChunkSize
	if chunkSize <= 0 {
		chunkSize = 256 * 1024
	}
	if chunkSize > common.MaxTransferChunkSize {
		chunkSize = common.MaxTransferChunkSize
	}
	tempPath := start.RemotePath + ".part"
	sidecarPath := tempPath + ".sha256"

	// Close any stale upload targeting the same destination so it cannot write
	// to the shared partial file concurrently.
	c.abortUploadsForPath(start.RemotePath)

	// If a previous failed upload recorded a different expected checksum, its
	// .part belongs to different content — drop it instead of resuming into
	// guaranteed checksum failure.
	if start.ChecksumSHA256 != "" {
		if prev, err := os.ReadFile(sidecarPath); err == nil {
			if strings.TrimSpace(string(prev)) != start.ChecksumSHA256 {
				_ = os.Remove(tempPath)
				_ = os.Remove(sidecarPath)
			}
		}
	}

	offset, err := common.ResumeOffset(tempPath, chunkSize)
	if err != nil {
		c.sendTransferDone(conn, protocol.FileTransferDone{
			TransferID:  start.TransferID,
			AgentID:     c.agentID,
			Direction:   start.Direction,
			Status:      "failed",
			Message:     err.Error(),
			CompletedAt: time.Now().UTC(),
		})
		return
	}
	if start.Size > 0 && offset > start.Size {
		offset = 0
	}
	if start.ChecksumSHA256 != "" {
		_ = os.WriteFile(sidecarPath, []byte(start.ChecksumSHA256), 0o600)
	}
	// A resumed upload is the one transfer fact the audit trail cannot show by
	// itself: the transfer record looks the same whether the bytes came from
	// the start or from a retained .part, so say so when it happens. Only the
	// failure to *announce* a resume was logged before, which left a successful
	// resume indistinguishable from a full re-send.
	if offset > 0 {
		c.logger.Info("resuming partial upload",
			zap.String("transfer_id", start.TransferID),
			zap.String("remote_path", start.RemotePath),
			zap.Int64("offset", offset),
			zap.Int64("size", start.Size))
	}

	file, err := common.OpenPartialFile(tempPath, offset)
	if err != nil {
		c.sendTransferDone(conn, protocol.FileTransferDone{
			TransferID:  start.TransferID,
			AgentID:     c.agentID,
			Direction:   start.Direction,
			Status:      "failed",
			Message:     err.Error(),
			CompletedAt: time.Now().UTC(),
		})
		return
	}

	assembler := common.NewChunkAssembler(0)
	assembler.Resume(int(offset / int64(chunkSize)))

	c.uploadMu.Lock()
	c.uploads[start.TransferID] = &uploadState{
		remotePath:     start.RemotePath,
		tempPath:       tempPath,
		file:           file,
		size:           start.Size,
		received:       offset,
		assembler:      assembler,
		expectedChunks: common.ChunkCount(start.Size, chunkSize),
	}
	c.activeUploads.Store(int32(len(c.uploads)))
	c.uploadMu.Unlock()

	if err := c.send(conn, protocol.TypeFileTransferResume, protocol.FileTransferResume{
		TransferID: start.TransferID,
		AgentID:    c.agentID,
		Offset:     offset,
	}); err != nil {
		c.logger.Warn("send transfer resume", zap.String("transfer_id", start.TransferID), zap.Error(err))
	}
}

// cleanupSessionUploads closes and clears every in-flight upload file handle
// when the WebSocket session ends, keeping the .part files on disk for resume
// without leaking file descriptors.
func (c *Client) cleanupSessionUploads() {
	c.uploadMu.Lock()
	defer c.uploadMu.Unlock()
	for _, state := range c.uploads {
		if state.file != nil {
			_ = state.file.Close()
		}
	}
	if len(c.uploads) > 0 {
		c.uploads = make(map[string]*uploadState)
	}
	c.activeUploads.Store(0)
}

// abortUploadsForPath closes and drops any in-flight upload state targeting the
// given remote path.
func (c *Client) abortUploadsForPath(remotePath string) {
	c.uploadMu.Lock()
	defer c.uploadMu.Unlock()
	for id, state := range c.uploads {
		if state.remotePath == remotePath {
			if state.file != nil {
				_ = state.file.Close()
			}
			delete(c.uploads, id)
		}
	}
	c.activeUploads.Store(int32(len(c.uploads)))
}

func (c *Client) handleTransferChunk(conn *websocket.Conn, chunk protocol.FileTransferChunk) {
	c.uploadMu.Lock()
	state := c.uploads[chunk.TransferID]
	c.uploadMu.Unlock()
	if state == nil {
		return
	}

	data := chunk.Data
	if state.assembler == nil {
		state.assembler = common.NewChunkAssembler(0)
	}
	if err := state.assembler.Write(state.file, chunk.Seq, data); err != nil {
		c.failUpload(conn, chunk.TransferID, state, err)
		return
	}
	state.received += int64(len(data))
}

func (c *Client) handleTransferDone(conn *websocket.Conn, done protocol.FileTransferDone) {
	if done.Direction != "upload" {
		return
	}

	c.uploadMu.Lock()
	state := c.uploads[done.TransferID]
	delete(c.uploads, done.TransferID)
	c.activeUploads.Store(int32(len(c.uploads)))
	c.uploadMu.Unlock()
	if state == nil {
		return
	}

	_ = state.file.Close()
	c.sendTransferDone(conn, c.finalizeUpload(state, done))
	if state.received >= 1<<20 {
		c.maybeReleaseOSMemory()
	}
}

func (c *Client) sendFile(ctx context.Context, conn *websocket.Conn, start protocol.FileTransferStart) {
	var movedBytes int64
	defer func() {
		c.downloadMu.Lock()
		if c.downloads[start.TransferID] != nil {
			delete(c.downloads, start.TransferID)
		}
		c.activeDownloads.Store(int32(len(c.downloads)))
		c.downloadMu.Unlock()
		c.releaseIdleWriteBuf()
		if movedBytes >= 1<<20 {
			c.maybeReleaseOSMemory()
		}
	}()

	file, err := os.Open(start.RemotePath)
	if err != nil {
		c.sendTransferDone(conn, protocol.FileTransferDone{
			TransferID:  start.TransferID,
			AgentID:     c.agentID,
			Direction:   start.Direction,
			Status:      "failed",
			Message:     err.Error(),
			CompletedAt: time.Now().UTC(),
		})
		return
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil {
		c.sendTransferDone(conn, protocol.FileTransferDone{
			TransferID:  start.TransferID,
			AgentID:     c.agentID,
			Direction:   start.Direction,
			Status:      "failed",
			Message:     err.Error(),
			CompletedAt: time.Now().UTC(),
		})
		return
	}
	if info.IsDir() {
		c.sendTransferDone(conn, protocol.FileTransferDone{
			TransferID:  start.TransferID,
			AgentID:     c.agentID,
			Direction:   start.Direction,
			Status:      "failed",
			Message:     "remote_path must be a file",
			CompletedAt: time.Now().UTC(),
		})
		return
	}

	chunkSize := start.ChunkSize
	if chunkSize <= 0 {
		chunkSize = 256 * 1024
	}
	if chunkSize > common.MaxTransferChunkSize {
		chunkSize = common.MaxTransferChunkSize
	}

	checksum, err := common.ReaderSHA256(file)
	if err != nil {
		c.sendTransferDone(conn, protocol.FileTransferDone{
			TransferID:  start.TransferID,
			AgentID:     c.agentID,
			Direction:   start.Direction,
			Status:      "failed",
			Message:     err.Error(),
			CompletedAt: time.Now().UTC(),
		})
		return
	}

	offset := max(start.Offset, 0)
	if offset > info.Size() {
		offset = info.Size()
	}
	if _, err := file.Seek(offset, io.SeekStart); err != nil {
		c.sendTransferDone(conn, protocol.FileTransferDone{
			TransferID:  start.TransferID,
			AgentID:     c.agentID,
			Direction:   start.Direction,
			Status:      "failed",
			Message:     err.Error(),
			CompletedAt: time.Now().UTC(),
		})
		return
	}

	if err := c.send(conn, protocol.TypeFileTransferStart, protocol.FileTransferStart{
		TransferID:     start.TransferID,
		AgentID:        c.agentID,
		Direction:      start.Direction,
		LocalPath:      start.LocalPath,
		RemotePath:     start.RemotePath,
		Size:           info.Size(),
		Offset:         offset,
		ChunkSize:      chunkSize,
		ChecksumSHA256: checksum,
		RequestedAt:    time.Now().UTC(),
	}); err != nil {
		c.logger.Warn("send download start", zap.String("transfer_id", start.TransferID), zap.Error(err))
		return
	}

	buf := make([]byte, chunkSize)
	seq := int(offset / int64(chunkSize))
	transferred := offset
	for {
		select {
		case <-ctx.Done():
			// Operator cancel (handleTransferCancel closed our ctx): stop
			// sending and confirm — the server flips the audit row to a
			// terminal "canceled". The partial on the server side stays, so
			// a retry resumes from its offset.
			c.sendTransferDone(conn, protocol.FileTransferDone{
				TransferID:     start.TransferID,
				AgentID:        c.agentID,
				Direction:      start.Direction,
				Status:         "canceled",
				Message:        "canceled by operator",
				Size:           transferred,
				ChecksumSHA256: checksum,
				CompletedAt:    time.Now().UTC(),
			})
			return
		default:
		}
		n, readErr := io.ReadFull(file, buf)
		if n > 0 {
			if err := c.send(conn, protocol.TypeFileTransferChunk, protocol.FileTransferChunk{
				TransferID: start.TransferID,
				Seq:        seq,
				Data:       buf[:n],
			}); err != nil {
				c.logger.Warn("send download chunk", zap.String("transfer_id", start.TransferID), zap.Error(err))
				return
			}
			transferred += int64(n)
			movedBytes += int64(n)
			seq++
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
				break
			}
			c.sendTransferDone(conn, protocol.FileTransferDone{
				TransferID:  start.TransferID,
				AgentID:     c.agentID,
				Direction:   start.Direction,
				Status:      "failed",
				Message:     readErr.Error(),
				CompletedAt: time.Now().UTC(),
			})
			return
		}
	}

	c.sendTransferDone(conn, protocol.FileTransferDone{
		TransferID:     start.TransferID,
		AgentID:        c.agentID,
		Direction:      start.Direction,
		Status:         "success",
		Size:           transferred,
		ChecksumSHA256: checksum,
		CompletedAt:    time.Now().UTC(),
	})
}

func (c *Client) sendTransferDone(conn *websocket.Conn, done protocol.FileTransferDone) {
	if err := c.send(conn, protocol.TypeFileTransferDone, done); err != nil {
		c.logger.Warn("send transfer done", zap.String("transfer_id", done.TransferID), zap.Error(err))
	}
}

func (c *Client) failUpload(conn *websocket.Conn, transferID string, state *uploadState, err error) {
	c.uploadMu.Lock()
	if current := c.uploads[transferID]; current == state {
		delete(c.uploads, transferID)
		c.activeUploads.Store(int32(len(c.uploads)))
	}
	c.uploadMu.Unlock()
	if state.file != nil {
		_ = state.file.Close()
	}
	// Keep the partial file so a later attempt can resume from it.
	c.sendTransferDone(conn, protocol.FileTransferDone{
		TransferID:  transferID,
		AgentID:     c.agentID,
		Direction:   "upload",
		Status:      "failed",
		Message:     err.Error(),
		Size:        state.received,
		CompletedAt: time.Now().UTC(),
	})
}

func (c *Client) send(conn *websocket.Conn, msgType string, payload any) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	opcode := websocket.TextMessage
	var msg []byte
	var err error
	if c.binaryOut.Load() {
		opcode = websocket.BinaryMessage
		var encoded []byte
		encoded, err = protocol.AppendBinaryEnvelope(c.writeBuf[:0], msgType, payload)
		if err == nil {
			c.writeBuf = encoded
			msg = encoded
		}
	} else {
		msg, err = protocol.MarshalMessage(msgType, payload)
	}
	if err != nil {
		c.trimWriteBufLocked()
		return err
	}

	// Without a write deadline a peer that stops reading blocks this call
	// forever while holding writeMu — which stalls heartbeats and every task
	// result queued behind them, turning a slow reader into a silent hang.
	_ = conn.SetWriteDeadline(time.Now().Add(agentWriteTimeout))
	err = conn.WriteMessage(opcode, msg)
	c.trimWriteBufLocked()
	return err
}

func (c *Client) trimWriteBufLocked() {
	if cap(c.writeBuf) > maxRetainedIOBufBytes && c.activeDownloads.Load() == 0 {
		c.writeBuf = nil
	}
}

func (c *Client) releaseIdleWriteBuf() {
	c.writeMu.Lock()
	c.trimWriteBufLocked()
	c.writeMu.Unlock()
}

// maybeReleaseOSMemory nudges the Go runtime to return freed heap spans to the
// OS once a burst finishes or large cached entries expire, provided no tasks or
// transfers are currently active and the cooldown has elapsed.
func (c *Client) maybeReleaseOSMemory() {
	if c.activeUploads.Load() > 0 || c.activeDownloads.Load() > 0 {
		return
	}
	c.taskMu.Lock()
	busy := len(c.running) > 0
	c.taskMu.Unlock()
	if busy {
		return
	}

	now := time.Now().UnixNano()
	prev := c.lastFreeOSUnixNano.Load()
	if prev != 0 && now-prev < int64(freeOSMemoryCooldown) {
		return
	}
	if !c.lastFreeOSUnixNano.CompareAndSwap(prev, now) {
		return
	}
	debug.FreeOSMemory()
}

func wireName(opcode int) string {
	if opcode == protocol.FrameBinary {
		return "protobuf"
	}
	return "json"
}

func buildClientTLSConfig(cfg Config) (*tls.Config, error) {
	if !strings.HasPrefix(cfg.ServerURL, "wss://") {
		return nil, nil
	}

	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS13,
		ServerName: cfg.ServerName,
	}

	if cfg.CACertFile != "" {
		caPEM, err := os.ReadFile(cfg.CACertFile)
		if err != nil {
			return nil, fmt.Errorf("read ca cert: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return nil, errors.New("append ca cert failed")
		}
		tlsCfg.RootCAs = pool
	}

	if cfg.ClientCertFile != "" || cfg.ClientKeyFile != "" {
		cert, err := tls.LoadX509KeyPair(cfg.ClientCertFile, cfg.ClientKeyFile)
		if err != nil {
			return nil, fmt.Errorf("load client key pair: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}

	return tlsCfg, nil
}

func (c *Client) finalizeUpload(state *uploadState, done protocol.FileTransferDone) protocol.FileTransferDone {
	status := protocol.FileTransferDone{
		TransferID:  done.TransferID,
		AgentID:     c.agentID,
		Direction:   done.Direction,
		Status:      "success",
		Size:        state.received,
		CompletedAt: time.Now().UTC(),
	}

	removeTemp := true
	defer func() {
		if state.tempPath != "" {
			_ = os.Remove(state.tempPath + ".sha256")
		}
		if removeTemp && state.tempPath != "" {
			_ = os.Remove(state.tempPath)
		}
	}()

	if done.Status != "complete" {
		status.Status = "failed"
		status.Message = done.Message
		return status
	}

	if state.assembler != nil {
		if err := state.assembler.Finish(state.expectedChunks); err != nil {
			status.Status = "failed"
			status.Message = err.Error()
			return status
		}
	}

	checksum, err := common.FileSHA256(state.tempPath)
	if err != nil {
		status.Status = "failed"
		status.Message = err.Error()
		return status
	}
	status.ChecksumSHA256 = checksum
	if done.ChecksumSHA256 != "" && checksum != done.ChecksumSHA256 {
		status.Status = "failed"
		status.Message = "checksum mismatch"
		return status
	}
	if err := os.Rename(state.tempPath, state.remotePath); err != nil {
		status.Status = "failed"
		status.Message = err.Error()
		return status
	}
	removeTemp = false
	return status
}

func (c *Client) pruneCachedResults() int {
	c.resultMu.Lock()
	reclaimed := c.pruneResultsLocked(time.Now())
	c.resultMu.Unlock()
	return reclaimed
}

func (c *Client) pruneResultsLocked(now time.Time) int {
	reclaimed := 0
	for taskID, cached := range c.results {
		if now.Sub(cached.cachedAt) > cachedResultTTL {
			reclaimed += resultByteSize(cached.result)
			delete(c.results, taskID)
		}
	}
	if len(c.results) == 0 && reclaimed > 0 {
		c.results = make(map[string]cachedTaskResult)
	}
	return reclaimed
}

func (b *cappedBuffer) Write(p []byte) (int, error) {
	if b.limit <= 0 {
		b.truncated = b.truncated || len(p) > 0
		return len(p), nil
	}

	remaining := b.limit - len(b.buf)
	if remaining <= 0 {
		b.truncated = true
		return len(p), nil
	}

	toCopy := p
	if len(toCopy) > remaining {
		toCopy = toCopy[:remaining]
		b.truncated = true
	}

	needed := len(b.buf) + len(toCopy)
	if needed > cap(b.buf) {
		maxCap := b.limit + len(truncationMarker)
		newCap := cap(b.buf) * 2
		if newCap < 256 {
			newCap = 256
		}
		if newCap < needed {
			newCap = needed
		}
		if newCap > maxCap {
			newCap = maxCap
		}
		grown := make([]byte, len(b.buf), newCap)
		copy(grown, b.buf)
		b.buf = grown
	}
	b.buf = append(b.buf, toCopy...)
	return len(p), nil
}

func (b *cappedBuffer) String() string {
	out := string(b.buf)
	if !b.truncated {
		return out
	}
	if out == "" {
		return "[output truncated]"
	}
	return out + truncationMarker
}

// takeString consumes the captured bytes and returns the final string without
// allocating a second full copy (even when truncated, because Write caps
// growth at limit+len(truncationMarker)). Callers must not touch b afterwards.
func (b *cappedBuffer) takeString() string {
	buf := b.buf
	b.buf = nil
	if !b.truncated {
		if len(buf) == 0 {
			return ""
		}
		return unsafe.String(unsafe.SliceData(buf), len(buf))
	}
	if len(buf) == 0 {
		return "[output truncated]"
	}
	buf = append(buf, truncationMarker...)
	return unsafe.String(unsafe.SliceData(buf), len(buf))
}
