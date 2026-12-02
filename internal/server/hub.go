// Package server implements the CoC2 server: the HTTP/WebSocket control
// plane, task dispatch, file transfer management, plugin hooks, and SQLite
// persistence.
package server

import (
	"context"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"go.uber.org/zap"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"coc2/internal/common"
	"coc2/internal/protocol"
)

type Service struct {
	cfg     Config
	logger  *zap.Logger
	store   *Store
	plugins *PluginManager

	agentEngine   *gin.Engine // /ws/agent + /healthz, token auth via hello
	engine        *gin.Engine // operator plane: CLI/API
	httpSrv       *http.Server
	operatorSrv   *http.Server // optional TCP escape hatch
	operatorUDSrv *http.Server // Unix socket, no token (file mode 0600)
	udsListener   net.Listener

	mu         sync.RWMutex
	clients    map[string]*agentConn
	clientWG   sync.WaitGroup
	transferMu sync.RWMutex
	transfers  map[string]*transferState

	reaperStop chan struct{}
	reaperDone chan struct{}
	reaperOnce sync.Once

	// Bounded async queue for agent-plane audit events, drained cleanly on
	// Shutdown before the SQLite store closes.
	auditMu      sync.Mutex
	auditCh      chan agentAuditItem
	auditRunning bool
	auditClosed  bool
	auditWG      sync.WaitGroup

	// releaseWake nudges reapLoop to recompute its release timer when a new
	// deferred task lands: the fresh task may be due earlier than whatever the
	// timer is currently aimed at. Buffered depth 1 with a non-blocking send
	// keeps nudgeReleaseScheduler safe to call from any goroutine — a wakeup
	// already pending makes further nudges redundant, never blocking.
	releaseWake chan struct{}
}

// wsFrame is a transport-frame with the WebSocket opcode it must go out on:
// TextMessage selects legacy JSON, BinaryMessage protobuf.
type wsFrame struct {
	opcode int
	data   []byte
}

type agentConn struct {
	id        string
	meta      protocol.AgentHello
	conn      *websocket.Conn
	send      chan wsFrame
	done      chan struct{}
	service   *Service
	closeOnce sync.Once

	// sendMu guards sendClosed so sendMessage never writes to a closed
	// channel (which panics). closeOnce/done stay separate: a hard close
	// must remain safe to trigger from any goroutine at any time.
	sendMu     sync.RWMutex
	sendClosed bool

	// drained is closed by writeLoop when it stops writing, letting a
	// graceful close wait for queued frames (a rejection reason, a final
	// task result) to reach the peer before the socket goes away.
	drained  chan struct{}
	closeRun sync.Once

	// remoteAddr is the peer address of the underlying TCP connection,
	// captured at upgrade time. The oplog uses it to attribute failed
	// authentications before any agent identity exists.
	remoteAddr string

	// registeredAt is when this session was accepted. The disconnect audit
	// row reports the session length, which is the one thing the connect row
	// and the current online flag cannot tell you after the fact.
	registeredAt time.Time

	// lastTouchUnixNano throttles periodic last_seen_at writes to SQLite so
	// frequent pongs/heartbeats/acks don't fsync on every single frame.
	lastTouchUnixNano atomic.Int64

	// binaryOut flips to true once the hello exchange proves the peer
	// speaks protobuf; reads always accept both framings by opcode.
	binaryOut atomic.Bool
}

type taskRequest struct {
	AgentID     string `json:"agent_id" binding:"required"`
	Command     string `json:"command" binding:"required"`
	TimeoutSecs int    `json:"timeout_secs"`
	Priority    int    `json:"priority"`
}

type batchTaskRequest struct {
	AgentIDs    []string `json:"agent_ids"`
	GroupIDs    []string `json:"group_ids"`
	Tags        []string `json:"tags"`
	Command     string   `json:"command" binding:"required"`
	TimeoutSecs int      `json:"timeout_secs"`
	Priority    int      `json:"priority"`
	// SpreadMs randomizes each target's dispatch time uniformly within
	// [0, SpreadMs] milliseconds, so a batch does not make every agent exec in
	// the same second. 0 keeps the historical behavior: dispatch immediately.
	SpreadMs int `json:"spread_ms"`
}

// maxSpreadMs caps spread_ms at one hour. A larger window is not a stagger
// anymore — it is "dispatch later", which belongs in a scheduled job, and
// silently accepting it would let a typo (seconds vs. milliseconds) hold a
// fleet's work for hours.
const maxSpreadMs = 3600000

type groupRequest struct {
	ID          string   `json:"id"`
	Name        string   `json:"name" binding:"required"`
	Description string   `json:"description"`
	AgentIDs    []string `json:"agent_ids"`
}

type fileTransferRequest struct {
	AgentID    string `json:"agent_id" binding:"required"`
	LocalPath  string `json:"local_path" binding:"required"`
	RemotePath string `json:"remote_path" binding:"required"`
	ChunkSize  int    `json:"chunk_size"`
}

type taskDispatchResponse struct {
	TaskID     string `json:"task_id"`
	AgentID    string `json:"agent_id"`
	Dispatched bool   `json:"dispatched"`
	QueuedOnly bool   `json:"queued_only"`

	// A task_dispatch plugin may refuse a task before it is ever persisted.
	// TaskID is then the id that would have been used: it correlates the
	// operator's request with the audit row, and no task row exists for it.
	Denied     bool   `json:"denied,omitempty"`
	DeniedBy   string `json:"denied_by,omitempty"`
	DenyReason string `json:"deny_reason,omitempty"`
}

var upgrader = websocket.Upgrader{
	CheckOrigin: checkOrigin,
}

// checkOrigin rejects every WebSocket handshake that carries an Origin
// header. There is no browser UI anymore: legitimate agents send no Origin,
// while any browser-originated request (including fetch with "Origin: null")
// is hostile by definition.
func checkOrigin(r *http.Request) bool {
	return r.Header.Get("Origin") == ""
}

func New(cfg Config, logger *zap.Logger) (*Service, error) {
	// Silence gin's debug banner and per-route startup dump (22 lines to
	// stdout). The operator plane contract is JSON-only. Honors GIN_MODE
	// when the operator explicitly set it.
	if os.Getenv("GIN_MODE") == "" {
		gin.SetMode(gin.ReleaseMode)
	}

	if cfg.ListenAddr == "" {
		return nil, errors.New("listen addr is required")
	}
	if cfg.AuthToken == "" {
		return nil, errors.New("auth token is required")
	}
	if cfg.OperatorUDSPath == "" && cfg.OperatorListen == "" {
		return nil, errors.New("operator plane requires -operator-uds and/or -operator-listen")
	}
	if cfg.APIToken == "" {
		cfg.APIToken = cfg.AuthToken
	}
	if cfg.WriteWait == 0 {
		cfg.WriteWait = 10 * time.Second
	}
	if cfg.PongWait == 0 {
		cfg.PongWait = 70 * time.Second
	}
	if cfg.PingPeriod == 0 {
		cfg.PingPeriod = 25 * time.Second
	}

	svc := &Service{
		cfg:         cfg,
		logger:      logger,
		clients:     make(map[string]*agentConn),
		transfers:   make(map[string]*transferState),
		reaperStop:  make(chan struct{}),
		reaperDone:  make(chan struct{}),
		auditCh:     make(chan agentAuditItem, 1024),
		releaseWake: make(chan struct{}, 1),
	}

	store, err := NewStore(cfg.DBPath)
	if err != nil {
		return nil, err
	}
	closeStoreOnErr := true
	defer func() {
		if closeStoreOnErr {
			_ = store.Close()
		}
	}()
	svc.store = store
	envelope := cfg.PluginsEnvelope
	if envelope == 0 {
		envelope = 1
	}
	plugins, err := NewPluginManagerWithOptions(cfg.PluginDir, logger, PluginOptions{Envelope: envelope})
	if err != nil {
		return nil, err
	}
	svc.plugins = plugins
	svc.agentEngine = svc.agentRoutes()
	svc.engine = svc.operatorRoutes()
	svc.httpSrv = &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           svc.agentEngine,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}
	if cfg.OperatorListen != "" {
		svc.operatorSrv = &http.Server{
			Addr:              cfg.OperatorListen,
			Handler:           svc.engine,
			ReadHeaderTimeout: 10 * time.Second,
			IdleTimeout:       120 * time.Second,
			MaxHeaderBytes:    1 << 20,
		}
	}

	tlsCfg, err := buildServerTLSConfig(cfg)
	if err != nil {
		return nil, err
	}
	if tlsCfg != nil {
		svc.httpSrv.TLSConfig = tlsCfg
		if svc.operatorSrv != nil {
			svc.operatorSrv.TLSConfig = tlsCfg
		}
	}
	if cfg.RequireTLS && tlsCfg == nil {
		return nil, errors.New("require_tls is set but no TLS certificate configured (tls_cert/tls_key)")
	}

	closeStoreOnErr = false
	return svc, nil
}

func (s *Service) Run() error {
	if err := s.listenOperatorUDS(); err != nil {
		return err
	}

	s.logger.Info("agent plane listening", zap.String("addr", s.cfg.ListenAddr))
	if s.cfg.OperatorUDSPath != "" {
		s.logger.Info("operator plane listening", zap.String("uds", s.cfg.OperatorUDSPath))
	}
	if s.operatorSrv != nil {
		s.logger.Warn("operator plane exposed on TCP; token auth is enforced", zap.String("addr", s.cfg.OperatorListen))
	}

	go s.reapLoop()

	errCh := make(chan error, 3)
	go func() { errCh <- serveAgent(s) }()
	if s.udsListener != nil {
		go func() { errCh <- s.operatorUDSrv.Serve(s.udsListener) }()
	}
	if s.operatorSrv != nil {
		go func() {
			var err error
			if s.operatorSrv.TLSConfig != nil {
				err = s.operatorSrv.ListenAndServeTLS(s.cfg.TLSCertFile, s.cfg.TLSKeyFile)
			} else {
				err = s.operatorSrv.ListenAndServe()
			}
			errCh <- err
		}()
	}
	err := <-errCh
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		// One listener failed (e.g. port already in use): tear down sibling
		// listeners and background loops so Run never leaks them.
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = s.Shutdown(ctx)
	}
	return err
}

func serveAgent(s *Service) error {
	if s.httpSrv.TLSConfig != nil {
		return s.httpSrv.ListenAndServeTLS(s.cfg.TLSCertFile, s.cfg.TLSKeyFile)
	}
	s.logger.Warn("server is running without TLS; agent traffic and tokens are unencrypted. Configure tls_cert/tls_key (and optionally client_ca) for production.")
	return s.httpSrv.ListenAndServe()
}

// listenOperatorUDS prepares the Unix socket for the operator plane. A
// leftover socket file from a previous crashed run is removed first; the
// live bind below then recreates it with 0600.
func (s *Service) listenOperatorUDS() error {
	path := s.cfg.OperatorUDSPath
	if path == "" {
		return nil
	}
	if _, err := os.Stat(path); err == nil {
		if probe, dialErr := net.DialTimeout("unix", path, 500*time.Millisecond); dialErr == nil {
			probe.Close()
			return fmt.Errorf("operator socket %s is already in use by a live server", path)
		}
		if rmErr := os.Remove(path); rmErr != nil {
			return fmt.Errorf("remove stale operator socket: %w", rmErr)
		}
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("create operator socket dir: %w", err)
	}

	ln, err := net.Listen("unix", path)
	if err != nil {
		return fmt.Errorf("listen operator uds: %w", err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		ln.Close()
		return fmt.Errorf("chmod operator socket: %w", err)
	}
	s.udsListener = ln
	s.operatorUDSrv = &http.Server{
		Handler:           s.engine,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    1 << 20,
		// Attach kernel peer credentials (uid, pid on Linux) to every
		// request context so the oplog can name the operator behind a
		// tokenless UDS call. This is the only actor identity available
		// on that plane, and it cannot be spoofed by the client.
		ConnContext: func(ctx context.Context, c net.Conn) context.Context {
			return withPeerCred(ctx, c)
		},
	}
	return nil
}

func (s *Service) Shutdown(ctx context.Context) error {
	if s.operatorUDSrv != nil {
		_ = s.operatorUDSrv.Shutdown(ctx)
	}
	if s.operatorSrv != nil {
		_ = s.operatorSrv.Shutdown(ctx)
	}
	err := s.httpSrv.Shutdown(ctx)

	// http.Server.Shutdown does not close hijacked WebSocket connections.
	// Close every active agent session and wait for their readLoops to unwind
	// before closing the SQLite store.
	s.mu.RLock()
	active := make([]*agentConn, 0, len(s.clients))
	for _, c := range s.clients {
		active = append(active, c)
	}
	s.mu.RUnlock()
	for _, c := range active {
		c.close()
	}
	clientsDone := make(chan struct{})
	go func() {
		s.clientWG.Wait()
		close(clientsDone)
	}()
	select {
	case <-clientsDone:
	case <-ctx.Done():
	}

	s.reaperOnce.Do(func() { close(s.reaperStop) })
	select {
	case <-s.reaperDone:
	case <-ctx.Done():
	}

	s.stopAuditWorker(ctx)

	if s.cfg.OperatorUDSPath != "" {
		_ = os.Remove(s.cfg.OperatorUDSPath)
	}
	s.store.Close()
	return err
}

// agentRoutes serves the agent-facing plane: only the WebSocket uplink and
// a liveness probe. Agents authenticate inside the protocol (hello token).
func (s *Service) agentRoutes() *gin.Engine {
	engine := gin.New()
	engine.Use(gin.Recovery())

	engine.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"ok": true, "plane": "agent"})
	})
	engine.GET("/ws/agent", s.handleAgentWS)
	return engine
}

// operatorRoutes serves the CLI/API plane. Whether token auth applies is
// decided once per server (see requireOperatorAuth): on the Unix socket the
// filesystem is the boundary, on the TCP escape hatch the token is not
// optional.
func (s *Service) operatorRoutes() *gin.Engine {
	engine := gin.New()
	engine.Use(gin.Recovery())
	engine.Use(s.requireOperatorAuth())
	engine.Use(s.oplogMiddleware())

	engine.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"ok": true, "plane": "operator"})
	})

	engine.GET("/api/v1/agents", func(c *gin.Context) {
		agents, err := s.store.Agents()
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, agents)
	})

	engine.GET("/api/v1/agents/:id", func(c *gin.Context) {
		agent, ok, err := s.store.Agent(c.Param("id"))
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		if !ok {
			c.JSON(http.StatusNotFound, gin.H{"error": "agent not found"})
			return
		}
		c.JSON(http.StatusOK, agent)
	})

	engine.GET("/api/v1/agents/:id/metrics", func(c *gin.Context) {
		metrics, ok, err := s.store.AgentMetrics(c.Param("id"))
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		if !ok {
			c.JSON(http.StatusNotFound, gin.H{"error": "metrics not found"})
			return
		}
		c.JSON(http.StatusOK, metrics)
	})

	engine.GET("/api/v1/agents/:id/metrics/history", func(c *gin.Context) {
		history, err := s.store.AgentMetricsHistory(c.Param("id"), queryLimit(c, 50, 500))
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		if len(history) == 0 {
			c.JSON(http.StatusNotFound, gin.H{"error": "no metrics history"})
			return
		}
		c.JSON(http.StatusOK, history)
	})

	engine.GET("/api/v1/metrics/overview", func(c *gin.Context) {
		agents, err := s.store.Agents()
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		online := 0
		pending := 0
		for _, agent := range agents {
			if agent.Online {
				online++
			}
			pending += agent.PendingCount
		}
		oplogEntries, err := s.store.OplogCount()
		if err != nil {
			oplogEntries = -1
		}
		c.JSON(http.StatusOK, gin.H{
			"total_agents":     len(agents),
			"online_agents":    online,
			"pending_tasks":    pending,
			"active_transfers": s.activeTransfersCount(),
			"plugins":          len(s.plugins.List()),
			"oplog_entries":    oplogEntries,
		})
	})

	engine.GET("/api/v1/plugins", func(c *gin.Context) {
		c.JSON(http.StatusOK, s.plugins.List())
	})

	// The event body behind a plugin envelope's ref. An id is a capability
	// issued by this server for a bounded time (common.PluginEventTTL): it is
	// not a path and cannot address anything but a retained event. 404 covers
	// never-issued, expired and evicted with one answer, which is the only
	// distinction a caller needs.
	engine.GET("/api/v1/events/:id", func(c *gin.Context) {
		payload, ok := s.plugins.EventPayload(c.Param("id"))
		if !ok {
			c.JSON(http.StatusNotFound, gin.H{"error": errPluginEventNotFound.Error()})
			return
		}
		c.Data(http.StatusOK, "application/json", payload)
	})

	engine.GET("/api/v1/groups", func(c *gin.Context) {
		groups, err := s.store.Groups()
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, groups)
	})

	engine.GET("/api/v1/groups/:id", func(c *gin.Context) {
		group, ok, err := s.store.Group(c.Param("id"))
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		if !ok {
			c.JSON(http.StatusNotFound, gin.H{"error": "group not found"})
			return
		}
		c.JSON(http.StatusOK, group)
	})

	engine.DELETE("/api/v1/groups/:id", func(c *gin.Context) {
		id := c.Param("id")
		deleted, err := s.store.DeleteGroup(id)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		if !deleted {
			c.JSON(http.StatusNotFound, gin.H{"error": "group not found"})
			return
		}
		c.JSON(http.StatusOK, gin.H{"deleted": true, "id": id})
	})

	engine.GET("/api/v1/tasks", func(c *gin.Context) {
		tasks, err := s.store.RecentTasks(queryLimit(c, 20, 100))
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, tasks)
	})

	engine.POST("/api/v1/groups", func(c *gin.Context) {
		var req groupRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		cleanIDs := make([]string, 0, len(req.AgentIDs))
		for _, rawID := range req.AgentIDs {
			id := strings.TrimSpace(rawID)
			if !validAgentID(id) {
				c.JSON(http.StatusBadRequest, gin.H{"error": fmt.Sprintf("invalid agent id %q", truncateForLog(id, 64))})
				return
			}
			cleanIDs = append(cleanIDs, id)
		}
		group := Group{
			ID:          req.ID,
			Name:        req.Name,
			Description: req.Description,
			AgentIDs:    cleanIDs,
			MemberCount: len(cleanIDs),
			CreatedAt:   time.Now().UTC(),
		}
		if group.ID == "" {
			group.ID = common.NewID()
		}
		if err := s.store.CreateOrUpdateGroup(group); err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusAccepted, group)
	})

	engine.GET("/api/v1/tasks/:id", func(c *gin.Context) {
		task, ok, err := s.store.Task(c.Param("id"))
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		if !ok {
			c.JSON(http.StatusNotFound, gin.H{"error": "task not found"})
			return
		}
		c.JSON(http.StatusOK, task)
	})

	engine.POST("/api/v1/tasks", func(c *gin.Context) {
		var req taskRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		req.AgentID = strings.TrimSpace(req.AgentID)
		if !validAgentID(req.AgentID) {
			c.JSON(http.StatusBadRequest, gin.H{"error": fmt.Sprintf("invalid agent id %q", truncateForLog(req.AgentID, 64))})
			return
		}
		if req.TimeoutSecs <= 0 {
			req.TimeoutSecs = 60
		}

		resp, err := s.createTask(req.AgentID, req.Command, req.TimeoutSecs, req.Priority, time.Time{})
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		if resp.Denied {
			// 403, not 202: the caller has to be able to tell "queued for a
			// busy agent" from "refused by policy" without parsing the body.
			c.JSON(http.StatusForbidden, resp)
			return
		}
		c.JSON(http.StatusAccepted, resp)
	})

	engine.POST("/api/v1/tasks/batch", func(c *gin.Context) {
		var req batchTaskRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		if req.SpreadMs < 0 || req.SpreadMs > maxSpreadMs {
			c.JSON(http.StatusBadRequest, gin.H{"error": fmt.Sprintf("spread_ms must be between 0 and %d (1 hour)", maxSpreadMs)})
			return
		}
		if req.TimeoutSecs <= 0 {
			req.TimeoutSecs = 60
		}

		targets, err := s.resolveTargetAgentIDs(req.AgentIDs, req.GroupIDs, req.Tags)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}

		// Each target draws its own offset from the same base, so the batch
		// fans out across the window instead of marching in lockstep. A ramp
		// (0, d, 2d, ...) would be just as uniform but trivially predictable —
		// the point is that no one can guess when their turn comes.
		now := time.Now().UTC()
		results := make([]taskDispatchResponse, 0, len(targets))
		for _, agentID := range targets {
			// spread_ms == 0 leaves releaseAt at its zero value, which keeps
			// the dispatch path byte-for-byte identical to before spread
			// existed (release_at stays NULL).
			var releaseAt time.Time
			if req.SpreadMs > 0 {
				releaseAt = now.Add(spreadOffset(int64(req.SpreadMs)))
			}
			resp, err := s.createTask(agentID, req.Command, req.TimeoutSecs, req.Priority, releaseAt)
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			results = append(results, resp)
		}

		c.JSON(http.StatusAccepted, gin.H{"count": len(results), "tasks": results})
	})

	engine.POST("/api/v1/tasks/:id/cancel", func(c *gin.Context) {
		task, state, ok, err := s.store.CancelTask(c.Param("id"))
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		if !ok {
			c.JSON(http.StatusNotFound, gin.H{"error": "task not found"})
			return
		}

		cancelSent := false
		if state == "cancel_requested" {
			cancelSent = s.sendTaskCancel(task) == nil
		}

		c.JSON(http.StatusAccepted, gin.H{
			"task_id":     task.ID,
			"agent_id":    task.AgentID,
			"state":       state,
			"cancel_sent": cancelSent,
		})
	})

	engine.POST("/api/v1/files/upload", func(c *gin.Context) {
		var req fileTransferRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		req.AgentID = strings.TrimSpace(req.AgentID)
		if !validAgentID(req.AgentID) {
			c.JSON(http.StatusBadRequest, gin.H{"error": fmt.Sprintf("invalid agent id %q", truncateForLog(req.AgentID, 64))})
			return
		}
		transfer, err := s.startUpload(req.AgentID, req.LocalPath, req.RemotePath, req.ChunkSize)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusAccepted, transfer)
	})

	engine.POST("/api/v1/files/download", func(c *gin.Context) {
		var req fileTransferRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		req.AgentID = strings.TrimSpace(req.AgentID)
		if !validAgentID(req.AgentID) {
			c.JSON(http.StatusBadRequest, gin.H{"error": fmt.Sprintf("invalid agent id %q", truncateForLog(req.AgentID, 64))})
			return
		}
		transfer, err := s.startDownload(req.AgentID, req.RemotePath, req.LocalPath, req.ChunkSize)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusAccepted, transfer)
	})

	engine.GET("/api/v1/transfers/:id", func(c *gin.Context) {
		transfer, ok := s.transferSnapshot(c.Param("id"))
		if !ok {
			audit, ok, err := s.store.TransferAudit(c.Param("id"))
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			if !ok {
				c.JSON(http.StatusNotFound, gin.H{"error": "transfer not found"})
				return
			}
			c.JSON(http.StatusOK, audit)
			return
		}
		c.JSON(http.StatusOK, transfer)
	})

	engine.GET("/api/v1/transfers", func(c *gin.Context) {
		transfers, err := s.store.RecentTransferAudits(queryLimit(c, 20, 100))
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, transfers)
	})

	engine.POST("/api/v1/transfers/:id/cancel", func(c *gin.Context) {
		snap, state, cancelSent, found := s.cancelTransfer(c.Param("id"))
		if !found {
			c.JSON(http.StatusNotFound, gin.H{"error": "transfer not found"})
			return
		}
		c.JSON(http.StatusAccepted, gin.H{
			"transfer_id": snap.ID,
			"agent_id":    snap.AgentID,
			"direction":   snap.Direction,
			"status":      state,
			"cancel_sent": cancelSent,
		})
	})

	engine.GET("/api/v1/oplog", func(c *gin.Context) {
		since, until, err := parseTimeRange(c)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		entries, err := s.store.RecentOpLogs(OpLogQuery{
			Limit:  queryLimit(c, 50, 500),
			Actor:  c.Query("actor"),
			Agent:  c.Query("agent"),
			Path:   c.Query("path"),
			Ref:    c.Query("ref"),
			Since:  since,
			Until:  until,
			Failed: c.Query("failed") == "1" || c.Query("failed") == "true",
		})
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, entries)
	})

	return engine
}

// parseTimeRange reads optional ?since=&until= RFC3339 (or RFC3339 without
// time part tolerated via time.Parse fallbacks) query parameters.
func parseTimeRange(c *gin.Context) (time.Time, time.Time, error) {
	p := func(name string) (time.Time, error) {
		raw := c.Query(name)
		if raw == "" {
			return time.Time{}, nil
		}
		t, err := time.Parse(time.RFC3339, raw)
		if err != nil {
			// allow date-only form, interpreted as UTC midnight
			t, err = time.Parse("2006-01-02", raw)
			if err != nil {
				return time.Time{}, fmt.Errorf("%s must be RFC3339 or YYYY-MM-DD", name)
			}
			t = t.UTC()
		}
		return t, nil
	}
	since, err := p("since")
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	until, err := p("until")
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	return since, until, nil
}

func (s *Service) handleAgentWS(c *gin.Context) {
	conn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		s.logger.Warn("upgrade websocket", zap.Error(err))
		return
	}

	agent := &agentConn{
		conn:       conn,
		remoteAddr: c.Request.RemoteAddr,
		send:       make(chan wsFrame, 64),
		done:       make(chan struct{}),
		drained:    make(chan struct{}),
		service:    s,
	}
	s.clientWG.Add(1)
	defer s.clientWG.Done()
	go agent.writeLoop()
	agent.readLoop()
}

// spreadOffset samples the per-target delay for a batched dispatch: a uniform
// draw in [0, spreadMs] milliseconds. Randomizing per target is the whole
// point — an incrementing ramp would be just as spread out but is itself a
// recognizable fixed pattern.
//
// It is a package-level var rather than a plain function so tests can swap in
// a deterministic draw; asserting on a probability distribution would only
// buy flakiness.
var spreadOffset = func(spreadMs int64) time.Duration {
	if spreadMs <= 0 {
		return 0
	}
	return time.Duration(rand.Int64N(spreadMs+1)) * time.Millisecond
}

// dispatchOrQueue persists a task and, when it is due, pushes it to a live
// agent. A releaseAt in the future defers the task instead: it is written with
// that release time and left queued for dispatchReadyTasks to send once the
// time arrives — whether or not the agent is connected now. Because the delay
// lives in the row, a server restart cannot collapse a spread batch back into
// a single burst.
func (s *Service) dispatchOrQueue(task protocol.Task, releaseAt time.Time) (bool, error) {
	if !releaseAt.IsZero() && releaseAt.After(time.Now().UTC()) {
		if err := s.store.AddTask(task, releaseAt); err != nil {
			return false, err
		}
		// Put the new deferral in the scheduler's view right away: without
		// this it would only be noticed by the backstop sweep, up to a second
		// late, or by the reconnect path. nudgeReleaseScheduler re-arms the
		// timer so the task goes out at its exact moment.
		s.nudgeReleaseScheduler()
		return false, nil
	}

	if err := s.store.AddTask(task, releaseAt); err != nil {
		return false, err
	}

	s.mu.RLock()
	client, ok := s.clients[task.AgentID]
	s.mu.RUnlock()

	if ok {
		if err := client.sendTask(task); err == nil {
			if err := s.store.MarkDispatched(task.ID); err != nil {
				return false, err
			}
			return true, nil
		}
	}
	return false, nil
}

// nudgeReleaseScheduler wakes the release timer early so it can re-aim at a
// newly queued deferral, which may fall before the moment it is currently set
// for. The send is non-blocking: one pending wakeup is enough to trigger a full
// recompute, and a caller on the request path must never block on the
// scheduler. Safe to call from any goroutine.
func (s *Service) nudgeReleaseScheduler() {
	select {
	case s.releaseWake <- struct{}{}:
	default:
	}
}

// dispatchReadyTasks releases deferred tasks whose time has come to connected
// agents. reapLoop calls it both from the exact release timer — the normal
// path — and from the taskDispatchInterval backstop sweep.
//
// A task bound for an offline agent is left queued: PendingTasks replays it on
// reconnect, by which point its release_at has also elapsed. Where that
// reconnect overlaps a dispatch by a few milliseconds, both paths can hand the same
// task to the same connection — the agent answers a retransmission from its
// running set or result cache rather than executing it twice, so the overlap
// costs nothing (see startTask on the agent side). A failure on one task is
// logged and skipped: one unreachable target must not stall the rest of the
// batch.
func (s *Service) dispatchReadyTasks(now time.Time) {
	ready, err := s.store.ReadyQueuedTasks(now)
	if err != nil {
		s.logger.Warn("scan ready tasks", zap.Error(err))
		return
	}
	for _, qt := range ready {
		if err := s.dispatchQueuedTask(qt.Task); err != nil {
			s.logger.Warn("dispatch ready task",
				zap.String("task_id", qt.Task.ID),
				zap.String("agent_id", qt.Task.AgentID),
				zap.Error(err))
		}
	}
}

// dispatchQueuedTask sends one due task to its agent, if that agent is
// connected, and marks it dispatched. A bounded send timeout ensures one
// stalled agent cannot freeze reapLoop and delay deferred work for the whole
// fleet.
func (s *Service) dispatchQueuedTask(task protocol.Task) error {
	s.mu.RLock()
	client, ok := s.clients[task.AgentID]
	s.mu.RUnlock()
	if !ok {
		// Offline: stay queued and let the reconnect path deliver it.
		return nil
	}
	sendCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := client.sendTaskContext(sendCtx, task); err != nil {
		// The client may be stalled or tearing down. Leave the task queued;
		// the next tick (or a reconnect) retries.
		return err
	}
	return s.store.MarkDispatched(task.ID)
}

// touchMinInterval throttles periodic last_seen_at writes to SQLite so high
// frequency pongs/heartbeats/acks do not serialize the store on every frame.
const touchMinInterval = 15 * time.Second

// prepareRegistration persists the agent's online state and fetches its queued
// tasks before the connection is published to s.clients, so hello_ack is always
// enqueued as the first outbound frame.
func (s *Service) prepareRegistration(client *agentConn, hello protocol.AgentHello) ([]protocol.Task, error) {
	now := time.Now().UTC()
	if err := s.store.UpsertAgent(AgentState{
		AgentID:     hello.AgentID,
		Hostname:    hello.Hostname,
		OS:          hello.OS,
		Arch:        hello.Arch,
		Tags:        hello.Tags,
		Fingerprint: hello.Fingerprint,
		Online:      true,
		LastSeenAt:  now,
		ConnectedAt: hello.ConnectedAt,
	}); err != nil {
		return nil, err
	}

	pending, err := s.store.PendingTasks(hello.AgentID)
	if err != nil {
		return nil, err
	}

	client.id = hello.AgentID
	client.meta = hello
	client.registeredAt = now
	client.lastTouchUnixNano.Store(now.UnixNano())
	return pending, nil
}

// publishClient exposes client in s.clients and retires any superseded session
// outside the hub lock.
func (s *Service) publishClient(client *agentConn) {
	s.mu.Lock()
	old := s.clients[client.id]
	s.clients[client.id] = client
	s.mu.Unlock()

	if old != nil && old != client {
		old.drainThenClose()
	}
}

func (s *Service) register(client *agentConn, hello protocol.AgentHello) ([]protocol.Task, error) {
	pending, err := s.prepareRegistration(client, hello)
	if err != nil {
		return nil, err
	}
	s.publishClient(client)
	return pending, nil
}

func (s *Service) touch(agentID string) {
	if err := s.store.SetAgentOnline(agentID, true, time.Now().UTC()); err != nil {
		s.logger.Warn("touch agent", zap.String("agent_id", agentID), zap.Error(err))
	}
}

func (s *Service) touchConn(client *agentConn) {
	if client == nil || client.id == "" {
		return
	}
	now := time.Now().UTC()
	prev := client.lastTouchUnixNano.Load()
	if prev > 0 && now.UnixNano()-prev < int64(touchMinInterval) {
		return
	}
	if !client.lastTouchUnixNano.CompareAndSwap(prev, now.UnixNano()) {
		return
	}
	if err := s.store.SetAgentOnline(client.id, true, now); err != nil {
		s.logger.Warn("touch agent", zap.String("agent_id", client.id), zap.Error(err))
	}
}

func (s *Service) unregister(client *agentConn) {
	if client.id == "" {
		// Unauthenticated peer: nothing is persisted, so it is enough to
		// flush whatever we told it (a rejection reason) and hang up.
		client.drainThenClose()
		return
	}

	s.mu.Lock()
	if current := s.clients[client.id]; current == client {
		delete(s.clients, client.id)
	}
	// A different session may already hold this agent id: register() retires
	// the previous connection for an id, so a reconnect lands here with the
	// replacement already in the map. That agent is online, not gone — this
	// teardown must not clear the live session's flag.
	superseded := s.clients[client.id] != nil
	s.mu.Unlock()

	now := time.Now().UTC()
	if !superseded {
		if err := s.store.SetAgentOnline(client.id, false, now); err != nil {
			s.logger.Warn("set agent offline", zap.String("agent_id", client.id), zap.Error(err))
		}
	}

	// Record the session ending. The online flag alone cannot answer "when did
	// this agent go away", and the connect row alone cannot tell a real
	// disconnect from a reconnect that replaced the socket.
	summary := "session ended"
	if superseded {
		summary = "session superseded by a newer connection"
	}
	if !client.registeredAt.IsZero() {
		summary = fmt.Sprintf("%s (session %s)", summary, formatSessionLength(now.Sub(client.registeredAt)))
	}
	s.auditAgentEvent(client, agentEvent{
		Kind:    "disconnect",
		AgentID: client.id,
		OK:      true,
		Summary: summary,
	})

	client.drainThenClose()
}

// formatSessionLength renders a session duration compactly for the audit row,
// rounded to the second: this is evidence, not a benchmark.
func formatSessionLength(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	return d.Round(time.Second).String()
}

// createTask builds and dispatch-or-queues one task. A zero releaseAt means
// "send now"; a future one defers the send (see dispatchOrQueue). The single
// -target route always passes zero.
func (s *Service) createTask(agentID, command string, timeoutSecs, priority int, releaseAt time.Time) (taskDispatchResponse, error) {
	task := protocol.Task{
		ID:          common.NewID(),
		AgentID:     agentID,
		Type:        "shell",
		Command:     command,
		TimeoutSecs: timeoutSecs,
		Priority:    priority,
		CreatedAt:   time.Now().UTC(),
	}

	// The gate: a task_dispatch plugin may refuse this task before it exists.
	//
	// It runs here — once, at admission — rather than on the deferred/requeue
	// paths, because the decision is about "the operator asked for this", not
	// about "the agent is free now". Gating again on dispatch would let the
	// same task be denied after its id was already handed back to the caller,
	// which is worse than either answer on its own.
	decision := s.plugins.Decide(context.Background(), "task_dispatch", task, common.PluginDecisionTimeout)
	for _, f := range decision.Failures {
		// Every fail-open fault along the chain is audited, even when a later
		// plugin allowed or denied the task.
		s.recordDispatchDecision(task, f)
	}
	if !decision.Allowed {
		s.recordDispatchDecision(task, decision)
	} else if len(decision.Failures) == 0 && decision.Decision != decisionAllow {
		s.recordDispatchDecision(task, decision)
	}
	if !decision.Allowed {
		return taskDispatchResponse{
			TaskID:     task.ID,
			AgentID:    task.AgentID,
			Denied:     true,
			DeniedBy:   decision.Plugin,
			DenyReason: decision.Reason,
		}, nil
	}

	dispatched, err := s.dispatchOrQueue(task, releaseAt)
	if err != nil {
		return taskDispatchResponse{}, err
	}
	return taskDispatchResponse{
		TaskID:     task.ID,
		AgentID:    task.AgentID,
		Dispatched: dispatched,
		QueuedOnly: !dispatched,
	}, nil
}

// recordDispatchDecision writes a plugin's task_dispatch outcome to the audit
// trail. A denial is a control-plane decision about an operator's command, so it
// belongs in the same table as the dispatch it replaces — otherwise "the task
// never ran" has no record at all.
//
// The actor is the plugin, not the operator: the operator did ask for the task,
// and the row has to say who refused it.
func (s *Service) recordDispatchDecision(task protocol.Task, decision PluginDecision) {
	status := http.StatusOK // fail-open outcomes let the task through
	ok := true
	summary := "decision=" + decision.Decision
	if !decision.Allowed {
		status = http.StatusForbidden
		ok = false
	}
	if decision.Reason != "" {
		summary += " reason=" + truncateForLog(decision.Reason, oplogMaxSummaryChars)
	}
	if decision.Plugin != "" {
		summary = "plugin=" + decision.Plugin + " " + summary
	}
	command, truncated := truncateBytes(task.Command, oplogMaxSummaryChars)
	summary += " command=" + command
	if truncated {
		summary += "…"
	}

	s.appendOpLog(OpLogEntry{
		RequestID:     common.NewID(),
		TS:            time.Now().UTC(),
		Plane:         "plugin",
		Actor:         decision.Plugin,
		UID:           -1,
		PID:           -1,
		Method:        "HOOK",
		Path:          "task_dispatch",
		Status:        status,
		OK:            ok,
		Ref:           task.ID,
		Agents:        []string{task.AgentID},
		ParamsSummary: summary,
	})
}

// agentIDPattern constrains target agent ids to a conservative charset:
// non-empty, no whitespace or control characters, bounded length. Ids arrive
// from an operator (agent_ids) or from an agent's own hello, and from there
// they are used as map keys, database keys, and log fields — a blank or
// control-laden id would create a queue nothing can ever claim or forge
// confusing audit rows.
var agentIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:@+-]{0,127}$`)

func validAgentID(id string) bool {
	return agentIDPattern.MatchString(id)
}

func (s *Service) resolveTargetAgentIDs(agentIDs, groupIDs, tags []string) ([]string, error) {
	set := make(map[string]struct{})
	for _, agentID := range agentIDs {
		agentID = strings.TrimSpace(agentID)
		if agentID == "" {
			// An empty id is not a wildcard and not a typo we can guess at;
			// silently queuing work for "" (as before) created a task no
			// agent could ever receive.
			return nil, errors.New("agent_ids must not contain an empty entry")
		}
		if !validAgentID(agentID) {
			return nil, fmt.Errorf("invalid agent id %q", truncateForLog(agentID, 64))
		}
		set[agentID] = struct{}{}
	}

	if len(groupIDs) > 0 {
		groupAgentIDs, err := s.store.ResolveGroupAgentIDs(groupIDs)
		if err != nil {
			return nil, err
		}
		for _, agentID := range groupAgentIDs {
			if agentID == "" {
				continue
			}
			set[agentID] = struct{}{}
		}
	}

	if len(tags) > 0 {
		agents, err := s.store.Agents()
		if err != nil {
			return nil, err
		}
		for _, agent := range agents {
			if matchAgentTags(agent.Tags, tags) {
				set[agent.AgentID] = struct{}{}
			}
		}
	}

	if len(set) == 0 {
		return nil, errors.New("no target agents")
	}

	targets := make([]string, 0, len(set))
	for agentID := range set {
		targets = append(targets, agentID)
	}
	sort.Strings(targets)
	return targets, nil
}

func (s *Service) sendTaskCancel(task protocol.Task) error {
	client, err := s.clientForAgent(task.AgentID)
	if err != nil {
		return err
	}
	return client.sendMessage(protocol.TypeTaskCancel, protocol.TaskCancel{
		TaskID:      task.ID,
		AgentID:     task.AgentID,
		RequestedAt: time.Now().UTC(),
	})
}

func (s *Service) requireOperatorAuth() gin.HandlerFunc {
	// The Unix socket carries no token: file permission 0600 is the access
	// boundary. Once the TCP escape hatch is enabled, every request on the
	// operator plane must prove the token.
	authRequired := s.cfg.OperatorListen != "" || s.cfg.OperatorUDSPath == ""
	return func(c *gin.Context) {
		if !authRequired || s.authorizedOperator(c.Request) {
			c.Next()
			return
		}
		// Persist the rejection before answering: a rejected request that
		// only lives in stdout is invisible to whoever asks "was someone
		// trying our token?" after the log rotated.
		s.logOperatorAuthFailure(c)
		// No WWW-Authenticate: it exists to trigger browser login prompts,
		// and there is no browser on this plane anymore.
		c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "unauthorized"})
	}
}

func (s *Service) authorizedOperator(r *http.Request) bool {
	token := s.cfg.APIToken
	if token == "" {
		return false
	}
	// Two accepted forms: Bearer (what the CLI sends) and Basic (curl -u
	// ergonomics). The old X-Auth-Token custom header had no caller left
	// after the dashboard was removed.
	if auth := strings.TrimSpace(r.Header.Get("Authorization")); auth != "" {
		if user, pass, ok := r.BasicAuth(); ok && user != "" {
			return subtle.ConstantTimeCompare([]byte(pass), []byte(token)) == 1
		}
		if bearer, ok := strings.CutPrefix(auth, "Bearer "); ok {
			return subtle.ConstantTimeCompare([]byte(strings.TrimSpace(bearer)), []byte(token)) == 1
		}
	}
	return false
}

func buildServerTLSConfig(cfg Config) (*tls.Config, error) {
	if cfg.TLSCertFile == "" || cfg.TLSKeyFile == "" {
		return nil, nil
	}

	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS13,
	}
	if cfg.ClientCAFile == "" {
		return tlsCfg, nil
	}

	caPEM, err := os.ReadFile(cfg.ClientCAFile)
	if err != nil {
		return nil, fmt.Errorf("read client ca: %w", err)
	}

	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, errors.New("append client ca failed")
	}

	tlsCfg.ClientCAs = pool
	tlsCfg.ClientAuth = tls.RequireAndVerifyClientCert
	return tlsCfg, nil
}

func queryLimit(c *gin.Context, fallback, max int) int {
	limit, err := strconv.Atoi(c.DefaultQuery("limit", strconv.Itoa(fallback)))
	if err != nil || limit <= 0 {
		return fallback
	}
	if limit > max {
		return max
	}
	return limit
}
