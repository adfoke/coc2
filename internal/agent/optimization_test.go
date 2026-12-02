package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"go.uber.org/zap"

	"coc2/internal/protocol"
)

// TestDeliverTaskResultQueuesWhenDisconnected guards P0-3: a task that
// completes while the agent has no active WebSocket session must remain in
// pendingResults so reconnect flushes it right after hello_ack.
func TestDeliverTaskResultQueuesWhenDisconnected(t *testing.T) {
	c := &Client{
		agentID:        "agent-1",
		results:        make(map[string]cachedTaskResult),
		pendingResults: make(map[string]protocol.TaskResult),
	}

	res := protocol.TaskResult{
		TaskID:      "t-offline-done",
		AgentID:     "agent-1",
		Status:      "success",
		Stdout:      "completed while reconnecting",
		CompletedAt: time.Now().UTC(),
	}
	c.deliverTaskResult(nil, res)

	c.pendingMu.Lock()
	queued, ok := c.pendingResults[res.TaskID]
	c.pendingMu.Unlock()
	if !ok || queued.Stdout != res.Stdout {
		t.Fatalf("completed task result was not queued for reconnect: ok=%v got=%+v", ok, queued)
	}
}

// TestCacheResultRespectsByteBudget guards P1-5: large outputs must evict
// older cached results so the agent cache cannot grow to 256 * 2 MiB.
func TestCacheResultRespectsByteBudget(t *testing.T) {
	c := &Client{
		results: make(map[string]cachedTaskResult),
	}

	big := strings.Repeat("x", 2<<20) // 2 MiB each
	for i := range 12 {               // 24 MiB total > 16 MiB cap
		c.cacheResult(protocol.TaskResult{
			TaskID: fmt.Sprintf("big-%02d", i),
			Stdout: big,
		})
		time.Sleep(time.Millisecond)
	}

	c.resultMu.Lock()
	defer c.resultMu.Unlock()
	total := 0
	for _, entry := range c.results {
		total += resultByteSize(entry.result)
	}
	if total > maxCachedResultBytes {
		t.Fatalf("cached results byte size = %d, exceeds cap %d", total, maxCachedResultBytes)
	}
	if _, ok := c.results["big-11"]; !ok {
		t.Fatal("most recent result must remain cached")
	}
	if _, ok := c.results["big-00"]; ok {
		t.Fatal("oldest large result should have been evicted under byte cap")
	}
}

// TestAgentReconnectFlushesPendingTaskResult is the end-to-end regression for
// P0-3: a task dispatched on session 1 completes after session 1 drops; when
// session 2 connects, the agent must flush the completed result on session 2
// instead of dropping it on the closed session 1 socket.
func TestAgentReconnectFlushesPendingTaskResult(t *testing.T) {
	var sessions atomic.Int32
	resultCh := make(chan protocol.TaskResult, 1)

	up := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()

		num := sessions.Add(1)
		conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		opcode, raw, err := conn.ReadMessage()
		if err != nil {
			return
		}
		in, err := protocol.DecodeFrame(opcode, raw)
		if err != nil || in.MsgType != protocol.TypeHello {
			return
		}
		hello, err := protocol.PayloadOf[protocol.AgentHello](in)
		if err != nil {
			return
		}

		ackRaw, _ := protocol.MarshalMessage(protocol.TypeHelloAck, protocol.HelloAck{
			ServerTime: time.Now().UTC(),
			AgentID:    hello.AgentID,
		})
		if err := conn.WriteMessage(websocket.TextMessage, ackRaw); err != nil {
			return
		}

		if num == 1 {
			// Dispatch a task that takes ~400ms, wait for task_ack, then
			// abruptly sever session 1 while the task is still running.
			taskRaw, _ := protocol.MarshalMessage(protocol.TypeTaskDispatch, protocol.Task{
				ID:          "t-across-reconnect",
				AgentID:     hello.AgentID,
				Type:        "shell",
				Command:     "sleep 0.4 && echo survived-reconnect",
				TimeoutSecs: 10,
				CreatedAt:   time.Now().UTC(),
			})
			if err := conn.WriteMessage(websocket.TextMessage, taskRaw); err != nil {
				return
			}
			conn.SetReadDeadline(time.Now().Add(5 * time.Second))
			_, _, _ = conn.ReadMessage() // task_ack
			return                       // closes session 1 mid-task
		}

		// Session 2: do NOT re-dispatch the task; wait for the agent to flush
		// the pending result right after hello_ack (or when the command ends).
		for {
			conn.SetReadDeadline(time.Now().Add(5 * time.Second))
			op, msg, err := conn.ReadMessage()
			if err != nil {
				return
			}
			frame, err := protocol.DecodeFrame(op, msg)
			if err != nil {
				continue
			}
			if frame.MsgType == protocol.TypeTaskResult {
				var res protocol.TaskResult
				if err := json.Unmarshal(frame.Payload, &res); err == nil {
					resultCh <- res
					return
				}
			}
		}
	}))
	defer srv.Close()

	wsURL := "ws://" + strings.TrimPrefix(srv.URL, "http://") + "/ws/agent"
	client, err := New(Config{
		ServerURL:         wsURL,
		Token:             "tok",
		AgentID:           "agent-reconnect",
		HeartbeatInterval: time.Hour,
		MaxBackoff:        time.Second,
	}, zap.NewNop())
	if err != nil {
		t.Fatalf("new client: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan error, 1)
	go func() { runDone <- client.Run(ctx) }()

	select {
	case res := <-resultCh:
		if res.TaskID != "t-across-reconnect" || res.Status != "success" || !strings.Contains(res.Stdout, "survived-reconnect") {
			t.Fatalf("unexpected flushed result: %+v", res)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("task result was never flushed on reconnect")
	}

	cancel()
	select {
	case <-runDone:
	case <-time.After(5 * time.Second):
		t.Fatal("agent Run did not exit on cancel")
	}
}
