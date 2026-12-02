package cli

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// TestHoistGlobalsRespectsDoubleDashAndFlagValues guards P3: passing a global
// flag name as the value of a command flag (e.g. `run --cmd --pretty`) or
// after `--` must not hijack it as a global flag.
func TestHoistGlobalsRespectsDoubleDashAndFlagValues(t *testing.T) {
	r := &Registry{}
	RegisterAll(r)

	rest, globals := r.hoistGlobalsForRegistry([]string{
		"run", "--agents", "a1", "--cmd", "--pretty", "--timeout", "5s",
	})
	if strings.Join(globals, " ") != "--timeout 5s" {
		t.Fatalf("globals = %v, want [--timeout 5s] (--pretty belongs to --cmd)", globals)
	}
	if strings.Join(rest, " ") != "run --agents a1 --cmd --pretty" {
		t.Fatalf("rest = %v", rest)
	}

	rest2, globals2 := hoistGlobals([]string{"run", "--", "--pretty", "-server", "x"})
	if len(globals2) != 0 {
		t.Fatalf("flags after -- must not be hoisted: globals=%v", globals2)
	}
	if strings.Join(rest2, " ") != "run -- --pretty -server x" {
		t.Fatalf("rest after -- = %v", rest2)
	}
}

// TestClientReusesHTTPClient guards P2-3: repeated calls reuse one *http.Client
// and its transport pool instead of allocating a fresh transport per request.
func TestClientReusesHTTPClient(t *testing.T) {
	c := NewClient("http://127.0.0.1:8081", "tok", 5*time.Second, false, TLSFiles{})
	h1, _, err := c.httpClient()
	if err != nil {
		t.Fatalf("first httpClient: %v", err)
	}
	h2, _, err := c.httpClient()
	if err != nil {
		t.Fatalf("second httpClient: %v", err)
	}
	if h1 != h2 {
		t.Fatal("Client must reuse a single *http.Client instance across requests")
	}
}

// TestRunWaitSharedDeadlineEmitsPartialResults guards P2-3: when one target in
// a multi-agent --wait times out, the CLI must stay bounded by a single shared
// wait-timeout AND still emit the completed results of the other targets on
// stdout before exiting 1 with wait_timeout.
func TestRunWaitSharedDeadlineEmitsPartialResults(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/tasks/batch", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"count": 2,
			"tasks": []map[string]any{
				{"task_id": "t-fast", "agent_id": "a1", "dispatched": true},
				{"task_id": "t-slow", "agent_id": "a2", "dispatched": true},
			},
		})
	})
	mux.HandleFunc("GET /api/v1/tasks/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if id == "t-fast" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"task":   map[string]any{"id": id},
				"state":  "success",
				"result": map[string]any{"exit_code": 0, "stdout": "fast-ok", "duration_ms": 3},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"task":  map[string]any{"id": id},
			"state": "dispatched",
		})
	})
	ts := httptest.NewServer(mux)
	defer ts.Close()

	r := &Registry{}
	RegisterAll(r)

	start := time.Now()
	code, stdout, stderr := runWait(t, r, ts, "run", "--cmd", "uptime",
		"--agents", "a1,a2", "--yes", "--spread", "0s", "--wait", "--wait-timeout", "350ms")
	elapsed := time.Since(start)

	if code != ExitFailure || !strings.Contains(stderr, "wait_timeout") {
		t.Fatalf("code=%d stderr=%s, want exit 1 with wait_timeout", code, stderr)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("shared wait-timeout took %s, expected ~350ms", elapsed)
	}
	var doc struct {
		AllOK   bool `json:"all_ok"`
		Results []struct {
			TaskID string `json:"task_id"`
			State  string `json:"state"`
			Stdout string `json:"stdout"`
		} `json:"results"`
	}
	if err := json.Unmarshal([]byte(stdout), &doc); err != nil {
		t.Fatalf("stdout must still emit partial results JSON on wait_timeout: %v (stdout=%q)", err, stdout)
	}
	if doc.AllOK || len(doc.Results) != 2 {
		t.Fatalf("unexpected partial results doc: %+v", doc)
	}
	if doc.Results[0].State != "success" || doc.Results[0].Stdout != "fast-ok" {
		t.Fatalf("fast task result was lost: %+v", doc.Results[0])
	}
	if doc.Results[1].State != "dispatched" {
		t.Fatalf("slow task state = %q, want dispatched", doc.Results[1].State)
	}
}

func TestGroupsDeleteAndVersionCommands(t *testing.T) {
	deleted := ""
	mux := http.NewServeMux()
	mux.HandleFunc("DELETE /api/v1/groups/{id}", func(w http.ResponseWriter, r *http.Request) {
		deleted = r.PathValue("id")
		_ = json.NewEncoder(w).Encode(map[string]any{"deleted": true, "id": deleted})
	})
	ts := httptest.NewServer(mux)
	defer ts.Close()

	r := &Registry{}
	RegisterAll(r)

	code, stdout, stderr := run(t, r, "version")
	if code != ExitOK || !strings.Contains(stdout, `"version"`) {
		t.Fatalf("version: code=%d stdout=%s stderr=%s", code, stdout, stderr)
	}

	code, stdout, stderr = runWait(t, r, ts, "groups", "delete", "grp-9")
	if code != ExitOK || deleted != "grp-9" || !strings.Contains(stdout, `"deleted":true`) {
		t.Fatalf("groups delete: code=%d deleted=%q stdout=%s stderr=%s", code, deleted, stdout, stderr)
	}
}
