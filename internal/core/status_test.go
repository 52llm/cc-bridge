package core

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/52llm/cc-bridge/internal/config"
)

func TestIPCStatusReportsActiveRunsAndAuth(t *testing.T) {
	tmp := t.TempDir()
	cfg := &config.Config{
		Bridge: config.BridgeConfig{
			DataDir:           tmp,
			DefaultAgent:      "codex",
			DefaultWorkspace:  "main",
			MaxConcurrentRuns: 4,
		},
	}

	eng := &Engine{
		cfg:         cfg,
		sem:         make(chan struct{}, 4),
		activeTurns: make(map[string]*activeRun),
		stopCh:      make(chan struct{}),
		startedAt:   time.Now().Add(-5 * time.Second),
	}

	ipc, err := NewIPCServer(filepath.Join(tmp, "cc-bridge.sock"), eng)
	if err != nil {
		t.Fatalf("new ipc: %v", err)
	}

	// Idle state (empty token permitted for local CLI).
	req := httptest.NewRequest(http.MethodGet, "/v1/status", nil)
	rec := httptest.NewRecorder()
	ipc.handleStatus(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var st EngineStatus
	if err := json.Unmarshal(rec.Body.Bytes(), &st); err != nil {
		t.Fatalf("unmarshal status: %v", err)
	}
	if !st.OK || st.ActiveRuns != 0 || st.ActiveTurns != 0 || st.MaxConcurrentRuns != 4 {
		t.Fatalf("unexpected idle status: %+v", st)
	}

	// Simulate 1 interactive turn + 1 background cron run.
	eng.sem <- struct{}{}
	eng.sem <- struct{}{}
	eng.activeTurns["feishu:oc_1|main"] = &activeRun{
		senderID:  "ou_secret",
		imKey:     "feishu:oc_1",
		workspace: "main",
		agent:     "codex",
		startedAt: time.Now().Add(-3 * time.Second),
	}

	rec = httptest.NewRecorder()
	ipc.handleStatus(rec, httptest.NewRequest(http.MethodGet, "/v1/status", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &st); err != nil {
		t.Fatalf("unmarshal active status: %v", err)
	}
	if st.ActiveRuns != 2 || st.ActiveTurns != 1 || len(st.Turns) != 1 {
		t.Fatalf("unexpected active status: %+v", st)
	}
	if st.Turns[0].Workspace != "main" || st.Turns[0].Agent != "codex" {
		t.Fatalf("unexpected turn info: %+v", st.Turns[0])
	}

	// Invalid token must be rejected.
	badReq := httptest.NewRequest(http.MethodGet, "/v1/status", nil)
	badReq.Header.Set("X-CC-Bridge-Token", "invalid-token")
	badRec := httptest.NewRecorder()
	ipc.handleStatus(badRec, badReq)
	if badRec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for bad token, got %d", badRec.Code)
	}
}
