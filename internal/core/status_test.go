package core

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/52llm/cc-bridge/internal/config"
	"github.com/52llm/cc-bridge/internal/im"
	"github.com/52llm/cc-bridge/internal/store"
	"github.com/52llm/cc-bridge/internal/types"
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

func TestIPCSendRawCardAndQuoteLookup(t *testing.T) {
	tmp := t.TempDir()
	st, err := store.Open(filepath.Join(tmp, "cc-bridge.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	fp := &fakePlatform{}
	cfg := &config.Config{
		Bridge: config.BridgeConfig{
			DataDir:           tmp,
			BotTitle:          "bot",
			DefaultAgent:      "codex",
			DefaultWorkspace:  "main",
			MaxConcurrentRuns: 2,
		},
		Workspaces: map[string]config.WorkspaceConfig{
			"main": {Name: "main", Path: tmp, Agent: "codex", Mode: "ws"},
		},
	}
	eng, err := NewEngine(cfg, st, fp)
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}

	rawCard := im.BuildMarkdownCard("Daily Alert", "Postpaid dropped by 54%.", "red")
	body, _ := json.Marshal(IPCSendReq{
		SessionKey: "feishu:oc_chat1",
		RawCard:    rawCard,
		Title:      "Daily Alert",
		Summary:    "Postpaid dropped by 54%.",
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/send", bytes.NewReader(body))
	req.Header.Set("X-CC-Bridge-Token", eng.ipc.TokenFor(true))
	rec := httptest.NewRecorder()
	eng.ipc.handleSend(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}

	var resp struct {
		OK        bool   `json:"ok"`
		MessageID string `json:"message_id"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal send resp: %v", err)
	}
	if !resp.OK || resp.MessageID == "" {
		t.Fatalf("expected ok=true and non-empty message_id, got %+v", resp)
	}

	// Quoting that message_id restores full card title + body from SQLite outbound_messages.
	quoted := eng.resolveQuotedText(context.Background(), resp.MessageID)
	if !strings.Contains(quoted, "Daily Alert") || !strings.Contains(quoted, "Postpaid dropped by 54%.") {
		t.Fatalf("expected full quoted card text from local outbound store, got %q", quoted)
	}
}

func TestStatusReflectsWorkspaceConfigAndPromptStaysObjective(t *testing.T) {
	tmp := t.TempDir()
	st, err := store.Open(filepath.Join(tmp, "cc-bridge.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	fp := &fakePlatform{}
	cfg := &config.Config{
		Bridge: config.BridgeConfig{
			DataDir:           tmp,
			BotTitle:          "bot",
			DefaultAgent:      "codex",
			DefaultWorkspace:  "main",
			MaxConcurrentRuns: 2,
		},
		Workspaces: map[string]config.WorkspaceConfig{
			"main": {Name: "main", Path: tmp, Agent: "codex", Mode: "full", Model: "model-v2"},
		},
	}
	eng := &Engine{
		cfg:         cfg,
		store:       st,
		platform:    fp,
		activeTurns: make(map[string]*activeRun),
	}

	target := types.Target{Platform: "feishu", ChatID: "oc_1"}
	eng.handleSlashCommand(types.InboundMsg{Text: "/status"}, "feishu:oc_1", target, true)
	if len(fp.sent) == 0 {
		t.Fatalf("expected /status reply")
	}
	lastMsg := fp.sent[len(fp.sent)-1].Markdown
	if !strings.Contains(lastMsg, "`full`") || !strings.Contains(lastMsg, "`model-v2`") {
		t.Fatalf("expected /status to display workspace config defaults, got %q", lastMsg)
	}

	prompt := eng.buildUserPrompt(
		types.InboundMsg{Platform: "feishu", SenderID: "ou_1", ChatID: "oc_1", ChatType: "p2p", MessageID: "om_1", Text: "hello"},
		"feishu:oc_1", cfg.Workspaces["main"], "", nil,
	)
	if !strings.Contains(prompt, "[IM Context]") || strings.Contains(prompt, "[Bridge 能力提示]") {
		t.Fatalf("expected objective prompt header without implicit capability prose, got %q", prompt)
	}
}
