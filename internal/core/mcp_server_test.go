package core

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/52llm/cc-bridge/internal/config"
	"github.com/52llm/cc-bridge/internal/store"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type headerRoundTripper struct {
	base    http.RoundTripper
	headers map[string]string
}

func (h *headerRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	for k, v := range h.headers {
		clone.Header.Set(k, v)
	}
	return h.base.RoundTrip(clone)
}

func TestMCPServerOfficialSDKStreamableHTTP(t *testing.T) {
	tmp := t.TempDir()
	st, err := store.Open(filepath.Join(tmp, "cc-bridge.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	fp := &cujPlatform{}
	cfg := &config.Config{
		Bridge: config.BridgeConfig{
			DataDir:           tmp,
			BotTitle:          "Bridge",
			DefaultAgent:      "codex",
			DefaultWorkspace:  "main",
			MaxConcurrentRuns: 2,
		},
		IM: config.IMConfig{
			Feishu: config.FeishuConfig{
				AdminUsers: []string{"ou_admin"},
			},
		},
		Workspaces: map[string]config.WorkspaceConfig{
			"main": {Name: "main", Path: tmp, Agent: "codex", Mode: "ws"},
		},
	}
	eng, err := NewEngine(cfg, st, fp)
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	if err := eng.mcp.Start(); err != nil {
		t.Fatalf("start mcp server: %v", err)
	}
	defer func() { _ = eng.mcp.Stop(context.Background()) }()

	connect := func(token, sessionKey string) (*mcp.ClientSession, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		hdrs := map[string]string{}
		if token != "" {
			hdrs["Authorization"] = "Bearer " + token
		}
		if sessionKey != "" {
			hdrs["X-CC-Bridge-Session-Key"] = sessionKey
		}
		cli := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "1.0.0"}, nil)
		transport := &mcp.StreamableClientTransport{
			Endpoint: eng.mcp.url,
			HTTPClient: &http.Client{
				Timeout:   5 * time.Second,
				Transport: &headerRoundTripper{base: http.DefaultTransport, headers: hdrs},
			},
			DisableStandaloneSSE: true,
		}
		return cli.Connect(ctx, transport, nil)
	}

	// 1. Missing bearer token fails handshake with 401.
	if cs, err := connect("", "feishu:oc_1"); err == nil {
		_ = cs.Close()
		t.Fatalf("expected unauthorized connect to fail")
	}

	// 2. Admin client connects via official Streamable HTTP transport.
	adminSession, err := connect(eng.ipc.TokenFor(true), "feishu:oc_1")
	if err != nil {
		t.Fatalf("admin mcp connect failed: %v", err)
	}
	defer adminSession.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 3. ListTools exposes typed send + cron tools.
	listed, err := adminSession.ListTools(ctx, &mcp.ListToolsParams{})
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	toolNames := map[string]bool{}
	for _, tl := range listed.Tools {
		toolNames[tl.Name] = true
	}
	for _, want := range []string{"bridge_send_message", "bridge_send_file", "bridge_cron_list", "bridge_cron_add", "bridge_cron_delete"} {
		if !toolNames[want] {
			t.Fatalf("missing expected MCP tool %q, got %v", want, toolNames)
		}
	}

	// 4. bridge_send_message uses header default session_key.
	sendRes, err := adminSession.CallTool(ctx, &mcp.CallToolParams{
		Name:      "bridge_send_message",
		Arguments: map[string]any{"text": "hello via official mcp sdk"},
	})
	if err != nil || sendRes.IsError {
		t.Fatalf("bridge_send_message failed: err=%v res=%+v", err, sendRes)
	}
	if sent := fp.snapshot(); len(sent) != 1 || sent[0].Markdown != "hello via official mcp sdk" {
		t.Fatalf("expected 1 sent card from mcp tool, got %+v", sent)
	}

	// 5. Scoped token cannot target inactive foreign session.
	scopedSession, err := connect(eng.ipc.TokenFor(false), "feishu:oc_foreign")
	if err != nil {
		t.Fatalf("scoped mcp connect failed: %v", err)
	}
	defer scopedSession.Close()

	scopedRes, err := scopedSession.CallTool(ctx, &mcp.CallToolParams{
		Name:      "bridge_send_message",
		Arguments: map[string]any{"text": "spam"},
	})
	if err != nil {
		t.Fatalf("expected tool-level error rather than transport error, got %v", err)
	}
	if !scopedRes.IsError {
		t.Fatalf("expected IsError=true for scoped foreign send, got %+v", scopedRes)
	}

	// 6. bridge_cron_add + bridge_cron_list + bridge_cron_delete roundtrip.
	addRes, err := adminSession.CallTool(ctx, &mcp.CallToolParams{
		Name: "bridge_cron_add",
		Arguments: map[string]any{
			"name":   "mcp-remind",
			"run_at": "30m",
			"kind":   "remind",
			"prompt": "check deploy",
		},
	})
	if err != nil || addRes.IsError {
		t.Fatalf("bridge_cron_add failed: err=%v res=%+v", err, addRes)
	}
	var added cronAddOutput
	rawAdd, _ := json.Marshal(addRes.StructuredContent)
	if err := json.Unmarshal(rawAdd, &added); err != nil || added.Job.ID == "" {
		t.Fatalf("expected structured cronAddOutput with job ID, got raw=%s err=%v", rawAdd, err)
	}

	listRes, err := adminSession.CallTool(ctx, &mcp.CallToolParams{
		Name:      "bridge_cron_list",
		Arguments: map[string]any{},
	})
	if err != nil || listRes.IsError {
		t.Fatalf("bridge_cron_list failed: err=%v res=%+v", err, listRes)
	}
	rawList, _ := json.Marshal(listRes.StructuredContent)
	if !strings.Contains(string(rawList), "mcp-remind") {
		t.Fatalf("expected mcp-remind in bridge_cron_list, got %s", rawList)
	}

	delRes, err := adminSession.CallTool(ctx, &mcp.CallToolParams{
		Name:      "bridge_cron_delete",
		Arguments: map[string]any{"id": added.Job.ID},
	})
	if err != nil || delRes.IsError {
		t.Fatalf("bridge_cron_delete failed: err=%v res=%+v", err, delRes)
	}
}
