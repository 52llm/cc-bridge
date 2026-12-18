package harness

import (
	"context"
	"testing"
	"time"

	"github.com/52llm/cc-bridge/internal/config"
)

func TestCodexAppServerHandshakeAndClose(t *testing.T) {
	if _, err := CheckBinary("codex"); err != nil {
		t.Skip("codex binary not available")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	cfg := config.CodexConfig{
		Bin:           "codex",
		CodexHome:     t.TempDir(),
		OpenAIBaseURL: "https://example.invalid/v1",
		APIKey:        "sk-dummy-handshake-test",
	}
	profile := config.ProfileConfig{
		Name:      "test",
		InjectEnv: map[string]string{"APP_ROLE": "admin"},
	}

	client, err := startCodexClient(ctx, cfg, t.TempDir(), profile, nil)
	if err != nil {
		t.Fatalf("startCodexClient failed: %v", err)
	}
	defer client.close()

	if !client.isAlive() {
		t.Fatalf("expected codex app-server client to be alive")
	}

	// Verify thread/start succeeds over JSON-RPC.
	var resp struct {
		Thread struct {
			ID string `json:"id"`
		} `json:"thread"`
	}
	if err := client.call(ctx, "thread/start", map[string]any{
		"cwd":            t.TempDir(),
		"approvalPolicy": "never",
		"sandbox":        "workspace-write",
	}, &resp); err != nil {
		t.Fatalf("thread/start failed: %v", err)
	}
	if resp.Thread.ID == "" {
		t.Fatalf("expected non-empty thread id")
	}
}
