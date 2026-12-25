package harness

import (
	"context"
	"testing"
	"time"

	"github.com/52llm/cc-bridge/internal/config"
)

func TestCodexAppServerHandshakeAndPerThreadEnv(t *testing.T) {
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

	client, err := startCodexClient(ctx, cfg, t.TempDir(), map[string]string{"CC_BRIDGE_SOCK": "/tmp/test.sock"})
	if err != nil {
		t.Fatalf("startCodexClient failed: %v", err)
	}
	defer client.close()

	if !client.isAlive() {
		t.Fatalf("expected codex app-server client to be alive")
	}

	threadCfg := buildThreadEnvConfig(map[string]string{
		"CC_BRIDGE_SENDER_ID": "ou_sender_1",
		"CC_BRIDGE_CHAT_ID":   "oc_chat_1",
	})

	var resp struct {
		Thread struct {
			ID string `json:"id"`
		} `json:"thread"`
	}
	if err := client.call(ctx, "thread/start", map[string]any{
		"cwd":            t.TempDir(),
		"approvalPolicy": "never",
		"sandbox":        "workspace-write",
		"config":         threadCfg,
	}, &resp); err != nil {
		t.Fatalf("thread/start failed: %v", err)
	}
	if resp.Thread.ID == "" {
		t.Fatalf("expected non-empty thread id")
	}
}

func TestEnvSignatureIgnoresTransientMsgID(t *testing.T) {
	sig1 := envSignature(map[string]string{
		"CC_BRIDGE_SENDER_ID": "ou_1",
		"CC_BRIDGE_TOKEN":     "tok_a",
		"CC_BRIDGE_MSG_ID":    "om_1",
	})
	sig2 := envSignature(map[string]string{
		"CC_BRIDGE_SENDER_ID": "ou_1",
		"CC_BRIDGE_TOKEN":     "tok_a",
		"CC_BRIDGE_MSG_ID":    "om_2",
	})
	if sig1 != sig2 {
		t.Fatalf("expected envSignature to ignore transient CC_BRIDGE_MSG_ID: %q != %q", sig1, sig2)
	}
	sig3 := envSignature(map[string]string{
		"CC_BRIDGE_SENDER_ID": "ou_2",
		"CC_BRIDGE_TOKEN":     "tok_b",
		"CC_BRIDGE_MSG_ID":    "om_2",
	})
	if sig1 == sig3 {
		t.Fatalf("expected envSignature to differ when sender/token changes")
	}
}
