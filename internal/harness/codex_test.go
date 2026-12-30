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

func TestStderrNoiseFilterAggregatesStatsig(t *testing.T) {
	f := newStderrNoiseFilter(time.Hour)
	t0 := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)

	// Non-noise lines pass through immediately.
	if out, ok := f.filter("ERROR codex_app_server: real error", t0); !ok || out != "ERROR codex_app_server: real error" {
		t.Fatalf("expected non-noise line to pass through, got ok=%v out=%q", ok, out)
	}

	// First statsig line emits once with aggregation notice.
	noise := "2026-12-30T10:00:00Z ERROR statsig_client::adapters::evaluations: timed out"
	if out, ok := f.filter(noise, t0); !ok || out == "" {
		t.Fatalf("expected first statsig line to be logged")
	}

	// Subsequent lines within 1h are suppressed.
	for i := 1; i <= 5; i++ {
		if _, ok := f.filter(noise, t0.Add(time.Duration(i)*time.Minute)); ok {
			t.Fatalf("expected statsig noise #%d within interval to be suppressed", i)
		}
	}

	// After 1h, emits a single aggregated summary line.
	out, ok := f.filter(noise, t0.Add(time.Hour))
	if !ok || out != "suppressed 6 statsig_client telemetry errors in the last 1h0m0s" {
		t.Fatalf("unexpected hourly summary: ok=%v out=%q", ok, out)
	}
}
