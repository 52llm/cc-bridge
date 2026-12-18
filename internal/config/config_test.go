package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestExpandEnvAndDefaults(t *testing.T) {
	t.Setenv("TEST_BRIDGE_A", "hello")
	t.Setenv("TEST_BRIDGE_EMPTY", "")

	got := ExpandEnv("a=${TEST_BRIDGE_A} b=${TEST_BRIDGE_MISSING:-fallback} c=${TEST_BRIDGE_EMPTY:-def}")
	want := "a=hello b=fallback c=def"
	if got != want {
		t.Fatalf("ExpandEnv = %q, want %q", got, want)
	}
}

func TestValidateWorkspacePathGuardrails(t *testing.T) {
	for _, bad := range []string{"/", "/etc", "/tmp", "relative/path"} {
		if _, err := ValidateWorkspacePath(bad); err == nil {
			t.Fatalf("expected error for forbidden path %q", bad)
		}
	}
	dir := t.TempDir()
	got, err := ValidateWorkspacePath(dir)
	if err != nil {
		t.Fatalf("unexpected error for valid dir %q: %v", dir, err)
	}
	if got != filepath.Clean(dir) {
		t.Fatalf("got %q, want %q", got, filepath.Clean(dir))
	}
}

func TestLoadDualProfileConfigAndResolution(t *testing.T) {
	wsDir := t.TempDir()
	dataDir := filepath.Join(t.TempDir(), "data")

	t.Setenv("TEST_WS_DIR", wsDir)
	t.Setenv("TEST_DATA_DIR", dataDir)
	t.Setenv("TEST_ADMIN_UID", "ou_admin_123")

	cfgTOML := `
[bridge]
data_dir = "${TEST_DATA_DIR}"
bot_title = "Ops Assistant"
default_agent = "codex"
default_workspace = "main"
steer_on_busy = true

[im.feishu]
app_id = "cli_test"
app_secret = "sec_test"

[profiles.admin]
users = ["${TEST_ADMIN_UID}"]
mode = "ws"
codex_network_access = true
allowed_commands = ["*"]
allow_cron = true
allow_card_hook = true

[profiles.viewer]
default = true
mode = "ro"
lock_workspace = "main"
allowed_commands = ["/new", "/status", "/stop", "/whoami", "/help"]
allow_cron = false
allow_card_hook = false

[workspaces.main]
group = "work"
path = "${TEST_WS_DIR}"
agent = "codex"
mode = "ws"
`
	cfgPath := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(cfgPath, []byte(cfgTOML), 0o600); err != nil {
		t.Fatalf("write temp config: %v", err)
	}

	cfg, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if cfg.Bridge.DataDir != filepath.Clean(dataDir) {
		t.Fatalf("Bridge.DataDir = %q, want %q", cfg.Bridge.DataDir, filepath.Clean(dataDir))
	}
	if cfg.Bridge.BotTitle != "Ops Assistant" || !cfg.Bridge.SteerOnBusy {
		t.Fatalf("Bridge section mismatch: %+v", cfg.Bridge)
	}

	adminP, ok := cfg.ResolveProfile("ou_admin_123")
	if !ok || adminP.Name != "admin" {
		t.Fatalf("expected admin profile, got ok=%v profile=%+v", ok, adminP)
	}
	if !adminP.AllowsCommand("/mode") || !adminP.AllowCron || !adminP.AllowCardHook {
		t.Fatalf("admin profile missing expected privileges: %+v", adminP)
	}

	viewerP, ok := cfg.ResolveProfile("ou_other_member")
	if !ok || viewerP.Name != "viewer" {
		t.Fatalf("expected default viewer profile, got ok=%v profile=%+v", ok, viewerP)
	}
	if viewerP.AllowsCommand("/mode") || viewerP.AllowsCommand("/cd") || viewerP.AllowsCommand("/cron") {
		t.Fatalf("viewer profile should not allow privileged slash commands")
	}
	if !viewerP.AllowsCommand("/new") || !viewerP.AllowsCommand("/stop") || !viewerP.AllowsCommand("/status") {
		t.Fatalf("viewer profile should allow basic commands")
	}
	if viewerP.AllowCron || viewerP.AllowCardHook || viewerP.LockWorkspace != "main" {
		t.Fatalf("viewer profile restrictions mismatch: %+v", viewerP)
	}
}
