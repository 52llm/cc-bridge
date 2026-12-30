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

func TestLoadConfigAndAccessControl(t *testing.T) {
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
admin_users = ["${TEST_ADMIN_UID}"]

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
	if cfg.Bridge.BotTitle != "Ops Assistant" || cfg.Bridge.EffectiveSteerMode() != "always" {
		t.Fatalf("Bridge section mismatch: %+v steer_mode=%q", cfg.Bridge, cfg.Bridge.EffectiveSteerMode())
	}
	if cfg.Cron.MisfireGraceSec != 300 {
		t.Fatalf("expected default Cron.MisfireGraceSec=300, got %d", cfg.Cron.MisfireGraceSec)
	}
	if !cfg.Codex.NetworkAccessEnabled() {
		t.Fatalf("expected Codex.NetworkAccessEnabled() default true")
	}
	if !cfg.IM.Feishu.RequireMentionInGroupEnabled() {
		t.Fatalf("expected IM.Feishu.RequireMentionInGroupEnabled() default true")
	}

	// Empty allowed_users allows everyone; admin_users controls bridge-admin operations.
	if !cfg.IsUserAllowed("ou_admin_123") || !cfg.IsBridgeAdmin("ou_admin_123") {
		t.Fatalf("expected admin user allowed and bridge admin")
	}
	if !cfg.IsUserAllowed("ou_other_member") {
		t.Fatalf("expected regular user allowed when allowed_users is empty")
	}
	if cfg.IsBridgeAdmin("ou_other_member") {
		t.Fatalf("regular user should not be bridge admin when admin_users is set")
	}

	// Personal mode: explicit allowed_users and empty admin_users -> allowed user is bridge admin.
	cfg.IM.Feishu.AllowedUsers = []string{"ou_owner"}
	cfg.IM.Feishu.AdminUsers = nil
	if !cfg.IsUserAllowed("ou_owner") || !cfg.IsBridgeAdmin("ou_owner") {
		t.Fatalf("personal mode owner should be allowed and admin")
	}
	if cfg.IsUserAllowed("ou_stranger") || cfg.IsBridgeAdmin("ou_stranger") {
		t.Fatalf("stranger should be rejected when allowed_users is set")
	}
}

func TestRequireMentionInGroupConfigValues(t *testing.T) {
	wsDir := t.TempDir()
	dataDir := filepath.Join(t.TempDir(), "data")

	cases := []struct {
		name  string
		extra string
		want  bool
	}{
		{name: "omitted defaults true", extra: "", want: true},
		{name: "explicit true", extra: "require_mention_in_group = true\n", want: true},
		{name: "explicit false", extra: "require_mention_in_group = false\n", want: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfgTOML := `
[bridge]
data_dir = "` + dataDir + `"

[im.feishu]
app_id = "cli_test"
app_secret = "sec_test"
` + tc.extra + `
[workspaces.main]
path = "` + wsDir + `"
`
			cfgPath := filepath.Join(t.TempDir(), "config.toml")
			if err := os.WriteFile(cfgPath, []byte(cfgTOML), 0o600); err != nil {
				t.Fatalf("write config: %v", err)
			}
			cfg, err := Load(cfgPath)
			if err != nil {
				t.Fatalf("Load failed: %v", err)
			}
			if got := cfg.IM.Feishu.RequireMentionInGroupEnabled(); got != tc.want {
				t.Fatalf("RequireMentionInGroupEnabled() = %v, want %v", got, tc.want)
			}
		})
	}
}
