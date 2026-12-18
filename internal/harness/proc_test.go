package harness

import (
	"slices"
	"strings"
	"testing"

	"github.com/52llm/cc-bridge/internal/config"
)

func TestBuildProfileEnvStripsSecrets(t *testing.T) {
	t.Setenv("APP_DB_DSN_RO", "mysql://ro")
	t.Setenv("APP_DB_DSN_RW", "mysql://rw_secret")
	t.Setenv("IM_APP_SECRET", "top_secret_app")

	profile := config.ProfileConfig{
		Name:         "viewer",
		EnvAllowlist: []string{"PATH", "APP_DB_DSN_RO"},
		InjectEnv:    map[string]string{"APP_ROLE": "viewer"},
	}

	env := BuildProfileEnv(profile, map[string]string{"CC_BRIDGE_TOKEN": "tok123"})
	has := func(prefix string) bool {
		for _, kv := range env {
			if strings.HasPrefix(kv, prefix) {
				return true
			}
		}
		return false
	}

	if !has("APP_DB_DSN_RO=mysql://ro") {
		t.Fatalf("expected APP_DB_DSN_RO in env")
	}
	if !has("APP_ROLE=viewer") {
		t.Fatalf("expected APP_ROLE=viewer in env")
	}
	if !has("CC_BRIDGE_TOKEN=tok123") {
		t.Fatalf("expected CC_BRIDGE_TOKEN in env")
	}
	if has("APP_DB_DSN_RW=") {
		t.Fatalf("RW DSN must NEVER leak into restricted profile env")
	}
	if has("IM_APP_SECRET=") {
		t.Fatalf("IM_APP_SECRET must NEVER leak into restricted profile env")
	}
}

func TestWrapCommandForProfileSetsProcessGroup(t *testing.T) {
	profile := config.ProfileConfig{Name: "viewer"}
	cmd := WrapCommandForProfile(profile, []string{"APP_ROLE=viewer"}, "/tmp", "codex", "app-server", "--stdio")
	if len(cmd.Args) != 3 || cmd.Args[0] != "codex" || cmd.Args[1] != "app-server" {
		t.Fatalf("unexpected wrapped args: %v", cmd.Args)
	}
	if !slices.Contains(cmd.Env, "APP_ROLE=viewer") {
		t.Fatalf("expected APP_ROLE=viewer in cmd.Env, got %v", cmd.Env)
	}
	if cmd.SysProcAttr == nil || !cmd.SysProcAttr.Setpgid {
		t.Fatalf("expected Setpgid=true on wrapped command")
	}
}
