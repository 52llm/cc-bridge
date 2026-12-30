package harness

import (
	"slices"
	"strings"
	"testing"
)

func TestBuildEnvAppliesOverridesAndDeletesEmpty(t *testing.T) {
	t.Setenv("TEST_KEEP_VAR", "orig")
	t.Setenv("TEST_DROP_VAR", "to_remove")
	t.Setenv("CC_BRIDGE_ADMIN_TOKEN", "secret-admin-tok")

	env := BuildEnv(map[string]string{
		"CC_BRIDGE_SENDER_ID": "ou_sender_1",
		"CC_BRIDGE_TOKEN":     "tok123",
		"TEST_DROP_VAR":       "",
	})
	has := func(prefix string) bool {
		for _, kv := range env {
			if strings.HasPrefix(kv, prefix) {
				return true
			}
		}
		return false
	}

	if !has("TEST_KEEP_VAR=orig") {
		t.Fatalf("expected TEST_KEEP_VAR in env")
	}
	if !has("CC_BRIDGE_SENDER_ID=ou_sender_1") {
		t.Fatalf("expected CC_BRIDGE_SENDER_ID in env")
	}
	if !has("CC_BRIDGE_TOKEN=tok123") {
		t.Fatalf("expected CC_BRIDGE_TOKEN in env")
	}
	if has("TEST_DROP_VAR=") {
		t.Fatalf("expected empty override to remove TEST_DROP_VAR")
	}
	if has("CC_BRIDGE_ADMIN_TOKEN=") {
		t.Fatalf("expected CC_BRIDGE_ADMIN_TOKEN to be stripped from child env")
	}
}

func TestNewCommandSetsProcessGroup(t *testing.T) {
	cmd := NewCommand([]string{"CC_BRIDGE_SENDER_ID=ou_1"}, "/tmp", "codex", "app-server", "--stdio")
	if len(cmd.Args) != 3 || cmd.Args[0] != "codex" || cmd.Args[1] != "app-server" {
		t.Fatalf("unexpected args: %v", cmd.Args)
	}
	if !slices.Contains(cmd.Env, "CC_BRIDGE_SENDER_ID=ou_1") {
		t.Fatalf("expected CC_BRIDGE_SENDER_ID=ou_1 in cmd.Env, got %v", cmd.Env)
	}
	if cmd.SysProcAttr == nil || !cmd.SysProcAttr.Setpgid {
		t.Fatalf("expected Setpgid=true on command")
	}
}
