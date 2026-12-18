package harness

import (
	"os"
	"os/exec"
	"slices"
	"strings"
	"syscall"

	"github.com/52llm/cc-bridge/internal/config"
)

// BuildProfileEnv constructs a clean environment slice honoring profile.EnvAllowlist and InjectEnv.
func BuildProfileEnv(profile config.ProfileConfig, extra map[string]string) []string {
	merged := make(map[string]string)

	if len(profile.EnvAllowlist) > 0 {
		allow := make(map[string]struct{}, len(profile.EnvAllowlist))
		for _, k := range profile.EnvAllowlist {
			allow[strings.TrimSpace(k)] = struct{}{}
		}
		for _, kv := range os.Environ() {
			k, v, ok := strings.Cut(kv, "=")
			if !ok {
				continue
			}
			if _, permitted := allow[k]; permitted {
				merged[k] = v
			}
		}
	} else {
		for _, kv := range os.Environ() {
			k, v, ok := strings.Cut(kv, "=")
			if ok {
				merged[k] = v
			}
		}
	}

	// Ensure basic PATH exists even under strict allowlist.
	if merged["PATH"] == "" {
		merged["PATH"] = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
	}

	// Apply profile-mandated environment injections (unforgeable by user prompt).
	for k, v := range profile.InjectEnv {
		merged[k] = v
	}

	// Apply caller-provided runtime vars (e.g. CODEX_HOME, CC_BRIDGE_SOCK, CC_BRIDGE_TOKEN).
	for k, v := range extra {
		if v == "" {
			delete(merged, k)
		} else {
			merged[k] = v
		}
	}

	keys := make([]string, 0, len(merged))
	for k := range merged {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, k+"="+merged[k])
	}
	return out
}

// WrapCommandForProfile builds an *exec.Cmd with its own process group (Setpgid: true).
func WrapCommandForProfile(_ config.ProfileConfig, env []string, workDir string, bin string, args ...string) *exec.Cmd {
	cmd := exec.Command(bin, args...)
	cmd.Env = env
	if workDir != "" {
		cmd.Dir = workDir
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	return cmd
}

// KillProcessGroup sends SIGKILL to the entire process group of cmd.
func KillProcessGroup(cmd *exec.Cmd) {
	if cmd == nil || cmd.Process == nil {
		return
	}
	pid := cmd.Process.Pid
	if pid <= 0 {
		return
	}
	_ = syscall.Kill(-pid, syscall.SIGKILL)
}
