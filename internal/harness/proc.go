package harness

import (
	"os"
	"os/exec"
	"slices"
	"strings"
	"syscall"
)

// BuildEnv merges the current process environment with extra overrides.
func BuildEnv(extra map[string]string) []string {
	merged := make(map[string]string)
	for _, kv := range os.Environ() {
		k, v, ok := strings.Cut(kv, "=")
		if ok {
			merged[k] = v
		}
	}
	// Never leak the daemon's admin IPC token into child harness/hook processes;
	// per-turn scoped or admin tokens are explicitly passed via CC_BRIDGE_TOKEN.
	delete(merged, "CC_BRIDGE_ADMIN_TOKEN")
	if merged["PATH"] == "" {
		merged["PATH"] = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
	}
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

// NewCommand builds an *exec.Cmd with its own process group (Setpgid: true).
func NewCommand(env []string, workDir string, bin string, args ...string) *exec.Cmd {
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
