package service

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
)

type Options struct {
	Name       string
	BinPath    string
	ConfigPath string
	LogDir     string
}

func normalizeName(name string) string {
	s := strings.TrimSpace(name)
	if s == "" {
		return "default"
	}
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		}
	}
	if b.Len() == 0 {
		return "default"
	}
	return b.String()
}

func UnitPath(name string) (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	n := normalizeName(name)
	switch runtime.GOOS {
	case "darwin":
		return filepath.Join(home, "Library", "LaunchAgents", fmt.Sprintf("com.cc-bridge.%s.plist", n)), nil
	case "linux":
		return filepath.Join(home, ".config", "systemd", "user", fmt.Sprintf("cc-bridge-%s.service", n)), nil
	default:
		return "", fmt.Errorf("unsupported OS %q for native service manager", runtime.GOOS)
	}
}

func RenderUnit(opts Options) (string, error) {
	n := normalizeName(opts.Name)
	logFile := filepath.Join(opts.LogDir, fmt.Sprintf("cc-bridge-%s.log", n))
	switch runtime.GOOS {
	case "darwin":
		label := fmt.Sprintf("com.cc-bridge.%s", n)
		return fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>%s</string>
  <key>ProgramArguments</key>
  <array>
    <string>%s</string>
    <string>daemon</string>
    <string>--config</string>
    <string>%s</string>
  </array>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <dict>
    <key>SuccessfulExit</key>
    <false/>
  </dict>
  <key>StandardOutPath</key>
  <string>%s</string>
  <key>StandardErrorPath</key>
  <string>%s</string>
</dict>
</plist>
`, xmlEscape(label), xmlEscape(opts.BinPath), xmlEscape(opts.ConfigPath), xmlEscape(logFile), xmlEscape(logFile)), nil
	case "linux":
		return fmt.Sprintf(`[Unit]
Description=cc-bridge daemon (%s)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
ExecStart=%q daemon --config %q
Restart=on-failure
RestartSec=3

[Install]
WantedBy=default.target
`, n, opts.BinPath, opts.ConfigPath), nil
	default:
		return "", fmt.Errorf("unsupported OS %q for native service manager", runtime.GOOS)
	}
}

func Install(opts Options) (string, error) {
	if opts.BinPath == "" {
		exe, err := os.Executable()
		if err != nil {
			return "", fmt.Errorf("resolve executable: %w", err)
		}
		opts.BinPath = exe
	}
	absCfg, err := filepath.Abs(opts.ConfigPath)
	if err != nil {
		return "", err
	}
	opts.ConfigPath = absCfg
	if opts.LogDir == "" {
		opts.LogDir = filepath.Dir(absCfg)
	}
	if err := os.MkdirAll(opts.LogDir, 0o755); err != nil {
		return "", err
	}

	unitPath, err := UnitPath(opts.Name)
	if err != nil {
		return "", err
	}
	content, err := RenderUnit(opts)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(filepath.Dir(unitPath), 0o755); err != nil {
		return "", err
	}
	if err := os.WriteFile(unitPath, []byte(content), 0o644); err != nil {
		return "", err
	}
	if runtime.GOOS == "linux" {
		_ = runCmd("systemctl", "--user", "daemon-reload")
		_ = runCmd("systemctl", "--user", "enable", systemdName(opts.Name))
	}
	return unitPath, nil
}

func Uninstall(name string) error {
	_ = Stop(name)
	unitPath, err := UnitPath(name)
	if err != nil {
		return err
	}
	if runtime.GOOS == "linux" {
		_ = runCmd("systemctl", "--user", "disable", systemdName(name))
	}
	if err := os.Remove(unitPath); err != nil && !os.IsNotExist(err) {
		return err
	}
	if runtime.GOOS == "linux" {
		_ = runCmd("systemctl", "--user", "daemon-reload")
	}
	return nil
}

func Start(name string) error {
	switch runtime.GOOS {
	case "darwin":
		unitPath, err := UnitPath(name)
		if err != nil {
			return err
		}
		return runCmd("launchctl", "load", "-w", unitPath)
	case "linux":
		return runCmd("systemctl", "--user", "start", systemdName(name))
	default:
		return fmt.Errorf("unsupported OS %q", runtime.GOOS)
	}
}

func Stop(name string) error {
	switch runtime.GOOS {
	case "darwin":
		unitPath, err := UnitPath(name)
		if err != nil {
			return err
		}
		return runCmd("launchctl", "unload", unitPath)
	case "linux":
		return runCmd("systemctl", "--user", "stop", systemdName(name))
	default:
		return fmt.Errorf("unsupported OS %q", runtime.GOOS)
	}
}

func Restart(name string) error {
	if runtime.GOOS == "linux" {
		return runCmd("systemctl", "--user", "restart", systemdName(name))
	}
	_ = Stop(name)
	return Start(name)
}

func Status(name string) (string, error) {
	switch runtime.GOOS {
	case "darwin":
		label := fmt.Sprintf("com.cc-bridge.%s", normalizeName(name))
		out, err := exec.Command("launchctl", "list", label).CombinedOutput()
		if err != nil {
			return fmt.Sprintf("stopped (%s)", strings.TrimSpace(string(out))), nil
		}
		return strings.TrimSpace(string(out)), nil
	case "linux":
		out, err := exec.Command("systemctl", "--user", "status", "--no-pager", systemdName(name)).CombinedOutput()
		if err != nil && len(out) == 0 {
			return "", err
		}
		return strings.TrimSpace(string(out)), nil
	default:
		return "", fmt.Errorf("unsupported OS %q", runtime.GOOS)
	}
}

func systemdName(name string) string {
	return fmt.Sprintf("cc-bridge-%s.service", normalizeName(name))
}

func runCmd(bin string, args ...string) error {
	out, err := exec.Command(bin, args...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("%s %s: %w (%s)", bin, strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return nil
}

func xmlEscape(s string) string {
	r := strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;", `"`, "&quot;", "'", "&apos;")
	return r.Replace(s)
}
