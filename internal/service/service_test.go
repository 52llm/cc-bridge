package service

import (
	"runtime"
	"strings"
	"testing"
)

func TestRenderUnit(t *testing.T) {
	if runtime.GOOS != "darwin" && runtime.GOOS != "linux" {
		t.Skip("service unit rendering tested on darwin/linux")
	}
	out, err := RenderUnit(Options{
		Name:       "ops",
		BinPath:    "/usr/local/bin/cc-bridge",
		ConfigPath: "/etc/cc-bridge/config.toml",
		LogDir:     "/var/log/cc-bridge",
	})
	if err != nil {
		t.Fatalf("RenderUnit: %v", err)
	}
	if !strings.Contains(out, "/usr/local/bin/cc-bridge") || !strings.Contains(out, "/etc/cc-bridge/config.toml") {
		t.Fatalf("expected binary and config path in rendered unit, got:\n%s", out)
	}
}
