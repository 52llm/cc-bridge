package core

import (
	"log/slog"
	"os"
	"regexp"
	"strings"
)

var secretPattern = regexp.MustCompile(`(?i)((?:api[_-]?key|secret|token|bearer|authorization)\s*[:=]\s*["']?)([A-Za-z0-9._\-]{8,})(["']?)`)

// InitLogger configures the default slog logger with concise text output on stderr.
func InitLogger() {
	h := slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	})
	slog.SetDefault(slog.New(h))
}

// RedactSecret masks bearer/api-key/token values in log messages and error strings.
func RedactSecret(raw string) string {
	if strings.TrimSpace(raw) == "" {
		return raw
	}
	return secretPattern.ReplaceAllString(raw, "${1}***REDACTED***${3}")
}
