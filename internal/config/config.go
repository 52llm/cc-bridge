package config

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/BurntSushi/toml"
	"github.com/52llm/cc-bridge/internal/types"
)

type Config struct {
	Bridge     BridgeConfig               `toml:"bridge"`
	Cron       CronConfig                 `toml:"cron"`
	IM         IMConfig                   `toml:"im"`
	Codex      CodexConfig                `toml:"codex"`
	Claude     ClaudeConfig               `toml:"claude"`
	ACP        map[string]ACPConfig       `toml:"acp"`
	Hooks      HooksConfig                `toml:"hooks"`
	Workspaces map[string]WorkspaceConfig `toml:"workspaces"`
}

type ACPConfig struct {
	Name    string            `toml:"-"`
	Command []string          `toml:"command"`
	Env     map[string]string `toml:"env"`
}

type CronConfig struct {
	Enabled         *bool `toml:"enabled"`
	MisfireGraceSec int   `toml:"misfire_grace_sec"`
}

func (c CronConfig) IsEnabled() bool {
	if c.Enabled == nil {
		return true
	}
	return *c.Enabled
}

type BridgeConfig struct {
	DataDir             string `toml:"data_dir"`
	BotTitle            string `toml:"bot_title"`
	IdleTimeoutSec      int    `toml:"idle_timeout_sec"`
	MaxTimeoutSec       int    `toml:"max_timeout_sec"`
	MaxConcurrentRuns   int    `toml:"max_concurrent_runs"`
	DefaultAgent        string `toml:"default_agent"`
	DefaultWorkspace    string `toml:"default_workspace"`
	SteerMode           string `toml:"steer_mode"` // "quote" (default) | "always" | "off"
	SteerOnBusy         *bool  `toml:"steer_on_busy"`
	Stream              *bool  `toml:"stream"`
	ShowTools           *bool  `toml:"show_tools"`
	CardUpdateIntervalM int    `toml:"card_update_interval_ms"`
	MCPBridge           *bool  `toml:"mcp_bridge"`           // Expose local MCP Streamable HTTP bridge tools (default true)
	InteractiveApproval bool   `toml:"interactive_approval"` // Prompt Feishu approval card for non-full modes
}

func (b BridgeConfig) MCPBridgeEnabled() bool {
	if b.MCPBridge == nil {
		return true
	}
	return *b.MCPBridge
}

func (b BridgeConfig) EffectiveSteerMode() string {
	switch strings.ToLower(strings.TrimSpace(b.SteerMode)) {
	case "quote", "always", "off":
		return strings.ToLower(strings.TrimSpace(b.SteerMode))
	}
	if b.SteerOnBusy != nil {
		if *b.SteerOnBusy {
			return "always"
		}
		return "off"
	}
	return "quote"
}

func (b BridgeConfig) StreamEnabled() bool {
	if b.Stream == nil {
		return true
	}
	return *b.Stream
}

func (b BridgeConfig) ShowToolsEnabled() bool {
	if b.ShowTools == nil {
		return true
	}
	return *b.ShowTools
}

type IMConfig struct {
	Feishu FeishuConfig `toml:"feishu"`
}

type FeishuConfig struct {
	AppID                 string   `toml:"app_id"`
	AppSecret             string   `toml:"app_secret"`
	AllowedUsers          []string `toml:"allowed_users"`
	AdminUsers            []string `toml:"admin_users"`
	RequireMentionInGroup *bool    `toml:"require_mention_in_group"`
	ThreadIsolation       bool     `toml:"thread_isolation"`
	CoalesceWindowMs      *int     `toml:"coalesce_window_ms"`
	ImageStageTimeoutSec  *int     `toml:"image_stage_timeout_sec"`
	AckEmoji              string   `toml:"ack_emoji"`
}

func (f FeishuConfig) RequireMentionInGroupEnabled() bool {
	if f.RequireMentionInGroup == nil {
		return true
	}
	return *f.RequireMentionInGroup
}

func (f FeishuConfig) EffectiveCoalesceWindowMs() int {
	if f.CoalesceWindowMs == nil {
		return 800
	}
	if *f.CoalesceWindowMs < 0 {
		return 0
	}
	return *f.CoalesceWindowMs
}

func (f FeishuConfig) EffectiveImageStageTimeoutSec() int {
	if f.ImageStageTimeoutSec == nil {
		return 15
	}
	if *f.ImageStageTimeoutSec < 0 {
		return 0
	}
	return *f.ImageStageTimeoutSec
}

type CodexConfig struct {
	Bin             string            `toml:"bin"`
	CodexHome       string            `toml:"codex_home"`
	Model           string            `toml:"model"`
	ReasoningEffort string            `toml:"reasoning_effort"`
	OpenAIBaseURL   string            `toml:"openai_base_url"`
	APIKey          string            `toml:"api_key"`
	NetworkAccess   *bool             `toml:"network_access"`
	ExtraConfig     map[string]string `toml:"extra_config"`
}

func (c CodexConfig) NetworkAccessEnabled() bool {
	if c.NetworkAccess == nil {
		return true
	}
	return *c.NetworkAccess
}

type ClaudeConfig struct {
	Bin       string `toml:"bin"`
	ConfigDir string `toml:"config_dir"`
	Model     string `toml:"model"`
}

type HooksConfig struct {
	CardActionCommand []string `toml:"card_action_command"`
	CardActionWorkDir string   `toml:"card_action_workdir"`
}

type WorkspaceConfig struct {
	Name  string `toml:"-"`
	Path  string `toml:"path"`
	Agent string `toml:"agent"`
	Model string `toml:"model"`
	Mode  string `toml:"mode"`
}

var envVarRe = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}`)

// ExpandEnv expands ${VAR} and ${VAR:-default} from process environment.
func ExpandEnv(raw string) string {
	return envVarRe.ReplaceAllStringFunc(raw, func(match string) string {
		sub := envVarRe.FindStringSubmatch(match)
		if len(sub) < 2 {
			return match
		}
		if val, ok := os.LookupEnv(sub[1]); ok && val != "" {
			return val
		}
		if len(sub) >= 3 {
			return sub[2]
		}
		return ""
	})
}

func ExpandPath(p string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	if p == "~" {
		if home, err := os.UserHomeDir(); err == nil {
			return home
		}
	}
	if strings.HasPrefix(p, "~/") {
		if home, err := os.UserHomeDir(); err == nil {
			return filepath.Join(home, p[2:])
		}
	}
	return filepath.Clean(p)
}

// ValidateWorkspacePath rejects overly broad or non-existent paths.
func ValidateWorkspacePath(raw string) (string, error) {
	p := ExpandPath(raw)
	if p == "" || !filepath.IsAbs(p) {
		return "", fmt.Errorf("workspace path must be absolute: %q", raw)
	}
	clean := filepath.Clean(p)
	forbidden := []string{"/", "/etc", "/tmp", "/var", "/usr", "/bin", "/sbin", "/root", "/home", "/Users"}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		forbidden = append(forbidden, filepath.Clean(home))
	}
	for _, f := range forbidden {
		if clean == f {
			return "", fmt.Errorf("workspace path %q is too broad and forbidden", clean)
		}
	}
	info, err := os.Stat(clean)
	if err != nil {
		return "", fmt.Errorf("workspace path %q invalid: %w", clean, err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("workspace path %q is not a directory", clean)
	}
	return clean, nil
}

func Load(path string) (*Config, error) {
	rawBytes, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %s: %w", path, err)
	}
	expanded := ExpandEnv(string(rawBytes))

	var cfg Config
	if _, err := toml.Decode(expanded, &cfg); err != nil {
		return nil, fmt.Errorf("parse config %s: %w", path, err)
	}
	if err := cfg.normalizeAndValidate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func (c *Config) normalizeAndValidate() error {
	if c.Bridge.DataDir == "" {
		c.Bridge.DataDir = "~/.cc-bridge"
	}
	c.Bridge.DataDir = ExpandPath(c.Bridge.DataDir)
	if c.Bridge.BotTitle == "" {
		c.Bridge.BotTitle = "CC Bridge"
	}
	if c.Bridge.IdleTimeoutSec <= 0 {
		c.Bridge.IdleTimeoutSec = 300
	}
	if c.Bridge.MaxTimeoutSec <= 0 {
		c.Bridge.MaxTimeoutSec = 1800
	}
	if c.Bridge.MaxConcurrentRuns <= 0 {
		c.Bridge.MaxConcurrentRuns = 4
	}
	if c.Bridge.DefaultAgent == "" {
		c.Bridge.DefaultAgent = "codex"
	}
	if c.Bridge.CardUpdateIntervalM <= 0 {
		c.Bridge.CardUpdateIntervalM = 400
	}
	if raw := strings.ToLower(strings.TrimSpace(c.Bridge.SteerMode)); raw != "" {
		switch raw {
		case "quote", "always", "off":
			c.Bridge.SteerMode = raw
		default:
			return fmt.Errorf("bridge.steer_mode %q invalid (want quote, always, or off)", c.Bridge.SteerMode)
		}
	}
	if c.Cron.MisfireGraceSec <= 0 {
		c.Cron.MisfireGraceSec = 300
	}
	if c.IM.Feishu.AckEmoji == "" {
		c.IM.Feishu.AckEmoji = "OnIt"
	}
	c.IM.Feishu.AllowedUsers = cleanIDList(c.IM.Feishu.AllowedUsers)
	c.IM.Feishu.AdminUsers = cleanIDList(c.IM.Feishu.AdminUsers)
	if c.Codex.Bin == "" {
		c.Codex.Bin = "codex"
	}
	if c.Codex.CodexHome != "" {
		c.Codex.CodexHome = ExpandPath(c.Codex.CodexHome)
	}
	if c.Claude.Bin == "" {
		c.Claude.Bin = "claude"
	}
	if c.Claude.ConfigDir != "" {
		c.Claude.ConfigDir = ExpandPath(c.Claude.ConfigDir)
	}
	if c.Hooks.CardActionWorkDir != "" {
		c.Hooks.CardActionWorkDir = ExpandPath(c.Hooks.CardActionWorkDir)
	}
	for name, acpCfg := range c.ACP {
		if len(acpCfg.Command) == 0 || strings.TrimSpace(acpCfg.Command[0]) == "" {
			return fmt.Errorf("acp.%s: command must not be empty", name)
		}
		acpCfg.Name = name
		c.ACP[name] = acpCfg
	}

	if len(c.Workspaces) == 0 {
		return fmt.Errorf("at least one [workspaces.<name>] must be configured")
	}
	for name, ws := range c.Workspaces {
		ws.Name = name
		validPath, err := ValidateWorkspacePath(ws.Path)
		if err != nil {
			return fmt.Errorf("workspace %q: %w", name, err)
		}
		ws.Path = validPath
		if ws.Agent == "" {
			ws.Agent = c.Bridge.DefaultAgent
		}
		if ws.Mode == "" {
			ws.Mode = string(types.ModeWorkspace)
		}
		if _, ok := types.ParseAccessMode(ws.Mode); !ok {
			return fmt.Errorf("workspace %q: invalid mode %q", name, ws.Mode)
		}
		c.Workspaces[name] = ws
	}
	if c.Bridge.DefaultWorkspace == "" {
		names := make([]string, 0, len(c.Workspaces))
		for k := range c.Workspaces {
			names = append(names, k)
		}
		slices.Sort(names)
		c.Bridge.DefaultWorkspace = names[0]
	} else if _, ok := c.Workspaces[c.Bridge.DefaultWorkspace]; !ok {
		return fmt.Errorf("default_workspace %q not found in [workspaces]", c.Bridge.DefaultWorkspace)
	}
	return nil
}

func cleanIDList(raw []string) []string {
	out := make([]string, 0, len(raw))
	for _, s := range raw {
		v := strings.TrimSpace(s)
		if v != "" {
			out = append(out, v)
		}
	}
	return out
}

// IsUserAllowed returns true if senderID is permitted to interact with the bot.
// Empty allowed_users allows all users; admin_users are always implicitly allowed.
func (c *Config) IsUserAllowed(senderID string) bool {
	senderID = strings.TrimSpace(senderID)
	if senderID == "" {
		return false
	}
	if len(c.IM.Feishu.AllowedUsers) == 0 {
		return true
	}
	for _, u := range c.IM.Feishu.AllowedUsers {
		if u == "*" || u == senderID {
			return true
		}
	}
	for _, u := range c.IM.Feishu.AdminUsers {
		if u == senderID {
			return true
		}
	}
	return false
}

// IsBridgeAdmin returns true if senderID may execute bridge-level admin operations
// (/agent, global /cron).
// When admin_users is empty, every allowed user is treated as a bridge admin (personal mode).
func (c *Config) IsBridgeAdmin(senderID string) bool {
	if !c.IsUserAllowed(senderID) {
		return false
	}
	if len(c.IM.Feishu.AdminUsers) == 0 {
		return true
	}
	senderID = strings.TrimSpace(senderID)
	for _, u := range c.IM.Feishu.AdminUsers {
		if u == senderID {
			return true
		}
	}
	return false
}

func (c *Config) SocketPath() string {
	return filepath.Join(c.Bridge.DataDir, "cc-bridge.sock")
}

func (c *Config) DBPath() string {
	return filepath.Join(c.Bridge.DataDir, "cc-bridge.db")
}
