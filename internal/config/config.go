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
	IM         IMConfig                   `toml:"im"`
	Codex      CodexConfig                `toml:"codex"`
	Claude     ClaudeConfig               `toml:"claude"`
	Hooks      HooksConfig                `toml:"hooks"`
	Profiles   map[string]ProfileConfig   `toml:"profiles"`
	Workspaces map[string]WorkspaceConfig `toml:"workspaces"`
}

type BridgeConfig struct {
	DataDir             string `toml:"data_dir"`
	GlobalSkillsDir     string `toml:"global_skills_dir"`
	BotTitle            string `toml:"bot_title"`
	IdleTimeoutSec      int    `toml:"idle_timeout_sec"`
	MaxTimeoutSec       int    `toml:"max_timeout_sec"`
	MaxConcurrentRuns   int    `toml:"max_concurrent_runs"`
	DefaultAgent        string `toml:"default_agent"`
	DefaultWorkspace    string `toml:"default_workspace"`
	SteerOnBusy         bool   `toml:"steer_on_busy"`
	Stream              *bool  `toml:"stream"`
	ShowTools           *bool  `toml:"show_tools"`
	CardUpdateIntervalM int    `toml:"card_update_interval_ms"`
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
	RequireMentionInGroup bool     `toml:"require_mention_in_group"`
	AckEmoji              string   `toml:"ack_emoji"`
}

type CodexConfig struct {
	Bin             string            `toml:"bin"`
	CodexHome       string            `toml:"codex_home"`
	Model           string            `toml:"model"`
	ReasoningEffort string            `toml:"reasoning_effort"`
	OpenAIBaseURL   string            `toml:"openai_base_url"`
	APIKey          string            `toml:"api_key"`
	ExtraConfig     map[string]string `toml:"extra_config"`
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

type ProfileConfig struct {
	Name               string            `toml:"-"`
	Default            bool              `toml:"default"`
	Users              []string          `toml:"users"`
	Mode               string            `toml:"mode"`
	CodexNetworkAccess bool              `toml:"codex_network_access"`
	EnvAllowlist       []string          `toml:"env_allowlist"`
	InjectEnv          map[string]string `toml:"inject_env"`
	LockWorkspace      string            `toml:"lock_workspace"`
	AllowedCommands    []string          `toml:"allowed_commands"`
	AllowCron          bool              `toml:"allow_cron"`
	AllowCardHook      bool              `toml:"allow_card_hook"`
	PromptPreamble     string            `toml:"prompt_preamble"`
}

type WorkspaceConfig struct {
	Name  string `toml:"-"`
	Group string `toml:"group"`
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
	if c.Bridge.GlobalSkillsDir == "" {
		c.Bridge.GlobalSkillsDir = filepath.Join(c.Bridge.DataDir, "skills")
	} else {
		c.Bridge.GlobalSkillsDir = ExpandPath(c.Bridge.GlobalSkillsDir)
	}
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
	if c.IM.Feishu.AckEmoji == "" {
		c.IM.Feishu.AckEmoji = "OnIt"
	}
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
		if ws.Group == "" {
			ws.Group = "default"
		}
		c.Workspaces[name] = ws
	}
	if c.Bridge.DefaultWorkspace == "" {
		// Pick deterministic first workspace name
		names := make([]string, 0, len(c.Workspaces))
		for k := range c.Workspaces {
			names = append(names, k)
		}
		slices.Sort(names)
		c.Bridge.DefaultWorkspace = names[0]
	} else if _, ok := c.Workspaces[c.Bridge.DefaultWorkspace]; !ok {
		return fmt.Errorf("default_workspace %q not found in [workspaces]", c.Bridge.DefaultWorkspace)
	}

	// Normalize profiles; if none configured, synthesize single "default" profile bound to allowed_users.
	if len(c.Profiles) == 0 {
		c.Profiles = map[string]ProfileConfig{
			"default": {
				Name:               "default",
				Default:            len(c.IM.Feishu.AllowedUsers) == 0,
				Users:              c.IM.Feishu.AllowedUsers,
				Mode:               string(types.ModeWorkspace),
				CodexNetworkAccess: true,
				AllowedCommands:    []string{"*"},
				AllowCron:          true,
				AllowCardHook:      true,
			},
		}
	} else {
		for name, p := range c.Profiles {
			p.Name = name
			if p.Mode != "" {
				if _, ok := types.ParseAccessMode(p.Mode); !ok {
					return fmt.Errorf("profile %q: invalid mode %q", name, p.Mode)
				}
			}
			if p.LockWorkspace != "" {
				if _, ok := c.Workspaces[p.LockWorkspace]; !ok {
					return fmt.Errorf("profile %q: lock_workspace %q not found", name, p.LockWorkspace)
				}
			}
			c.Profiles[name] = p
		}
	}
	return nil
}

// ResolveProfile maps an IM sender ID to a configured execution Profile.
// Returns (profile, true) if authorized, or (zero, false) if the sender should be silently ignored.
func (c *Config) ResolveProfile(senderID string) (ProfileConfig, bool) {
	// 1. Explicit user match wins (sorted by profile name for determinism).
	names := make([]string, 0, len(c.Profiles))
	for name := range c.Profiles {
		names = append(names, name)
	}
	slices.Sort(names)

	for _, name := range names {
		p := c.Profiles[name]
		for _, u := range p.Users {
			if strings.TrimSpace(u) != "" && strings.TrimSpace(u) == senderID {
				return p, true
			}
		}
	}

	// 2. If global allowed_users is set and sender isn't in it, deny before falling back to default.
	if len(c.IM.Feishu.AllowedUsers) > 0 {
		allowed := false
		for _, u := range c.IM.Feishu.AllowedUsers {
			if strings.TrimSpace(u) == senderID {
				allowed = true
				break
			}
		}
		if !allowed {
			return ProfileConfig{}, false
		}
	}

	// 3. Fallback to default profile.
	for _, name := range names {
		p := c.Profiles[name]
		if p.Default {
			return p, true
		}
	}
	return ProfileConfig{}, false
}

// AllowsCommand checks whether a profile is permitted to run a given slash command (e.g. "/mode").
func (p ProfileConfig) AllowsCommand(cmd string) bool {
	if len(p.AllowedCommands) == 0 {
		return false
	}
	for _, allowed := range p.AllowedCommands {
		if allowed == "*" || strings.EqualFold(allowed, cmd) {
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
