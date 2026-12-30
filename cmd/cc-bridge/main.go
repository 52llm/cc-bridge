package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/52llm/cc-bridge/internal/config"
	"github.com/52llm/cc-bridge/internal/core"
	"github.com/52llm/cc-bridge/internal/harness"
	"github.com/52llm/cc-bridge/internal/im"
	"github.com/52llm/cc-bridge/internal/store"
)

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(2)
	}
	sub := os.Args[1]
	args := os.Args[2:]

	var err error
	switch sub {
	case "daemon":
		err = runDaemon(args)
	case "send":
		err = runSend(args)
	case "cron":
		err = runCron(args)
	case "status":
		err = runStatus(args)
	case "turns":
		err = runTurns(args)
	case "doctor":
		err = runDoctor(args)
	case "-h", "--help", "help":
		printUsage()
		return
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand: %s\n", sub)
		printUsage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "cc-bridge %s error: %v\n", sub, err)
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Print(`cc-bridge - Minimal IM-to-Harness Bridge (Codex app-server / Claude Code)

Usage:
  cc-bridge daemon --config <config.toml>
  cc-bridge send [--session <im_key>] [--title <t>] [--text <md>] [--template <color>] [--card-file <json>] [--summary <text>] [--image <path>] [--file <path>] [--json]
  cc-bridge cron <list|add|del|pause|resume|run> [flags]
  cc-bridge status [--config <config.toml>] [--sock <path>] [--json]
  cc-bridge turns [--config <config.toml>] [--db <path>] [--ws <name>] [--session <id>] [--trigger im|cron] [--status ok|error|aborted] [--since 7d|24h|YYYY-MM-DD] [--limit 20] [--json]
  cc-bridge doctor --config <config.toml> [--sync-skills] [--check-ws]
`)
}

func runDaemon(args []string) error {
	fs := flag.NewFlagSet("daemon", flag.ExitOnError)
	cfgPath := fs.String("config", defaultConfigPath(), "path to config.toml")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return err
	}
	st, err := store.Open(cfg.DBPath())
	if err != nil {
		return err
	}
	defer st.Close()

	feishu, err := im.NewFeishuPlatform(cfg.IM.Feishu)
	if err != nil {
		return err
	}

	eng, err := core.NewEngine(cfg, st, feishu)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	shuttingDown := make(chan struct{})
	go func() {
		select {
		case sig := <-sigCh:
			log.Printf("[daemon] received signal %v, initiating graceful shutdown...", sig)
			close(shuttingDown)
			cancel()
		case <-ctx.Done():
		}
	}()

	log.Printf("[daemon] starting bridge data_dir=%s default_ws=%s default_agent=%s",
		cfg.Bridge.DataDir, cfg.Bridge.DefaultWorkspace, cfg.Bridge.DefaultAgent)
	err = eng.Start(ctx)

	shutCtx, shutCancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer shutCancel()
	eng.Shutdown(shutCtx)

	select {
	case <-shuttingDown:
		return nil
	default:
		if errors.Is(err, context.Canceled) {
			return nil
		}
		return err
	}
}

func runStatus(args []string) error {
	fs := flag.NewFlagSet("status", flag.ExitOnError)
	sock := fs.String("sock", os.Getenv("CC_BRIDGE_SOCK"), "unix socket path")
	cfgPath := fs.String("config", os.Getenv("CC_BRIDGE_CONFIG"), "optional config.toml to resolve socket path")
	asJSON := fs.Bool("json", false, "output raw JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	sockPath := strings.TrimSpace(*sock)
	if sockPath == "" && strings.TrimSpace(*cfgPath) != "" {
		cfg, err := config.Load(*cfgPath)
		if err != nil {
			return err
		}
		sockPath = cfg.SocketPath()
	}
	raw, err := ipcRequestWithTimeout(sockPath, http.MethodGet, "/v1/status", nil, 5*time.Second)
	if err != nil {
		return err
	}
	if *asJSON {
		fmt.Println(strings.TrimSpace(string(raw)))
		return nil
	}
	var st core.EngineStatus
	if err := json.Unmarshal(raw, &st); err != nil {
		return err
	}
	fmt.Printf("ok=%v active_runs=%d active_turns=%d max_concurrent=%d agent=%s workspace=%s uptime=%ds stopping=%v\n",
		st.OK, st.ActiveRuns, st.ActiveTurns, st.MaxConcurrentRuns, st.DefaultAgent, st.DefaultWorkspace, st.UptimeSec, st.Stopping)
	for _, t := range st.Turns {
		fmt.Printf("  - turn workspace=%s agent=%s elapsed=%ds\n", t.Workspace, t.Agent, t.ElapsedSec)
	}
	return nil
}

func runSend(args []string) error {
	fs := flag.NewFlagSet("send", flag.ExitOnError)
	sock := fs.String("sock", os.Getenv("CC_BRIDGE_SOCK"), "unix socket path")
	sessionKey := fs.String("session", os.Getenv("CC_BRIDGE_SESSION_KEY"), "target IM session key")
	title := fs.String("title", "", "optional card title")
	text := fs.String("text", "", "optional markdown text")
	tmpl := fs.String("template", "", "optional card header color template")
	cardFile := fs.String("card-file", "", "path to raw Card 2.0 JSON file (or '-' for stdin)")
	summary := fs.String("summary", "", "optional plain text summary saved for quote lookup")
	imagePath := fs.String("image", "", "path to image file to upload")
	filePath := fs.String("file", "", "path to file to upload")
	asJSON := fs.Bool("json", false, "output raw JSON response including message_id")
	if err := fs.Parse(args); err != nil {
		return err
	}

	if *sessionKey == "" {
		return fmt.Errorf("--session or CC_BRIDGE_SESSION_KEY is required")
	}
	if *text == "" && *cardFile == "" && *imagePath == "" && *filePath == "" {
		return fmt.Errorf("at least one of --text, --card-file, --image, or --file must be specified")
	}
	var rawCard map[string]any
	if *cardFile != "" {
		var raw []byte
		var err error
		if *cardFile == "-" {
			raw, err = io.ReadAll(os.Stdin)
		} else {
			raw, err = os.ReadFile(*cardFile)
		}
		if err != nil {
			return fmt.Errorf("read --card-file: %w", err)
		}
		if err := json.Unmarshal(raw, &rawCard); err != nil {
			return fmt.Errorf("parse --card-file json: %w", err)
		}
	}
	absOrEmpty := func(p string) string {
		if p == "" {
			return ""
		}
		abs, err := filepath.Abs(p)
		if err != nil {
			return p
		}
		return abs
	}

	payload := core.IPCSendReq{
		SessionKey: *sessionKey,
		Title:      *title,
		Text:       *text,
		Template:   *tmpl,
		RawCard:    rawCard,
		Summary:    *summary,
		ImagePath:  absOrEmpty(*imagePath),
		FilePath:   absOrEmpty(*filePath),
	}
	body, err := ipcRequest(*sock, http.MethodPost, "/v1/send", payload)
	if err != nil {
		return err
	}
	if *asJSON {
		fmt.Println(strings.TrimSpace(string(body)))
		return nil
	}
	fmt.Println("ok")
	return nil
}

func runCron(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("cron subcommand required: list | add | del | pause | resume | run")
	}
	sub := args[0]
	rest := args[1:]
	sockDefault := os.Getenv("CC_BRIDGE_SOCK")

	switch sub {
	case "list":
		fs := flag.NewFlagSet("cron list", flag.ExitOnError)
		sock := fs.String("sock", sockDefault, "unix socket path")
		_ = fs.Parse(rest)
		body, err := ipcRequest(*sock, http.MethodGet, "/v1/cron/list", nil)
		if err != nil {
			return err
		}
		fmt.Println(string(body))
		return nil

	case "add":
		fs := flag.NewFlagSet("cron add", flag.ExitOnError)
		sock := fs.String("sock", sockDefault, "unix socket path")
		name := fs.String("name", "", "job name")
		expr := fs.String("expr", "", "5-field cron expression (semicolon-separated for multiple schedules)")
		tz := fs.String("tz", "Asia/Shanghai", "timezone")
		ws := fs.String("ws", os.Getenv("CC_BRIDGE_WORKSPACE"), "workspace name")
		agent := fs.String("agent", "", "codex | claude")
		prompt := fs.String("prompt", "", "prompt to execute")
		session := fs.String("session", os.Getenv("CC_BRIDGE_SESSION_KEY"), "target IM session key")
		once := fs.Bool("once", false, "run once then auto-disable (alias for --max-runs 1)")
		maxRuns := fs.Int("max-runs", 0, "auto-disable after N runs (0 = unlimited)")
		expiresAt := fs.String("expires-at", "", "auto-disable after time/duration (e.g. 2h, 3d, 2026-12-30 18:00, RFC3339)")
		_ = fs.Parse(rest)
		resolvedMax := *maxRuns
		if *once && resolvedMax == 0 {
			resolvedMax = 1
		}
		body, err := ipcRequest(*sock, http.MethodPost, "/v1/cron/add", core.IPCCronAddReq{
			Name:        *name,
			Expr:        *expr,
			Timezone:    *tz,
			Workspace:   *ws,
			Agent:       *agent,
			OwnerID:     os.Getenv("CC_BRIDGE_SENDER_ID"),
			Prompt:      *prompt,
			TargetIMKey: *session,
			MaxRuns:     resolvedMax,
			ExpiresAt:   *expiresAt,
		})
		if err != nil {
			return err
		}
		fmt.Println(string(body))
		return nil

	case "del", "delete":
		fs := flag.NewFlagSet("cron del", flag.ExitOnError)
		sock := fs.String("sock", sockDefault, "unix socket path")
		id := fs.String("id", "", "job id")
		_ = fs.Parse(rest)
		if *id == "" && fs.NArg() > 0 {
			*id = fs.Arg(0)
		}
		body, err := ipcRequest(*sock, http.MethodPost, "/v1/cron/delete", map[string]string{"id": *id})
		if err != nil {
			return err
		}
		fmt.Println(string(body))
		return nil

	case "pause", "resume":
		fs := flag.NewFlagSet("cron "+sub, flag.ExitOnError)
		sock := fs.String("sock", sockDefault, "unix socket path")
		id := fs.String("id", "", "job id")
		_ = fs.Parse(rest)
		if *id == "" && fs.NArg() > 0 {
			*id = fs.Arg(0)
		}
		body, err := ipcRequest(*sock, http.MethodPost, "/v1/cron/toggle", map[string]any{
			"id":      *id,
			"enabled": sub == "resume",
		})
		if err != nil {
			return err
		}
		fmt.Println(string(body))
		return nil

	case "run":
		fs := flag.NewFlagSet("cron run", flag.ExitOnError)
		sock := fs.String("sock", sockDefault, "unix socket path")
		id := fs.String("id", "", "job id")
		_ = fs.Parse(rest)
		if *id == "" && fs.NArg() > 0 {
			*id = fs.Arg(0)
		}
		body, err := ipcRequest(*sock, http.MethodPost, "/v1/cron/run", map[string]string{"id": *id})
		if err != nil {
			return err
		}
		fmt.Println(string(body))
		return nil

	default:
		return fmt.Errorf("unknown cron subcommand: %s", sub)
	}
}

func runTurns(args []string) error {
	fs := flag.NewFlagSet("turns", flag.ExitOnError)
	cfgPath := fs.String("config", os.Getenv("CC_BRIDGE_CONFIG"), "path to config.toml")
	dbPath := fs.String("db", "", "direct path to cc-bridge.db (overrides --config)")
	ws := fs.String("ws", "", "filter by workspace")
	sessionID := fs.String("session", "", "filter by session_id")
	trigger := fs.String("trigger", "", "filter by trigger (im | cron)")
	status := fs.String("status", "", "filter by status (ok | silent | error | aborted)")
	sinceRaw := fs.String("since", "", "filter turns since duration or date (e.g. 7d, 24h, 2026-12-20)")
	limit := fs.Int("limit", 20, "max rows to return")
	asJSON := fs.Bool("json", false, "output raw JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}

	resolvedDB := strings.TrimSpace(*dbPath)
	if resolvedDB == "" {
		cp := strings.TrimSpace(*cfgPath)
		if cp == "" {
			cp = "config.toml"
		}
		cfg, err := config.Load(cp)
		if err != nil {
			return fmt.Errorf("load config %s (or pass --db): %w", cp, err)
		}
		resolvedDB = cfg.DBPath()
	}

	sinceTime, err := parseSinceArg(*sinceRaw)
	if err != nil {
		return err
	}

	st, err := store.OpenReadOnly(resolvedDB)
	if err != nil {
		return err
	}
	defer st.Close()

	turns, err := st.QueryTurns(store.TurnFilter{
		Workspace: *ws,
		SessionID: *sessionID,
		Trigger:   *trigger,
		Status:    *status,
		Since:     sinceTime,
		Limit:     *limit,
	})
	if err != nil {
		return err
	}

	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(turns)
	}

	if len(turns) == 0 {
		fmt.Println("(0 turns)")
		return nil
	}
	for _, t := range turns {
		var toolNames []string
		for _, tc := range t.ToolCalls {
			toolNames = append(toolNames, tc.Name)
		}
		toolsStr := "-"
		if len(toolNames) > 0 {
			if len(toolNames) > 6 {
				toolsStr = fmt.Sprintf("%s (+%d)", strings.Join(toolNames[:6], ","), len(toolNames)-6)
			} else {
				toolsStr = strings.Join(toolNames, ",")
			}
		}
		preview := strings.ReplaceAll(strings.TrimSpace(t.UserText), "\n", " ")
		runes := []rune(preview)
		if len(runes) > 80 {
			preview = string(runes[:80]) + "…"
		}
		fmt.Printf("#%d %s [%s/%s] ws=%s agent=%s %.1fs in=%d(cached=%d)/out=%d tools=%s\n",
			t.ID, t.CreatedAt.Local().Format("2006-01-02 15:04:05"),
			t.Trigger, t.Status, t.Workspace, t.Agent,
			float64(t.DurationMs)/1000.0,
			t.InputTokens, t.CachedTokens, t.OutputTokens, toolsStr,
		)
		if preview != "" {
			fmt.Printf("   Q: %s\n", preview)
		}
		if t.ErrorText != "" {
			fmt.Printf("   ERR: %s\n", t.ErrorText)
		}
	}
	return nil
}

func parseSinceArg(raw string) (time.Time, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}, nil
	}
	if strings.HasSuffix(s, "d") {
		days, err := strconv.Atoi(strings.TrimSuffix(s, "d"))
		if err != nil || days <= 0 {
			return time.Time{}, fmt.Errorf("invalid --since value %q", raw)
		}
		return time.Now().UTC().Add(-time.Duration(days) * 24 * time.Hour), nil
	}
	if d, err := time.ParseDuration(s); err == nil && d > 0 {
		return time.Now().UTC().Add(-d), nil
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t.UTC(), nil
	}
	if t, err := time.ParseInLocation("2006-01-02", s, time.Local); err == nil {
		return t.UTC(), nil
	}
	return time.Time{}, fmt.Errorf("invalid --since value %q (use e.g. 7d, 24h, 2026-12-20, or RFC3339)", raw)
}

func runDoctor(args []string) error {
	fs := flag.NewFlagSet("doctor", flag.ExitOnError)
	cfgPath := fs.String("config", defaultConfigPath(), "path to config.toml")
	syncSkills := fs.Bool("sync-skills", false, "sync global skills symlinks to ~/.codex/skills and ~/.claude/skills")
	checkWS := fs.Bool("check-ws", true, "inspect workspace AGENTS.md / CLAUDE.md / skills alignment")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return err
	}
	fmt.Printf("[OK] config loaded: %s\n", *cfgPath)
	fmt.Printf("     data_dir=%s default_ws=%s default_agent=%s workspaces=%d admin_users=%d\n",
		cfg.Bridge.DataDir, cfg.Bridge.DefaultWorkspace, cfg.Bridge.DefaultAgent, len(cfg.Workspaces), len(cfg.IM.Feishu.AdminUsers))

	if p, err := harness.CheckBinary(cfg.Codex.Bin); err == nil {
		fmt.Printf("[OK] codex binary: %s\n", p)
	} else {
		fmt.Printf("[WARN] codex binary not found (%s): %v\n", cfg.Codex.Bin, err)
	}
	codexHome := cfg.Codex.CodexHome
	if codexHome == "" {
		if v := os.Getenv("CODEX_HOME"); v != "" {
			codexHome = v
		} else {
			codexHome = config.ExpandPath("~/.codex")
		}
	}
	fmt.Printf("[CFG] codex home: %s\n", codexHome)
	checkExists("config.toml", filepath.Join(codexHome, "config.toml"))
	checkExists("auth.json", filepath.Join(codexHome, "auth.json"))

	if p, err := harness.CheckBinary(cfg.Claude.Bin); err == nil {
		fmt.Printf("[OK] claude binary: %s\n", p)
	} else {
		fmt.Printf("[INFO] claude binary not found (%s, optional backup)\n", cfg.Claude.Bin)
	}
	claudeDir := cfg.Claude.ConfigDir
	if claudeDir == "" {
		if v := os.Getenv("CLAUDE_CONFIG_DIR"); v != "" {
			claudeDir = v
		} else {
			claudeDir = config.ExpandPath("~/.claude")
		}
	}
	fmt.Printf("[CFG] claude dir: %s\n", claudeDir)
	checkExists("settings.json", filepath.Join(claudeDir, "settings.json"))

	if *checkWS {
		for name, ws := range cfg.Workspaces {
			agentsMD := filepath.Join(ws.Path, "AGENTS.md")
			claudeMD := filepath.Join(ws.Path, "CLAUDE.md")
			agentsSkills := filepath.Join(ws.Path, ".agents", "skills")
			claudeSkills := filepath.Join(ws.Path, ".claude", "skills")
			fmt.Printf("[WS] %s (%s)\n", name, ws.Path)
			checkExists("AGENTS.md", agentsMD)
			checkExists("CLAUDE.md", claudeMD)
			checkExists(".agents/skills", agentsSkills)
			checkExists(".claude/skills", claudeSkills)
		}
	}

	if *syncSkills {
		if err := syncGlobalSkills(cfg.Bridge.GlobalSkillsDir); err != nil {
			return err
		}
	}
	return nil
}

func checkExists(label, path string) {
	if _, err := os.Lstat(path); err == nil {
		fmt.Printf("     [OK]   %s\n", label)
	} else {
		fmt.Printf("     [MISS] %s (%s)\n", label, path)
	}
}

func syncGlobalSkills(srcDir string) error {
	entries, err := os.ReadDir(srcDir)
	if err != nil {
		if os.IsNotExist(err) {
			fmt.Printf("[INFO] global skills dir does not exist yet: %s\n", srcDir)
			return nil
		}
		return err
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	targets := []string{
		filepath.Join(home, ".codex", "skills"),
		filepath.Join(home, ".claude", "skills"),
	}
	for _, tdir := range targets {
		if err := os.MkdirAll(tdir, 0o755); err != nil {
			return err
		}
		for _, ent := range entries {
			if !ent.IsDir() || strings.HasPrefix(ent.Name(), ".") {
				continue
			}
			src := filepath.Join(srcDir, ent.Name())
			dst := filepath.Join(tdir, ent.Name())
			if fi, err := os.Lstat(dst); err == nil {
				if fi.Mode()&os.ModeSymlink != 0 {
					_ = os.Remove(dst)
				} else {
					fmt.Printf("[WARN] skipping non-symlink existing dir: %s\n", dst)
					continue
				}
			}
			if err := os.Symlink(src, dst); err != nil {
				return fmt.Errorf("symlink %s -> %s: %w", dst, src, err)
			}
			fmt.Printf("[SYNC] %s -> %s\n", dst, src)
		}
	}
	return nil
}

func ipcRequest(sockPath, method, path string, payload any) ([]byte, error) {
	return ipcRequestWithTimeout(sockPath, method, path, payload, 35*time.Second)
}

func ipcRequestWithTimeout(sockPath, method, path string, payload any, timeout time.Duration) ([]byte, error) {
	if sockPath == "" {
		sockPath = config.ExpandPath("~/.cc-bridge/cc-bridge.sock")
	}
	client := &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, "unix", sockPath)
			},
		},
	}
	var bodyReader io.Reader
	if payload != nil {
		b, err := json.Marshal(payload)
		if err != nil {
			return nil, err
		}
		bodyReader = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, "http://unix"+path, bodyReader)
	if err != nil {
		return nil, err
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if tok := os.Getenv("CC_BRIDGE_TOKEN"); tok != "" {
		req.Header.Set("X-CC-Bridge-Token", tok)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("http %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return raw, nil
}

func defaultConfigPath() string {
	if p := os.Getenv("CC_BRIDGE_CONFIG"); p != "" {
		return p
	}
	return "config.toml"
}
