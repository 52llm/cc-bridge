package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/52llm/cc-bridge/internal/config"
	"github.com/52llm/cc-bridge/internal/core"
	"github.com/52llm/cc-bridge/internal/im"
	"github.com/52llm/cc-bridge/internal/service"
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
	case "service":
		err = runService(args)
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
	fmt.Print(`cc-bridge - Minimal IM-to-Harness Bridge + Cron (Codex app-server / Claude Code)

Usage:
  cc-bridge daemon --config <config.toml>
  cc-bridge send [--session <im_key>] [--title <t>] [--text <md>] [--template <color>] [--card-file <json>] [--summary <text>] [--image <path>] [--file <path>] [--json]
  cc-bridge cron <list|add|del|pause|resume|run> [flags]
  cc-bridge status [--config <config.toml>] [--sock <path>] [--json]
  cc-bridge service <install|uninstall|start|stop|restart|status> [--name <id>] [--config <config.toml>]
`)
}

func runDaemon(args []string) error {
	core.InitLogger()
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
			slog.Info("daemon received signal, initiating graceful shutdown", "signal", sig.String())
			close(shuttingDown)
			cancel()
		case <-ctx.Done():
		}
	}()

	slog.Info("daemon starting bridge",
		"data_dir", cfg.Bridge.DataDir,
		"default_ws", cfg.Bridge.DefaultWorkspace,
		"default_agent", cfg.Bridge.DefaultAgent,
		"steer_mode", cfg.Bridge.EffectiveSteerMode())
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
		at := fs.String("at", "", "one-shot target time (e.g. 18:30, 2026-12-30 18:30, 2h, RFC3339)")
		in := fs.String("in", "", "alias for --at relative duration (e.g. 30m, 2h)")
		kind := fs.String("kind", "", "job kind: agent (default) | remind | exec")
		tz := fs.String("tz", "Asia/Shanghai", "timezone")
		ws := fs.String("ws", os.Getenv("CC_BRIDGE_WORKSPACE"), "workspace name")
		agent := fs.String("agent", "", "codex | claude")
		prompt := fs.String("prompt", "", "AI prompt (kind=agent) or reminder text (kind=remind)")
		command := fs.String("cmd", "", "shell command to run in workspace (kind=exec, admin only)")
		sessMode := fs.String("session-mode", "", "agent session mode: stateless (default) | job")
		session := fs.String("session", os.Getenv("CC_BRIDGE_SESSION_KEY"), "target IM session key")
		once := fs.Bool("once", false, "run once then auto-disable (alias for --max-runs 1 on cron schedule)")
		maxRuns := fs.Int("max-runs", 0, "auto-disable after N runs (0 = unlimited)")
		expiresAt := fs.String("expires-at", "", "auto-disable after time/duration (e.g. 2h, 3d, 2026-12-30 18:00, RFC3339)")
		_ = fs.Parse(rest)
		resolvedMax := *maxRuns
		if *once && resolvedMax == 0 && *at == "" && *in == "" {
			resolvedMax = 1
		}
		runAt := strings.TrimSpace(*at)
		if runAt == "" {
			runAt = strings.TrimSpace(*in)
		}
		schedType := ""
		if runAt != "" {
			schedType = "once"
		}
		body, err := ipcRequest(*sock, http.MethodPost, "/v1/cron/add", core.IPCCronAddReq{
			Name:         *name,
			ScheduleType: schedType,
			Expr:         *expr,
			RunAt:        runAt,
			Timezone:     *tz,
			Kind:         *kind,
			Workspace:    *ws,
			Agent:        *agent,
			OwnerID:      os.Getenv("CC_BRIDGE_SENDER_ID"),
			Prompt:       *prompt,
			Command:      *command,
			SessionMode:  *sessMode,
			TargetIMKey:  *session,
			MaxRuns:      resolvedMax,
			ExpiresAt:    *expiresAt,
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

func runService(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("service subcommand required: install | uninstall | start | stop | restart | status")
	}
	sub := args[0]
	fs := flag.NewFlagSet("service "+sub, flag.ExitOnError)
	name := fs.String("name", "default", "service instance name")
	cfgPath := fs.String("config", defaultConfigPath(), "path to config.toml")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}

	switch sub {
	case "install":
		cfg, err := config.Load(*cfgPath)
		if err != nil {
			return err
		}
		unitPath, err := service.Install(service.Options{
			Name:       *name,
			ConfigPath: *cfgPath,
			LogDir:     filepath.Join(cfg.Bridge.DataDir, "logs"),
		})
		if err != nil {
			return err
		}
		fmt.Printf("installed service unit: %s\n", unitPath)
		return nil
	case "uninstall":
		if err := service.Uninstall(*name); err != nil {
			return err
		}
		fmt.Println("uninstalled")
		return nil
	case "start":
		if err := service.Start(*name); err != nil {
			return err
		}
		fmt.Println("started")
		return nil
	case "stop":
		if err := service.Stop(*name); err != nil {
			return err
		}
		fmt.Println("stopped")
		return nil
	case "restart":
		if err := service.Restart(*name); err != nil {
			return err
		}
		fmt.Println("restarted")
		return nil
	case "status":
		out, err := service.Status(*name)
		if err != nil {
			return err
		}
		fmt.Println(out)
		return nil
	default:
		return fmt.Errorf("unknown service subcommand: %s", sub)
	}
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
