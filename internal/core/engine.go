package core

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/52llm/cc-bridge/internal/config"
	"github.com/52llm/cc-bridge/internal/cron"
	"github.com/52llm/cc-bridge/internal/harness"
	"github.com/52llm/cc-bridge/internal/im"
	"github.com/52llm/cc-bridge/internal/store"
	"github.com/52llm/cc-bridge/internal/types"
)

type Engine struct {
	cfg       *config.Config
	store     *store.Store
	platform  im.Platform
	runners   map[string]harness.Runner
	scheduler *cron.Scheduler
	ipc       *IPCServer

	sem chan struct{}

	locksMu   sync.Mutex
	sessLocks map[string]*sync.Mutex

	activeMu    sync.Mutex
	activeTurns map[string]*activeRun // lockKey -> activeRun

	wg       sync.WaitGroup
	stopOnce sync.Once
	stopCh   chan struct{}
}

type activeRun struct {
	profileName string
	imKey       string
	workspace   string
	agent       string
	handle      *harness.TurnHandle
	cancel      context.CancelFunc
	startedAt   time.Time
}

func NewEngine(cfg *config.Config, st *store.Store, platform im.Platform) (*Engine, error) {
	e := &Engine{
		cfg:         cfg,
		store:       st,
		platform:    platform,
		runners:     make(map[string]harness.Runner),
		sem:         make(chan struct{}, cfg.Bridge.MaxConcurrentRuns),
		sessLocks:   make(map[string]*sync.Mutex),
		activeTurns: make(map[string]*activeRun),
		stopCh:      make(chan struct{}),
	}

	ipcSrv, err := NewIPCServer(cfg.SocketPath(), e, cfg.Profiles)
	if err != nil {
		return nil, err
	}
	e.ipc = ipcSrv

	baseEnvFn := func(profile config.ProfileConfig) map[string]string {
		return map[string]string{
			"CC_BRIDGE_SOCK":  cfg.SocketPath(),
			"CC_BRIDGE_TOKEN": ipcSrv.TokenForProfile(profile.Name),
		}
	}

	e.runners["codex"] = harness.NewCodexRunner(cfg.Codex, cfg.Bridge.DataDir, baseEnvFn)
	e.runners["claude"] = harness.NewClaudeRunner(cfg.Claude, baseEnvFn)
	e.scheduler = cron.NewScheduler(st, e.runCronJob)
	return e, nil
}

func (e *Engine) Start(ctx context.Context) error {
	if err := e.ipc.Start(); err != nil {
		return err
	}
	if err := e.scheduler.Start(); err != nil {
		_ = e.ipc.Stop(context.Background())
		return err
	}
	return e.platform.Start(ctx, e.HandleMessage, e.HandleCardAction)
}

func (e *Engine) Shutdown(ctx context.Context) {
	e.stopOnce.Do(func() {
		close(e.stopCh)
	})
	log.Printf("[engine] shutting down: stopping scheduler and draining in-flight turns...")
	e.scheduler.Stop()

	done := make(chan struct{})
	go func() {
		e.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		log.Printf("[engine] all in-flight turns drained cleanly")
	case <-ctx.Done():
		log.Printf("[engine] shutdown deadline reached; interrupting remaining turns")
		e.interruptAll()
	}

	_ = e.ipc.Stop(context.Background())
	for _, r := range e.runners {
		_ = r.Close()
	}
}

func (e *Engine) interruptAll() {
	e.activeMu.Lock()
	runs := make([]*activeRun, 0, len(e.activeTurns))
	for _, r := range e.activeTurns {
		runs = append(runs, r)
	}
	e.activeMu.Unlock()

	for _, r := range runs {
		if r.handle != nil {
			ictx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_ = r.handle.Interrupt(ictx)
			cancel()
		}
		if r.cancel != nil {
			r.cancel()
		}
	}
}

func (e *Engine) IsProfileActiveInSession(profileName, imKey string) bool {
	e.activeMu.Lock()
	defer e.activeMu.Unlock()
	for _, r := range e.activeTurns {
		if r.profileName == profileName && r.imKey == imKey {
			return true
		}
	}
	return false
}

func (e *Engine) isStopping() bool {
	select {
	case <-e.stopCh:
		return true
	default:
		return false
	}
}

func (e *Engine) getSessionLock(key string) *sync.Mutex {
	e.locksMu.Lock()
	defer e.locksMu.Unlock()
	m, ok := e.sessLocks[key]
	if !ok {
		m = &sync.Mutex{}
		e.sessLocks[key] = m
	}
	return m
}

func buildIMKey(msg types.InboundMsg) string {
	if msg.ChatType != "p2p" && msg.ThreadID != "" {
		return fmt.Sprintf("%s:%s:%s", msg.Platform, msg.ChatID, msg.ThreadID)
	}
	return fmt.Sprintf("%s:%s", msg.Platform, msg.ChatID)
}

func parseIMKeyToTarget(imKey string) types.Target {
	parts := strings.Split(imKey, ":")
	if len(parts) < 2 {
		return types.Target{}
	}
	t := types.Target{
		Platform: parts[0],
		ChatID:   parts[1],
	}
	if len(parts) >= 3 {
		t.ThreadID = parts[2]
	}
	return t
}

func (e *Engine) resolveWorkspace(imKey string, profile config.ProfileConfig) (config.WorkspaceConfig, string) {
	if profile.LockWorkspace != "" {
		ws := e.cfg.Workspaces[profile.LockWorkspace]
		return ws, ws.Path
	}
	wsName, customDir, found, err := e.store.GetChatWorkspace(imKey)
	if err == nil && found {
		if ws, ok := e.cfg.Workspaces[wsName]; ok {
			if customDir != "" {
				return ws, customDir
			}
			return ws, ws.Path
		}
	}
	ws := e.cfg.Workspaces[e.cfg.Bridge.DefaultWorkspace]
	return ws, ws.Path
}

func (e *Engine) HandleMessage(msg types.InboundMsg) {
	if e.isStopping() {
		return
	}
	profile, ok := e.cfg.ResolveProfile(msg.SenderID)
	if !ok {
		log.Printf("[engine] ignoring unauthorized sender=%s chat=%s", msg.SenderID, msg.ChatID)
		return
	}

	e.wg.Add(1)
	defer e.wg.Done()

	imKey := buildIMKey(msg)
	target := types.Target{
		Platform:  msg.Platform,
		ChatID:    msg.ChatID,
		ChatType:  msg.ChatType,
		ThreadID:  msg.ThreadID,
		ReplyToID: msg.MessageID,
	}

	log.Printf("[engine] inbound msg_id=%s chat=%s(%s) profile=%s sender=%s text=%q",
		msg.MessageID, msg.ChatID, msg.ChatType, profile.Name, msg.SenderID, truncate(msg.Text, 80))

	_ = e.platform.Ack(context.Background(), msg.MessageID)

	// Check slash commands first.
	if strings.HasPrefix(msg.Text, "/") {
		e.handleSlashCommand(msg, imKey, target, profile)
		return
	}

	// Check if quoting a proactive cron push (may switch workspace for non-locked profiles).
	var proactiveNote string
	if msg.ParentID != "" {
		if pctx, ok := e.scheduler.LookupProactive(msg.ParentID); ok {
			proactiveNote = fmt.Sprintf("[引用定时推送: %s (工作区=%s)]\n%s", pctx.JobName, pctx.Workspace, truncate(pctx.Summary, 1500))
			if profile.LockWorkspace == "" && pctx.Workspace != "" {
				if _, exists := e.cfg.Workspaces[pctx.Workspace]; exists {
					_ = e.store.SetChatWorkspace(imKey, pctx.Workspace, "")
				}
			}
		}
	}

	ws, workDir := e.resolveWorkspace(imKey, profile)
	lockKey := fmt.Sprintf("%s|%s|%s", imKey, profile.Name, ws.Name)

	// If a turn is already active on this session and steer_on_busy is enabled, try live steering!
	if e.cfg.Bridge.SteerOnBusy && len(msg.Attachments) == 0 {
		e.activeMu.Lock()
		running := e.activeTurns[lockKey]
		e.activeMu.Unlock()
		if running != nil && running.handle != nil {
			sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err := running.handle.Steer(sctx, msg.Text)
			cancel()
			if err == nil {
				e.replySimple(target, "已注入运行中任务", "↩ 已将你的补充说明直接注入当前执行中的 `"+running.agent+"` 会话。", "wathet")
				return
			}
			if !errors.Is(err, harness.ErrSteerNotSupported) {
				log.Printf("[engine] steer failed (falling back to queue): %v", err)
			}
		}
	}

	// Per-session serial lock + global semaphore.
	sessLock := e.getSessionLock(lockKey)
	sessLock.Lock()
	defer sessLock.Unlock()

	select {
	case e.sem <- struct{}{}:
	default:
		e.replySimple(target, e.cfg.Bridge.BotTitle, "⏳ 当前有其他任务正在执行，已自动排队，完成后立即处理…", "wathet")
		e.sem <- struct{}{}
	}
	defer func() { <-e.sem }()

	e.executeUserTurn(msg, imKey, target, profile, ws, workDir, lockKey, proactiveNote)
}

func (e *Engine) executeUserTurn(
	msg types.InboundMsg,
	imKey string,
	target types.Target,
	profile config.ProfileConfig,
	ws config.WorkspaceConfig,
	workDir string,
	lockKey string,
	proactiveNote string,
) {
	sess, err := e.ensureActiveSession(imKey, profile, ws)
	if err != nil {
		e.replySimple(target, e.cfg.Bridge.BotTitle, "读取会话失败："+err.Error(), "red")
		return
	}

	// Download attachments if any.
	var images []string
	var files []string
	if len(msg.Attachments) > 0 {
		mediaDir := filepath.Join(e.cfg.Bridge.DataDir, "media", time.Now().Format("2006-01-02"), msg.MessageID)
		for _, att := range msg.Attachments {
			p, derr := e.platform.Download(context.Background(), msg.MessageID, att, mediaDir)
			if derr != nil {
				log.Printf("[engine] download attachment %s failed: %v", att.Key, derr)
				continue
			}
			if att.IsImage {
				images = append(images, p)
			} else {
				files = append(files, p)
			}
		}
	}

	var quotedText string
	if proactiveNote == "" && msg.ParentID != "" {
		if q, err := e.platform.GetMessageText(context.Background(), msg.ParentID); err == nil && q != "" {
			quotedText = q
		}
	}

	isFreshSession := sess.ExternalSID == ""
	prompt := e.buildUserPrompt(msg, imKey, profile, ws, isFreshSession, proactiveNote, quotedText, files)

	// Cross-engine handoff:
	// - Fresh session after /agent switch: inject recent turns from other agent(s).
	// - Resumed session after A -> B -> A switch: inject only intervening foreign-agent turns since this session last spoke.
	if delta, err := e.store.RecentForeignTurnsAfterSession(sess.ID, imKey, ws.Name, 5); err == nil && len(delta) > 0 {
		hasOtherAgent := false
		for _, t := range delta {
			if t.Agent != sess.Agent {
				hasOtherAgent = true
				break
			}
		}
		if hasOtherAgent {
			prompt = formatCrossEngineContext(delta) + "\n\n" + prompt
		}
	}

	res := e.runWithFallback(sess, imKey, target, profile, ws, workDir, lockKey, prompt, images)
	if res.Err != nil {
		log.Printf("[engine] turn failed im_key=%s profile=%s agent=%s err=%v", imKey, profile.Name, sess.Agent, res.Err)
		return
	}

	if res.SessionID != "" && res.SessionID != sess.ExternalSID {
		_ = e.store.UpdateSessionExternalSID(sess.ID, res.SessionID)
	}
	_ = e.store.AppendTurn(sess.ID, imKey, ws.Name, sess.Agent, msg.Text, res.FinalText)
}

func (e *Engine) runWithFallback(
	sess *types.Session,
	imKey string,
	target types.Target,
	profile config.ProfileConfig,
	ws config.WorkspaceConfig,
	workDir string,
	lockKey string,
	prompt string,
	images []string,
) StreamResult {
	runner, ok := e.runners[sess.Agent]
	if !ok {
		e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("未知引擎 `%s`", sess.Agent), "red")
		return StreamResult{Err: fmt.Errorf("unknown runner %s", sess.Agent)}
	}

	effort := sess.Effort
	if effort == "" && sess.Agent == "codex" {
		effort = e.cfg.Codex.ReasoningEffort
	}

	attempt := func(extSID string, turnPrompt string) (StreamResult, error) {
		ctx, cancel := context.WithCancel(context.Background())
		req := harness.TurnReq{
			Prompt:          turnPrompt,
			SessionID:       extSID,
			WorkDir:         workDir,
			Mode:            sess.Mode,
			Model:           sess.Model,
			ReasoningEffort: effort,
			Images:          images,
			Profile:         profile,
			Env: map[string]string{
				"CC_BRIDGE_SESSION_KEY": imKey,
				"CC_BRIDGE_WORKSPACE":   ws.Name,
			},
			IdleTimeout: time.Duration(e.cfg.Bridge.IdleTimeoutSec) * time.Second,
			MaxTimeout:  time.Duration(e.cfg.Bridge.MaxTimeoutSec) * time.Second,
		}
		handle, err := runner.StartTurn(ctx, req)
		if err != nil {
			cancel()
			return StreamResult{Err: err}, err
		}

		ar := &activeRun{
			profileName: profile.Name,
			imKey:       imKey,
			workspace:   ws.Name,
			agent:       sess.Agent,
			handle:      handle,
			cancel:      cancel,
			startedAt:   time.Now(),
		}
		e.activeMu.Lock()
		e.activeTurns[lockKey] = ar
		e.activeMu.Unlock()
		defer func() {
			e.activeMu.Lock()
			if e.activeTurns[lockKey] == ar {
				delete(e.activeTurns, lockKey)
			}
			e.activeMu.Unlock()
			cancel()
		}()

		label := sess.Agent
		if sess.Model != "" {
			label += "/" + sess.Model
		}
		if effort != "" {
			label += " (" + effort + ")"
		}
		renderer := NewStreamRenderer(
			e.platform,
			target,
			e.cfg.Bridge.BotTitle,
			label,
			RenderOptions{
				Stream:         e.cfg.Bridge.StreamEnabled(),
				ShowTools:      e.cfg.Bridge.ShowToolsEnabled(),
				UpdateInterval: time.Duration(e.cfg.Bridge.CardUpdateIntervalM) * time.Millisecond,
			},
		)
		res := renderer.Consume(ctx, handle.Events)
		return res, res.Err
	}

	res, err := attempt(sess.ExternalSID, prompt)
	if err != nil && sess.ExternalSID != "" && errors.Is(err, harness.ErrSessionResumeFail) {
		log.Printf("[engine] native resume failed for session %s (%v); recreating with recent turn summary", sess.ID, err)
		_ = e.store.UpdateSessionExternalSID(sess.ID, "")
		fallbackPrompt := prompt
		if recent, rerr := e.store.RecentTurns(imKey, ws.Name, 4); rerr == nil && len(recent) > 0 {
			fallbackPrompt = formatCrossEngineContext(recent) + "\n\n" + prompt
		}
		res, _ = attempt("", fallbackPrompt)
		return res
	}
	if err != nil && res.SentMsgID == "" {
		e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("⚠️ 启动 `%s` 失败：%s", sess.Agent, err.Error()), "red")
	}
	return res
}

func (e *Engine) ensureActiveSession(imKey string, profile config.ProfileConfig, ws config.WorkspaceConfig) (*types.Session, error) {
	sess, err := e.store.GetActiveSession(imKey, profile.Name, ws.Name)
	if err != nil {
		return nil, err
	}
	if sess != nil {
		return sess, nil
	}
	mode := types.AccessMode(ws.Mode)
	if profile.Mode != "" {
		mode = types.AccessMode(profile.Mode)
	}
	model := ws.Model
	if model == "" && ws.Agent == "codex" {
		model = e.cfg.Codex.Model
	}
	if model == "" && ws.Agent == "claude" {
		model = e.cfg.Claude.Model
	}
	return e.store.CreateSession(imKey, profile.Name, ws.Name, ws.Agent, model, mode)
}

func (e *Engine) buildUserPrompt(
	msg types.InboundMsg,
	imKey string,
	profile config.ProfileConfig,
	ws config.WorkspaceConfig,
	isFresh bool,
	proactiveNote string,
	quotedText string,
	files []string,
) string {
	var parts []string

	if strings.TrimSpace(profile.PromptPreamble) != "" {
		p := profile.PromptPreamble
		p = strings.ReplaceAll(p, "{{profile}}", profile.Name)
		p = strings.ReplaceAll(p, "{{sender_id}}", msg.SenderID)
		p = strings.ReplaceAll(p, "{{chat_id}}", msg.ChatID)
		p = strings.ReplaceAll(p, "{{chat_type}}", msg.ChatType)
		p = strings.ReplaceAll(p, "{{session_key}}", imKey)
		p = strings.ReplaceAll(p, "{{workspace}}", ws.Name)
		parts = append(parts, strings.TrimSpace(p))
	}

	if isFresh {
		hint := fmt.Sprintf("[Bridge 能力提示] 当前会话键 `--session %s`（工作区 `%s`）。需要向聊天发送文件或图片时，可直接执行 `cc-bridge send --session %s --file <path>` 或 `--image <path>`（环境变量 CC_BRIDGE_SOCK / CC_BRIDGE_TOKEN 已自动注入）。", imKey, ws.Name, imKey)
		if profile.AllowCron {
			hint += " 如需代建定时 AI 巡检任务，可执行 `cc-bridge cron add --name ... --expr ... --ws " + ws.Name + " --session " + imKey + " --prompt ...`。"
		}
		parts = append(parts, hint)
	}

	if proactiveNote != "" {
		parts = append(parts, proactiveNote)
	} else if quotedText != "" {
		parts = append(parts, "[引用消息内容]\n"+quotedText)
	}

	if len(files) > 0 {
		var fb strings.Builder
		fb.WriteString("[用户附件本地路径]\n")
		for _, f := range files {
			fb.WriteString("- ")
			fb.WriteString(f)
			fb.WriteByte('\n')
		}
		parts = append(parts, strings.TrimSpace(fb.String()))
	}

	parts = append(parts, "[用户消息]\n"+msg.Text)
	return strings.Join(parts, "\n\n")
}

func formatCrossEngineContext(turns []types.Turn) string {
	var sb strings.Builder
	sb.WriteString("[近期会话续接上下文（仅作背景参考）]\n")
	for _, t := range turns {
		sb.WriteString("用户: ")
		sb.WriteString(truncate(t.UserText, 240))
		sb.WriteString("\n助手: ")
		sb.WriteString(truncate(t.AssistantText, 400))
		sb.WriteString("\n---\n")
	}
	return strings.TrimSpace(sb.String())
}

// --- Slash Commands ---

func (e *Engine) handleSlashCommand(msg types.InboundMsg, imKey string, target types.Target, profile config.ProfileConfig) {
	fields := strings.Fields(msg.Text)
	if len(fields) == 0 {
		return
	}
	cmd := strings.ToLower(fields[0])
	args := fields[1:]

	// Normalize common aliases.
	switch cmd {
	case "/reset":
		cmd = "/new"
	case "/id":
		cmd = "/whoami"
	case "/think":
		cmd = "/effort"
	}

	if !profile.AllowsCommand(cmd) {
		e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("当前权限档位（`%s`）不允许执行 `%s`。", profile.Name, cmd), "orange")
		return
	}

	ws, workDir := e.resolveWorkspace(imKey, profile)
	lockKey := fmt.Sprintf("%s|%s|%s", imKey, profile.Name, ws.Name)

	switch cmd {
	case "/stop":
		e.activeMu.Lock()
		ar := e.activeTurns[lockKey]
		e.activeMu.Unlock()
		if ar == nil {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "当前没有正在运行的任务。", "grey")
			return
		}
		if ar.handle != nil {
			ictx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = ar.handle.Interrupt(ictx)
			cancel()
		}
		if ar.cancel != nil {
			ar.cancel()
		}
		e.replySimple(target, e.cfg.Bridge.BotTitle, "⏹ 已发送中断指令给当前 `"+ar.agent+"` 任务。", "grey")

	case "/status":
		sess, _ := e.store.GetActiveSession(imKey, profile.Name, ws.Name)
		e.activeMu.Lock()
		ar := e.activeTurns[lockKey]
		totalActive := len(e.activeTurns)
		e.activeMu.Unlock()

		var sb strings.Builder
		fmt.Fprintf(&sb, "- **工作区**: `%s` (`%s`)\n", ws.Name, workDir)
		fmt.Fprintf(&sb, "- **权限档位**: `%s`\n", profile.Name)
		if sess != nil {
			model := valueOr(sess.Model, "default")
			eff := sess.Effort
			if eff == "" {
				if sess.Agent == "codex" && e.cfg.Codex.ReasoningEffort != "" {
					eff = e.cfg.Codex.ReasoningEffort + " (默认)"
				} else {
					eff = "default"
				}
			}
			sid := sess.ExternalSID
			if sid == "" {
				sid = "（未启动）"
			} else if len(sid) > 12 {
				sid = sid[:12] + "…"
			}
			fmt.Fprintf(&sb, "- **引擎 / 模型 / 思考等级 / 模式**: `%s` / `%s` / `%s` / `%s`\n", sess.Agent, model, eff, sess.Mode)
			fmt.Fprintf(&sb, "- **会话 ID**: `%s` (外部 `%s`)\n", sess.ID, sid)
		} else {
			fmt.Fprintf(&sb, "- **默认引擎**: `%s`\n", ws.Agent)
		}
		if ar != nil {
			fmt.Fprintf(&sb, "- **运行状态**: ⏳ 运行中（已耗时 %.0fs）\n", time.Since(ar.startedAt).Seconds())
		} else {
			sb.WriteString("- **运行状态**: ✅ 空闲\n")
		}
		fmt.Fprintf(&sb, "- **全局并发**: %d / %d", totalActive, e.cfg.Bridge.MaxConcurrentRuns)
		e.replySimple(target, "当前状态", sb.String(), "blue")

	case "/whoami":
		body := fmt.Sprintf("- **你的 open_id**: `%s`\n- **核验 Profile**: `%s`\n- **会话键**: `%s`\n- **锁定工作区**: `%s`",
			msg.SenderID, profile.Name, imKey, valueOr(profile.LockWorkspace, "无（可自由切换）"))
		e.replySimple(target, "身份信息", body, "blue")

	case "/help":
		var sb strings.Builder
		sb.WriteString("可用指令：\n")
		cmds := []struct{ c, desc string }{
			{"/status", "查看当前工作区、引擎、模型与运行状态"},
			{"/new", "开启全新外部会话（不带旧上下文）"},
			{"/stop", "立即中断当前正在运行的任务"},
			{"/whoami", "查看 open_id 与核验权限档位"},
			{"/list", "列出当前工作区历史会话"},
			{"/use <id>", "切回指定历史会话"},
			{"/agent <codex|claude>", "切换当前工作区活跃 Harness（保留旧会话并自动续接增量上下文）"},
			{"/model <name|default> [effort]", "同会话内切换模型（可选同时指定思考等级）"},
			{"/effort <low|medium|high|xhigh|max|default>", "同会话内切换思考等级（别名 /think）"},
			{"/mode <ro|ws|full>", "切换当前会话权限模式"},
			{"/ws [group] / /ws use <name>", "查看或切换工作区"},
			{"/cd <abs_path>", "临时切换工作目录并重置会话"},
			{"/cron list|add|del|pause|resume|run", "管理定时 AI 任务"},
		}
		for _, item := range cmds {
			head := strings.Fields(item.c)[0]
			if profile.AllowsCommand(head) {
				fmt.Fprintf(&sb, "- `%s` — %s\n", item.c, item.desc)
			}
		}
		e.replySimple(target, "命令帮助", sb.String(), "blue")

	case "/new":
		// Interrupt any running turn first.
		e.activeMu.Lock()
		ar := e.activeTurns[lockKey]
		e.activeMu.Unlock()
		if ar != nil && ar.handle != nil {
			ictx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_ = ar.handle.Interrupt(ictx)
			cancel()
		}
		prev, _ := e.store.GetActiveSession(imKey, profile.Name, ws.Name)
		agent := ws.Agent
		model := ws.Model
		mode := types.AccessMode(ws.Mode)
		if profile.Mode != "" {
			mode = types.AccessMode(profile.Mode)
		}
		if prev != nil {
			agent = prev.Agent
			model = prev.Model
			mode = prev.Mode
		}
		sess, err := e.store.CreateSession(imKey, profile.Name, ws.Name, agent, model, mode)
		if err != nil {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "创建新会话失败："+err.Error(), "red")
			return
		}
		e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("✨ 已开启新会话 `%s`（引擎 `%s`，工作区 `%s`）。请直接发新问题。", sess.ID, sess.Agent, ws.Name), "green")

	case "/list":
		list, err := e.store.ListSessions(imKey, profile.Name, ws.Name, 10)
		if err != nil || len(list) == 0 {
			e.replySimple(target, "历史会话", "当前工作区暂无历史会话。", "grey")
			return
		}
		var sb strings.Builder
		for _, s := range list {
			mark := "  "
			if s.IsActive {
				mark = "👉"
			}
			fmt.Fprintf(&sb, "%s `%s` · `%s` · `%s` · %s\n", mark, s.ID, s.Agent, s.Mode, s.UpdatedAt.Local().Format("01-02 15:04"))
		}
		sb.WriteString("\n使用 `/use <id>` 切换回任意会话。")
		e.replySimple(target, "历史会话 ("+ws.Name+")", sb.String(), "blue")

	case "/use":
		if len(args) == 0 {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "用法：`/use <session_id>`", "orange")
			return
		}
		sess, err := e.store.GetSessionByID(args[0])
		if err != nil || sess == nil || sess.IMKey != imKey || sess.Profile != profile.Name {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "未找到该会话 ID。", "orange")
			return
		}
		if err := e.store.ActivateSession(sess); err != nil {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "切换会话失败："+err.Error(), "red")
			return
		}
		e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("已切换回会话 `%s`（引擎 `%s`，工作区 `%s`）。", sess.ID, sess.Agent, sess.Workspace), "green")

	case "/agent":
		if len(args) == 0 {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "用法：`/agent codex` 或 `/agent claude`", "orange")
			return
		}
		e.activeMu.Lock()
		busy := e.activeTurns[lockKey] != nil
		e.activeMu.Unlock()
		if busy {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "当前有任务正在运行，请先等待完成或发送 `/stop` 后再切换引擎。", "orange")
			return
		}
		targetAgent := strings.ToLower(args[0])
		if _, ok := e.runners[targetAgent]; !ok {
			e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("不支持的引擎 `%s`（可选：`codex`、`claude`）", targetAgent), "orange")
			return
		}
		existing, _ := e.store.FindLatestSessionByAgent(imKey, profile.Name, ws.Name, targetAgent)
		if existing != nil {
			_ = e.store.ActivateSession(existing)
			e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("已切换至 `%s`（恢复会话 `%s`，如期间在其他引擎有新增对话将自动带入增量上下文）。", targetAgent, existing.ID), "green")
			return
		}
		mode := types.AccessMode(ws.Mode)
		if profile.Mode != "" {
			mode = types.AccessMode(profile.Mode)
		}
		sess, err := e.store.CreateSession(imKey, profile.Name, ws.Name, targetAgent, "", mode)
		if err != nil {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "切换引擎失败："+err.Error(), "red")
			return
		}
		e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("已切换至 `%s`（新会话 `%s`，首轮将自动续接近期对话上下文）。", targetAgent, sess.ID), "green")

	case "/model":
		if len(args) == 0 {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "用法：`/model <模型名> [思考等级]` 或 `/model default`", "orange")
			return
		}
		sess, err := e.ensureActiveSession(imKey, profile, ws)
		if err != nil {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "操作失败："+err.Error(), "red")
			return
		}
		m := args[0]
		if strings.EqualFold(m, "default") {
			m = ""
		}
		_ = e.store.UpdateSessionModel(sess.ID, m)
		if len(args) >= 2 {
			eff, ok := normalizeEffort(args[1])
			if !ok {
				e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("模型已设为 `%s`，但思考等级 `%s` 无效（可选：`none`、`minimal`、`low`、`medium`、`high`、`xhigh`、`max`、`default`）。", valueOr(m, "default"), args[1]), "orange")
				return
			}
			_ = e.store.UpdateSessionEffort(sess.ID, eff)
			e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("当前会话模型已设置为 `%s`，思考等级已设置为 `%s`（同会话内立即生效）。", valueOr(m, "default"), valueOr(eff, "default")), "green")
			return
		}
		e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("当前会话模型已设置为：`%s`（同会话内立即生效）。", valueOr(m, "default")), "green")

	case "/effort":
		if len(args) == 0 {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "用法：`/effort <low|medium|high|xhigh|max|minimal|none|default>`（别名 `/think`）", "orange")
			return
		}
		eff, ok := normalizeEffort(args[0])
		if !ok {
			e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("无效思考等级 `%s`，可选：`none`、`minimal`、`low`、`medium`、`high`、`xhigh`、`max`、`default`。", args[0]), "orange")
			return
		}
		sess, err := e.ensureActiveSession(imKey, profile, ws)
		if err != nil {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "操作失败："+err.Error(), "red")
			return
		}
		_ = e.store.UpdateSessionEffort(sess.ID, eff)
		e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("当前会话思考等级已设置为：`%s`（同会话内立即生效）。", valueOr(eff, "default")), "green")

	case "/mode":
		if len(args) == 0 {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "用法：`/mode ro|ws|full`", "orange")
			return
		}
		m, ok := types.ParseAccessMode(strings.ToLower(args[0]))
		if !ok {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "无效模式，可选：`ro`、`ws`、`full`", "orange")
			return
		}
		sess, err := e.ensureActiveSession(imKey, profile, ws)
		if err != nil {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "操作失败："+err.Error(), "red")
			return
		}
		_ = e.store.UpdateSessionMode(sess.ID, m)
		e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("当前会话权限模式已调整为：`%s`", m), "green")

	case "/ws":
		if profile.LockWorkspace != "" {
			e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("当前身份已锁定工作区 `%s`，不可切换。", profile.LockWorkspace), "orange")
			return
		}
		if len(args) >= 2 && strings.EqualFold(args[0], "use") {
			targetWS := args[1]
			w, exists := e.cfg.Workspaces[targetWS]
			if !exists {
				e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("未找到工作区 `%s`。", targetWS), "orange")
				return
			}
			_ = e.store.SetChatWorkspace(imKey, w.Name, "")
			e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("📂 已切换到工作区 `%s`（`%s`，默认引擎 `%s`）。", w.Name, w.Path, w.Agent), "green")
			return
		}
		filterGroup := ""
		if len(args) >= 1 {
			filterGroup = args[0]
		}
		card := e.buildWorkspaceCard(ws.Name, filterGroup, imKey)
		_, _ = e.platform.Send(context.Background(), target, types.OutboundMsg{RawCard: card})

	case "/cd":
		if profile.LockWorkspace != "" {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "当前身份已锁定工作区，不可使用 `/cd`。", "orange")
			return
		}
		if len(args) == 0 {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "用法：`/cd <绝对路径>`", "orange")
			return
		}
		validPath, err := config.ValidateWorkspacePath(args[0])
		if err != nil {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "路径校验未通过："+err.Error(), "red")
			return
		}
		_ = e.store.SetChatWorkspace(imKey, ws.Name, validPath)
		mode := types.AccessMode(ws.Mode)
		if profile.Mode != "" {
			mode = types.AccessMode(profile.Mode)
		}
		_, _ = e.store.CreateSession(imKey, profile.Name, ws.Name, ws.Agent, ws.Model, mode)
		e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("📁 已临时切换目录至 `%s` 并重置会话。", validPath), "green")

	case "/cron":
		if !profile.AllowCron {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "当前权限档位不允许管理定时任务。", "orange")
			return
		}
		e.handleCronSlash(args, imKey, target, profile, ws)

	default:
		e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("未知指令 `%s`，发送 `/help` 查看支持列表。", cmd), "orange")
	}
}

func isPrivilegedProfile(profile config.ProfileConfig) bool {
	return profile.AllowsCommand("*")
}

func canManageCronJob(profile config.ProfileConfig, imKey string, job types.CronJob) bool {
	if isPrivilegedProfile(profile) {
		return true
	}
	return job.Profile == profile.Name && job.TargetIMKey == imKey
}

func (e *Engine) handleCronSlash(args []string, imKey string, target types.Target, profile config.ProfileConfig, ws config.WorkspaceConfig) {
	if len(args) == 0 || strings.EqualFold(args[0], "list") {
		allJobs, err := e.store.ListCronJobs()
		var jobs []types.CronJob
		if err == nil {
			for _, j := range allJobs {
				if canManageCronJob(profile, imKey, j) {
					jobs = append(jobs, j)
				}
			}
		}
		if err != nil || len(jobs) == 0 {
			e.replySimple(target, "定时任务", "当前没有已配置的定时任务。\n\n示例：`/cron add 日报巡检 | 0 9 * * * | 检查昨日异常并汇总`", "grey")
			return
		}
		var sb strings.Builder
		for _, j := range jobs {
			st := "🟢"
			if !j.Enabled {
				st = "⏸"
			}
			fmt.Fprintf(&sb, "%s `%s` **%s** (`%s`, ws=`%s`, agent=`%s`)\n  - 上次运行：%s (%s)\n",
				st, j.ID, j.Name, j.Expr, j.Workspace, j.Agent, valueOr(j.LastRunAt, "从未"), valueOr(j.LastStatus, "-"))
		}
		e.replySimple(target, "定时任务列表", sb.String(), "blue")
		return
	}

	sub := strings.ToLower(args[0])
	switch sub {
	case "del", "delete":
		if len(args) < 2 {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "用法：`/cron del <id>`", "orange")
			return
		}
		job, err := e.store.GetCronJob(args[1])
		if err != nil || job == nil || !canManageCronJob(profile, imKey, *job) {
			e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("未找到或无权操作定时任务 `%s`。", args[1]), "orange")
			return
		}
		ok, _ := e.store.DeleteCronJob(args[1])
		_ = e.scheduler.Reload()
		if ok {
			e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("已删除定时任务 `%s`。", args[1]), "green")
		} else {
			e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("未找到定时任务 `%s`。", args[1]), "orange")
		}
	case "pause", "resume":
		if len(args) < 2 {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "用法：`/cron "+sub+" <id>`", "orange")
			return
		}
		job, err := e.store.GetCronJob(args[1])
		if err != nil || job == nil || !canManageCronJob(profile, imKey, *job) {
			e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("未找到或无权操作定时任务 `%s`。", args[1]), "orange")
			return
		}
		en := sub == "resume"
		ok, _ := e.store.SetCronJobEnabled(args[1], en)
		_ = e.scheduler.Reload()
		if ok {
			e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("定时任务 `%s` 已%s。", args[1], map[bool]string{true: "恢复", false: "暂停"}[en]), "green")
		} else {
			e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("未找到定时任务 `%s`。", args[1]), "orange")
		}
	case "run":
		if len(args) < 2 {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "用法：`/cron run <id>`", "orange")
			return
		}
		job, err := e.store.GetCronJob(args[1])
		if err != nil || job == nil || !canManageCronJob(profile, imKey, *job) {
			e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("未找到或无权操作定时任务 `%s`。", args[1]), "orange")
			return
		}
		if err := e.scheduler.RunNow(context.Background(), args[1]); err != nil {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "触发失败："+err.Error(), "red")
			return
		}
		e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("已手动触发定时任务 `%s`，结果将在完成后推送。", args[1]), "green")
	case "add":
		// Expected: /cron add <name> | <5-field-expr> | <prompt>
		raw := strings.TrimSpace(strings.TrimPrefix(strings.Join(args[1:], " "), " "))
		parts := strings.SplitN(raw, "|", 3)
		if len(parts) < 3 {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "用法：`/cron add 名称 | 0 9 * * * | 提示词`", "orange")
			return
		}
		name := strings.TrimSpace(parts[0])
		expr := strings.TrimSpace(parts[1])
		prompt := strings.TrimSpace(parts[2])
		if err := cron.ValidateExpr(expr); err != nil {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "Cron 表达式无效："+err.Error(), "red")
			return
		}
		job, err := e.store.UpsertCronJob(types.CronJob{
			Name:        name,
			Expr:        expr,
			Timezone:    "Asia/Shanghai",
			Workspace:   ws.Name,
			Agent:       ws.Agent,
			Profile:     profile.Name,
			Prompt:      prompt,
			TargetIMKey: imKey,
			Enabled:     true,
		})
		if err != nil {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "保存失败："+err.Error(), "red")
			return
		}
		_ = e.scheduler.Reload()
		e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("✅ 已创建定时任务 `%s`（**%s**，表达式 `%s`）。", job.ID, job.Name, job.Expr), "green")
	default:
		e.replySimple(target, e.cfg.Bridge.BotTitle, "支持子命令：`list`、`add`、`del`、`pause`、`resume`、`run`", "orange")
	}
}

// --- Scheduled Cron Execution (Stateless Turn) ---

func (e *Engine) runCronJob(ctx context.Context, job types.CronJob) (string, string, error) {
	ws, exists := e.cfg.Workspaces[job.Workspace]
	if !exists {
		return "", "", fmt.Errorf("workspace %q not found", job.Workspace)
	}
	profile, ok := e.cfg.Profiles[job.Profile]
	if !ok {
		return "", "", fmt.Errorf("cron profile %q not found", job.Profile)
	}
	if !profile.AllowCron {
		return "", "", fmt.Errorf("cron profile %q is not permitted to run cron jobs", job.Profile)
	}
	agentName := job.Agent
	if agentName == "" {
		agentName = ws.Agent
	}
	runner, ok := e.runners[agentName]
	if !ok {
		return "", "", fmt.Errorf("runner %q not found", agentName)
	}

	e.sem <- struct{}{}
	defer func() { <-e.sem }()

	target := parseIMKeyToTarget(job.TargetIMKey)
	var promptParts []string
	if strings.TrimSpace(profile.PromptPreamble) != "" {
		p := profile.PromptPreamble
		p = strings.ReplaceAll(p, "{{sender_id}}", "cron:"+job.ID)
		p = strings.ReplaceAll(p, "{{chat_id}}", target.ChatID)
		p = strings.ReplaceAll(p, "{{chat_type}}", "cron")
		p = strings.ReplaceAll(p, "{{session_key}}", job.TargetIMKey)
		p = strings.ReplaceAll(p, "{{workspace}}", ws.Name)
		promptParts = append(promptParts, strings.TrimSpace(p))
	}
	promptParts = append(promptParts, fmt.Sprintf(
		"[定时任务: %s]\n当前会话键 `--session %s`（工作区 `%s`）。如需回传文件或图片，可执行 `cc-bridge send --session %s --file <path>` 或 `--image <path>`。\n\n%s",
		job.Name, job.TargetIMKey, ws.Name, job.TargetIMKey, job.Prompt,
	))

	mode := types.AccessMode(ws.Mode)
	if profile.Mode != "" {
		mode = types.AccessMode(profile.Mode)
	}
	runCtx, cancel := context.WithCancel(ctx)
	req := harness.TurnReq{
		Prompt:          strings.Join(promptParts, "\n\n"),
		SessionID:       "", // Always stateless so it never pollutes user's interactive session
		WorkDir:         ws.Path,
		Mode:            mode,
		Model:           ws.Model,
		ReasoningEffort: e.cfg.Codex.ReasoningEffort,
		Profile:         profile,
		Env: map[string]string{
			"CC_BRIDGE_SESSION_KEY": job.TargetIMKey,
			"CC_BRIDGE_WORKSPACE":   ws.Name,
		},
		IdleTimeout: time.Duration(e.cfg.Bridge.IdleTimeoutSec) * time.Second,
		MaxTimeout:  time.Duration(e.cfg.Bridge.MaxTimeoutSec) * time.Second,
	}

	handle, err := runner.StartTurn(runCtx, req)
	if err != nil {
		cancel()
		return "", "", err
	}

	cronRunKey := "cron:" + job.ID
	ar := &activeRun{
		profileName: profile.Name,
		imKey:       job.TargetIMKey,
		workspace:   ws.Name,
		agent:       agentName,
		handle:      handle,
		cancel:      cancel,
		startedAt:   time.Now(),
	}
	e.activeMu.Lock()
	e.activeTurns[cronRunKey] = ar
	e.activeMu.Unlock()
	defer func() {
		e.activeMu.Lock()
		if e.activeTurns[cronRunKey] == ar {
			delete(e.activeTurns, cronRunKey)
		}
		e.activeMu.Unlock()
		cancel()
	}()

	renderer := NewStreamRenderer(
		e.platform,
		target,
		"⏰ "+job.Name,
		agentName,
		RenderOptions{
			Stream:         e.cfg.Bridge.StreamEnabled(),
			ShowTools:      e.cfg.Bridge.ShowToolsEnabled(),
			UpdateInterval: time.Duration(e.cfg.Bridge.CardUpdateIntervalM) * time.Millisecond,
		},
	)
	res := renderer.Consume(runCtx, handle.Events)
	return res.FinalText, res.SentMsgID, res.Err
}

// --- Interactive Card Callbacks ---

func (e *Engine) HandleCardAction(ctx context.Context, act types.CardAction) (*types.CardActionResp, error) {
	profile, ok := e.cfg.ResolveProfile(act.Operator)
	if !ok {
		return &types.CardActionResp{ToastType: "error", ToastContent: "未授权用户"}, nil
	}

	// 1. Built-in bridge workspace switch button.
	if ba, _ := act.Value["bridge_action"].(string); ba == "ws_use" {
		if profile.LockWorkspace != "" {
			return &types.CardActionResp{ToastType: "warning", ToastContent: "当前权限已锁定工作区"}, nil
		}
		targetWS, _ := act.Value["workspace"].(string)
		imKey, _ := act.Value["im_key"].(string)
		if imKey == "" && act.ChatID != "" {
			imKey = act.Platform + ":" + act.ChatID
		}
		if w, exists := e.cfg.Workspaces[targetWS]; exists && imKey != "" {
			_ = e.store.SetChatWorkspace(imKey, w.Name, "")
			return &types.CardActionResp{
				ToastType:    "success",
				ToastContent: fmt.Sprintf("已切换至工作区 %s", w.Name),
				Card:         e.buildWorkspaceCard(w.Name, "", imKey),
			}, nil
		}
		return &types.CardActionResp{ToastType: "error", ToastContent: "无效的工作区"}, nil
	}

	// 2. External card action hook (e.g. approval confirmation cards).
	if len(e.cfg.Hooks.CardActionCommand) == 0 {
		return &types.CardActionResp{ToastType: "warning", ToastContent: "未配置卡片回调处理器"}, nil
	}
	if !profile.AllowCardHook {
		return &types.CardActionResp{ToastType: "error", ToastContent: "权限不足：仅超级管理员可点击审批"}, nil
	}

	payload, _ := json.Marshal(map[string]any{
		"operator_open_id": act.Operator,
		"profile":          profile.Name,
		"chat_id":          act.ChatID,
		"message_id":       act.MessageID,
		"value":            act.Value,
	})

	hctx, cancel := context.WithTimeout(ctx, 2500*time.Millisecond)
	defer cancel()

	cmd := exec.CommandContext(hctx, e.cfg.Hooks.CardActionCommand[0], e.cfg.Hooks.CardActionCommand[1:]...)
	if e.cfg.Hooks.CardActionWorkDir != "" {
		cmd.Dir = e.cfg.Hooks.CardActionWorkDir
	}
	cmd.Stdin = bytes.NewReader(payload)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		log.Printf("[engine] card hook failed: err=%v stderr=%s", err, strings.TrimSpace(stderr.String()))
		return &types.CardActionResp{ToastType: "error", ToastContent: "审批回调处理失败，请查看服务日志"}, nil
	}

	var hookResp types.CardActionResp
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &hookResp); err != nil {
		log.Printf("[engine] invalid card hook json: %v raw=%s", err, stdout.String())
		return &types.CardActionResp{ToastType: "error", ToastContent: "审批回调返回格式异常"}, nil
	}
	return &hookResp, nil
}

func (e *Engine) buildWorkspaceCard(activeWS, filterGroup, imKey string) map[string]any {
	groups := make(map[string][]config.WorkspaceConfig)
	for _, ws := range e.cfg.Workspaces {
		if filterGroup != "" && !strings.EqualFold(ws.Group, filterGroup) {
			continue
		}
		groups[ws.Group] = append(groups[ws.Group], ws)
	}
	gNames := make([]string, 0, len(groups))
	for g := range groups {
		gNames = append(gNames, g)
	}
	slices.Sort(gNames)

	var elements []map[string]any
	for _, g := range gNames {
		list := groups[g]
		slices.SortFunc(list, func(a, b config.WorkspaceConfig) int {
			return strings.Compare(a.Name, b.Name)
		})
		elements = append(elements, map[string]any{
			"tag":     "markdown",
			"content": fmt.Sprintf("**分组：%s**", g),
		})
		var cols []map[string]any
		for _, ws := range list {
			btnType := "default"
			label := ws.Name + " (" + ws.Agent + ")"
			if ws.Name == activeWS {
				btnType = "primary"
				label = "✓ " + label
			}
			cols = append(cols, map[string]any{
				"tag":    "column",
				"width":  "auto",
				"weight": 1,
				"elements": []map[string]any{
					{
						"tag":  "button",
						"type": btnType,
						"text": map[string]any{"tag": "plain_text", "content": label},
						"value": map[string]any{
							"bridge_action": "ws_use",
							"workspace":     ws.Name,
							"im_key":        imKey,
						},
					},
				},
			})
		}
		elements = append(elements, map[string]any{
			"tag":                "column_set",
			"flex_mode":          "none",
			"horizontal_spacing": "small",
			"columns":            cols,
		})
	}
	if len(elements) == 0 {
		elements = append(elements, map[string]any{"tag": "markdown", "content": "未匹配到任何工作区。"})
	}
	return map[string]any{
		"schema": "2.0",
		"config": map[string]any{"wide_screen_mode": true, "update_multi": true},
		"header": map[string]any{
			"title":    map[string]any{"tag": "plain_text", "content": "选择工作区"},
			"template": "blue",
		},
		"body": map[string]any{"elements": elements},
	}
}

func (e *Engine) replySimple(target types.Target, title, markdown, template string) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := e.platform.Send(ctx, target, types.OutboundMsg{
		Title:    title,
		Markdown: markdown,
		Template: template,
	}); err != nil {
		log.Printf("[engine] reply failed: %v", err)
	}
}

func truncate(s string, maxRunes int) string {
	r := []rune(strings.TrimSpace(s))
	if len(r) <= maxRunes {
		return string(r)
	}
	return string(r[:maxRunes]) + "…"
}

func normalizeEffort(raw string) (string, bool) {
	v := strings.ToLower(strings.TrimSpace(raw))
	switch v {
	case "default", "reset":
		return "", true
	case "none", "minimal", "low", "medium", "high", "xhigh", "max":
		return v, true
	default:
		return "", false
	}
}

func valueOr(s, fallback string) string {
	if strings.TrimSpace(s) == "" {
		return fallback
	}
	return s
}
