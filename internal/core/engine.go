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

	wg        sync.WaitGroup
	stopOnce  sync.Once
	stopCh    chan struct{}
	startedAt time.Time
}

type ActiveTurnInfo struct {
	Workspace  string `json:"workspace"`
	Agent      string `json:"agent"`
	ElapsedSec int64  `json:"elapsed_sec"`
}

type EngineStatus struct {
	OK                bool             `json:"ok"`
	ActiveRuns        int              `json:"active_runs"`
	ActiveTurns       int              `json:"active_turns"`
	MaxConcurrentRuns int              `json:"max_concurrent_runs"`
	DefaultAgent      string           `json:"default_agent"`
	DefaultWorkspace  string           `json:"default_workspace"`
	UptimeSec         int64            `json:"uptime_sec"`
	Stopping          bool             `json:"stopping"`
	Turns             []ActiveTurnInfo `json:"turns,omitempty"`
}

type activeRun struct {
	senderID  string
	isAdmin   bool
	imKey     string
	workspace string
	agent     string
	handle    *harness.TurnHandle
	cancel    context.CancelFunc
	startedAt time.Time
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
		startedAt:   time.Now(),
	}

	ipcSrv, err := NewIPCServer(cfg.SocketPath(), e)
	if err != nil {
		return nil, err
	}
	e.ipc = ipcSrv

	baseEnv := map[string]string{
		"CC_BRIDGE_SOCK": cfg.SocketPath(),
	}
	e.runners["codex"] = harness.NewCodexRunner(cfg.Codex, cfg.Bridge.DataDir, baseEnv)
	e.runners["claude"] = harness.NewClaudeRunner(cfg.Claude, baseEnv)
	e.scheduler = cron.NewScheduler(st, e.runCronJob)

	if rec, ok := platform.(im.SentRecorder); ok && st != nil {
		rec.SetOnSent(func(msgID string, target types.Target, msg types.OutboundMsg) {
			title := strings.TrimSpace(msg.Title)
			body := strings.TrimSpace(msg.Markdown)
			if msg.RawCard != nil {
				ct, cb := im.ExtractCardText(msg.RawCard)
				if ct != "" {
					title = ct
				}
				if cb != "" {
					body = cb
				}
			}
			if title == "" && body == "" {
				return
			}
			imKey := ""
			if target.ChatID != "" {
				plat := target.Platform
				if plat == "" {
					plat = platform.Name()
				}
				imKey = plat + ":" + target.ChatID
				if target.ThreadID != "" {
					imKey += ":" + target.ThreadID
				}
			}
			_ = st.SaveOutboundMessage(types.OutboundRecord{
				MessageID: msgID,
				IMKey:     imKey,
				Title:     title,
				Body:      body,
			})
		})
	}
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

func (e *Engine) IsSessionActive(imKey string) bool {
	_, ok := e.ActiveSessionSender(imKey)
	return ok
}

func (e *Engine) ActiveSessionSender(imKey string) (string, bool) {
	e.activeMu.Lock()
	defer e.activeMu.Unlock()
	for _, r := range e.activeTurns {
		if r.imKey == imKey {
			return r.senderID, true
		}
	}
	return "", false
}

func (e *Engine) Status() EngineStatus {
	now := time.Now()
	e.activeMu.Lock()
	turns := make([]ActiveTurnInfo, 0, len(e.activeTurns))
	for _, r := range e.activeTurns {
		elapsed := int64(now.Sub(r.startedAt).Seconds())
		if elapsed < 0 {
			elapsed = 0
		}
		turns = append(turns, ActiveTurnInfo{
			Workspace:  r.workspace,
			Agent:      r.agent,
			ElapsedSec: elapsed,
		})
	}
	e.activeMu.Unlock()

	activeRuns := len(e.sem)
	if len(turns) > activeRuns {
		activeRuns = len(turns)
	}
	uptime := int64(now.Sub(e.startedAt).Seconds())
	if uptime < 0 {
		uptime = 0
	}
	return EngineStatus{
		OK:                true,
		ActiveRuns:        activeRuns,
		ActiveTurns:       len(turns),
		MaxConcurrentRuns: e.cfg.Bridge.MaxConcurrentRuns,
		DefaultAgent:      e.cfg.Bridge.DefaultAgent,
		DefaultWorkspace:  e.cfg.Bridge.DefaultWorkspace,
		UptimeSec:         uptime,
		Stopping:          e.isStopping(),
		Turns:             turns,
	}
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

func buildIMKey(msg types.InboundMsg, threadIsolation bool) string {
	if threadIsolation && msg.ChatType != "p2p" && msg.ThreadID != "" {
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

func (e *Engine) resolveWorkspace(imKey string, isAdmin bool) config.WorkspaceConfig {
	if isAdmin {
		wsName, found, err := e.store.GetChatWorkspace(imKey)
		if err == nil && found {
			if ws, ok := e.cfg.Workspaces[wsName]; ok {
				return ws
			}
		}
	}
	return e.cfg.Workspaces[e.cfg.Bridge.DefaultWorkspace]
}

func (e *Engine) HandleMessage(msg types.InboundMsg) {
	if e.isStopping() {
		return
	}
	if !e.cfg.IsUserAllowed(msg.SenderID) {
		log.Printf("[engine] ignoring unauthorized sender=%s chat=%s", msg.SenderID, msg.ChatID)
		return
	}
	isAdmin := e.cfg.IsBridgeAdmin(msg.SenderID)

	e.wg.Add(1)
	defer e.wg.Done()

	imKey := buildIMKey(msg, e.cfg.IM.Feishu.ThreadIsolation)
	target := types.Target{
		Platform:  msg.Platform,
		ChatID:    msg.ChatID,
		ChatType:  msg.ChatType,
		ThreadID:  msg.ThreadID,
		ReplyToID: msg.MessageID,
	}

	log.Printf("[engine] inbound msg_id=%s chat=%s(%s) sender=%s admin=%v text=%q",
		msg.MessageID, msg.ChatID, msg.ChatType, msg.SenderID, isAdmin, truncate(msg.Text, 80))

	_ = e.platform.Ack(context.Background(), msg.MessageID)

	if strings.HasPrefix(msg.Text, "/") {
		e.handleSlashCommand(msg, imKey, target, isAdmin)
		return
	}

	var proactiveNote string
	if msg.ParentID != "" {
		if pctx, ok := e.scheduler.LookupProactive(msg.ParentID); ok {
			proactiveNote = fmt.Sprintf("[引用定时推送: %s (工作区=%s)]\n%s", pctx.JobName, pctx.Workspace, truncate(pctx.Summary, 1500))
			if isAdmin && pctx.Workspace != "" {
				if _, exists := e.cfg.Workspaces[pctx.Workspace]; exists {
					_ = e.store.SetChatWorkspace(imKey, pctx.Workspace)
				}
			}
		}
	}

	ws := e.resolveWorkspace(imKey, isAdmin)
	lockKey := fmt.Sprintf("%s|%s", imKey, ws.Name)

	// Allow live steering only when the same sender sends a follow-up to their own in-flight turn.
	if e.cfg.Bridge.SteerOnBusy && len(msg.Attachments) == 0 {
		e.activeMu.Lock()
		running := e.activeTurns[lockKey]
		e.activeMu.Unlock()
		if running != nil && running.handle != nil && running.senderID == msg.SenderID {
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

	sessLock := e.getSessionLock(lockKey)
	queuedNoticeSent := false
	if !sessLock.TryLock() {
		e.replySimple(target, e.cfg.Bridge.BotTitle, "⏳ 本会话上一条任务仍在执行，已自动排队，完成后立即处理…", "wathet")
		queuedNoticeSent = true
		sessLock.Lock()
	}
	defer sessLock.Unlock()

	select {
	case e.sem <- struct{}{}:
	default:
		if !queuedNoticeSent {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "⏳ 当前有其他任务正在执行，已自动排队，完成后立即处理…", "wathet")
		}
		e.sem <- struct{}{}
	}
	defer func() { <-e.sem }()

	e.executeUserTurn(msg, imKey, target, isAdmin, ws, lockKey, proactiveNote)
}

func (e *Engine) executeUserTurn(
	msg types.InboundMsg,
	imKey string,
	target types.Target,
	isAdmin bool,
	ws config.WorkspaceConfig,
	lockKey string,
	proactiveNote string,
) {
	sess, err := e.ensureActiveSession(imKey, ws)
	if err != nil {
		e.replySimple(target, e.cfg.Bridge.BotTitle, "读取会话失败："+err.Error(), "red")
		return
	}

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
		quotedText = e.resolveQuotedText(context.Background(), msg.ParentID)
	}

	isFreshSession := sess.ExternalSID == ""
	prompt := e.buildUserPrompt(msg, imKey, ws, isFreshSession, proactiveNote, quotedText, files)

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

	turnEnv := map[string]string{
		"CC_BRIDGE_SOCK":        e.cfg.SocketPath(),
		"CC_BRIDGE_TOKEN":       e.ipc.TokenFor(isAdmin),
		"CC_BRIDGE_SENDER_ID":   msg.SenderID,
		"CC_BRIDGE_CHAT_ID":     msg.ChatID,
		"CC_BRIDGE_CHAT_TYPE":   msg.ChatType,
		"CC_BRIDGE_MSG_ID":      msg.MessageID,
		"CC_BRIDGE_SESSION_KEY": imKey,
		"CC_BRIDGE_WORKSPACE":   ws.Name,
	}

	res := e.runWithFallback(sess, msg.SenderID, isAdmin, imKey, target, ws, lockKey, prompt, images, turnEnv)
	if res.Err == nil && res.SessionID != "" && res.SessionID != sess.ExternalSID {
		_ = e.store.UpdateSessionExternalSID(sess.ID, res.SessionID)
	}
	_ = e.store.AppendTurnRecord(buildTurnRecord(sess.ID, imKey, ws.Name, sess.Agent, msg.SenderID, "im", msg.Text, res))
	if res.Err != nil {
		log.Printf("[engine] turn failed im_key=%s sender=%s agent=%s err=%v", imKey, msg.SenderID, sess.Agent, res.Err)
		return
	}
	if res.DeliveryErr != nil {
		log.Printf("[engine] turn delivery failed im_key=%s sender=%s agent=%s err=%v", imKey, msg.SenderID, sess.Agent, res.DeliveryErr)
	}
}

func (e *Engine) resolveQuotedText(ctx context.Context, parentID string) string {
	parentID = strings.TrimSpace(parentID)
	if parentID == "" {
		return ""
	}
	if e.store != nil {
		if rec, err := e.store.GetOutboundMessage(parentID); err == nil && rec != nil {
			var parts []string
			if strings.TrimSpace(rec.Title) != "" {
				parts = append(parts, strings.TrimSpace(rec.Title))
			}
			if strings.TrimSpace(rec.Body) != "" {
				parts = append(parts, strings.TrimSpace(rec.Body))
			}
			if combined := strings.TrimSpace(strings.Join(parts, "\n")); combined != "" {
				return truncate(combined, 2500)
			}
		}
	}
	qctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	q, err := e.platform.GetMessageText(qctx, parentID)
	if err != nil {
		log.Printf("[engine] fetch quoted message %s failed: %v", parentID, err)
		return ""
	}
	return truncate(strings.TrimSpace(q), 2500)
}

func buildTurnRecord(sessionID, imKey, workspace, agent, senderID, trigger, userText string, res StreamResult) types.Turn {
	status := "ok"
	errText := ""
	if res.Err != nil {
		errText = res.Err.Error()
		if errors.Is(res.Err, context.Canceled) || strings.Contains(errText, "已中断") {
			status = "aborted"
		} else {
			status = "error"
		}
	} else if res.DeliveryErr != nil {
		status = "error"
		errText = "deliver response: " + res.DeliveryErr.Error()
	} else if res.Suppressed {
		status = "silent"
	}
	rec := types.Turn{
		SessionID:     sessionID,
		IMKey:         imKey,
		Workspace:     workspace,
		Agent:         agent,
		SenderID:      senderID,
		Trigger:       trigger,
		Status:        status,
		DurationMs:    res.Duration.Milliseconds(),
		ToolCalls:     res.ToolCalls,
		ErrorText:     truncate(errText, 500),
		UserText:      userText,
		AssistantText: res.FinalText,
	}
	if res.Usage != nil {
		rec.InputTokens = res.Usage.InputTokens
		rec.CachedTokens = res.Usage.CachedTokens
		rec.OutputTokens = res.Usage.OutputTokens
	}
	return rec
}

func (e *Engine) runWithFallback(
	sess *types.Session,
	senderID string,
	isAdmin bool,
	imKey string,
	target types.Target,
	ws config.WorkspaceConfig,
	lockKey string,
	prompt string,
	images []string,
	turnEnv map[string]string,
) StreamResult {
	runner, ok := e.runners[sess.Agent]
	if !ok {
		e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("未知引擎 `%s`", sess.Agent), "red")
		return StreamResult{Err: fmt.Errorf("unknown runner %s", sess.Agent)}
	}

	mode, _ := e.effectiveSessionMode(sess, ws)
	model, _ := e.effectiveSessionModel(sess, ws)
	effort := sess.Effort
	if effort == "" && sess.Agent == "codex" {
		effort = e.cfg.Codex.ReasoningEffort
	}

	attempt := func(extSID string, turnPrompt string) (StreamResult, error) {
		ctx, cancel := context.WithCancel(context.Background())
		req := harness.TurnReq{
			Prompt:          turnPrompt,
			SessionID:       extSID,
			WorkDir:         ws.Path,
			Mode:            mode,
			Model:           model,
			ReasoningEffort: effort,
			Images:          images,
			Env:             turnEnv,
			IdleTimeout:     time.Duration(e.cfg.Bridge.IdleTimeoutSec) * time.Second,
			MaxTimeout:      time.Duration(e.cfg.Bridge.MaxTimeoutSec) * time.Second,
		}
		handle, err := runner.StartTurn(ctx, req)
		if err != nil {
			cancel()
			return StreamResult{Err: err}, err
		}

		ar := &activeRun{
			senderID:  senderID,
			isAdmin:   isAdmin,
			imKey:     imKey,
			workspace: ws.Name,
			agent:     sess.Agent,
			handle:    handle,
			cancel:    cancel,
			startedAt: time.Now(),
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
		if model != "" {
			label += "/" + model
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

func (e *Engine) effectiveSessionMode(sess *types.Session, ws config.WorkspaceConfig) (types.AccessMode, bool) {
	if sess != nil && sess.Mode != "" {
		return sess.Mode, false
	}
	if ws.Mode != "" {
		return types.AccessMode(ws.Mode), true
	}
	return types.ModeWorkspace, true
}

func (e *Engine) effectiveSessionModel(sess *types.Session, ws config.WorkspaceConfig) (string, bool) {
	if sess != nil && sess.Model != "" {
		return sess.Model, false
	}
	if ws.Model != "" {
		return ws.Model, true
	}
	agent := ws.Agent
	if sess != nil && sess.Agent != "" {
		agent = sess.Agent
	}
	switch agent {
	case "codex":
		return e.cfg.Codex.Model, true
	case "claude":
		return e.cfg.Claude.Model, true
	default:
		return "", true
	}
}

func (e *Engine) ensureActiveSession(imKey string, ws config.WorkspaceConfig) (*types.Session, error) {
	sess, err := e.store.GetActiveSession(imKey, ws.Name)
	if err != nil {
		return nil, err
	}
	if sess != nil {
		return sess, nil
	}
	// Leave model and mode empty so the session follows workspace config defaults until explicitly overridden via /model or /mode.
	return e.store.CreateSession(imKey, ws.Name, ws.Agent, "", "")
}

func (e *Engine) buildUserPrompt(
	msg types.InboundMsg,
	imKey string,
	ws config.WorkspaceConfig,
	isFresh bool,
	proactiveNote string,
	quotedText string,
	files []string,
) string {
	var parts []string

	// Objective IM metadata header injected by bridge on every turn.
	parts = append(parts, fmt.Sprintf(
		"[IM Context] platform=%s sender=%s chat=%s chat_type=%s msg_id=%s session=%s workspace=%s",
		msg.Platform, msg.SenderID, msg.ChatID, msg.ChatType, msg.MessageID, imKey, ws.Name,
	))

	if strings.TrimSpace(e.cfg.Bridge.PromptPreamble) != "" {
		p := e.cfg.Bridge.PromptPreamble
		p = strings.ReplaceAll(p, "{{sender_id}}", msg.SenderID)
		p = strings.ReplaceAll(p, "{{chat_id}}", msg.ChatID)
		p = strings.ReplaceAll(p, "{{chat_type}}", msg.ChatType)
		p = strings.ReplaceAll(p, "{{msg_id}}", msg.MessageID)
		p = strings.ReplaceAll(p, "{{session_key}}", imKey)
		p = strings.ReplaceAll(p, "{{workspace}}", ws.Name)
		parts = append(parts, strings.TrimSpace(p))
	}

	if isFresh {
		hint := fmt.Sprintf(
			"[Bridge 能力提示] 当前会话键 `--session %s`（工作区 `%s`）。需要向聊天发送文件或图片时，可执行 `cc-bridge send --session %s --file <path>` 或 `--image <path>`；如需创建定时 AI 巡检任务，可执行 `cc-bridge cron add --name ... --expr ... --ws %s --session %s --prompt ...`（支持 `--once`、`--max-runs <n>`、`--expires-at <2h|YYYY-MM-DD HH:MM>` 控制一次性或自动过期；环境变量 CC_BRIDGE_SOCK / CC_BRIDGE_TOKEN / CC_BRIDGE_SENDER_ID 已自动注入）。",
			imKey, ws.Name, imKey, ws.Name, imKey,
		)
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

func isAdminOnlyCommand(cmd string) bool {
	switch cmd {
	case "/agent", "/model", "/effort", "/mode", "/ws":
		return true
	default:
		return false
	}
}

func (e *Engine) handleSlashCommand(msg types.InboundMsg, imKey string, target types.Target, isAdmin bool) {
	fields := strings.Fields(msg.Text)
	if len(fields) == 0 {
		return
	}
	cmd := strings.ToLower(fields[0])
	args := fields[1:]

	switch cmd {
	case "/reset":
		cmd = "/new"
	case "/id":
		cmd = "/whoami"
	case "/think":
		cmd = "/effort"
	}

	if isAdminOnlyCommand(cmd) && !isAdmin {
		e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("命令 `%s` 仅限桥接管理员使用。", cmd), "orange")
		return
	}

	ws := e.resolveWorkspace(imKey, isAdmin)
	lockKey := fmt.Sprintf("%s|%s", imKey, ws.Name)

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
		sess, _ := e.store.GetActiveSession(imKey, ws.Name)
		e.activeMu.Lock()
		ar := e.activeTurns[lockKey]
		totalActive := len(e.activeTurns)
		e.activeMu.Unlock()

		var sb strings.Builder
		fmt.Fprintf(&sb, "- **工作区**: `%s` (`%s`)\n", ws.Name, ws.Path)
		if sess != nil {
			effModel, modelDefault := e.effectiveSessionModel(sess, ws)
			model := valueOr(effModel, "default")
			if modelDefault && effModel != "" {
				model += " (默认)"
			}
			eff := sess.Effort
			if eff == "" {
				if sess.Agent == "codex" && e.cfg.Codex.ReasoningEffort != "" {
					eff = e.cfg.Codex.ReasoningEffort + " (默认)"
				} else {
					eff = "default"
				}
			}
			effMode, modeDefault := e.effectiveSessionMode(sess, ws)
			modeStr := string(effMode)
			if modeDefault {
				modeStr += " (默认)"
			}
			sid := sess.ExternalSID
			if sid == "" {
				sid = "（未启动）"
			} else if len(sid) > 12 {
				sid = sid[:12] + "…"
			}
			fmt.Fprintf(&sb, "- **引擎 / 模型 / 思考等级 / 模式**: `%s` / `%s` / `%s` / `%s`\n", sess.Agent, model, eff, modeStr)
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
		body := fmt.Sprintf("- **你的 open_id**: `%s`\n- **桥接管理员**: `%v`\n- **会话键**: `%s`\n- **当前工作区**: `%s`",
			msg.SenderID, isAdmin, imKey, ws.Name)
		e.replySimple(target, "身份信息", body, "blue")

	case "/help":
		var sb strings.Builder
		sb.WriteString("可用指令：\n")
		cmds := []struct {
			c, desc string
			admin   bool
		}{
			{"/status", "查看当前工作区、引擎、模型与运行状态", false},
			{"/new", "开启全新外部会话（不带旧上下文）", false},
			{"/stop", "立即中断当前正在运行的任务", false},
			{"/whoami", "查看 open_id 与会话键", false},
			{"/list", "列出当前工作区历史会话", false},
			{"/use <id>", "切回指定历史会话", false},
			{"/cron list|add|del|pause|resume|run", "管理定时 AI 任务", false},
			{"/agent <codex|claude>", "切换当前工作区活跃 Harness（保留旧会话并自动续接增量上下文）", true},
			{"/model <name|default> [effort]", "同会话内切换模型（可选同时指定思考等级）", true},
			{"/effort <low|medium|high|xhigh|max|default>", "同会话内切换思考等级（别名 /think）", true},
			{"/mode <ro|ws|full|default>", "切换当前会话权限模式（default 恢复跟随配置）", true},
			{"/ws [group] / /ws use <name>", "查看或切换工作区", true},
		}
		for _, item := range cmds {
			if item.admin && !isAdmin {
				continue
			}
			fmt.Fprintf(&sb, "- `%s` — %s\n", item.c, item.desc)
		}
		e.replySimple(target, "命令帮助", sb.String(), "blue")

	case "/new":
		e.activeMu.Lock()
		ar := e.activeTurns[lockKey]
		e.activeMu.Unlock()
		if ar != nil && ar.handle != nil {
			ictx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_ = ar.handle.Interrupt(ictx)
			cancel()
		}
		prev, _ := e.store.GetActiveSession(imKey, ws.Name)
		agent := ws.Agent
		model := ""
		var mode types.AccessMode
		if prev != nil {
			agent = prev.Agent
			model = prev.Model
			mode = prev.Mode
		}
		sess, err := e.store.CreateSession(imKey, ws.Name, agent, model, mode)
		if err != nil {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "创建新会话失败："+err.Error(), "red")
			return
		}
		e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("✨ 已开启新会话 `%s`（引擎 `%s`，工作区 `%s`）。请直接发新问题。", sess.ID, sess.Agent, ws.Name), "green")

	case "/list":
		list, err := e.store.ListSessions(imKey, ws.Name, 10)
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
			effMode, _ := e.effectiveSessionMode(s, ws)
			fmt.Fprintf(&sb, "%s `%s` · `%s` · `%s` · %s\n", mark, s.ID, s.Agent, effMode, s.UpdatedAt.Local().Format("01-02 15:04"))
		}
		sb.WriteString("\n使用 `/use <id>` 切换回任意会话。")
		e.replySimple(target, "历史会话 ("+ws.Name+")", sb.String(), "blue")

	case "/use":
		if len(args) == 0 {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "用法：`/use <session_id>`", "orange")
			return
		}
		sess, err := e.store.GetSessionByID(args[0])
		if err != nil || sess == nil || sess.IMKey != imKey {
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
		existing, _ := e.store.FindLatestSessionByAgent(imKey, ws.Name, targetAgent)
		if existing != nil {
			_ = e.store.ActivateSession(existing)
			e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("已切换至 `%s`（恢复会话 `%s`，如期间在其他引擎有新增对话将自动带入增量上下文）。", targetAgent, existing.ID), "green")
			return
		}
		sess, err := e.store.CreateSession(imKey, ws.Name, targetAgent, "", "")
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
		sess, err := e.ensureActiveSession(imKey, ws)
		if err != nil {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "操作失败："+err.Error(), "red")
			return
		}
		m := args[0]
		if _, isMode := types.ParseAccessMode(strings.ToLower(m)); isMode {
			e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("`%s` 是权限模式而非模型名；如需切换权限模式请使用 `/mode %s`。", m, strings.ToLower(m)), "orange")
			return
		}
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
		sess, err := e.ensureActiveSession(imKey, ws)
		if err != nil {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "操作失败："+err.Error(), "red")
			return
		}
		_ = e.store.UpdateSessionEffort(sess.ID, eff)
		e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("当前会话思考等级已设置为：`%s`（同会话内立即生效）。", valueOr(eff, "default")), "green")

	case "/mode":
		if len(args) == 0 {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "用法：`/mode ro|ws|full|default`", "orange")
			return
		}
		rawMode := strings.ToLower(args[0])
		if rawMode == "default" || rawMode == "reset" {
			sess, err := e.ensureActiveSession(imKey, ws)
			if err != nil {
				e.replySimple(target, e.cfg.Bridge.BotTitle, "操作失败："+err.Error(), "red")
				return
			}
			_ = e.store.UpdateSessionMode(sess.ID, "")
			sess.Mode = ""
			effMode, _ := e.effectiveSessionMode(sess, ws)
			e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("当前会话权限模式已恢复跟随配置默认：`%s`", effMode), "green")
			return
		}
		m, ok := types.ParseAccessMode(rawMode)
		if !ok {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "无效模式，可选：`ro`、`ws`、`full`、`default`", "orange")
			return
		}
		sess, err := e.ensureActiveSession(imKey, ws)
		if err != nil {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "操作失败："+err.Error(), "red")
			return
		}
		_ = e.store.UpdateSessionMode(sess.ID, m)
		e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("当前会话权限模式已调整为：`%s`", m), "green")

	case "/ws":
		if len(args) >= 2 && strings.EqualFold(args[0], "use") {
			targetWS := args[1]
			w, exists := e.cfg.Workspaces[targetWS]
			if !exists {
				e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("未找到工作区 `%s`。", targetWS), "orange")
				return
			}
			_ = e.store.SetChatWorkspace(imKey, w.Name)
			e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("📂 已切换到工作区 `%s`（`%s`，默认引擎 `%s`）。", w.Name, w.Path, w.Agent), "green")
			return
		}
		filterGroup := ""
		if len(args) >= 1 {
			filterGroup = args[0]
		}
		card := e.buildWorkspaceCard(ws.Name, filterGroup, imKey)
		_, _ = e.platform.Send(context.Background(), target, types.OutboundMsg{RawCard: card})

	case "/cron":
		e.handleCronSlash(args, msg.SenderID, imKey, target, isAdmin, ws)

	default:
		e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("未知指令 `%s`，发送 `/help` 查看支持列表。", cmd), "orange")
	}
}

func (e *Engine) canManageCronJob(senderID string, isAdmin bool, imKey string, job types.CronJob) bool {
	if isAdmin {
		return true
	}
	if job.TargetIMKey != imKey {
		return false
	}
	if job.OwnerID != "" && job.OwnerID != senderID {
		return false
	}
	return true
}

func (e *Engine) handleCronSlash(args []string, senderID, imKey string, target types.Target, isAdmin bool, ws config.WorkspaceConfig) {
	if len(args) == 0 || strings.EqualFold(args[0], "list") {
		allJobs, err := e.store.ListCronJobs()
		var jobs []types.CronJob
		if err == nil {
			for _, j := range allJobs {
				if e.canManageCronJob(senderID, isAdmin, imKey, j) {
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
			var meta []string
			if j.MaxRuns > 0 {
				meta = append(meta, fmt.Sprintf("runs=%d/%d", j.RunCount, j.MaxRuns))
			} else if j.RunCount > 0 {
				meta = append(meta, fmt.Sprintf("runs=%d", j.RunCount))
			}
			if j.ExpiresAt != "" {
				expDisp := j.ExpiresAt
				if t, err := time.Parse(time.RFC3339, j.ExpiresAt); err == nil {
					expDisp = t.Local().Format("01-02 15:04")
				}
				meta = append(meta, "截止 "+expDisp)
			}
			metaStr := ""
			if len(meta) > 0 {
				metaStr = ", " + strings.Join(meta, ", ")
			}
			fmt.Fprintf(&sb, "%s `%s` **%s** (`%s`, ws=`%s`, agent=`%s`%s)\n  - 上次运行：%s (%s)\n",
				st, j.ID, j.Name, j.Expr, j.Workspace, j.Agent, metaStr, valueOr(j.LastRunAt, "从未"), valueOr(j.LastStatus, "-"))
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
		if err != nil || job == nil || !e.canManageCronJob(senderID, isAdmin, imKey, *job) {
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
		if err != nil || job == nil || !e.canManageCronJob(senderID, isAdmin, imKey, *job) {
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
		if err != nil || job == nil || !e.canManageCronJob(senderID, isAdmin, imKey, *job) {
			e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("未找到或无权操作定时任务 `%s`。", args[1]), "orange")
			return
		}
		if err := e.scheduler.RunNow(context.Background(), args[1]); err != nil {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "触发失败："+err.Error(), "red")
			return
		}
		e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("已手动触发定时任务 `%s`，结果将在完成后推送。", args[1]), "green")
	case "add":
		raw := strings.TrimSpace(strings.Join(args[1:], " "))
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
			OwnerID:     senderID,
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
	senderID := strings.TrimSpace(job.OwnerID)
	if senderID == "" {
		senderID = "cron:" + job.ID
	}
	isAdmin := len(e.cfg.IM.Feishu.AdminUsers) == 0 || (job.OwnerID != "" && e.cfg.IsBridgeAdmin(job.OwnerID))

	var promptParts []string
	promptParts = append(promptParts, fmt.Sprintf(
		"[IM Context] platform=%s sender=%s chat=%s chat_type=cron session=%s workspace=%s cron_job=%s",
		valueOr(target.Platform, "feishu"), senderID, target.ChatID, job.TargetIMKey, ws.Name, job.ID,
	))
	if strings.TrimSpace(e.cfg.Bridge.PromptPreamble) != "" {
		p := e.cfg.Bridge.PromptPreamble
		p = strings.ReplaceAll(p, "{{sender_id}}", senderID)
		p = strings.ReplaceAll(p, "{{chat_id}}", target.ChatID)
		p = strings.ReplaceAll(p, "{{chat_type}}", "cron")
		p = strings.ReplaceAll(p, "{{msg_id}}", "")
		p = strings.ReplaceAll(p, "{{session_key}}", job.TargetIMKey)
		p = strings.ReplaceAll(p, "{{workspace}}", ws.Name)
		promptParts = append(promptParts, strings.TrimSpace(p))
	}
	promptParts = append(promptParts, fmt.Sprintf(
		"[定时任务: %s]\n当前会话键 `--session %s`（工作区 `%s`）。如需回传文件或图片，可执行 `cc-bridge send --session %s --file <path>` 或 `--image <path>`。若本任务属于条件告警/巡检且当前无需向用户发送任何消息，请仅回复 `NO_ALERT`（不要附带其他文字），网关将静默跳过发送。\n\n%s",
		job.Name, job.TargetIMKey, ws.Name, job.TargetIMKey, job.Prompt,
	))

	runCtx, cancel := context.WithCancel(ctx)
	req := harness.TurnReq{
		Prompt:          strings.Join(promptParts, "\n\n"),
		SessionID:       "", // Always stateless so it never pollutes user's interactive session
		WorkDir:         ws.Path,
		Mode:            types.AccessMode(ws.Mode),
		Model:           ws.Model,
		ReasoningEffort: e.cfg.Codex.ReasoningEffort,
		Env: map[string]string{
			"CC_BRIDGE_SOCK":        e.cfg.SocketPath(),
			"CC_BRIDGE_TOKEN":       e.ipc.TokenFor(isAdmin),
			"CC_BRIDGE_SENDER_ID":   senderID,
			"CC_BRIDGE_CHAT_ID":     target.ChatID,
			"CC_BRIDGE_CHAT_TYPE":   "cron",
			"CC_BRIDGE_SESSION_KEY": job.TargetIMKey,
			"CC_BRIDGE_WORKSPACE":   ws.Name,
			"CC_BRIDGE_TRIGGER":     "cron",
			"CC_BRIDGE_CRON_JOB_ID": job.ID,
		},
		IdleTimeout: time.Duration(e.cfg.Bridge.IdleTimeoutSec) * time.Second,
		MaxTimeout:  time.Duration(e.cfg.Bridge.MaxTimeoutSec) * time.Second,
		Ephemeral:   true,
	}

	handle, err := runner.StartTurn(runCtx, req)
	if err != nil {
		cancel()
		_ = e.store.AppendTurnRecord(buildTurnRecord("cron:"+job.ID, job.TargetIMKey, ws.Name, agentName, senderID, "cron", job.Prompt, StreamResult{Err: err}))
		return "", "", err
	}

	cronRunKey := "cron:" + job.ID
	ar := &activeRun{
		senderID:  senderID,
		isAdmin:   isAdmin,
		imKey:     job.TargetIMKey,
		workspace: ws.Name,
		agent:     agentName,
		handle:    handle,
		cancel:    cancel,
		startedAt: time.Now(),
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
			AllowSilent:    true,
			UpdateInterval: time.Duration(e.cfg.Bridge.CardUpdateIntervalM) * time.Millisecond,
		},
	)
	res := renderer.Consume(runCtx, handle.Events)
	_ = e.store.AppendTurnRecord(buildTurnRecord("cron:"+job.ID, job.TargetIMKey, ws.Name, agentName, senderID, "cron", job.Prompt, res))
	retErr := res.Err
	if retErr == nil {
		retErr = res.DeliveryErr
	}
	return res.FinalText, res.SentMsgID, retErr
}

// --- Interactive Card Callbacks ---

func cardActionType(val map[string]any) string {
	for _, key := range []string{"bridge_action", "action", "type", "op"} {
		if s, ok := val[key].(string); ok && strings.TrimSpace(s) != "" {
			return strings.TrimSpace(s)
		}
	}
	if d, ok := val["decision"].(string); ok && strings.TrimSpace(d) != "" {
		return "approval:" + strings.TrimSpace(d)
	}
	return "card_action"
}

func (e *Engine) HandleCardAction(ctx context.Context, act types.CardAction) (*types.CardActionResp, error) {
	startedAt := time.Now()
	actionType := cardActionType(act.Value)
	record := func(resp *types.CardActionResp, errText string) (*types.CardActionResp, error) {
		toastType := ""
		if resp != nil {
			toastType = resp.ToastType
		}
		_ = e.store.AppendCardAction(types.CardActionAudit{
			Operator:   act.Operator,
			ChatID:     act.ChatID,
			MessageID:  act.MessageID,
			ActionType: actionType,
			ToastType:  toastType,
			DurationMs: time.Since(startedAt).Milliseconds(),
			ErrorText:  truncate(errText, 500),
		})
		return resp, nil
	}

	if !e.cfg.IsUserAllowed(act.Operator) {
		return record(&types.CardActionResp{ToastType: "error", ToastContent: "未授权用户"}, "unauthorized user")
	}

	// 1. Built-in bridge workspace switch button.
	if ba, _ := act.Value["bridge_action"].(string); ba == "ws_use" {
		if !e.cfg.IsBridgeAdmin(act.Operator) {
			return record(&types.CardActionResp{ToastType: "warning", ToastContent: "仅桥接管理员可切换工作区"}, "non-admin ws_use")
		}
		targetWS, _ := act.Value["workspace"].(string)
		imKey, _ := act.Value["im_key"].(string)
		if imKey == "" && act.ChatID != "" {
			imKey = act.Platform + ":" + act.ChatID
		}
		if w, exists := e.cfg.Workspaces[targetWS]; exists && imKey != "" {
			_ = e.store.SetChatWorkspace(imKey, w.Name)
			return record(&types.CardActionResp{
				ToastType:    "success",
				ToastContent: fmt.Sprintf("已切换至工作区 %s", w.Name),
				Card:         e.buildWorkspaceCard(w.Name, "", imKey),
			}, "")
		}
		return record(&types.CardActionResp{ToastType: "error", ToastContent: "无效的工作区"}, "invalid workspace")
	}

	// 2. External card action hook: forward verified operator identity to business handler.
	if len(e.cfg.Hooks.CardActionCommand) == 0 {
		return record(&types.CardActionResp{ToastType: "warning", ToastContent: "未配置卡片回调处理器"}, "no card hook configured")
	}

	payload, _ := json.Marshal(map[string]any{
		"operator_open_id": act.Operator,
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
	hookEnv := map[string]string{
		"CC_BRIDGE_SOCK":      e.cfg.SocketPath(),
		"CC_BRIDGE_SENDER_ID": act.Operator,
		"CC_BRIDGE_CHAT_ID":   act.ChatID,
		"CC_BRIDGE_MSG_ID":    act.MessageID,
	}
	if act.Platform != "" && act.ChatID != "" {
		hookEnv["CC_BRIDGE_SESSION_KEY"] = act.Platform + ":" + act.ChatID
	}
	cmd.Env = harness.BuildEnv(hookEnv)
	cmd.Stdin = bytes.NewReader(payload)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		errMsg := fmt.Sprintf("err=%v stderr=%s", err, strings.TrimSpace(stderr.String()))
		log.Printf("[engine] card hook failed: %s", errMsg)
		return record(&types.CardActionResp{ToastType: "error", ToastContent: "回调处理失败，请查看服务日志"}, errMsg)
	}

	var hookResp types.CardActionResp
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &hookResp); err != nil {
		errMsg := fmt.Sprintf("invalid json: %v", err)
		log.Printf("[engine] invalid card hook json: %v raw=%s", err, stdout.String())
		return record(&types.CardActionResp{ToastType: "error", ToastContent: "回调返回格式异常"}, errMsg)
	}
	if strings.TrimSpace(hookResp.ActionType) != "" {
		actionType = strings.TrimSpace(hookResp.ActionType)
	}
	return record(&hookResp, "")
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
