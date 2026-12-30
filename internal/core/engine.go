package core

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/52llm/cc-bridge/internal/config"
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
	cron      *cronBridge
	ipc       *IPCServer
	mcp       *MCPServer
	approvals *approvalBroker

	sem chan struct{}

	locksMu   sync.Mutex
	sessLocks map[string]*sync.Mutex

	activeMu    sync.Mutex
	activeTurns map[string]*activeRun // runKey -> activeRun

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
	senderID     string
	isAdmin      bool
	imKey        string
	workspace    string
	agent        string
	triggerMsgID string
	cardMsgID    atomic.Value // stores string
	handle       *harness.TurnHandle
	cancel       context.CancelFunc
	startedAt    time.Time
}

func (r *activeRun) setCardMsgID(id string) {
	if id != "" {
		r.cardMsgID.Store(id)
	}
}

func (r *activeRun) matchesQuoted(parentID string) bool {
	if parentID == "" {
		return false
	}
	if r.triggerMsgID != "" && parentID == r.triggerMsgID {
		return true
	}
	if v, ok := r.cardMsgID.Load().(string); ok && v != "" && parentID == v {
		return true
	}
	return false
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

	e.initCron()

	ipcSrv, err := NewIPCServer(cfg.SocketPath(), e)
	if err != nil {
		return nil, err
	}
	e.ipc = ipcSrv
	e.approvals = newApprovalBroker(platform)
	if cfg.Bridge.MCPBridgeEnabled() {
		e.mcp = NewMCPServer(e)
	}

	baseEnv := map[string]string{
		"CC_BRIDGE_SOCK": cfg.SocketPath(),
	}
	e.runners["codex"] = harness.NewCodexRunner(cfg.Codex, cfg.Bridge.DataDir, baseEnv)
	e.runners["claude"] = harness.NewClaudeRunner(cfg.Claude, baseEnv)
	for name, acpCfg := range cfg.ACP {
		key := strings.ToLower(strings.TrimSpace(name))
		if key != "" && len(acpCfg.Command) > 0 {
			acpCfg.Name = key
			e.runners[key] = harness.NewACPRunner(acpCfg, baseEnv)
		}
	}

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
	if e.mcp != nil {
		if err := e.mcp.Start(); err != nil {
			_ = e.ipc.Stop(context.Background())
			return err
		}
	}
	if err := e.startCron(); err != nil {
		if e.mcp != nil {
			_ = e.mcp.Stop(context.Background())
		}
		_ = e.ipc.Stop(context.Background())
		return err
	}
	return e.platform.Start(ctx, e.HandleMessage, e.HandleCardAction)
}

func (e *Engine) Shutdown(ctx context.Context) {
	e.stopOnce.Do(func() {
		close(e.stopCh)
	})
	slog.Info("engine shutting down: stopping background triggers and draining in-flight turns")
	e.stopCron()

	done := make(chan struct{})
	go func() {
		e.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		slog.Info("engine all in-flight turns drained cleanly")
	case <-ctx.Done():
		slog.Warn("engine shutdown deadline reached; interrupting remaining turns")
		e.interruptAll()
	}

	if e.mcp != nil {
		_ = e.mcp.Stop(context.Background())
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

func (e *Engine) defaultWorkspace() config.WorkspaceConfig {
	return e.cfg.Workspaces[e.cfg.Bridge.DefaultWorkspace]
}

func (e *Engine) HandleMessage(msg types.InboundMsg) {
	if e.isStopping() {
		return
	}
	if !e.cfg.IsUserAllowed(msg.SenderID) {
		slog.Warn("engine ignoring unauthorized sender", "sender", msg.SenderID, "chat", msg.ChatID)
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

	slog.Info("engine inbound message",
		"msg_id", msg.MessageID, "chat", msg.ChatID, "chat_type", msg.ChatType,
		"sender", msg.SenderID, "admin", isAdmin, "text", truncate(msg.Text, 80))

	_ = e.platform.Ack(context.Background(), msg.MessageID)

	if strings.HasPrefix(msg.Text, "/") {
		e.handleSlashCommand(msg, imKey, target, isAdmin)
		return
	}

	ws := e.defaultWorkspace()
	lockKey := fmt.Sprintf("%s|%s", imKey, ws.Name)

	// Steer policy:
	// - "quote" (default): steer only when the same sender explicitly replies to the running message/card
	// - "always": steer any text-only follow-up from the same sender
	// - "off": never steer; always queue
	steerMode := e.cfg.Bridge.EffectiveSteerMode()
	if steerMode != "off" && len(msg.Attachments) == 0 {
		e.activeMu.Lock()
		running := e.activeTurns[lockKey]
		e.activeMu.Unlock()
		if running != nil && running.handle != nil && running.senderID == msg.SenderID {
			runner := e.runners[running.agent]
			canSteer := runner == nil || runner.Capabilities().Steer
			shouldSteer := steerMode == "always" || (steerMode == "quote" && running.matchesQuoted(msg.ParentID))
			if canSteer && shouldSteer {
				sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				err := running.handle.Steer(sctx, msg.Text)
				cancel()
				if err == nil {
					e.replySimple(target, "已注入运行中任务", "↩ 已将你的补充说明直接注入当前执行中的 `"+running.agent+"` 会话。", "wathet")
					return
				}
				if !errors.Is(err, harness.ErrSteerNotSupported) {
					slog.Warn("engine steer failed, falling back to queue", "err", RedactSecret(err.Error()))
				}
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

	e.executeUserTurn(msg, imKey, target, isAdmin, ws, lockKey)
}

func (e *Engine) executeUserTurn(
	msg types.InboundMsg,
	imKey string,
	target types.Target,
	isAdmin bool,
	ws config.WorkspaceConfig,
	lockKey string,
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
				slog.Warn("engine download attachment failed", "key", att.Key, "err", RedactSecret(derr.Error()))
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
	if msg.ParentID != "" {
		quotedText = e.resolveQuotedText(context.Background(), msg.ParentID)
	}

	prompt := e.buildUserPrompt(msg, imKey, ws, quotedText, files)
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

	res := e.runWithFallback(sess, msg.SenderID, msg.MessageID, isAdmin, imKey, target, ws, lockKey, prompt, images, turnEnv)
	if res.Err == nil && res.SessionID != "" && res.SessionID != sess.ExternalSID {
		_ = e.store.UpdateSessionExternalSID(sess.ID, res.SessionID)
	}
	logTurnOutcome("im", imKey, ws.Name, sess.Agent, msg.SenderID, res)
}

func logTurnOutcome(trigger, imKey, workspace, agent, senderID string, res StreamResult) {
	status := "ok"
	var errText string
	if res.Err != nil {
		errText = RedactSecret(res.Err.Error())
		if errors.Is(res.Err, context.Canceled) || strings.Contains(errText, "已中断") {
			status = "aborted"
		} else {
			status = "error"
		}
	} else if res.DeliveryErr != nil {
		status = "delivery_error"
		errText = RedactSecret(res.DeliveryErr.Error())
	} else if res.Suppressed {
		status = "silent"
	}
	var inTok, cachedTok, outTok int64
	if res.Usage != nil {
		inTok = res.Usage.InputTokens
		cachedTok = res.Usage.CachedTokens
		outTok = res.Usage.OutputTokens
	}
	if errText != "" {
		slog.Warn("engine turn finished",
			"trigger", trigger, "status", status, "im_key", imKey, "ws", workspace,
			"agent", agent, "sender", senderID, "dur_ms", res.Duration.Milliseconds(),
			"err", truncate(errText, 200))
		return
	}
	slog.Info("engine turn finished",
		"trigger", trigger, "status", status, "im_key", imKey, "ws", workspace,
		"agent", agent, "sender", senderID, "dur_ms", res.Duration.Milliseconds(),
		"in_tokens", inTok, "cached_tokens", cachedTok, "out_tokens", outTok)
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
		slog.Warn("engine fetch quoted message failed", "parent_id", parentID, "err", RedactSecret(err.Error()))
		return ""
	}
	return truncate(strings.TrimSpace(q), 2500)
}

// StatelessTurnReq describes a synthetic, non-interactive turn submitted by
// any background trigger (such as the cron plugin) to run through the unified
// Engine execution pipeline without polluting interactive sessions.
type StatelessTurnReq struct {
	RunKey        string
	Trigger       string
	Workspace     string
	Agent         string
	SenderID      string
	IsAdmin       bool
	TargetIMKey   string
	Title         string
	Prompt        string
	ContextMeta   string
	ExternalSID   string // Optional dedicated external session ID (e.g. cron session_mode="job")
	KeepSession   bool   // When true, do not mark the harness thread ephemeral
	ExtraEnv      map[string]string
	SuppressFinal func(text string) bool
}

func (e *Engine) ExecuteStateless(ctx context.Context, req StatelessTurnReq) (StreamResult, error) {
	ws, exists := e.cfg.Workspaces[req.Workspace]
	if !exists {
		return StreamResult{}, fmt.Errorf("workspace %q not found", req.Workspace)
	}
	agentName := req.Agent
	if agentName == "" {
		agentName = ws.Agent
	}
	runner, ok := e.runners[agentName]
	if !ok {
		return StreamResult{}, fmt.Errorf("runner %q not found", agentName)
	}

	e.sem <- struct{}{}
	defer func() { <-e.sem }()

	target := parseIMKeyToTarget(req.TargetIMKey)
	trigger := valueOr(req.Trigger, "stateless")
	header := buildContextHeader(
		valueOr(target.Platform, "feishu"),
		req.SenderID,
		target.ChatID,
		trigger,
		"",
		req.TargetIMKey,
		ws.Name,
		req.ContextMeta,
	)

	env := map[string]string{
		"CC_BRIDGE_SOCK":        e.cfg.SocketPath(),
		"CC_BRIDGE_TOKEN":       e.ipc.TokenFor(req.IsAdmin),
		"CC_BRIDGE_SENDER_ID":   req.SenderID,
		"CC_BRIDGE_CHAT_ID":     target.ChatID,
		"CC_BRIDGE_CHAT_TYPE":   trigger,
		"CC_BRIDGE_SESSION_KEY": req.TargetIMKey,
		"CC_BRIDGE_WORKSPACE":   ws.Name,
	}
	for k, v := range req.ExtraEnv {
		env[k] = v
	}

	title := valueOr(req.Title, e.cfg.Bridge.BotTitle)
	runKey := valueOr(req.RunKey, trigger+":"+req.TargetIMKey)
	attempt := func(extSID string) (StreamResult, error) {
		turnReq := harness.TurnReq{
			Prompt:          header + "\n\n" + req.Prompt,
			SessionID:       extSID,
			WorkDir:         ws.Path,
			Mode:            e.workspaceMode(ws),
			Model:           e.workspaceModel(ws, agentName),
			ReasoningEffort: e.agentEffort(agentName),
			Env:             env,
			IdleTimeout:     time.Duration(e.cfg.Bridge.IdleTimeoutSec) * time.Second,
			MaxTimeout:      time.Duration(e.cfg.Bridge.MaxTimeoutSec) * time.Second,
			Ephemeral:       !req.KeepSession,
		}
		return e.runTurnAttempt(ctx, runner, turnReq, &activeRun{
			senderID:  req.SenderID,
			isAdmin:   req.IsAdmin,
			imKey:     req.TargetIMKey,
			workspace: ws.Name,
			agent:     agentName,
		}, runKey, target, title, agentName, RenderOptions{
			Stream:         e.cfg.Bridge.StreamEnabled(),
			ShowTools:      e.cfg.Bridge.ShowToolsEnabled(),
			SuppressFinal:  req.SuppressFinal,
			UpdateInterval: time.Duration(e.cfg.Bridge.CardUpdateIntervalM) * time.Millisecond,
		})
	}

	res, err := attempt(req.ExternalSID)
	if err != nil && req.ExternalSID != "" && errors.Is(err, harness.ErrSessionResumeFail) {
		slog.Warn("engine stateless job resume failed; starting fresh session", "run_key", runKey, "err", RedactSecret(err.Error()))
		res, _ = attempt("")
	}
	logTurnOutcome(trigger, req.TargetIMKey, ws.Name, agentName, req.SenderID, res)
	return res, nil
}

func (e *Engine) runTurnAttempt(
	parentCtx context.Context,
	runner harness.Runner,
	req harness.TurnReq,
	meta *activeRun,
	runKey string,
	target types.Target,
	title string,
	label string,
	opts RenderOptions,
) (StreamResult, error) {
	ctx, cancel := context.WithCancel(parentCtx)
	if req.MCPBridge == nil && e.mcp != nil {
		req.MCPBridge = e.mcp.EndpointFor(meta.isAdmin, meta.imKey, meta.workspace)
	}
	if req.OnApproval == nil && e.cfg.Bridge.InteractiveApproval && req.Mode != types.ModeFull && e.approvals != nil && runner.Capabilities().Approval {
		req.OnApproval = func(actx context.Context, areq harness.ApprovalRequest) (harness.ApprovalDecision, error) {
			return e.approvals.Request(actx, target, meta.senderID, areq)
		}
	}
	handle, err := runner.StartTurn(ctx, req)
	if err != nil {
		cancel()
		return StreamResult{Err: err}, err
	}

	ar := &activeRun{
		senderID:     meta.senderID,
		isAdmin:      meta.isAdmin,
		imKey:        meta.imKey,
		workspace:    meta.workspace,
		agent:        meta.agent,
		triggerMsgID: meta.triggerMsgID,
		handle:       handle,
		cancel:       cancel,
		startedAt:    time.Now(),
	}
	e.activeMu.Lock()
	e.activeTurns[runKey] = ar
	e.activeMu.Unlock()
	defer func() {
		e.activeMu.Lock()
		if e.activeTurns[runKey] == ar {
			delete(e.activeTurns, runKey)
		}
		e.activeMu.Unlock()
		cancel()
	}()

	prevOnCard := opts.OnCardCreated
	opts.OnCardCreated = func(msgID string) {
		ar.setCardMsgID(msgID)
		if prevOnCard != nil {
			prevOnCard(msgID)
		}
	}
	if opts.SuppressFinal == nil && opts.StopRunKey == "" {
		opts.StopRunKey = runKey
	}

	renderer := NewStreamRenderer(e.platform, target, title, label, opts)
	res := renderer.Consume(ctx, handle.Events)
	return res, res.Err
}

func (e *Engine) runWithFallback(
	sess *types.Session,
	senderID string,
	triggerMsgID string,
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

	mode := e.workspaceMode(ws)
	model := e.workspaceModel(ws, sess.Agent)
	effort := e.agentEffort(sess.Agent)

	label := sess.Agent
	if model != "" {
		label += "/" + model
	}
	if effort != "" {
		label += " (" + effort + ")"
	}
	renderOpts := RenderOptions{
		Stream:         e.cfg.Bridge.StreamEnabled(),
		ShowTools:      e.cfg.Bridge.ShowToolsEnabled(),
		UpdateInterval: time.Duration(e.cfg.Bridge.CardUpdateIntervalM) * time.Millisecond,
	}
	meta := &activeRun{
		senderID:     senderID,
		isAdmin:      isAdmin,
		imKey:        imKey,
		workspace:    ws.Name,
		agent:        sess.Agent,
		triggerMsgID: triggerMsgID,
	}

	attempt := func(extSID string) (StreamResult, error) {
		return e.runTurnAttempt(context.Background(), runner, harness.TurnReq{
			Prompt:          prompt,
			SessionID:       extSID,
			WorkDir:         ws.Path,
			Mode:            mode,
			Model:           model,
			ReasoningEffort: effort,
			Images:          images,
			Env:             turnEnv,
			IdleTimeout:     time.Duration(e.cfg.Bridge.IdleTimeoutSec) * time.Second,
			MaxTimeout:      time.Duration(e.cfg.Bridge.MaxTimeoutSec) * time.Second,
		}, meta, lockKey, target, e.cfg.Bridge.BotTitle, label, renderOpts)
	}

	res, err := attempt(sess.ExternalSID)
	if err != nil && sess.ExternalSID != "" && errors.Is(err, harness.ErrSessionResumeFail) {
		slog.Warn("engine native resume failed; starting fresh external session", "session_id", sess.ID, "err", RedactSecret(err.Error()))
		_ = e.store.UpdateSessionExternalSID(sess.ID, "")
		res, _ = attempt("")
		return res
	}
	if err != nil && res.SentMsgID == "" {
		e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("⚠️ 启动 `%s` 失败：%s", sess.Agent, err.Error()), "red")
	}
	return res
}

func (e *Engine) workspaceMode(ws config.WorkspaceConfig) types.AccessMode {
	if ws.Mode != "" {
		return types.AccessMode(ws.Mode)
	}
	return types.ModeWorkspace
}

func (e *Engine) workspaceModel(ws config.WorkspaceConfig, agent string) string {
	if ws.Model != "" {
		return ws.Model
	}
	switch agent {
	case "codex":
		return e.cfg.Codex.Model
	case "claude":
		return e.cfg.Claude.Model
	default:
		return ""
	}
}

func (e *Engine) agentEffort(agent string) string {
	if agent == "codex" {
		return e.cfg.Codex.ReasoningEffort
	}
	return ""
}

func (e *Engine) ensureActiveSession(imKey string, ws config.WorkspaceConfig) (*types.Session, error) {
	sess, err := e.store.GetActiveSession(imKey, ws.Name)
	if err != nil {
		return nil, err
	}
	if sess != nil {
		return sess, nil
	}
	return e.store.CreateSession(imKey, ws.Name, ws.Agent)
}

func buildContextHeader(platform, senderID, chatID, chatType, msgID, imKey, wsName, extraMeta string) string {
	meta := fmt.Sprintf(
		"[IM Context] platform=%s sender=%s chat=%s chat_type=%s",
		platform, senderID, chatID, chatType,
	)
	if msgID != "" {
		meta += " msg_id=" + msgID
	}
	meta += fmt.Sprintf(" session=%s workspace=%s", imKey, wsName)
	if strings.TrimSpace(extraMeta) != "" {
		meta += " " + strings.TrimSpace(extraMeta)
	}
	return meta
}

func (e *Engine) buildUserPrompt(
	msg types.InboundMsg,
	imKey string,
	ws config.WorkspaceConfig,
	quotedText string,
	files []string,
) string {
	parts := []string{
		buildContextHeader(msg.Platform, msg.SenderID, msg.ChatID, msg.ChatType, msg.MessageID, imKey, ws.Name, ""),
	}

	if quotedText != "" {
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

// --- Slash Commands ---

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
	}

	if cmd == "/agent" && !isAdmin {
		e.replySimple(target, e.cfg.Bridge.BotTitle, "命令 `/agent` 仅限桥接管理员使用。", "orange")
		return
	}

	ws := e.defaultWorkspace()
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
		agent := ws.Agent
		if sess != nil {
			agent = sess.Agent
		}
		model := valueOr(e.workspaceModel(ws, agent), "default")
		effort := valueOr(e.agentEffort(agent), "default")
		mode := e.workspaceMode(ws)
		fmt.Fprintf(&sb, "- **引擎 / 模型 / 思考等级 / 模式**: `%s` / `%s` / `%s` / `%s`\n", agent, model, effort, mode)
		if sess != nil {
			sid := sess.ExternalSID
			if sid == "" {
				sid = "（未启动）"
			} else if len(sid) > 12 {
				sid = sid[:12] + "…"
			}
			fmt.Fprintf(&sb, "- **会话 ID**: `%s` (外部 `%s`)\n", sess.ID, sid)
		}
		if ar != nil {
			fmt.Fprintf(&sb, "- **运行状态**: ⏳ 运行中（已耗时 %.0fs）\n", time.Since(ar.startedAt).Seconds())
		} else {
			sb.WriteString("- **运行状态**: ✅ 空闲\n")
		}
		fmt.Fprintf(&sb, "- **全局并发**: %d / %d", totalActive, e.cfg.Bridge.MaxConcurrentRuns)
		e.replySimple(target, "当前状态", sb.String(), "blue")

	case "/whoami":
		body := fmt.Sprintf("- **你的 open_id**: `%s`\n- **桥接管理员**: `%v`\n- **会话键**: `%s`\n- **工作区**: `%s`",
			msg.SenderID, isAdmin, imKey, ws.Name)
		e.replySimple(target, "身份信息", body, "blue")

	case "/help":
		var sb strings.Builder
		sb.WriteString("可用指令：\n")
		cmds := []struct {
			c, desc string
			admin   bool
		}{
			{"/status", "查看当前工作区、引擎与运行状态", false},
			{"/new", "开启全新外部会话（不带旧上下文）", false},
			{"/stop", "立即中断当前正在运行的任务", false},
			{"/whoami", "查看 open_id 与会话键", false},
			{"/cron list|add|del|pause|resume|run", "管理定时 AI 任务", false},
			{"/agent <codex|claude>", "切换活跃 Harness（各自保留原生会话）", true},
		}
		for _, item := range cmds {
			if item.admin && !isAdmin {
				continue
			}
			if strings.HasPrefix(item.c, "/cron") && !e.cronEnabled() {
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
		if prev != nil {
			agent = prev.Agent
		}
		sess, err := e.store.CreateSession(imKey, ws.Name, agent)
		if err != nil {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "创建新会话失败："+err.Error(), "red")
			return
		}
		e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("✨ 已开启新会话 `%s`（引擎 `%s`）。请直接发新问题。", sess.ID, sess.Agent), "green")

	case "/agent":
		avail := e.availableAgentNames()
		if len(args) == 0 {
			e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("用法：`/agent <名称>`（可选：%s）", strings.Join(avail, "、")), "orange")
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
			e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("不支持的引擎 `%s`（可选：%s）", targetAgent, strings.Join(avail, "、")), "orange")
			return
		}
		existing, _ := e.store.FindLatestSessionByAgent(imKey, ws.Name, targetAgent)
		if existing != nil {
			_ = e.store.ActivateSession(existing)
			e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("已切换至 `%s`（恢复会话 `%s`）。", targetAgent, existing.ID), "green")
			return
		}
		sess, err := e.store.CreateSession(imKey, ws.Name, targetAgent)
		if err != nil {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "切换引擎失败："+err.Error(), "red")
			return
		}
		e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("已切换至 `%s`（新会话 `%s`）。", targetAgent, sess.ID), "green")

	case "/cron":
		e.handleCronSlash(args, msg.SenderID, imKey, target, isAdmin, ws.Name, ws.Agent)

	default:
		e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("未知指令 `%s`，发送 `/help` 查看支持列表。", cmd), "orange")
	}
}

// --- Interactive Card Callbacks (External Hook Passthrough) ---

func (e *Engine) HandleCardAction(ctx context.Context, act types.CardAction) (*types.CardActionResp, error) {
	startedAt := time.Now()
	if !e.cfg.IsUserAllowed(act.Operator) {
		slog.Warn("engine card_action rejected", "operator", act.Operator, "chat", act.ChatID, "msg", act.MessageID, "reason", "unauthorized")
		return &types.CardActionResp{ToastType: "error", ToastContent: "未授权用户"}, nil
	}

	// Built-in in-flight Stop button on streaming progress cards.
	if ba, _ := act.Value["bridge_action"].(string); ba == "stop_turn" {
		runKey, _ := act.Value["run_key"].(string)
		e.activeMu.Lock()
		ar := e.activeTurns[runKey]
		e.activeMu.Unlock()
		if ar == nil {
			return &types.CardActionResp{ToastType: "info", ToastContent: "任务已结束"}, nil
		}
		if ar.senderID != act.Operator && !e.cfg.IsBridgeAdmin(act.Operator) {
			return &types.CardActionResp{ToastType: "warning", ToastContent: "仅任务发起人或管理员可中断"}, nil
		}
		if ar.handle != nil {
			ictx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = ar.handle.Interrupt(ictx)
			cancel()
		}
		if ar.cancel != nil {
			ar.cancel()
		}
		slog.Info("engine card_action stopped turn", "run_key", runKey, "operator", act.Operator)
		return &types.CardActionResp{ToastType: "success", ToastContent: "⏹ 已发送中断指令"}, nil
	}

	// Built-in approval decision callback for interactive harness tool approvals.
	if ba, _ := act.Value["bridge_action"].(string); ba == "approval_decision" && e.approvals != nil {
		return e.approvals.HandleCallback(act, e.cfg.IsBridgeAdmin(act.Operator)), nil
	}

	if len(e.cfg.Hooks.CardActionCommand) == 0 {
		return &types.CardActionResp{ToastType: "warning", ToastContent: "未配置卡片回调处理器"}, nil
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
		slog.Warn("engine card_action hook failed",
			"operator", act.Operator, "chat", act.ChatID, "dur_ms", time.Since(startedAt).Milliseconds(),
			"err", RedactSecret(err.Error()), "stderr", RedactSecret(strings.TrimSpace(stderr.String())))
		return &types.CardActionResp{ToastType: "error", ToastContent: "回调处理失败，请查看服务日志"}, nil
	}

	var hookResp types.CardActionResp
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &hookResp); err != nil {
		slog.Warn("engine card_action invalid json",
			"operator", act.Operator, "chat", act.ChatID, "dur_ms", time.Since(startedAt).Milliseconds(),
			"err", err, "raw", truncate(RedactSecret(stdout.String()), 200))
		return &types.CardActionResp{ToastType: "error", ToastContent: "回调返回格式异常"}, nil
	}
	slog.Info("engine card_action ok",
		"operator", act.Operator, "chat", act.ChatID, "msg", act.MessageID,
		"toast", hookResp.ToastType, "dur_ms", time.Since(startedAt).Milliseconds())
	return &hookResp, nil
}

func (e *Engine) replySimple(target types.Target, title, markdown, template string) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := e.platform.Send(ctx, target, types.OutboundMsg{
		Title:    title,
		Markdown: markdown,
		Template: template,
	}); err != nil {
		slog.Warn("engine reply failed", "err", RedactSecret(err.Error()))
	}
}

func truncate(s string, maxRunes int) string {
	r := []rune(strings.TrimSpace(s))
	if len(r) <= maxRunes {
		return string(r)
	}
	return string(r[:maxRunes]) + "…"
}

func (e *Engine) availableAgentNames() []string {
	names := make([]string, 0, len(e.runners))
	for k := range e.runners {
		names = append(names, k)
	}
	slices.Sort(names)
	return names
}

func valueOr(s, fallback string) string {
	if strings.TrimSpace(s) == "" {
		return fallback
	}
	return s
}
