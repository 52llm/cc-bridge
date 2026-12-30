package harness

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/52llm/cc-bridge/internal/config"
	"github.com/52llm/cc-bridge/internal/types"
)

type CodexRunner struct {
	cfg     config.CodexConfig
	dataDir string
	baseEnv map[string]string

	mu     sync.Mutex
	client *codexClient
	closed bool
}

func NewCodexRunner(cfg config.CodexConfig, dataDir string, baseEnv map[string]string) *CodexRunner {
	return &CodexRunner{
		cfg:     cfg,
		dataDir: dataDir,
		baseEnv: baseEnv,
	}
}

func (r *CodexRunner) Name() string { return "codex" }

func (r *CodexRunner) Capabilities() Capabilities {
	return Capabilities{
		Steer:           true,
		Approval:        true,
		ReasoningStream: false,
		ToolStream:      true,
		Resume:          true,
	}
}

func (r *CodexRunner) Close() error {
	r.mu.Lock()
	r.closed = true
	c := r.client
	r.client = nil
	r.mu.Unlock()

	if c != nil {
		c.close()
	}
	return nil
}

func (r *CodexRunner) getOrStartClient(ctx context.Context) (*codexClient, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, errors.New("codex runner is closed")
	}
	if r.client != nil && r.client.isAlive() {
		return r.client, nil
	}
	extraEnv := map[string]string{}
	for k, v := range r.baseEnv {
		extraEnv[k] = v
	}
	c, err := startCodexClient(ctx, r.cfg, r.dataDir, extraEnv)
	if err != nil {
		return nil, err
	}
	r.client = c
	return c, nil
}

func (r *CodexRunner) invalidateClient(target *codexClient) {
	r.mu.Lock()
	if r.client == target {
		r.client = nil
	}
	r.mu.Unlock()
	target.close()
}

// envSignature hashes session- and identity-relevant environment variables so
// per-message transient values (like CC_BRIDGE_MSG_ID) do not force an unnecessary
// thread/unsubscribe + disk rollout reload on every consecutive turn by the same sender.
func envSignature(env map[string]string) string {
	if len(env) == 0 {
		return ""
	}
	keys := make([]string, 0, len(env))
	for k := range env {
		if k == "CC_BRIDGE_MSG_ID" {
			continue
		}
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var b strings.Builder
	for _, k := range keys {
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(env[k])
		b.WriteByte('\x00')
	}
	return b.String()
}

func runtimeSignature(env map[string]string, mcp *MCPBridgeEndpoint) string {
	var b strings.Builder
	b.WriteString(envSignature(env))
	if mcp != nil {
		b.WriteString("|mcp=")
		b.WriteString(mcp.URL)
		b.WriteByte('|')
		b.WriteString(mcp.SessionKey)
		b.WriteByte('|')
		b.WriteString(mcp.Workspace)
	}
	return b.String()
}

func buildThreadEnvConfig(env map[string]string) map[string]any {
	return buildThreadRuntimeConfig(env, nil)
}

func buildThreadRuntimeConfig(env map[string]string, mcp *MCPBridgeEndpoint) map[string]any {
	cfg := make(map[string]any)
	if len(env) > 0 {
		envCopy := make(map[string]string, len(env))
		for k, v := range env {
			if v != "" {
				envCopy[k] = v
			}
		}
		if len(envCopy) > 0 {
			cfg["shell_environment_policy"] = map[string]any{
				"inherit": "all",
				"set":     envCopy,
			}
		}
	}
	if mcp != nil && strings.TrimSpace(mcp.URL) != "" {
		headers := map[string]string{}
		if mcp.BearerToken != "" {
			headers["Authorization"] = "Bearer " + mcp.BearerToken
		}
		if mcp.SessionKey != "" {
			headers["X-CC-Bridge-Session-Key"] = mcp.SessionKey
		}
		if mcp.Workspace != "" {
			headers["X-CC-Bridge-Workspace"] = mcp.Workspace
		}
		cfg["mcp_servers"] = map[string]any{
			"cc_bridge": map[string]any{
				"url":          mcp.URL,
				"http_headers": headers,
			},
		}
	}
	if len(cfg) == 0 {
		return nil
	}
	return cfg
}

func (r *CodexRunner) StartTurn(ctx context.Context, req TurnReq) (*TurnHandle, error) {
	client, err := r.getOrStartClient(ctx)
	if err != nil {
		return nil, fmt.Errorf("start codex app-server: %w", err)
	}

	sandboxMode := mapCodexSandboxMode(req.Mode)
	model := req.Model
	if model == "" {
		model = r.cfg.Model
	}
	effort := req.ReasoningEffort
	if effort == "" {
		effort = r.cfg.ReasoningEffort
	}

	envSig := runtimeSignature(req.Env, req.MCPBridge)
	threadCfg := buildThreadRuntimeConfig(req.Env, req.MCPBridge)
	approvalPolicy := "never"
	if req.Mode != types.ModeFull && req.OnApproval != nil {
		approvalPolicy = "on-request"
	}

	var threadID string
	if req.SessionID != "" {
		// If this thread is already loaded in memory with a different env (e.g. different sender
		// in a group chat or updated turn context), unsubscribe first so thread/resume reloads
		// from rollout with the fresh shell_environment_policy.
		if prevSig, loaded := client.getThreadEnvSig(req.SessionID); loaded && prevSig != envSig {
			unsubCtx, unsubCancel := context.WithTimeout(ctx, 5*time.Second)
			_ = client.call(unsubCtx, "thread/unsubscribe", map[string]any{
				"threadId": req.SessionID,
			}, nil)
			unsubCancel()
			client.clearThreadEnvSig(req.SessionID)
		}

		resumeParams := map[string]any{
			"threadId":       req.SessionID,
			"cwd":            req.WorkDir,
			"approvalPolicy": approvalPolicy,
			"sandbox":        sandboxMode,
		}
		if model != "" {
			resumeParams["model"] = model
		}
		if threadCfg != nil {
			resumeParams["config"] = threadCfg
		}
		var resumeResp struct {
			Thread struct {
				ID string `json:"id"`
			} `json:"thread"`
		}
		if err := client.call(ctx, "thread/resume", resumeParams, &resumeResp); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrSessionResumeFail, err)
		}
		threadID = resumeResp.Thread.ID
		if threadID == "" {
			threadID = req.SessionID
		}
		client.setThreadEnvSig(threadID, envSig)
	} else {
		startParams := map[string]any{
			"cwd":            req.WorkDir,
			"approvalPolicy": approvalPolicy,
			"sandbox":        sandboxMode,
		}
		if model != "" {
			startParams["model"] = model
		}
		if threadCfg != nil {
			startParams["config"] = threadCfg
		}
		var startResp struct {
			Thread struct {
				ID string `json:"id"`
			} `json:"thread"`
		}
		if err := client.call(ctx, "thread/start", startParams, &startResp); err != nil {
			if !client.isAlive() {
				r.invalidateClient(client)
			}
			return nil, fmt.Errorf("thread/start: %w", err)
		}
		threadID = startResp.Thread.ID
		if threadID == "" {
			return nil, errors.New("thread/start returned empty thread id")
		}
		client.setThreadEnvSig(threadID, envSig)
	}

	// Register active turn subscriber BEFORE sending turn/start so no early notification is lost.
	sub := client.registerTurn(ctx, threadID, req.Ephemeral, req.OnApproval)

	inputs := make([]map[string]any, 0, 1+len(req.Images))
	inputs = append(inputs, map[string]any{
		"type": "text",
		"text": req.Prompt,
	})
	for _, img := range req.Images {
		if strings.TrimSpace(img) != "" {
			inputs = append(inputs, map[string]any{
				"type": "localImage",
				"path": img,
			})
		}
	}

	turnParams := map[string]any{
		"threadId":       threadID,
		"cwd":            req.WorkDir,
		"approvalPolicy": approvalPolicy,
		"sandboxPolicy":  buildCodexSandboxPolicy(req.Mode, r.cfg.NetworkAccessEnabled()),
		"input":          inputs,
	}
	if model != "" {
		turnParams["model"] = model
	}
	if effort != "" {
		turnParams["effort"] = effort
	}

	var turnResp struct {
		Turn struct {
			ID string `json:"id"`
		} `json:"turn"`
	}
	if err := client.call(ctx, "turn/start", turnParams, &turnResp); err != nil {
		client.unregisterTurn(threadID, sub)
		sub.closeEvents()
		if req.Ephemeral {
			client.cleanupEphemeralThread(threadID)
		}
		return nil, fmt.Errorf("turn/start: %w", err)
	}
	sub.setTurnID(turnResp.Turn.ID)

	// Watchdog goroutine: handles ctx cancellation, idle timeout, and max timeout.
	idleTimeout := req.IdleTimeout
	if idleTimeout <= 0 {
		idleTimeout = 5 * time.Minute
	}
	maxTimeout := req.MaxTimeout
	if maxTimeout <= 0 {
		maxTimeout = 30 * time.Minute
	}
	go func() {
		idleTimer := time.NewTimer(idleTimeout)
		maxTimer := time.NewTimer(maxTimeout)
		defer idleTimer.Stop()
		defer maxTimer.Stop()

		for {
			select {
			case <-sub.doneCh:
				return
			case <-sub.activityCh:
				if !idleTimer.Stop() {
					select {
					case <-idleTimer.C:
					default:
					}
				}
				idleTimer.Reset(idleTimeout)
			case <-idleTimer.C:
				r.abortTurn(client, threadID, sub, fmt.Errorf("codex turn idle timeout (%s)", idleTimeout))
				return
			case <-maxTimer.C:
				r.abortTurn(client, threadID, sub, fmt.Errorf("codex turn max timeout (%s)", maxTimeout))
				return
			case <-ctx.Done():
				r.abortTurn(client, threadID, sub, ctx.Err())
				return
			}
		}
	}()

	handle := &TurnHandle{
		Events: sub.events,
		SessionIDFn: func() string {
			return threadID
		},
		SteerFunc: func(sctx context.Context, text string) error {
			turnID := sub.getTurnID()
			if turnID == "" {
				return errors.New("turn id not ready for steer")
			}
			steerParams := map[string]any{
				"threadId":       threadID,
				"expectedTurnId": turnID,
				"input": []map[string]any{
					{"type": "text", "text": text},
				},
			}
			var resp map[string]any
			return client.call(sctx, "turn/steer", steerParams, &resp)
		},
		CancelFunc: func(cctx context.Context) error {
			turnID := sub.getTurnID()
			if turnID == "" {
				return nil
			}
			intParams := map[string]any{
				"threadId": threadID,
				"turnId":   turnID,
			}
			var resp map[string]any
			return client.call(cctx, "turn/interrupt", intParams, &resp)
		},
	}
	return handle, nil
}

func (r *CodexRunner) abortTurn(client *codexClient, threadID string, sub *turnSub, reason error) {
	turnID := sub.getTurnID()
	if turnID != "" && client.isAlive() {
		intCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = client.call(intCtx, "turn/interrupt", map[string]any{
			"threadId": threadID,
			"turnId":   turnID,
		}, nil)
		cancel()
	}
	// Give app-server up to 5s to emit turn/completed; otherwise force close turn channel.
	select {
	case <-sub.doneCh:
		return
	case <-time.After(5 * time.Second):
	}
	if client.unregisterTurn(threadID, sub) {
		sub.emit(types.Event{Kind: types.EventError, SessionID: threadID, Err: reason})
		sub.closeEvents()
		if sub.ephemeral {
			client.cleanupEphemeralThread(threadID)
		}
	}
	if !client.isAlive() {
		r.invalidateClient(client)
	}
}

func mapCodexSandboxMode(mode types.AccessMode) string {
	switch mode {
	case types.ModeReadOnly:
		return "read-only"
	case types.ModeFull:
		return "danger-full-access"
	default:
		return "workspace-write"
	}
}

func buildCodexSandboxPolicy(mode types.AccessMode, networkAccess bool) map[string]any {
	switch mode {
	case types.ModeFull:
		return map[string]any{"type": "dangerFullAccess"}
	case types.ModeReadOnly:
		return map[string]any{"type": "readOnly", "networkAccess": networkAccess}
	default:
		return map[string]any{"type": "workspaceWrite", "networkAccess": networkAccess}
	}
}

// --- Persistent codex app-server stdio JSON-RPC client ---

type rpcEnvelope struct {
	ID     *json.RawMessage `json:"id,omitempty"`
	Method string           `json:"method,omitempty"`
	Params json.RawMessage  `json:"params,omitempty"`
	Result json.RawMessage  `json:"result,omitempty"`
	Error  *rpcError        `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (e *rpcError) Error() string {
	return fmt.Sprintf("rpc error (%d): %s", e.Code, e.Message)
}

type rpcResult struct {
	raw json.RawMessage
	err error
}

type turnSub struct {
	ctx        context.Context
	threadID   string
	ephemeral  bool
	onApproval ApprovalFunc
	events     chan types.Event
	activityCh chan struct{}
	doneCh     chan struct{}

	mu              sync.Mutex
	turnID          string
	closed          bool
	deltaBuf        strings.Builder
	finalAnswerText string
	lastAgentText   string
	lastNonRetryEr  string
}

func newTurnSub(ctx context.Context, threadID string, ephemeral bool, onApproval ApprovalFunc) *turnSub {
	if ctx == nil {
		ctx = context.Background()
	}
	return &turnSub{
		ctx:        ctx,
		threadID:   threadID,
		ephemeral:  ephemeral,
		onApproval: onApproval,
		events:     make(chan types.Event, 128),
		activityCh: make(chan struct{}, 1),
		doneCh:     make(chan struct{}),
	}
}

func (s *turnSub) setTurnID(id string) {
	s.mu.Lock()
	s.turnID = id
	s.mu.Unlock()
}

func (s *turnSub) getTurnID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.turnID
}

func (s *turnSub) touch() {
	select {
	case s.activityCh <- struct{}{}:
	default:
	}
}

func (s *turnSub) emit(ev types.Event) {
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return
	}
	s.touch()
	select {
	case s.events <- ev:
	case <-s.doneCh:
	}
}

func (s *turnSub) closeEvents() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	close(s.doneCh)
	close(s.events)
	s.mu.Unlock()
}

type codexClient struct {
	cmd     *exec.Cmd
	stdin   io.WriteCloser
	writeMu sync.Mutex

	nextID atomic.Int64

	pendMu  sync.Mutex
	pending map[int64]chan rpcResult

	turnsMu sync.Mutex
	turns   map[string]*turnSub

	threadEnvMu  sync.Mutex
	threadEnvSig map[string]string

	alive    atomic.Bool
	waitOnce sync.Once
}

func (c *codexClient) waitProcess() {
	c.waitOnce.Do(func() {
		if c.cmd != nil {
			_ = c.cmd.Wait()
		}
	})
}

func (c *codexClient) getThreadEnvSig(threadID string) (string, bool) {
	c.threadEnvMu.Lock()
	defer c.threadEnvMu.Unlock()
	sig, ok := c.threadEnvSig[threadID]
	return sig, ok
}

func (c *codexClient) setThreadEnvSig(threadID, sig string) {
	c.threadEnvMu.Lock()
	defer c.threadEnvMu.Unlock()
	c.threadEnvSig[threadID] = sig
}

func (c *codexClient) clearThreadEnvSig(threadID string) {
	c.threadEnvMu.Lock()
	defer c.threadEnvMu.Unlock()
	delete(c.threadEnvSig, threadID)
}

func startCodexClient(
	ctx context.Context,
	cfg config.CodexConfig,
	_ string,
	extraEnv map[string]string,
) (*codexClient, error) {
	envOverlay := map[string]string{}
	homeDesc := "default(~/.codex)"
	if cfg.CodexHome != "" {
		if err := os.MkdirAll(cfg.CodexHome, 0o700); err != nil {
			return nil, fmt.Errorf("prepare codex home: %w", err)
		}
		envOverlay["CODEX_HOME"] = cfg.CodexHome
		homeDesc = cfg.CodexHome
	}
	if cfg.APIKey != "" {
		envOverlay["CODEX_API_KEY"] = cfg.APIKey
	}
	for k, v := range extraEnv {
		envOverlay[k] = v
	}

	env := BuildEnv(envOverlay)

	args := []string{"app-server", "--stdio", "-c", `approval_policy="never"`}
	if cfg.OpenAIBaseURL != "" {
		args = append(args, "-c", fmt.Sprintf("openai_base_url=%q", cfg.OpenAIBaseURL))
	}
	if cfg.ReasoningEffort != "" {
		args = append(args, "-c", fmt.Sprintf("model_reasoning_effort=%q", cfg.ReasoningEffort))
	}
	for k, v := range cfg.ExtraConfig {
		args = append(args, "-c", fmt.Sprintf("%s=%s", k, v))
	}

	cmd := NewCommand(env, "", cfg.Bin, args...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("codex stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("codex stdout pipe: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, fmt.Errorf("codex stderr pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start codex app-server: %w", err)
	}

	c := &codexClient{
		cmd:          cmd,
		stdin:        stdin,
		pending:      make(map[int64]chan rpcResult),
		turns:        make(map[string]*turnSub),
		threadEnvSig: make(map[string]string),
	}
	c.alive.Store(true)

	go c.logStderr(stderr)
	go c.readLoop(stdout)

	// Handshake: initialize -> initialized -> ensure apiKey login.
	initCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()

	var initResp map[string]any
	if err := c.call(initCtx, "initialize", map[string]any{
		"clientInfo": map[string]any{
			"name":    "cc-bridge",
			"version": "0.1.0",
		},
		"capabilities": nil,
	}, &initResp); err != nil {
		c.close()
		return nil, fmt.Errorf("codex initialize: %w", err)
	}
	if err := c.notify("initialized", nil); err != nil {
		c.close()
		return nil, fmt.Errorf("codex initialized notify: %w", err)
	}

	if cfg.APIKey != "" {
		var acctResp struct {
			Account any `json:"account"`
		}
		if err := c.call(initCtx, "account/read", map[string]any{"refreshToken": false}, &acctResp); err == nil && acctResp.Account == nil {
			var loginResp map[string]any
			if err := c.call(initCtx, "account/login/start", map[string]any{
				"type":   "apiKey",
				"apiKey": cfg.APIKey,
			}, &loginResp); err != nil {
				c.close()
				return nil, fmt.Errorf("codex apiKey login: %w", err)
			}
		}
	}

	log.Printf("[codex] app-server ready pid=%d home=%s", cmd.Process.Pid, homeDesc)
	return c, nil
}

func (c *codexClient) isAlive() bool {
	return c != nil && c.alive.Load()
}

func (c *codexClient) close() {
	if c == nil {
		return
	}
	c.alive.Store(false)
	_ = c.stdin.Close()
	KillProcessGroup(c.cmd)
	c.waitProcess()
}

func (c *codexClient) writeJSON(v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	_, err = c.stdin.Write(data)
	return err
}

func (c *codexClient) notify(method string, params any) error {
	payload := map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
	}
	if params != nil {
		payload["params"] = params
	}
	return c.writeJSON(payload)
}

func (c *codexClient) call(ctx context.Context, method string, params any, out any) error {
	if !c.isAlive() {
		return errors.New("codex app-server is not running")
	}
	id := c.nextID.Add(1)
	ch := make(chan rpcResult, 1)

	c.pendMu.Lock()
	c.pending[id] = ch
	c.pendMu.Unlock()

	defer func() {
		c.pendMu.Lock()
		delete(c.pending, id)
		c.pendMu.Unlock()
	}()

	req := map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	}
	if err := c.writeJSON(req); err != nil {
		return fmt.Errorf("write rpc %s: %w", method, err)
	}

	select {
	case res := <-ch:
		if res.err != nil {
			return res.err
		}
		if out != nil && len(res.raw) > 0 {
			if err := json.Unmarshal(res.raw, out); err != nil {
				return fmt.Errorf("decode rpc %s response: %w", method, err)
			}
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *codexClient) registerTurn(ctx context.Context, threadID string, ephemeral bool, onApproval ApprovalFunc) *turnSub {
	sub := newTurnSub(ctx, threadID, ephemeral, onApproval)
	c.turnsMu.Lock()
	c.turns[threadID] = sub
	c.turnsMu.Unlock()
	return sub
}

func (c *codexClient) cleanupEphemeralThread(threadID string) {
	if threadID == "" {
		return
	}
	c.clearThreadEnvSig(threadID)
	if !c.isAlive() {
		return
	}
	go func() {
		uCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = c.call(uCtx, "thread/unsubscribe", map[string]any{
			"threadId": threadID,
		}, nil)
	}()
}

func (c *codexClient) unregisterTurn(threadID string, target *turnSub) bool {
	c.turnsMu.Lock()
	defer c.turnsMu.Unlock()
	if cur, ok := c.turns[threadID]; ok && cur == target {
		delete(c.turns, threadID)
		return true
	}
	return false
}

func (c *codexClient) getTurn(threadID string) *turnSub {
	c.turnsMu.Lock()
	defer c.turnsMu.Unlock()
	return c.turns[threadID]
}

type stderrNoiseFilter struct {
	interval      time.Duration
	seenFirst     bool
	suppressed    int
	lastSummaryAt time.Time
}

func newStderrNoiseFilter(interval time.Duration) *stderrNoiseFilter {
	if interval <= 0 {
		interval = time.Hour
	}
	return &stderrNoiseFilter{interval: interval}
}

func isTelemetryNoiseLine(line string) bool {
	return strings.Contains(line, "statsig_client::")
}

// filter returns the line to log and whether it should be emitted.
func (f *stderrNoiseFilter) filter(line string, now time.Time) (string, bool) {
	if !isTelemetryNoiseLine(line) {
		return line, true
	}
	if !f.seenFirst {
		f.seenFirst = true
		f.lastSummaryAt = now
		return line + " (subsequent statsig_client telemetry errors will be aggregated hourly)", true
	}
	f.suppressed++
	if now.Sub(f.lastSummaryAt) >= f.interval {
		count := f.suppressed
		elapsed := now.Sub(f.lastSummaryAt).Round(time.Second)
		f.suppressed = 0
		f.lastSummaryAt = now
		return fmt.Sprintf("suppressed %d statsig_client telemetry errors in the last %s", count, elapsed), true
	}
	return "", false
}

func (c *codexClient) logStderr(r io.Reader) {
	filter := newStderrNoiseFilter(time.Hour)
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		if out, ok := filter.filter(line, time.Now()); ok {
			log.Printf("[codex stderr] %s", out)
		}
	}
}

func (c *codexClient) readLoop(r io.Reader) {
	defer c.handleEOF()

	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 256*1024), 16*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var env rpcEnvelope
		if err := json.Unmarshal([]byte(line), &env); err != nil {
			log.Printf("[codex] skip invalid json line: %v", err)
			continue
		}

		switch {
		case env.ID != nil && env.Method != "":
			// Server-initiated request (e.g. approval prompt); answer defensively so server never deadlocks.
			c.handleServerRequest(env)
		case env.ID != nil && env.Method == "":
			// Response to our RPC request.
			var id int64
			if err := json.Unmarshal(*env.ID, &id); err == nil {
				c.pendMu.Lock()
				ch, ok := c.pending[id]
				c.pendMu.Unlock()
				if ok {
					if env.Error != nil {
						ch <- rpcResult{err: env.Error}
					} else {
						ch <- rpcResult{raw: env.Result}
					}
				}
			}
		case env.Method != "":
			c.handleNotification(env.Method, env.Params)
		}
	}
}

func (c *codexClient) handleEOF() {
	c.alive.Store(false)
	log.Printf("[codex] app-server stdout closed")

	// Fail all pending RPC calls.
	c.pendMu.Lock()
	for id, ch := range c.pending {
		ch <- rpcResult{err: errors.New("codex app-server exited unexpectedly")}
		delete(c.pending, id)
	}
	c.pendMu.Unlock()

	// Fail all active turns.
	c.turnsMu.Lock()
	for tid, sub := range c.turns {
		delete(c.turns, tid)
		sub.emit(types.Event{
			Kind:      types.EventError,
			SessionID: tid,
			Err:       errors.New("codex app-server exited unexpectedly"),
		})
		sub.closeEvents()
	}
	c.turnsMu.Unlock()

	c.waitProcess()
}

func (c *codexClient) handleServerRequest(env rpcEnvelope) {
	idCopy := append(json.RawMessage(nil), (*env.ID)...)
	paramsCopy := append(json.RawMessage(nil), env.Params...)

	switch env.Method {
	case "item/commandExecution/requestApproval",
		"item/fileChange/requestApproval",
		"item/permissions/requestApproval",
		"mcpServer/elicitation/request":
		go c.resolveApprovalRequest(idCopy, env.Method, paramsCopy)
		return
	default:
		_ = c.writeJSON(map[string]any{
			"jsonrpc": "2.0",
			"id":      idCopy,
			"error": map[string]any{
				"code":    -32601,
				"message": "unsupported server request in bridge: " + env.Method,
			},
		})
	}
}

func (c *codexClient) resolveApprovalRequest(reqID json.RawMessage, method string, rawParams json.RawMessage) {
	var p struct {
		ThreadID    string `json:"threadId"`
		Command     string `json:"command"`
		Reason      string `json:"reason"`
		Cwd         string `json:"cwd"`
		Description string `json:"description"`
		Message     string `json:"message"`
		ServerName  string `json:"serverName"`
	}
	_ = json.Unmarshal(rawParams, &p)

	sub := c.getTurn(p.ThreadID)
	decisionStr := "decline"
	if sub != nil && sub.onApproval != nil {
		sub.touch()
		toolName := method
		summary := strings.TrimSpace(p.Command)
		switch method {
		case "item/commandExecution/requestApproval":
			toolName = "commandExecution"
			if summary == "" {
				summary = strings.TrimSpace(p.Description)
			}
		case "item/fileChange/requestApproval":
			toolName = "fileChange"
			if summary == "" {
				summary = strings.TrimSpace(p.Reason)
			}
		case "item/permissions/requestApproval":
			toolName = "permissions"
			summary = strings.TrimSpace(p.Reason)
		case "mcpServer/elicitation/request":
			toolName = "mcp:" + p.ServerName
			summary = strings.TrimSpace(p.Message)
		}
		if summary == "" {
			summary = string(rawParams)
		}
		dec, err := sub.onApproval(sub.ctx, ApprovalRequest{
			ToolName: toolName,
			Summary:  summary,
			RawInput: string(rawParams),
		})
		sub.touch()
		if err == nil && dec.Allow {
			decisionStr = "accept"
		}
	}

	var result any
	if method == "mcpServer/elicitation/request" {
		action := "decline"
		if decisionStr == "accept" {
			action = "accept"
		}
		result = map[string]any{"action": action}
	} else {
		result = map[string]any{"decision": decisionStr}
	}

	_ = c.writeJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      reqID,
		"result":  result,
	})
}

func (c *codexClient) handleNotification(method string, raw json.RawMessage) {
	switch method {
	case "item/agentMessage/delta":
		var n struct {
			ThreadID string `json:"threadId"`
			TurnID   string `json:"turnId"`
			Delta    string `json:"delta"`
		}
		if json.Unmarshal(raw, &n) == nil && n.Delta != "" {
			if sub := c.getTurn(n.ThreadID); sub != nil {
				sub.mu.Lock()
				sub.deltaBuf.WriteString(n.Delta)
				sub.mu.Unlock()
				sub.emit(types.Event{
					Kind:      types.EventDelta,
					Text:      n.Delta,
					SessionID: n.ThreadID,
					TurnID:    n.TurnID,
				})
			}
		}

	case "item/started":
		var n struct {
			ThreadID string          `json:"threadId"`
			TurnID   string          `json:"turnId"`
			Item     json.RawMessage `json:"item"`
		}
		if json.Unmarshal(raw, &n) == nil {
			if sub := c.getTurn(n.ThreadID); sub != nil {
				if name, state := summarizeThreadItem(n.Item, "start"); name != "" {
					sub.emit(types.Event{
						Kind:      types.EventTool,
						ToolName:  name,
						ToolState: state,
						SessionID: n.ThreadID,
						TurnID:    n.TurnID,
					})
				} else {
					sub.touch()
				}
			}
		}

	case "item/completed":
		var n struct {
			ThreadID string          `json:"threadId"`
			TurnID   string          `json:"turnId"`
			Item     json.RawMessage `json:"item"`
		}
		if json.Unmarshal(raw, &n) == nil {
			if sub := c.getTurn(n.ThreadID); sub != nil {
				var base struct {
					Type  string `json:"type"`
					Phase string `json:"phase"`
					Text  string `json:"text"`
				}
				if json.Unmarshal(n.Item, &base) == nil && base.Type == "agentMessage" {
					if base.Text != "" {
						sub.mu.Lock()
						sub.lastAgentText = base.Text
						if base.Phase == "final_answer" {
							sub.finalAnswerText = base.Text
						}
						sub.mu.Unlock()
					}
					sub.touch()
					return
				}
				if name, state := summarizeThreadItem(n.Item, "done"); name != "" {
					sub.emit(types.Event{
						Kind:      types.EventTool,
						ToolName:  name,
						ToolState: state,
						SessionID: n.ThreadID,
						TurnID:    n.TurnID,
					})
				} else {
					sub.touch()
				}
			}
		}

	case "thread/tokenUsage/updated":
		var n struct {
			ThreadID   string `json:"threadId"`
			TurnID     string `json:"turnId"`
			TokenUsage struct {
				ModelContextWindow *int64 `json:"modelContextWindow"`
				Last               struct {
					InputTokens       int64 `json:"inputTokens"`
					OutputTokens      int64 `json:"outputTokens"`
					CachedInputTokens int64 `json:"cachedInputTokens"`
				} `json:"last"`
			} `json:"tokenUsage"`
		}
		if json.Unmarshal(raw, &n) == nil {
			if sub := c.getTurn(n.ThreadID); sub != nil {
				u := &types.Usage{
					InputTokens:  n.TokenUsage.Last.InputTokens,
					OutputTokens: n.TokenUsage.Last.OutputTokens,
					CachedTokens: n.TokenUsage.Last.CachedInputTokens,
				}
				if n.TokenUsage.ModelContextWindow != nil {
					u.ModelContextWindow = *n.TokenUsage.ModelContextWindow
				}
				sub.emit(types.Event{
					Kind:      types.EventUsage,
					SessionID: n.ThreadID,
					TurnID:    n.TurnID,
					Usage:     u,
				})
			}
		}

	case "error":
		var n struct {
			ThreadID  string `json:"threadId"`
			WillRetry bool   `json:"willRetry"`
			Error     struct {
				Message string `json:"message"`
			} `json:"error"`
		}
		if json.Unmarshal(raw, &n) == nil && !n.WillRetry && n.Error.Message != "" {
			if sub := c.getTurn(n.ThreadID); sub != nil {
				sub.mu.Lock()
				sub.lastNonRetryEr = n.Error.Message
				sub.mu.Unlock()
			}
		}

	case "turn/completed":
		var n struct {
			ThreadID string `json:"threadId"`
			Turn     struct {
				ID     string `json:"id"`
				Status string `json:"status"`
				Error  *struct {
					Message string `json:"message"`
				} `json:"error"`
			} `json:"turn"`
		}
		if json.Unmarshal(raw, &n) == nil {
			sub := c.getTurn(n.ThreadID)
			if sub == nil {
				return
			}
			c.unregisterTurn(n.ThreadID, sub)

			sub.mu.Lock()
			finalText := strings.TrimSpace(sub.finalAnswerText)
			if finalText == "" {
				finalText = strings.TrimSpace(sub.lastAgentText)
			}
			if finalText == "" {
				finalText = strings.TrimSpace(sub.deltaBuf.String())
			}
			fallbackErr := sub.lastNonRetryEr
			sub.mu.Unlock()

			switch n.Turn.Status {
			case "interrupted":
				sub.emit(types.Event{
					Kind:      types.EventError,
					SessionID: n.ThreadID,
					TurnID:    n.Turn.ID,
					Text:      finalText,
					Err:       errors.New("已中断当前任务"),
				})
			case "failed":
				msg := fallbackErr
				if n.Turn.Error != nil && n.Turn.Error.Message != "" {
					msg = n.Turn.Error.Message
				}
				if msg == "" {
					msg = "codex turn failed"
				}
				sub.emit(types.Event{
					Kind:      types.EventError,
					SessionID: n.ThreadID,
					TurnID:    n.Turn.ID,
					Text:      finalText,
					Err:       errors.New(msg),
				})
			default:
				sub.emit(types.Event{
					Kind:      types.EventDone,
					SessionID: n.ThreadID,
					TurnID:    n.Turn.ID,
					Text:      finalText,
				})
			}
			sub.closeEvents()
			if sub.ephemeral {
				c.cleanupEphemeralThread(n.ThreadID)
			}
		}

	default:
		// Any other thread-scoped notification (reasoning delta, command output delta, etc.) keeps idle timer fresh.
		var probe struct {
			ThreadID string `json:"threadId"`
		}
		if json.Unmarshal(raw, &probe) == nil && probe.ThreadID != "" {
			if sub := c.getTurn(probe.ThreadID); sub != nil {
				sub.touch()
			}
		}
	}
}

func summarizeThreadItem(raw json.RawMessage, state string) (string, string) {
	var item struct {
		Type    string `json:"type"`
		Command string `json:"command"`
		Server  string `json:"server"`
		Tool    string `json:"tool"`
		Query   string `json:"query"`
	}
	if json.Unmarshal(raw, &item) != nil {
		return "", ""
	}
	switch item.Type {
	case "commandExecution":
		cmd := strings.TrimSpace(item.Command)
		if cmd == "" {
			return "执行命令", state
		}
		// Keep summary compact & safe (never dump long SQL/secrets).
		if idx := strings.IndexByte(cmd, '\n'); idx >= 0 {
			cmd = cmd[:idx]
		}
		if len(cmd) > 64 {
			cmd = cmd[:64] + "…"
		}
		return "运行 `" + cmd + "`", state
	case "fileChange":
		return "修改文件", state
	case "mcpToolCall":
		label := strings.Trim(item.Server+"."+item.Tool, ".")
		if label == "" {
			label = "MCP 工具"
		}
		return "调用 " + label, state
	case "webSearch":
		return "网页检索", state
	case "contextCompaction":
		return "自动压缩上下文", "info"
	default:
		return "", ""
	}
}

// Helper for doctor command to verify codex binary availability.
func CheckBinary(bin string) (string, error) {
	p, err := exec.LookPath(bin)
	if err != nil {
		return "", err
	}
	if _, err := os.Stat(p); err != nil {
		return "", err
	}
	return p, nil
}
