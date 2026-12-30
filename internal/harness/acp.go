package harness

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	acp "github.com/coder/acp-go-sdk"
	"github.com/52llm/cc-bridge/internal/config"
	"github.com/52llm/cc-bridge/internal/types"
)

// ACPRunner adapts any Agent Client Protocol (ACP) compliant CLI harness
// (such as Qoder, OpenCode, Gemini CLI, etc.) using the official acp-go-sdk.
type ACPRunner struct {
	cfg     config.ACPConfig
	baseEnv map[string]string

	mu     sync.Mutex
	client *acpSessionClient
	closed bool
}

func NewACPRunner(cfg config.ACPConfig, baseEnv map[string]string) *ACPRunner {
	return &ACPRunner{
		cfg:     cfg,
		baseEnv: baseEnv,
	}
}

func (r *ACPRunner) Name() string { return r.cfg.Name }

func (r *ACPRunner) Capabilities() Capabilities {
	return Capabilities{
		Steer:           false,
		Approval:        true,
		ReasoningStream: false,
		ToolStream:      true,
		Resume:          true,
	}
}

func (r *ACPRunner) Close() error {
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

func (r *ACPRunner) getOrStartClient(ctx context.Context, workDir string, reqEnv map[string]string) (*acpSessionClient, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, errors.New("acp runner is closed")
	}
	if r.client != nil && r.client.isAlive() {
		return r.client, nil
	}
	merged := map[string]string{}
	for k, v := range r.baseEnv {
		merged[k] = v
	}
	for k, v := range r.cfg.Env {
		merged[k] = v
	}
	for k, v := range reqEnv {
		merged[k] = v
	}
	c, err := startACPSessionClient(ctx, r.cfg.Name, r.cfg.Command, workDir, merged)
	if err != nil {
		return nil, err
	}
	r.client = c
	return c, nil
}

func (r *ACPRunner) StartTurn(ctx context.Context, req TurnReq) (*TurnHandle, error) {
	client, err := r.getOrStartClient(ctx, req.WorkDir, req.Env)
	if err != nil {
		return nil, fmt.Errorf("start acp %s: %w", r.cfg.Name, err)
	}

	var mcpServers []acp.McpServer
	if client.supportsHTTPMCP {
		mcpServers = buildACPMCPServers(req.MCPBridge)
	} else {
		mcpServers = []acp.McpServer{}
	}

	var sessionID acp.SessionId
	if req.SessionID != "" {
		sid := acp.SessionId(req.SessionID)
		if client.hasLoadedSession(req.SessionID) {
			sessionID = sid
		} else {
			if _, err := client.conn.LoadSession(ctx, acp.LoadSessionRequest{
				SessionId:  sid,
				Cwd:        req.WorkDir,
				McpServers: mcpServers,
			}); err != nil {
				return nil, fmt.Errorf("%w: %v", ErrSessionResumeFail, err)
			}
			sessionID = sid
			client.markLoadedSession(req.SessionID)
		}
	} else {
		resp, err := client.conn.NewSession(ctx, acp.NewSessionRequest{
			Cwd:        req.WorkDir,
			McpServers: mcpServers,
		})
		if err != nil {
			return nil, fmt.Errorf("acp session/new: %w", err)
		}
		if strings.TrimSpace(string(resp.SessionId)) == "" {
			return nil, errors.New("acp session/new returned empty sessionId")
		}
		sessionID = resp.SessionId
		client.markLoadedSession(string(sessionID))
	}

	promptText := req.Prompt
	if len(req.Images) > 0 {
		var b strings.Builder
		b.WriteString(promptText)
		b.WriteString("\n\n[用户附带图片路径]\n")
		for _, img := range req.Images {
			b.WriteString("- ")
			b.WriteString(img)
			b.WriteByte('\n')
		}
		promptText = b.String()
	}

	sidStr := string(sessionID)
	sub := client.registerTurn(ctx, sidStr, req.Mode, req.OnApproval)

	idleTimeout := req.IdleTimeout
	if idleTimeout <= 0 {
		idleTimeout = 5 * time.Minute
	}
	maxTimeout := req.MaxTimeout
	if maxTimeout <= 0 {
		maxTimeout = 30 * time.Minute
	}

	promptCtx, promptCancel := context.WithTimeout(ctx, maxTimeout)

	// Watchdog for idle timeout & parent cancellation
	go func() {
		idleTimer := time.NewTimer(idleTimeout)
		defer idleTimer.Stop()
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
				_ = client.conn.Cancel(context.Background(), acp.CancelNotification{SessionId: sessionID})
				promptCancel()
				if client.unregisterTurn(sidStr, sub) {
					sub.finish(types.Event{
						Kind:      types.EventError,
						SessionID: sidStr,
						Err:       fmt.Errorf("acp %s turn idle timeout (%s)", r.cfg.Name, idleTimeout),
					})
				}
				return
			case <-ctx.Done():
				_ = client.conn.Cancel(context.Background(), acp.CancelNotification{SessionId: sessionID})
				promptCancel()
				if client.unregisterTurn(sidStr, sub) {
					sub.finish(types.Event{
						Kind:      types.EventError,
						SessionID: sidStr,
						Err:       ctx.Err(),
					})
				}
				return
			}
		}
	}()

	// Execute session/prompt via official SDK asynchronously
	go func() {
		defer promptCancel()
		resp, err := client.conn.Prompt(promptCtx, acp.PromptRequest{
			SessionId: sessionID,
			Prompt:    []acp.ContentBlock{acp.TextBlock(promptText)},
		})
		if !client.unregisterTurn(sidStr, sub) {
			return
		}
		if err != nil {
			sub.finish(types.Event{
				Kind:      types.EventError,
				SessionID: sidStr,
				Text:      sub.accumulatedText(),
				Err:       err,
			})
			return
		}
		if resp.StopReason == acp.StopReasonCancelled {
			sub.finish(types.Event{
				Kind:      types.EventError,
				SessionID: sidStr,
				Text:      sub.accumulatedText(),
				Err:       errors.New("已中断当前任务"),
			})
			return
		}
		sub.finish(types.Event{
			Kind:      types.EventDone,
			SessionID: sidStr,
			Text:      strings.TrimSpace(sub.accumulatedText()),
		})
	}()

	return &TurnHandle{
		Events: sub.events,
		SessionIDFn: func() string {
			return sidStr
		},
		CancelFunc: func(_ context.Context) error {
			_ = client.conn.Cancel(context.Background(), acp.CancelNotification{SessionId: sessionID})
			promptCancel()
			if client.unregisterTurn(sidStr, sub) {
				sub.finish(types.Event{
					Kind:      types.EventError,
					SessionID: sidStr,
					Text:      sub.accumulatedText(),
					Err:       errors.New("已中断当前任务"),
				})
			}
			return nil
		},
	}, nil
}

func buildACPMCPServers(mcp *MCPBridgeEndpoint) []acp.McpServer {
	if mcp == nil || strings.TrimSpace(mcp.URL) == "" {
		return []acp.McpServer{}
	}
	headers := make([]acp.HttpHeader, 0, 3)
	if mcp.BearerToken != "" {
		headers = append(headers, acp.HttpHeader{Name: "Authorization", Value: "Bearer " + mcp.BearerToken})
	}
	if mcp.SessionKey != "" {
		headers = append(headers, acp.HttpHeader{Name: "X-CC-Bridge-Session-Key", Value: mcp.SessionKey})
	}
	if mcp.Workspace != "" {
		headers = append(headers, acp.HttpHeader{Name: "X-CC-Bridge-Workspace", Value: mcp.Workspace})
	}
	return []acp.McpServer{
		{
			Http: &acp.McpServerHttpInline{
				Type:    "http",
				Name:    "cc_bridge",
				Url:     mcp.URL,
				Headers: headers,
			},
		},
	}
}

type acpTurn struct {
	ctx        context.Context
	sessionID  string
	mode       types.AccessMode
	onApproval ApprovalFunc
	events     chan types.Event
	activityCh chan struct{}
	doneCh     chan struct{}

	mu      sync.Mutex
	closed  bool
	textBuf strings.Builder
}

func newACPTurn(ctx context.Context, sessionID string, mode types.AccessMode, onApproval ApprovalFunc) *acpTurn {
	return &acpTurn{
		ctx:        ctx,
		sessionID:  sessionID,
		mode:       mode,
		onApproval: onApproval,
		events:     make(chan types.Event, 128),
		activityCh: make(chan struct{}, 1),
		doneCh:     make(chan struct{}),
	}
}

func (t *acpTurn) touch() {
	select {
	case t.activityCh <- struct{}{}:
	default:
	}
}

func (t *acpTurn) appendText(s string) {
	t.mu.Lock()
	t.textBuf.WriteString(s)
	t.mu.Unlock()
}

func (t *acpTurn) accumulatedText() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.textBuf.String()
}

func (t *acpTurn) emit(ev types.Event) {
	t.mu.Lock()
	closed := t.closed
	t.mu.Unlock()
	if closed {
		return
	}
	t.touch()
	select {
	case t.events <- ev:
	case <-t.doneCh:
	}
}

func (t *acpTurn) finish(ev types.Event) {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	t.closed = true
	t.mu.Unlock()
	t.events <- ev
	close(t.doneCh)
	close(t.events)
}

type acpSessionClient struct {
	name            string
	cmd             *exec.Cmd
	stdin           io.WriteCloser
	conn            *acp.ClientSideConnection
	supportsHTTPMCP bool

	turnsMu sync.Mutex
	turns   map[string]*acpTurn

	loadedMu sync.Mutex
	loaded   map[string]struct{}

	alive    atomic.Bool
	waitOnce sync.Once
}

var _ acp.Client = (*acpSessionClient)(nil)

func startACPSessionClient(ctx context.Context, name string, command []string, workDir string, extraEnv map[string]string) (*acpSessionClient, error) {
	if len(command) == 0 {
		return nil, errors.New("acp command is empty")
	}
	cmd := NewCommand(BuildEnv(extraEnv), workDir, command[0], command[1:]...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("acp stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("acp stdout pipe: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, fmt.Errorf("acp stderr pipe: %w", err)
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start acp command %q: %w", command[0], err)
	}

	c := &acpSessionClient{
		name:   name,
		cmd:    cmd,
		stdin:  stdin,
		turns:  make(map[string]*acpTurn),
		loaded: make(map[string]struct{}),
	}
	c.conn = acp.NewClientSideConnection(c, stdin, stdout)
	c.conn.SetLogger(slog.Default())
	c.alive.Store(true)

	go func() {
		sc := bufio.NewScanner(stderr)
		for sc.Scan() {
			log.Printf("[acp:%s stderr] %s", name, sc.Text())
		}
	}()
	go c.watchDone()

	initCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	initResp, err := c.conn.Initialize(initCtx, acp.InitializeRequest{
		ProtocolVersion: acp.ProtocolVersionNumber,
		ClientInfo: &acp.Implementation{
			Name:    "cc-bridge",
			Version: "2.0.0",
		},
	})
	if err != nil {
		c.close()
		return nil, fmt.Errorf("acp initialize: %w", err)
	}
	c.supportsHTTPMCP = initResp.AgentCapabilities.McpCapabilities.Http
	return c, nil
}

func (c *acpSessionClient) watchDone() {
	<-c.conn.Done()
	c.alive.Store(false)
	c.turnsMu.Lock()
	for sid, t := range c.turns {
		delete(c.turns, sid)
		t.finish(types.Event{
			Kind:      types.EventError,
			SessionID: sid,
			Err:       fmt.Errorf("acp %s process exited unexpectedly", c.name),
		})
	}
	c.turnsMu.Unlock()
	c.waitOnce.Do(func() {
		if c.cmd != nil {
			_ = c.cmd.Wait()
		}
	})
}

func (c *acpSessionClient) isAlive() bool { return c != nil && c.alive.Load() }

func (c *acpSessionClient) hasLoadedSession(sid string) bool {
	c.loadedMu.Lock()
	defer c.loadedMu.Unlock()
	_, ok := c.loaded[sid]
	return ok
}

func (c *acpSessionClient) markLoadedSession(sid string) {
	c.loadedMu.Lock()
	c.loaded[sid] = struct{}{}
	c.loadedMu.Unlock()
}

func (c *acpSessionClient) close() {
	if c == nil {
		return
	}
	c.alive.Store(false)
	if c.stdin != nil {
		_ = c.stdin.Close()
	}
	KillProcessGroup(c.cmd)
	c.waitOnce.Do(func() {
		if c.cmd != nil {
			_ = c.cmd.Wait()
		}
	})
}

func (c *acpSessionClient) registerTurn(ctx context.Context, sid string, mode types.AccessMode, onApproval ApprovalFunc) *acpTurn {
	t := newACPTurn(ctx, sid, mode, onApproval)
	c.turnsMu.Lock()
	c.turns[sid] = t
	c.turnsMu.Unlock()
	return t
}

func (c *acpSessionClient) unregisterTurn(sid string, target *acpTurn) bool {
	c.turnsMu.Lock()
	defer c.turnsMu.Unlock()
	if cur, ok := c.turns[sid]; ok && cur == target {
		delete(c.turns, sid)
		return true
	}
	return false
}

func (c *acpSessionClient) getTurn(sid string) *acpTurn {
	c.turnsMu.Lock()
	defer c.turnsMu.Unlock()
	return c.turns[sid]
}

// --- acp.Client implementation ---

func (c *acpSessionClient) SessionUpdate(_ context.Context, params acp.SessionNotification) error {
	sid := string(params.SessionId)
	sub := c.getTurn(sid)
	if sub == nil {
		return nil
	}
	u := params.Update
	switch {
	case u.AgentMessageChunk != nil:
		if u.AgentMessageChunk.Content.Text != nil && u.AgentMessageChunk.Content.Text.Text != "" {
			txt := u.AgentMessageChunk.Content.Text.Text
			sub.appendText(txt)
			sub.emit(types.Event{Kind: types.EventDelta, Text: txt, SessionID: sid})
		}
	case u.ToolCall != nil:
		if name := strings.TrimSpace(u.ToolCall.Title); name != "" {
			sub.emit(types.Event{Kind: types.EventTool, ToolName: name, ToolState: "start", SessionID: sid})
		}
	case u.ToolCallUpdate != nil:
		if st, ok := u.ToolCallUpdate.Status.Value(); ok && (st == acp.ToolCallStatusCompleted || st == acp.ToolCallStatusFailed) {
			name := "tool"
			if t, ok := u.ToolCallUpdate.Title.Value(); ok && strings.TrimSpace(t) != "" {
				name = strings.TrimSpace(t)
			}
			sub.emit(types.Event{Kind: types.EventTool, ToolName: name, ToolState: "done", SessionID: sid})
		}
	}
	return nil
}

func (c *acpSessionClient) RequestPermission(ctx context.Context, params acp.RequestPermissionRequest) (acp.RequestPermissionResponse, error) {
	sid := string(params.SessionId)
	sub := c.getTurn(sid)
	allow := true

	if sub != nil && sub.mode != types.ModeFull && sub.onApproval != nil {
		sub.touch()
		tool := "tool"
		if t, ok := params.ToolCall.Title.Value(); ok && strings.TrimSpace(t) != "" {
			tool = strings.TrimSpace(t)
		} else if k, ok := params.ToolCall.Kind.Value(); ok && string(k) != "" {
			tool = string(k)
		}
		raw, _ := json.Marshal(params.ToolCall)
		reqCtx := sub.ctx
		if reqCtx == nil {
			reqCtx = ctx
		}
		dec, err := sub.onApproval(reqCtx, ApprovalRequest{
			ToolName: tool,
			Summary:  string(raw),
			RawInput: string(raw),
		})
		sub.touch()
		if err != nil || !dec.Allow {
			allow = false
		}
	}

	var selectedID acp.PermissionOptionId
	for _, opt := range params.Options {
		if allow && (opt.Kind == acp.PermissionOptionKindAllowOnce || opt.Kind == acp.PermissionOptionKindAllowAlways) {
			selectedID = opt.OptionId
			break
		}
		if !allow && (opt.Kind == acp.PermissionOptionKindRejectOnce || opt.Kind == acp.PermissionOptionKindRejectAlways) {
			selectedID = opt.OptionId
			break
		}
	}
	if selectedID == "" {
		return acp.RequestPermissionResponse{
			Outcome: acp.RequestPermissionOutcome{Cancelled: &acp.RequestPermissionOutcomeCancelled{}},
		}, nil
	}
	return acp.RequestPermissionResponse{
		Outcome: acp.RequestPermissionOutcome{
			Selected: &acp.RequestPermissionOutcomeSelected{OptionId: selectedID},
		},
	}, nil
}

func (c *acpSessionClient) ReadTextFile(_ context.Context, _ acp.ReadTextFileRequest) (acp.ReadTextFileResponse, error) {
	return acp.ReadTextFileResponse{}, acp.NewMethodNotFound(acp.ClientMethodFsReadTextFile)
}

func (c *acpSessionClient) WriteTextFile(_ context.Context, _ acp.WriteTextFileRequest) (acp.WriteTextFileResponse, error) {
	return acp.WriteTextFileResponse{}, acp.NewMethodNotFound(acp.ClientMethodFsWriteTextFile)
}

func (c *acpSessionClient) CreateTerminal(_ context.Context, _ acp.CreateTerminalRequest) (acp.CreateTerminalResponse, error) {
	return acp.CreateTerminalResponse{}, acp.NewMethodNotFound(acp.ClientMethodTerminalCreate)
}

func (c *acpSessionClient) KillTerminal(_ context.Context, _ acp.KillTerminalRequest) (acp.KillTerminalResponse, error) {
	return acp.KillTerminalResponse{}, acp.NewMethodNotFound(acp.ClientMethodTerminalKill)
}

func (c *acpSessionClient) TerminalOutput(_ context.Context, _ acp.TerminalOutputRequest) (acp.TerminalOutputResponse, error) {
	return acp.TerminalOutputResponse{}, acp.NewMethodNotFound(acp.ClientMethodTerminalOutput)
}

func (c *acpSessionClient) ReleaseTerminal(_ context.Context, _ acp.ReleaseTerminalRequest) (acp.ReleaseTerminalResponse, error) {
	return acp.ReleaseTerminalResponse{}, acp.NewMethodNotFound(acp.ClientMethodTerminalRelease)
}

func (c *acpSessionClient) WaitForTerminalExit(_ context.Context, _ acp.WaitForTerminalExitRequest) (acp.WaitForTerminalExitResponse, error) {
	return acp.WaitForTerminalExitResponse{}, acp.NewMethodNotFound(acp.ClientMethodTerminalWaitForExit)
}

func (c *acpSessionClient) CreateElicitation(_ context.Context, _ acp.CreateElicitationRequest) (acp.CreateElicitationResponse, error) {
	return acp.CreateElicitationResponse{}, acp.NewMethodNotFound(acp.ClientMethodElicitationCreate)
}

func (c *acpSessionClient) CompleteElicitation(_ context.Context, _ acp.CompleteElicitationNotification) error {
	return nil
}
