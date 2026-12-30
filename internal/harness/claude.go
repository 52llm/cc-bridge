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
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/52llm/cc-bridge/internal/config"
	"github.com/52llm/cc-bridge/internal/types"
)

// ClaudeRunner manages persistent bidirectional Claude Code processes using
// --input-format stream-json --output-format stream-json --permission-prompt-tool stdio.
type ClaudeRunner struct {
	cfg     config.ClaudeConfig
	baseEnv map[string]string

	mu       sync.Mutex
	sessions map[string]*claudeProc // poolKey -> live persistent process
	closed   bool
}

func NewClaudeRunner(cfg config.ClaudeConfig, baseEnv map[string]string) *ClaudeRunner {
	return &ClaudeRunner{
		cfg:      cfg,
		baseEnv:  baseEnv,
		sessions: make(map[string]*claudeProc),
	}
}

func (r *ClaudeRunner) Name() string { return "claude" }

func (r *ClaudeRunner) Capabilities() Capabilities {
	return Capabilities{
		Steer:           false,
		Approval:        true,
		ReasoningStream: false,
		ToolStream:      true,
		Resume:          true,
	}
}

func (r *ClaudeRunner) Close() error {
	r.mu.Lock()
	r.closed = true
	procs := make([]*claudeProc, 0, len(r.sessions))
	for k, p := range r.sessions {
		procs = append(procs, p)
		delete(r.sessions, k)
	}
	r.mu.Unlock()

	for _, p := range procs {
		p.close()
	}
	return nil
}

type claudeTurn struct {
	ctx        context.Context
	mode       types.AccessMode
	onApproval ApprovalFunc
	events     chan types.Event
	activityCh chan struct{}
	doneCh     chan struct{}

	mu              sync.Mutex
	closed          bool
	textBuf         strings.Builder
	finalResultText string
}

func newClaudeTurn(ctx context.Context, mode types.AccessMode, onApproval ApprovalFunc) *claudeTurn {
	return &claudeTurn{
		ctx:        ctx,
		mode:       mode,
		onApproval: onApproval,
		events:     make(chan types.Event, 128),
		activityCh: make(chan struct{}, 1),
		doneCh:     make(chan struct{}),
	}
}

func (t *claudeTurn) touch() {
	select {
	case t.activityCh <- struct{}{}:
	default:
	}
}

func (t *claudeTurn) emit(ev types.Event) {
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

func (t *claudeTurn) finish(ev types.Event) {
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

type claudeProc struct {
	cmd         *exec.Cmd
	stdin       io.WriteCloser
	writeMu     sync.Mutex
	mcpTmpFile  string
	cleanupOnce sync.Once
	poolKey     atomic.Value // stores string
	runner      *ClaudeRunner

	sessionID atomic.Value // stores string
	alive     atomic.Bool
	waitOnce  sync.Once
	ctrlSeq   atomic.Int64

	stderrMu  sync.Mutex
	stderrBuf strings.Builder

	turnMu     sync.Mutex
	activeTurn *claudeTurn
}

func (p *claudeProc) getPoolKey() string {
	if v, ok := p.poolKey.Load().(string); ok {
		return v
	}
	return ""
}

func (p *claudeProc) setPoolKey(k string) {
	if k != "" {
		p.poolKey.Store(k)
	}
}

func (p *claudeProc) cleanupTempFile() {
	p.cleanupOnce.Do(func() {
		if p.mcpTmpFile != "" {
			_ = os.Remove(p.mcpTmpFile)
		}
	})
}

func (p *claudeProc) getSessionID() string {
	if v, ok := p.sessionID.Load().(string); ok {
		return v
	}
	return ""
}

func (p *claudeProc) setSessionID(sid string) {
	if sid != "" {
		p.sessionID.Store(sid)
	}
}

func (p *claudeProc) writeJSON(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	b = append(b, '\n')
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	_, err = p.stdin.Write(b)
	return err
}

func (p *claudeProc) close() {
	if p == nil {
		return
	}
	p.alive.Store(false)
	if p.stdin != nil {
		_ = p.stdin.Close()
	}
	KillProcessGroup(p.cmd)
	p.waitOnce.Do(func() {
		if p.cmd != nil {
			_ = p.cmd.Wait()
		}
	})
	p.cleanupTempFile()
}

func (p *claudeProc) readLoop(stdout io.Reader) {
	defer p.handleEOF()

	sc := bufio.NewScanner(stdout)
	sc.Buffer(make([]byte, 0, 256*1024), 16*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var raw map[string]any
		if json.Unmarshal([]byte(line), &raw) != nil {
			continue
		}
		if sid, ok := raw["session_id"].(string); ok && sid != "" {
			p.setSessionID(sid)
		}

		typ, _ := raw["type"].(string)
		switch typ {
		case "control_request":
			go p.handleControlRequest(raw)
		case "assistant":
			p.turnMu.Lock()
			turn := p.activeTurn
			p.turnMu.Unlock()
			if turn == nil {
				continue
			}
			turn.touch()
			if msg, ok := raw["message"].(map[string]any); ok {
				if content, ok := msg["content"].([]any); ok {
					for _, item := range content {
						blk, ok := item.(map[string]any)
						if !ok {
							continue
						}
						btype, _ := blk["type"].(string)
						switch btype {
						case "text":
							if txt, _ := blk["text"].(string); txt != "" {
								turn.mu.Lock()
								turn.textBuf.WriteString(txt)
								turn.mu.Unlock()
								turn.emit(types.Event{Kind: types.EventDelta, Text: txt, SessionID: p.getSessionID()})
							}
						case "tool_use":
							if name, _ := blk["name"].(string); name != "" {
								turn.emit(types.Event{Kind: types.EventTool, ToolName: name, ToolState: "start", SessionID: p.getSessionID()})
							}
						}
					}
				}
			}
		case "result":
			p.turnMu.Lock()
			turn := p.activeTurn
			p.activeTurn = nil
			p.turnMu.Unlock()
			if turn == nil {
				continue
			}
			if resStr, _ := raw["result"].(string); resStr != "" {
				turn.mu.Lock()
				turn.finalResultText = resStr
				turn.mu.Unlock()
			}
			if uMap, ok := raw["usage"].(map[string]any); ok {
				u := &types.Usage{
					InputTokens:  toInt64(uMap["input_tokens"]),
					OutputTokens: toInt64(uMap["output_tokens"]),
					CachedTokens: toInt64(uMap["cache_read_input_tokens"]),
				}
				turn.emit(types.Event{Kind: types.EventUsage, Usage: u, SessionID: p.getSessionID()})
			}
			if isErr, _ := raw["is_error"].(bool); isErr {
				turn.mu.Lock()
				errText := turn.finalResultText
				turn.mu.Unlock()
				if errText == "" {
					errText = "claude returned error result"
				}
				turn.finish(types.Event{Kind: types.EventError, SessionID: p.getSessionID(), Err: errors.New(errText)})
			} else {
				turn.mu.Lock()
				final := strings.TrimSpace(turn.finalResultText)
				if final == "" {
					final = strings.TrimSpace(turn.textBuf.String())
				}
				turn.mu.Unlock()
				turn.finish(types.Event{Kind: types.EventDone, SessionID: p.getSessionID(), Text: final})
			}
		}
	}
}

func (p *claudeProc) handleControlRequest(raw map[string]any) {
	reqID, _ := raw["request_id"].(string)
	reqBody, _ := raw["request"].(map[string]any)
	subtype, _ := reqBody["subtype"].(string)

	if subtype != "can_use_tool" {
		_ = p.writeJSON(map[string]any{
			"type": "control_response",
			"response": map[string]any{
				"subtype":    "success",
				"request_id": reqID,
				"response":   map[string]any{},
			},
		})
		return
	}

	toolName, _ := reqBody["tool_name"].(string)
	inputObj := reqBody["input"]
	inputJSON, _ := json.Marshal(inputObj)

	p.turnMu.Lock()
	turn := p.activeTurn
	p.turnMu.Unlock()

	allow := true
	denyMsg := "denied by user"
	if turn != nil && turn.mode != types.ModeFull && turn.onApproval != nil {
		turn.touch()
		dec, err := turn.onApproval(turn.ctx, ApprovalRequest{
			ID:       reqID,
			ToolName: toolName,
			Summary:  string(inputJSON),
			RawInput: string(inputJSON),
		})
		turn.touch()
		if err != nil || !dec.Allow {
			allow = false
			if dec.Reason != "" {
				denyMsg = dec.Reason
			}
		}
	}

	var permResp map[string]any
	if allow {
		permResp = map[string]any{
			"behavior":     "allow",
			"updatedInput": inputObj,
		}
	} else {
		permResp = map[string]any{
			"behavior": "deny",
			"message":  denyMsg,
		}
	}

	_ = p.writeJSON(map[string]any{
		"type": "control_response",
		"response": map[string]any{
			"subtype":    "success",
			"request_id": reqID,
			"response":   permResp,
		},
	})
}

func (p *claudeProc) handleEOF() {
	p.alive.Store(false)
	if p.runner != nil {
		if pk := p.getPoolKey(); pk != "" {
			p.runner.evictProc(pk, p)
		}
	}
	p.waitOnce.Do(func() {
		if p.cmd != nil {
			_ = p.cmd.Wait()
		}
	})
	p.cleanupTempFile()

	p.turnMu.Lock()
	turn := p.activeTurn
	p.activeTurn = nil
	p.turnMu.Unlock()
	if turn == nil {
		return
	}
	p.stderrMu.Lock()
	errMsg := strings.TrimSpace(p.stderrBuf.String())
	p.stderrMu.Unlock()
	if errMsg != "" && (strings.Contains(strings.ToLower(errMsg), "session") || strings.Contains(strings.ToLower(errMsg), "resume")) {
		turn.finish(types.Event{Kind: types.EventError, Err: fmt.Errorf("%w: %s", ErrSessionResumeFail, errMsg)})
		return
	}
	if errMsg == "" {
		errMsg = "claude stream-json process exited unexpectedly"
	}
	turn.finish(types.Event{Kind: types.EventError, SessionID: p.getSessionID(), Err: errors.New(errMsg)})
}

func (r *ClaudeRunner) evictProc(key string, target *claudeProc) {
	r.mu.Lock()
	if cur, ok := r.sessions[key]; ok && cur == target {
		delete(r.sessions, key)
	}
	r.mu.Unlock()
}

func writeClaudeMCPTempFile(mcp *MCPBridgeEndpoint) (string, error) {
	if mcp == nil || strings.TrimSpace(mcp.URL) == "" {
		return "", nil
	}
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
	cfg := map[string]any{
		"mcpServers": map[string]any{
			"cc_bridge": map[string]any{
				"type":    "http",
				"url":     mcp.URL,
				"headers": headers,
			},
		},
	}
	data, err := json.Marshal(cfg)
	if err != nil {
		return "", err
	}
	f, err := os.CreateTemp("", "cc-bridge-claude-mcp-*.json")
	if err != nil {
		return "", err
	}
	_ = f.Chmod(0o600)
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(f.Name())
		return "", err
	}
	_ = f.Close()
	return f.Name(), nil
}

func (r *ClaudeRunner) spawnProc(req TurnReq, poolKey string) (*claudeProc, error) {
	args := []string{
		"-p",
		"--input-format", "stream-json",
		"--output-format", "stream-json",
		"--verbose",
		"--permission-prompt-tool", "stdio",
	}
	args = append(args, buildClaudePermissionArgs(req.Mode, os.Geteuid() == 0)...)
	if req.SessionID != "" {
		args = append(args, "--resume", req.SessionID)
	}
	model := req.Model
	if model == "" {
		model = r.cfg.Model
	}
	if model != "" {
		args = append(args, "--model", model)
	}
	if eff := mapClaudeEffort(req.ReasoningEffort); eff != "" {
		args = append(args, "--effort", eff)
	}

	mcpFile, err := writeClaudeMCPTempFile(req.MCPBridge)
	if err != nil {
		return nil, fmt.Errorf("write claude mcp config: %w", err)
	}
	if mcpFile != "" {
		args = append(args, "--mcp-config", mcpFile)
	}

	extraEnv := map[string]string{}
	if r.cfg.ConfigDir != "" {
		extraEnv["CLAUDE_CONFIG_DIR"] = r.cfg.ConfigDir
	}
	for k, v := range r.baseEnv {
		extraEnv[k] = v
	}
	for k, v := range req.Env {
		extraEnv[k] = v
	}
	env := BuildEnv(extraEnv)

	cmd := NewCommand(env, req.WorkDir, r.cfg.Bin, args...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		if mcpFile != "" {
			_ = os.Remove(mcpFile)
		}
		return nil, fmt.Errorf("claude stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		if mcpFile != "" {
			_ = os.Remove(mcpFile)
		}
		return nil, fmt.Errorf("claude stdout pipe: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		if mcpFile != "" {
			_ = os.Remove(mcpFile)
		}
		return nil, fmt.Errorf("claude stderr pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		if mcpFile != "" {
			_ = os.Remove(mcpFile)
		}
		return nil, fmt.Errorf("start claude: %w", err)
	}

	p := &claudeProc{
		cmd:        cmd,
		stdin:      stdin,
		mcpTmpFile: mcpFile,
		runner:     r,
	}
	p.setPoolKey(poolKey)
	p.setSessionID(req.SessionID)
	p.alive.Store(true)

	go func() {
		sc := bufio.NewScanner(stderr)
		for sc.Scan() {
			line := sc.Text()
			p.stderrMu.Lock()
			if p.stderrBuf.Len() < 4096 {
				p.stderrBuf.WriteString(line)
				p.stderrBuf.WriteByte('\n')
			}
			p.stderrMu.Unlock()
			log.Printf("[claude stderr] %s", line)
		}
	}()
	go p.readLoop(stdout)
	return p, nil
}

func (r *ClaudeRunner) StartTurn(ctx context.Context, req TurnReq) (*TurnHandle, error) {
	prompt := req.Prompt
	if len(req.Images) > 0 {
		var b strings.Builder
		b.WriteString(prompt)
		b.WriteString("\n\n[用户附带图片路径]\n")
		for _, img := range req.Images {
			b.WriteString("- ")
			b.WriteString(img)
			b.WriteByte('\n')
		}
		prompt = b.String()
	}

	model := req.Model
	if model == "" {
		model = r.cfg.Model
	}
	poolKey := ""
	if !req.Ephemeral && req.SessionID != "" {
		poolKey = fmt.Sprintf("%s|%s|%s|%s|%s", req.WorkDir, req.SessionID, req.Mode, model, runtimeSignature(req.Env, req.MCPBridge))
	}

	var proc *claudeProc
	if poolKey != "" {
		r.mu.Lock()
		if r.closed {
			r.mu.Unlock()
			return nil, errors.New("claude runner is closed")
		}
		if existing, ok := r.sessions[poolKey]; ok && existing.alive.Load() {
			proc = existing
		}
		r.mu.Unlock()
	}

	if proc == nil {
		var err error
		proc, err = r.spawnProc(req, poolKey)
		if err != nil {
			return nil, err
		}
		if poolKey != "" {
			r.mu.Lock()
			if r.closed {
				r.mu.Unlock()
				proc.close()
				return nil, errors.New("claude runner is closed")
			}
			r.sessions[poolKey] = proc
			r.mu.Unlock()
		}
	}

	turn := newClaudeTurn(ctx, req.Mode, req.OnApproval)
	proc.turnMu.Lock()
	if proc.activeTurn != nil {
		proc.turnMu.Unlock()
		return nil, errors.New("claude session already has an active turn")
	}
	proc.activeTurn = turn
	proc.turnMu.Unlock()

	userPayload := map[string]any{
		"type": "user",
		"message": map[string]any{
			"role": "user",
			"content": []map[string]any{
				{"type": "text", "text": prompt},
			},
		},
	}
	if err := proc.writeJSON(userPayload); err != nil {
		proc.turnMu.Lock()
		if proc.activeTurn == turn {
			proc.activeTurn = nil
		}
		proc.turnMu.Unlock()
		proc.close()
		return nil, fmt.Errorf("write claude user message: %w", err)
	}

	// Watchdog + ephemeral cleanup
	idleTimeout := req.IdleTimeout
	if idleTimeout <= 0 {
		idleTimeout = 5 * time.Minute
	}
	maxTimeout := req.MaxTimeout
	if maxTimeout <= 0 {
		maxTimeout = 30 * time.Minute
	}

	abortTurn := func(reason error) {
		// Try graceful interrupt control_request first, then kill process.
		ctrlID := fmt.Sprintf("int_%d", proc.ctrlSeq.Add(1))
		_ = proc.writeJSON(map[string]any{
			"type":       "control_request",
			"request_id": ctrlID,
			"request":    map[string]any{"subtype": "interrupt"},
		})
		proc.turnMu.Lock()
		if proc.activeTurn == turn {
			proc.activeTurn = nil
		}
		proc.turnMu.Unlock()
		turn.finish(types.Event{Kind: types.EventError, SessionID: proc.getSessionID(), Err: reason})
		if req.Ephemeral {
			proc.close()
		}
	}

	go func() {
		idleTimer := time.NewTimer(idleTimeout)
		maxTimer := time.NewTimer(maxTimeout)
		defer idleTimer.Stop()
		defer maxTimer.Stop()

		for {
			select {
			case <-turn.doneCh:
				// If a fresh non-ephemeral session acquired a session_id, register it in pool for reuse.
				if !req.Ephemeral && poolKey == "" && proc.alive.Load() {
					if sid := proc.getSessionID(); sid != "" {
						newKey := fmt.Sprintf("%s|%s|%s|%s|%s", req.WorkDir, sid, req.Mode, model, runtimeSignature(req.Env, req.MCPBridge))
						proc.setPoolKey(newKey)
						r.mu.Lock()
						if !r.closed {
							r.sessions[newKey] = proc
						}
						r.mu.Unlock()
					}
				}
				if req.Ephemeral {
					proc.close()
				}
				return
			case <-turn.activityCh:
				if !idleTimer.Stop() {
					select {
					case <-idleTimer.C:
					default:
					}
				}
				idleTimer.Reset(idleTimeout)
			case <-idleTimer.C:
				abortTurn(fmt.Errorf("claude turn idle timeout (%s)", idleTimeout))
				proc.close()
				return
			case <-maxTimer.C:
				abortTurn(fmt.Errorf("claude turn max timeout (%s)", maxTimeout))
				proc.close()
				return
			case <-ctx.Done():
				abortTurn(ctx.Err())
				return
			}
		}
	}()

	return &TurnHandle{
		Events: turn.events,
		SessionIDFn: func() string {
			return proc.getSessionID()
		},
		CancelFunc: func(_ context.Context) error {
			abortTurn(errors.New("已中断当前任务"))
			return nil
		},
	}, nil
}

func buildClaudePermissionArgs(mode types.AccessMode, isRoot bool) []string {
	switch mode {
	case types.ModeReadOnly:
		return []string{"--permission-mode", "plan"}
	case types.ModeFull:
		// Claude Code refuses --permission-mode bypassPermissions when running as root.
		if isRoot {
			return []string{
				"--permission-mode", "acceptEdits",
				"--allowedTools", "Bash,Read,Edit,Write,Glob,Grep,WebFetch,WebSearch,Skill",
			}
		}
		return []string{"--permission-mode", "bypassPermissions"}
	default:
		return []string{"--permission-mode", "acceptEdits"}
	}
}

func mapClaudeEffort(effort string) string {
	switch strings.ToLower(strings.TrimSpace(effort)) {
	case "low", "medium", "high", "xhigh", "max":
		return strings.ToLower(strings.TrimSpace(effort))
	case "minimal":
		return "low"
	default:
		return ""
	}
}

func toInt64(v any) int64 {
	switch x := v.(type) {
	case float64:
		return int64(x)
	case int64:
		return x
	case int:
		return int64(x)
	case json.Number:
		i, _ := x.Int64()
		return i
	default:
		return 0
	}
}
