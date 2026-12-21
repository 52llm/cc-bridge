package harness

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/52llm/cc-bridge/internal/config"
	"github.com/52llm/cc-bridge/internal/types"
)

type ClaudeRunner struct {
	cfg     config.ClaudeConfig
	baseEnv map[string]string
}

func NewClaudeRunner(cfg config.ClaudeConfig, baseEnv map[string]string) *ClaudeRunner {
	return &ClaudeRunner{
		cfg:     cfg,
		baseEnv: baseEnv,
	}
}

func (r *ClaudeRunner) Name() string { return "claude" }

func (r *ClaudeRunner) Close() error { return nil }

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

	args := []string{
		"-p", prompt,
		"--output-format", "stream-json",
		"--verbose",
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
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("claude stdout pipe: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, fmt.Errorf("claude stderr pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start claude: %w", err)
	}

	events := make(chan types.Event, 128)
	activityCh := make(chan struct{}, 1)
	doneCh := make(chan struct{})

	var mu sync.Mutex
	var capturedSID = req.SessionID
	var abortedReason error
	var aborted bool

	abort := func(reason error) {
		mu.Lock()
		if !aborted {
			aborted = true
			abortedReason = reason
		}
		mu.Unlock()
		KillProcessGroup(cmd)
	}

	// Stderr logger
	var stderrBuf strings.Builder
	go func() {
		sc := bufio.NewScanner(stderr)
		for sc.Scan() {
			line := sc.Text()
			if stderrBuf.Len() < 4096 {
				stderrBuf.WriteString(line)
				stderrBuf.WriteByte('\n')
			}
			log.Printf("[claude stderr] %s", line)
		}
	}()

	// Watchdog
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
			case <-doneCh:
				return
			case <-activityCh:
				if !idleTimer.Stop() {
					select {
					case <-idleTimer.C:
					default:
					}
				}
				idleTimer.Reset(idleTimeout)
			case <-idleTimer.C:
				abort(fmt.Errorf("claude turn idle timeout (%s)", idleTimeout))
				return
			case <-maxTimer.C:
				abort(fmt.Errorf("claude turn max timeout (%s)", maxTimeout))
				return
			case <-ctx.Done():
				abort(ctx.Err())
				return
			}
		}
	}()

	// Stream reader
	go func() {
		defer close(events)
		defer close(doneCh)

		touch := func() {
			select {
			case activityCh <- struct{}{}:
			default:
			}
		}

		var textBuf strings.Builder
		var finalResultText string
		var gotDone bool

		sc := bufio.NewScanner(stdout)
		sc.Buffer(make([]byte, 0, 256*1024), 16*1024*1024)
		for sc.Scan() {
			touch()
			line := strings.TrimSpace(sc.Text())
			if line == "" {
				continue
			}
			var raw map[string]any
			if json.Unmarshal([]byte(line), &raw) != nil {
				continue
			}
			if sid, ok := raw["session_id"].(string); ok && sid != "" {
				mu.Lock()
				capturedSID = sid
				mu.Unlock()
			}
			typ, _ := raw["type"].(string)
			switch typ {
			case "assistant":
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
									textBuf.WriteString(txt)
									events <- types.Event{Kind: types.EventDelta, Text: txt}
								}
							case "tool_use":
								name, _ := blk["name"].(string)
								if name != "" {
									events <- types.Event{Kind: types.EventTool, ToolName: name, ToolState: "start"}
								}
							}
						}
					}
				}
			case "result":
				if resStr, _ := raw["result"].(string); resStr != "" {
					finalResultText = resStr
				}
				if uMap, ok := raw["usage"].(map[string]any); ok {
					u := &types.Usage{
						InputTokens:  toInt64(uMap["input_tokens"]),
						OutputTokens: toInt64(uMap["output_tokens"]),
						CachedTokens: toInt64(uMap["cache_read_input_tokens"]),
					}
					events <- types.Event{Kind: types.EventUsage, Usage: u}
				}
				if isErr, _ := raw["is_error"].(bool); isErr {
					errText := finalResultText
					if errText == "" {
						errText = "claude returned error result"
					}
					events <- types.Event{Kind: types.EventError, Err: errors.New(errText)}
					gotDone = true
				}
			}
		}

		waitErr := cmd.Wait()
		mu.Lock()
		sid := capturedSID
		wasAborted := aborted
		reason := abortedReason
		mu.Unlock()

		if gotDone {
			return
		}
		if wasAborted {
			events <- types.Event{Kind: types.EventError, SessionID: sid, Err: reason}
			return
		}
		if waitErr != nil {
			errMsg := strings.TrimSpace(stderrBuf.String())
			if req.SessionID != "" && (strings.Contains(strings.ToLower(errMsg), "session") || strings.Contains(strings.ToLower(errMsg), "resume")) {
				events <- types.Event{Kind: types.EventError, Err: fmt.Errorf("%w: %s", ErrSessionResumeFail, errMsg)}
				return
			}
			if errMsg == "" {
				errMsg = waitErr.Error()
			}
			events <- types.Event{Kind: types.EventError, SessionID: sid, Err: errors.New(errMsg)}
			return
		}

		final := strings.TrimSpace(finalResultText)
		if final == "" {
			final = strings.TrimSpace(textBuf.String())
		}
		events <- types.Event{
			Kind:      types.EventDone,
			SessionID: sid,
			Text:      final,
		}
	}()

	return &TurnHandle{
		Events: events,
		SessionIDFn: func() string {
			mu.Lock()
			defer mu.Unlock()
			return capturedSID
		},
		CancelFunc: func(_ context.Context) error {
			abort(errors.New("已中断当前任务"))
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
	default:
		return 0
	}
}
