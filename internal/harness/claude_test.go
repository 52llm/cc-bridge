package harness

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/52llm/cc-bridge/internal/config"
	"github.com/52llm/cc-bridge/internal/types"
)

func TestBuildClaudePermissionArgs(t *testing.T) {
	cases := []struct {
		name   string
		mode   types.AccessMode
		isRoot bool
		want   []string
	}{
		{
			name:   "ro non-root",
			mode:   types.ModeReadOnly,
			isRoot: false,
			want:   []string{"--permission-mode", "plan"},
		},
		{
			name:   "ws non-root",
			mode:   types.ModeWorkspace,
			isRoot: false,
			want:   []string{"--permission-mode", "acceptEdits"},
		},
		{
			name:   "full non-root",
			mode:   types.ModeFull,
			isRoot: false,
			want:   []string{"--permission-mode", "bypassPermissions"},
		},
		{
			name:   "full root falls back to acceptEdits with allowedTools",
			mode:   types.ModeFull,
			isRoot: true,
			want: []string{
				"--permission-mode", "acceptEdits",
				"--allowedTools", "Bash,Read,Edit,Write,Glob,Grep,WebFetch,WebSearch,Skill",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := buildClaudePermissionArgs(tc.mode, tc.isRoot)
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("buildClaudePermissionArgs(%q, %v) = %v, want %v", tc.mode, tc.isRoot, got, tc.want)
			}
		})
	}
}

func TestHelperClaudeStream(t *testing.T) {
	if os.Getenv("CC_BRIDGE_CLAUDE_HELPER") != "1" {
		return
	}
	sc := bufio.NewScanner(os.Stdin)
	write := func(v any) {
		b, _ := json.Marshal(v)
		fmt.Println(string(b))
	}
	pid := os.Getpid()
	for sc.Scan() {
		var msg map[string]any
		if json.Unmarshal(sc.Bytes(), &msg) != nil {
			continue
		}
		if msg["type"] != "user" {
			continue
		}
		// Trigger tool permission check via stdio control_request.
		write(map[string]any{
			"type":       "control_request",
			"request_id": "req_perm_1",
			"request": map[string]any{
				"subtype":   "can_use_tool",
				"tool_name": "Bash",
				"input":     map[string]any{"command": "echo hi"},
			},
		})
		if !sc.Scan() {
			os.Exit(1)
		}
		var resp map[string]any
		_ = json.Unmarshal(sc.Bytes(), &resp)
		rawResp, _ := json.Marshal(resp)
		allowed := strings.Contains(string(rawResp), `"behavior":"allow"`)

		out := fmt.Sprintf("pid=%d allowed=%v", pid, allowed)
		write(map[string]any{
			"type":       "assistant",
			"session_id": "claude_sid_1",
			"message": map[string]any{
				"content": []map[string]any{{"type": "text", "text": out}},
			},
		})
		write(map[string]any{
			"type":       "result",
			"session_id": "claude_sid_1",
			"result":     out,
			"is_error":   false,
		})
	}
	os.Exit(0)
}

func TestClaudeRunnerPersistentStreamJSONReuseAndApproval(t *testing.T) {
	// Wrap go test binary with a tiny executable script so ClaudeRunner can invoke it as a binary.
	tmp := t.TempDir()
	wrapper := tmp + "/fake-claude.sh"
	script := fmt.Sprintf("#!/bin/sh\nexec %q -test.run='^TestHelperClaudeStream$'\n", os.Args[0])
	if err := os.WriteFile(wrapper, []byte(script), 0o755); err != nil {
		t.Fatalf("write wrapper: %v", err)
	}

	r := NewClaudeRunner(config.ClaudeConfig{Bin: wrapper}, map[string]string{
		"CC_BRIDGE_CLAUDE_HELPER": "1",
	})
	defer r.Close()

	runOnce := func(sid string, allow bool) (string, string) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		h, err := r.StartTurn(ctx, TurnReq{
			Prompt:    "hi",
			SessionID: sid,
			WorkDir:   tmp,
			Mode:      types.ModeWorkspace,
			MCPBridge: &MCPBridgeEndpoint{URL: "http://127.0.0.1:12345/mcp", BearerToken: "t1", SessionKey: "feishu:oc_1"},
			OnApproval: func(_ context.Context, req ApprovalRequest) (ApprovalDecision, error) {
				if req.ToolName != "Bash" {
					t.Errorf("unexpected tool name %q", req.ToolName)
				}
				return ApprovalDecision{Allow: allow}, nil
			},
		})
		if err != nil {
			t.Fatalf("StartTurn(sid=%q): %v", sid, err)
		}
		var outText, outSID string
		for ev := range h.Events {
			if ev.Kind == types.EventDone {
				outText = ev.Text
				outSID = ev.SessionID
			}
			if ev.Kind == types.EventError {
				t.Fatalf("unexpected error: %v", ev.Err)
			}
		}
		return outSID, outText
	}

	sid1, text1 := runOnce("", true)
	if sid1 != "claude_sid_1" || !strings.Contains(text1, "allowed=true") {
		t.Fatalf("turn 1 unexpected: sid=%q text=%q", sid1, text1)
	}

	// Wait briefly for watchdog to register the newly acquired session in the pool.
	time.Sleep(30 * time.Millisecond)

	sid2, text2 := runOnce(sid1, false)
	if sid2 != "claude_sid_1" || !strings.Contains(text2, "allowed=false") {
		t.Fatalf("turn 2 unexpected: sid=%q text=%q", sid2, text2)
	}

	// Verify both turns ran in the SAME persistent process (identical PID!).
	pid1 := strings.Fields(text1)[0]
	pid2 := strings.Fields(text2)[0]
	if pid1 != pid2 {
		t.Fatalf("expected persistent claude process reuse across turns, got %s vs %s", pid1, pid2)
	}
}
