package core

import (
	"context"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/52llm/cc-bridge/internal/config"
	"github.com/52llm/cc-bridge/internal/harness"
	"github.com/52llm/cc-bridge/internal/im"
	"github.com/52llm/cc-bridge/internal/store"
	"github.com/52llm/cc-bridge/internal/types"
)

type cujPlatform struct {
	mu   sync.Mutex
	sent []types.OutboundMsg
}

func (p *cujPlatform) Name() string { return "feishu" }
func (p *cujPlatform) Start(_ context.Context, _ im.MessageHandler, _ im.CardActionHandler) error {
	return nil
}
func (p *cujPlatform) Send(_ context.Context, _ types.Target, msg types.OutboundMsg) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.sent = append(p.sent, msg)
	return "om_card_" + string(rune('0'+len(p.sent))), nil
}
func (p *cujPlatform) Update(_ context.Context, _ string, _ types.OutboundMsg) error { return nil }
func (p *cujPlatform) Ack(_ context.Context, _ string) error                       { return nil }
func (p *cujPlatform) GetMessageText(_ context.Context, _ string) (string, error)  { return "", nil }
func (p *cujPlatform) Download(_ context.Context, _ string, _ types.Attachment, _ string) (string, error) {
	return "", nil
}
func (p *cujPlatform) Upload(_ context.Context, _ types.Target, _ string, _ bool) error { return nil }
func (p *cujPlatform) snapshot() []types.OutboundMsg {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]types.OutboundMsg, len(p.sent))
	copy(out, p.sent)
	return out
}

type cujRunner struct {
	name      string
	caps      harness.Capabilities
	mu        sync.Mutex
	reqs      []harness.TurnReq
	steered   []string
	nextSID   string
	blockCh   chan struct{} // optional gate to hold turn in-flight
	startedCh chan struct{} // signals turn entered StartTurn
}

func (r *cujRunner) Name() string                       { return r.name }
func (r *cujRunner) Capabilities() harness.Capabilities { return r.caps }
func (r *cujRunner) Close() error                       { return nil }
func (r *cujRunner) StartTurn(ctx context.Context, req harness.TurnReq) (*harness.TurnHandle, error) {
	r.mu.Lock()
	r.reqs = append(r.reqs, req)
	sid := r.nextSID
	if sid == "" {
		sid = r.name + "_sid_1"
	}
	block := r.blockCh
	started := r.startedCh
	r.mu.Unlock()

	if started != nil {
		select {
		case started <- struct{}{}:
		default:
		}
	}

	evCh := make(chan types.Event, 4)
	go func() {
		defer close(evCh)
		if block != nil {
			select {
			case <-block:
			case <-ctx.Done():
				evCh <- types.Event{Kind: types.EventError, Err: ctx.Err()}
				return
			}
		}
		evCh <- types.Event{Kind: types.EventDone, SessionID: sid, Text: r.name + " reply"}
	}()

	return &harness.TurnHandle{
		Events: evCh,
		SteerFunc: func(_ context.Context, text string) error {
			if !r.caps.Steer {
				return harness.ErrSteerNotSupported
			}
			r.mu.Lock()
			r.steered = append(r.steered, text)
			r.mu.Unlock()
			return nil
		},
	}, nil
}

func newCUJEngine(t *testing.T, steerMode string) (*Engine, *cujPlatform, *cujRunner, *cujRunner) {
	t.Helper()
	tmp := t.TempDir()
	st, err := store.Open(filepath.Join(tmp, "cc-bridge.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	streamOff := false
	cfg := &config.Config{
		Bridge: config.BridgeConfig{
			DataDir:           tmp,
			BotTitle:          "Bridge",
			DefaultAgent:      "codex",
			DefaultWorkspace:  "main",
			MaxConcurrentRuns: 4,
			SteerMode:         steerMode,
			Stream:            &streamOff,
		},
		Workspaces: map[string]config.WorkspaceConfig{
			"main": {Name: "main", Path: tmp, Agent: "codex", Mode: "ws"},
		},
	}
	fp := &cujPlatform{}
	eng, err := NewEngine(cfg, st, fp)
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	codexR := &cujRunner{name: "codex", caps: harness.Capabilities{Steer: true, ToolStream: true, Resume: true}, nextSID: "th_codex_1"}
	claudeR := &cujRunner{name: "claude", caps: harness.Capabilities{Steer: false, ToolStream: true, Resume: true}, nextSID: "sid_claude_1"}
	eng.runners["codex"] = codexR
	eng.runners["claude"] = claudeR
	return eng, fp, codexR, claudeR
}

func TestCUJ_QuoteSteerVsQueue(t *testing.T) {
	eng, fp, codexR, _ := newCUJEngine(t, "quote")

	gate := make(chan struct{})
	started := make(chan struct{}, 4)
	codexR.blockCh = gate
	codexR.startedCh = started

	// 1. Start turn 1 in background.
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		eng.HandleMessage(types.InboundMsg{
			Platform: "feishu", MessageID: "om_u1", ChatID: "oc_1", ChatType: "p2p", SenderID: "ou_1", Text: "first task",
		})
	}()
	<-started
	for dl := time.Now().Add(time.Second); time.Now().Before(dl) && !eng.IsSessionActive("feishu:oc_1"); {
		time.Sleep(5 * time.Millisecond)
	}

	// 2. Quoted reply to om_u1 must steer immediately (not queue).
	eng.HandleMessage(types.InboundMsg{
		Platform: "feishu", MessageID: "om_u2", ParentID: "om_u1", ChatID: "oc_1", ChatType: "p2p", SenderID: "ou_1", Text: "extra constraint",
	})
	codexR.mu.Lock()
	steeredCount := len(codexR.steered)
	codexR.mu.Unlock()
	if steeredCount != 1 {
		t.Fatalf("expected quoted follow-up to steer in-flight turn, got steered=%d", steeredCount)
	}

	// 3. Unquoted new message while turn 1 is still running must queue instead of steering.
	wg.Add(1)
	go func() {
		defer wg.Done()
		eng.HandleMessage(types.InboundMsg{
			Platform: "feishu", MessageID: "om_u3", ChatID: "oc_1", ChatType: "p2p", SenderID: "ou_1", Text: "second independent task",
		})
	}()

	// Wait briefly until queued notice is sent, then release gate.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		foundQueued := false
		for _, m := range fp.snapshot() {
			if strings.Contains(m.Markdown, "排队") {
				foundQueued = true
				break
			}
		}
		if foundQueued {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	close(gate)
	wg.Wait()

	codexR.mu.Lock()
	defer codexR.mu.Unlock()
	if len(codexR.steered) != 1 {
		t.Fatalf("expected unquoted message NOT to steer, got steered=%v", codexR.steered)
	}
	if len(codexR.reqs) != 2 {
		t.Fatalf("expected 2 sequential turns (first + queued second), got %d", len(codexR.reqs))
	}
}

func TestCUJ_AgentSwitchPreservesNativeSessions(t *testing.T) {
	eng, _, codexR, claudeR := newCUJEngine(t, "quote")

	send := func(id, text string) {
		eng.HandleMessage(types.InboundMsg{
			Platform: "feishu", MessageID: id, ChatID: "oc_sw", ChatType: "p2p", SenderID: "ou_admin", Text: text,
		})
	}

	send("m1", "hello codex")
	send("m2", "/agent claude")
	send("m3", "hello claude")
	send("m4", "/agent codex")
	send("m5", "back to codex")

	if len(codexR.reqs) != 2 || codexR.reqs[0].SessionID != "" || codexR.reqs[1].SessionID != "th_codex_1" {
		t.Fatalf("codex should resume th_codex_1 after switching back, got reqs=%+v", codexR.reqs)
	}
	if len(claudeR.reqs) != 1 || claudeR.reqs[0].SessionID != "" {
		t.Fatalf("claude should start its own clean native session, got reqs=%+v", claudeR.reqs)
	}
}

func TestCUJ_Cron2KindsAndJobSession(t *testing.T) {
	eng, fp, codexR, _ := newCUJEngine(t, "quote")
	codexR.nextSID = "th_cron_job_1"

	// 1. kind=remind delivers directly with 0 runner invocations.
	_, msgID, err := eng.executeCronTrigger(context.Background(), types.CronJob{
		ID: "rem1", Name: "喝水提醒", Kind: types.CronKindRemind, Prompt: "站起来活动一下", TargetIMKey: "feishu:oc_c1",
	})
	if err != nil || msgID == "" || len(codexR.reqs) != 0 {
		t.Fatalf("remind should send directly without harness, msgID=%q err=%v reqs=%d", msgID, err, len(codexR.reqs))
	}

	// 2. kind=exec silent when stdout empty; delivers when stdout non-empty; errors on non-zero exit.
	_, silentID, err := eng.executeCronTrigger(context.Background(), types.CronJob{
		ID: "ex_silent", Name: "静默脚本", Kind: types.CronKindExec, Workspace: "main", Command: "true", TargetIMKey: "feishu:oc_c1",
	})
	if err != nil || silentID != "" {
		t.Fatalf("silent exec should not send message, got id=%q err=%v", silentID, err)
	}
	out, outID, err := eng.executeCronTrigger(context.Background(), types.CronJob{
		ID: "ex_out", Name: "磁盘检查", Kind: types.CronKindExec, Workspace: "main", Command: "echo disk_ok", TargetIMKey: "feishu:oc_c1",
	})
	if err != nil || outID == "" || !strings.Contains(out, "disk_ok") {
		t.Fatalf("exec with stdout should deliver, got out=%q id=%q err=%v", out, outID, err)
	}
	_, failID, err := eng.executeCronTrigger(context.Background(), types.CronJob{
		ID: "ex_fail", Name: "失败脚本", Kind: types.CronKindExec, Workspace: "main", Command: "echo boom >&2; exit 2", TargetIMKey: "feishu:oc_c1",
	})
	if err == nil || failID == "" {
		t.Fatalf("failing exec should deliver red alert card and return error, got id=%q err=%v", failID, err)
	}

	// 3. kind=agent with session_mode=job persists its own external_sid across runs.
	job, err := eng.store.UpsertCronJob(types.CronJob{
		ID: "job_stateful", Name: "状态追踪", Expr: "0 * * * *", Kind: types.CronKindAgent,
		Workspace: "main", Agent: "codex", Prompt: "检查变化", SessionMode: types.CronSessionJob,
		TargetIMKey: "feishu:oc_c1", Enabled: true,
	})
	if err != nil {
		t.Fatalf("upsert job: %v", err)
	}
	if _, _, err := eng.executeCronTrigger(context.Background(), job); err != nil {
		t.Fatalf("run 1 err: %v", err)
	}
	reloaded, _ := eng.store.GetCronJob("job_stateful")
	if reloaded.ExternalSID != "th_cron_job_1" {
		t.Fatalf("expected persisted job external_sid=th_cron_job_1, got %+v", reloaded)
	}
	if _, _, err := eng.executeCronTrigger(context.Background(), *reloaded); err != nil {
		t.Fatalf("run 2 err: %v", err)
	}
	if len(codexR.reqs) != 2 || codexR.reqs[0].SessionID != "" || codexR.reqs[1].SessionID != "th_cron_job_1" || codexR.reqs[1].Ephemeral {
		t.Fatalf("expected job session reuse without ephemeral flag, got reqs=%+v", codexR.reqs)
	}
	if len(fp.snapshot()) < 5 {
		t.Fatalf("expected cards delivered for remind + exec + exec-fail + 2 agent runs, got %d", len(fp.snapshot()))
	}
}

func TestRedactSecret(t *testing.T) {
	in := "failed calling endpoint api_key=sk-1234567890abcdef bearer: tok_abcdefghij"
	out := RedactSecret(in)
	if strings.Contains(out, "sk-1234567890abcdef") || strings.Contains(out, "tok_abcdefghij") {
		t.Fatalf("expected secrets redacted, got %q", out)
	}
	if !strings.Contains(out, "***REDACTED***") {
		t.Fatalf("expected REDACTED marker, got %q", out)
	}
}

func TestCUJ_StopCardButtonInterruptsActiveTurn(t *testing.T) {
	eng, _, codexR, _ := newCUJEngine(t, "quote")
	eng.cfg.IM.Feishu.AdminUsers = []string{"ou_admin"}

	gate := make(chan struct{})
	started := make(chan struct{}, 2)
	codexR.blockCh = gate
	codexR.startedCh = started

	done := make(chan struct{})
	go func() {
		defer close(done)
		eng.HandleMessage(types.InboundMsg{
			Platform: "feishu", MessageID: "om_long", ChatID: "oc_stop", ChatType: "p2p", SenderID: "ou_u1", Text: "long work",
		})
	}()
	<-started
	for dl := time.Now().Add(time.Second); time.Now().Before(dl) && !eng.IsSessionActive("feishu:oc_stop"); {
		time.Sleep(5 * time.Millisecond)
	}

	// Foreign non-admin user must be denied.
	respDeny, err := eng.HandleCardAction(context.Background(), types.CardAction{
		Platform: "feishu", Operator: "ou_other", ChatID: "oc_stop",
		Value: map[string]any{"bridge_action": "stop_turn", "run_key": "feishu:oc_stop|main"},
	})
	if err != nil || respDeny == nil || respDeny.ToastType != "warning" {
		t.Fatalf("expected warning denying foreign stop click, got resp=%+v err=%v", respDeny, err)
	}

	// Turn owner clicking Stop button interrupts the active turn immediately.
	respOK, err := eng.HandleCardAction(context.Background(), types.CardAction{
		Platform: "feishu", Operator: "ou_u1", ChatID: "oc_stop",
		Value: map[string]any{"bridge_action": "stop_turn", "run_key": "feishu:oc_stop|main"},
	})
	if err != nil || respOK == nil || respOK.ToastType != "success" {
		t.Fatalf("expected success stopping own turn, got resp=%+v err=%v", respOK, err)
	}

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for interrupted turn to exit")
	}
}
