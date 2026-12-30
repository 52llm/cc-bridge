package core

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/52llm/cc-bridge/internal/im"
	"github.com/52llm/cc-bridge/internal/types"
)

type fakePlatform struct {
	sent      []types.OutboundMsg
	updated   []types.OutboundMsg
	sendErr   error
	updateErr error
}

func (f *fakePlatform) Name() string { return "fake" }
func (f *fakePlatform) Start(_ context.Context, _ im.MessageHandler, _ im.CardActionHandler) error {
	return nil
}
func (f *fakePlatform) Send(_ context.Context, _ types.Target, msg types.OutboundMsg) (string, error) {
	if f.sendErr != nil {
		return "", f.sendErr
	}
	f.sent = append(f.sent, msg)
	return "om_1", nil
}
func (f *fakePlatform) Update(_ context.Context, _ string, msg types.OutboundMsg) error {
	if f.updateErr != nil {
		return f.updateErr
	}
	f.updated = append(f.updated, msg)
	return nil
}
func (f *fakePlatform) Ack(_ context.Context, _ string) error { return nil }
func (f *fakePlatform) Download(_ context.Context, _ string, _ types.Attachment, _ string) (string, error) {
	return "", nil
}
func (f *fakePlatform) Upload(_ context.Context, _ types.Target, _ string, _ bool) error { return nil }
func (f *fakePlatform) GetMessageText(_ context.Context, _ string) (string, error)       { return "", nil }

func TestNonStreamingRendererSendsOnlyFinalAnswer(t *testing.T) {
	fp := &fakePlatform{}
	r := NewStreamRenderer(fp, types.Target{Platform: "fake", ChatID: "oc_1"}, "Bot", "codex", RenderOptions{
		Stream:         false,
		ShowTools:      false,
		UpdateInterval: 50 * time.Millisecond,
	})

	events := make(chan types.Event, 8)
	events <- types.Event{Kind: types.EventTool, ToolName: "运行 `ls`", ToolState: "start"}
	events <- types.Event{Kind: types.EventDelta, Text: "我先检查一下…"}
	events <- types.Event{Kind: types.EventTool, ToolName: "运行 `ls`", ToolState: "done"}
	events <- types.Event{Kind: types.EventUsage, Usage: &types.Usage{InputTokens: 2000, CachedTokens: 1000, OutputTokens: 100}}
	events <- types.Event{Kind: types.EventDone, SessionID: "th_1", Text: "最终结论：任务已完成。"}
	close(events)

	res := r.Consume(context.Background(), events)
	if res.Err != nil {
		t.Fatalf("unexpected err: %v", res.Err)
	}
	if len(fp.sent) != 1 {
		t.Fatalf("expected exactly 1 final Send call, got %d", len(fp.sent))
	}
	if len(fp.updated) != 0 {
		t.Fatalf("expected 0 Update calls in non-streaming mode, got %d", len(fp.updated))
	}
	md := fp.sent[0].Markdown
	if !strings.Contains(md, "最终结论：任务已完成。") {
		t.Fatalf("expected final answer in markdown, got %q", md)
	}
	if strings.Contains(md, "运行 `ls`") || strings.Contains(md, "我先检查一下") {
		t.Fatalf("tool or intermediate commentary leaked into final card: %q", md)
	}
	if len(res.ToolCalls) != 1 || res.ToolCalls[0].Name != "运行 `ls`" || res.ToolCalls[0].Status != "done" {
		t.Fatalf("expected structured ToolCalls even in non-streaming mode, got %+v", res.ToolCalls)
	}
}

func TestAllowSilentSuppressesSentinelOutputs(t *testing.T) {
	cases := []string{"", "   ", "NO_ALERT", "`NO_ALERT`", "[no_alert]", "SILENT", "[SILENT]"}
	for _, out := range cases {
		fp := &fakePlatform{}
		r := NewStreamRenderer(fp, types.Target{Platform: "fake", ChatID: "oc_1"}, "⏰ 余额巡检", "codex", RenderOptions{
			Stream:         true, // even if stream=true, AllowSilent disables mid-turn cards
			ShowTools:      true,
			AllowSilent:    true,
			UpdateInterval: 10 * time.Millisecond,
		})
		events := make(chan types.Event, 4)
		events <- types.Event{Kind: types.EventTool, ToolName: "check", ToolState: "start"}
		events <- types.Event{Kind: types.EventTool, ToolName: "check", ToolState: "done"}
		events <- types.Event{Kind: types.EventDone, SessionID: "th_s", Text: out}
		close(events)

		res := r.Consume(context.Background(), events)
		if res.Err != nil {
			t.Fatalf("case %q: unexpected err: %v", out, res.Err)
		}
		if !res.Suppressed {
			t.Fatalf("case %q: expected Suppressed=true", out)
		}
		if len(fp.sent) != 0 || len(fp.updated) != 0 {
			t.Fatalf("case %q: expected 0 sent/updated messages, got sent=%d updated=%d", out, len(fp.sent), len(fp.updated))
		}
		rec := buildTurnRecord("cron:1", "feishu:oc_1", "ws", "codex", "u1", "cron", "check", res)
		if rec.Status != "silent" {
			t.Fatalf("case %q: expected turn status=silent, got %q", out, rec.Status)
		}
	}
}

func TestAllowSilentStillSendsRealAlert(t *testing.T) {
	fp := &fakePlatform{}
	r := NewStreamRenderer(fp, types.Target{Platform: "fake", ChatID: "oc_1"}, "⏰ 余额巡检", "codex", RenderOptions{
		Stream:      true,
		AllowSilent: true,
	})
	events := make(chan types.Event, 2)
	events <- types.Event{Kind: types.EventDone, SessionID: "th_a", Text: "🔴 红色告警：可用余额低于阈值（非 NO_ALERT）"}
	close(events)

	res := r.Consume(context.Background(), events)
	if res.Suppressed {
		t.Fatalf("expected Suppressed=false for real alert")
	}
	if len(fp.sent) != 1 {
		t.Fatalf("expected 1 sent card, got %d", len(fp.sent))
	}
	if !strings.Contains(fp.sent[0].Markdown, "🔴 红色告警") {
		t.Fatalf("unexpected markdown: %q", fp.sent[0].Markdown)
	}
}

func TestRendererFallbackSendWhenFinalUpdateFails(t *testing.T) {
	fp := &fakePlatform{updateErr: errors.New("patch rejected")}
	r := NewStreamRenderer(fp, types.Target{Platform: "fake", ChatID: "oc_1"}, "Bot", "codex", RenderOptions{
		Stream:         true,
		UpdateInterval: 5 * time.Millisecond,
	})
	events := make(chan types.Event, 4)
	events <- types.Event{Kind: types.EventDelta, Text: "partial"}
	events <- types.Event{Kind: types.EventDone, SessionID: "th_u", Text: "final answer"}
	close(events)

	res := r.Consume(context.Background(), events)
	if res.Err != nil || res.DeliveryErr != nil {
		t.Fatalf("expected fallback Send to recover delivery, got err=%v deliveryErr=%v", res.Err, res.DeliveryErr)
	}
	if len(fp.sent) < 2 {
		t.Fatalf("expected initial Send plus fallback Send after failed final Update, got %d", len(fp.sent))
	}
	if !strings.Contains(fp.sent[len(fp.sent)-1].Markdown, "final answer") {
		t.Fatalf("expected fallback Send to contain final answer, got %q", fp.sent[len(fp.sent)-1].Markdown)
	}
}

func TestRendererRecordsDeliveryErrOnSendFailure(t *testing.T) {
	fp := &fakePlatform{sendErr: errors.New("im unavailable")}
	r := NewStreamRenderer(fp, types.Target{Platform: "fake", ChatID: "oc_1"}, "Bot", "codex", RenderOptions{
		Stream: false,
	})
	events := make(chan types.Event, 2)
	events <- types.Event{Kind: types.EventDone, SessionID: "th_d", Text: "completed report"}
	close(events)

	res := r.Consume(context.Background(), events)
	if res.Err != nil {
		t.Fatalf("execution Err should remain nil, got %v", res.Err)
	}
	if res.DeliveryErr == nil {
		t.Fatalf("expected DeliveryErr to be populated on Send failure")
	}
	rec := buildTurnRecord("s1", "feishu:oc_1", "ws", "codex", "u1", "im", "q", res)
	if rec.Status != "error" || !strings.Contains(rec.ErrorText, "deliver response") {
		t.Fatalf("expected turn record status=error with delivery error, got status=%q err=%q", rec.Status, rec.ErrorText)
	}
}

func TestRendererLongContextHintAndIMKeyAndCardActionType(t *testing.T) {
	fp := &fakePlatform{}
	r := NewStreamRenderer(fp, types.Target{Platform: "fake", ChatID: "oc_1"}, "Bot", "codex", RenderOptions{Stream: false})
	events := make(chan types.Event, 3)
	events <- types.Event{Kind: types.EventUsage, Usage: &types.Usage{InputTokens: 135000, CachedTokens: 120000, OutputTokens: 500}}
	events <- types.Event{Kind: types.EventDone, SessionID: "th_long", Text: "ok"}
	close(events)
	_ = r.Consume(context.Background(), events)
	if len(fp.sent) != 1 || !strings.Contains(fp.sent[0].Markdown, "/new") {
		t.Fatalf("expected /new hint for long context, got %+v", fp.sent)
	}

	grpQuoted := types.InboundMsg{Platform: "feishu", ChatID: "oc_grp", ChatType: "group", ThreadID: "om_root"}
	if got := buildIMKey(grpQuoted, false); got != "feishu:oc_grp" {
		t.Fatalf("expected shared group session when thread_isolation=false, got %q", got)
	}
	if got := buildIMKey(grpQuoted, true); got != "feishu:oc_grp:om_root" {
		t.Fatalf("expected thread-isolated key when thread_isolation=true, got %q", got)
	}
	if got := cardActionType(map[string]any{"approval_id": "apr_1", "decision": "approved"}); got != "approval:approved" {
		t.Fatalf("expected approval:approved, got %q", got)
	}
}

func TestRendererProgressHeartbeatShowsElapsedTime(t *testing.T) {
	if got := formatElapsed(500 * time.Millisecond); got != "" {
		t.Fatalf("expected empty for <1s, got %q", got)
	}
	if got := formatElapsed(18 * time.Second); got != "18s" {
		t.Fatalf("expected 18s, got %q", got)
	}
	if got := formatElapsed(85 * time.Second); got != "1m25s" {
		t.Fatalf("expected 1m25s, got %q", got)
	}

	fp := &fakePlatform{}
	r := NewStreamRenderer(fp, types.Target{Platform: "fake", ChatID: "oc_1"}, "Bot", "codex", RenderOptions{
		Stream:            true,
		ShowTools:         true,
		UpdateInterval:    30 * time.Millisecond,
		HeartbeatInterval: 100 * time.Millisecond,
	})
	events := make(chan types.Event, 4)
	go func() {
		events <- types.Event{Kind: types.EventTool, ToolName: "运行 `sleep`", ToolState: "start"}
		time.Sleep(1150 * time.Millisecond)
		events <- types.Event{Kind: types.EventDone, SessionID: "th_hb", Text: "完成"}
		close(events)
	}()

	res := r.Consume(context.Background(), events)
	if res.Err != nil {
		t.Fatalf("unexpected err: %v", res.Err)
	}
	foundElapsed := false
	for _, upd := range fp.updated {
		if strings.Contains(upd.Markdown, "运行 `sleep`") && strings.Contains(upd.Markdown, "（1s）") {
			foundElapsed = true
			break
		}
	}
	if !foundElapsed {
		t.Fatalf("expected periodic heartbeat card update with elapsed time (1s), got updates=%+v", fp.updated)
	}
}
