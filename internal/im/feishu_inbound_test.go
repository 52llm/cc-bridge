package im

import (
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/52llm/cc-bridge/internal/types"
)

func TestInboundCoalescerMergesBurstAndFiltersRecall(t *testing.T) {
	var (
		mu   sync.Mutex
		got  []types.InboundMsg
		done = make(chan struct{}, 4)
	)
	c := newInboundCoalescer(60*time.Millisecond, 120*time.Millisecond, func(msg types.InboundMsg) {
		mu.Lock()
		got = append(got, msg)
		mu.Unlock()
		done <- struct{}{}
	})
	defer c.Stop()

	c.Submit(types.InboundMsg{Platform: "feishu", MessageID: "m1", ChatID: "oc_1", SenderID: "ou_1", Text: "第一句"})
	c.Submit(types.InboundMsg{Platform: "feishu", MessageID: "m2", ChatID: "oc_1", SenderID: "ou_1", Text: "被撤回的"})
	c.Submit(types.InboundMsg{Platform: "feishu", MessageID: "m3", ChatID: "oc_1", SenderID: "ou_1", Text: "第二句"})
	c.MarkRecalled("m2")

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for coalesced delivery")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 {
		t.Fatalf("expected 1 merged message, got %d: %+v", len(got), got)
	}
	if got[0].Text != "第一句\n第二句" {
		t.Fatalf("expected merged text without recalled msg, got %q", got[0].Text)
	}
}

func TestInboundCoalescerStagesStandaloneImageUntilCaption(t *testing.T) {
	var (
		mu   sync.Mutex
		got  []types.InboundMsg
		done = make(chan struct{}, 4)
	)
	c := newInboundCoalescer(30*time.Millisecond, 400*time.Millisecond, func(msg types.InboundMsg) {
		mu.Lock()
		got = append(got, msg)
		mu.Unlock()
		done <- struct{}{}
	})
	defer c.Stop()

	// 1. Send standalone image -> staged, not dispatched immediately.
	c.Submit(types.InboundMsg{
		Platform: "feishu", MessageID: "img1", ChatID: "oc_1", SenderID: "ou_1",
		Attachments: []types.Attachment{{Key: "img_k1", Name: "shot.png", IsImage: true}},
	})
	time.Sleep(80 * time.Millisecond)
	mu.Lock()
	earlyCount := len(got)
	mu.Unlock()
	if earlyCount != 0 {
		t.Fatalf("expected standalone image to wait for caption, already dispatched %d", earlyCount)
	}

	// 2. Follow-up caption merges with staged image.
	c.Submit(types.InboundMsg{
		Platform: "feishu", MessageID: "txt1", ChatID: "oc_1", SenderID: "ou_1", Text: "帮我看下这个报错",
	})
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for image+caption dispatch")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 || got[0].Text != "帮我看下这个报错" || len(got[0].Attachments) != 1 || got[0].MessageID != "txt1" {
		t.Fatalf("unexpected merged image+caption: %+v", got)
	}
}

func TestInboundCoalescerBypassesCommandsAndQuotes(t *testing.T) {
	done := make(chan types.InboundMsg, 4)
	c := newInboundCoalescer(300*time.Millisecond, 300*time.Millisecond, func(msg types.InboundMsg) {
		done <- msg
	})
	defer c.Stop()

	start := time.Now()
	c.Submit(types.InboundMsg{
		Platform: "feishu", MessageID: "q1", ParentID: "om_active", ChatID: "oc_1", SenderID: "ou_1", Text: "补充说明",
	})
	select {
	case msg := <-done:
		if time.Since(start) > 150*time.Millisecond {
			t.Fatalf("quoted reply should bypass coalesce window, took %v", time.Since(start))
		}
		if msg.ParentID != "om_active" {
			t.Fatalf("unexpected msg: %+v", msg)
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for immediate quoted reply")
	}
}

func TestBuildMarkdownCardFromOutboundFeatures(t *testing.T) {
	card := BuildMarkdownCardFromOutbound(types.OutboundMsg{
		Title:      "Bridge",
		Markdown:   "联系 ops@example.com 查看进展",
		Template:   "wathet",
		Streaming:  true,
		StopRunKey: "feishu:oc_1|main",
		ToolSteps:  []string{"✓ Read a.go", "✓ Grep foo", "⏳ Bash go test"},
	})
	raw, err := json.Marshal(card)
	if err != nil {
		t.Fatalf("marshal card: %v", err)
	}
	s := string(raw)
	if !strings.Contains(s, `"streaming_mode":true`) {
		t.Fatalf("expected streaming_mode=true in card: %s", s)
	}
	if strings.Contains(s, "ops@example.com") {
		t.Fatalf("expected raw email masked to avoid tenant 400 EMAIL_ADDRESS: %s", s)
	}
	if !strings.Contains(s, `"tag":"collapsible_panel"`) {
		t.Fatalf("expected >=3 tools collapsed into collapsible_panel: %s", s)
	}
	if !strings.Contains(s, `"bridge_action":"stop_turn"`) || !strings.Contains(s, `"run_key":"feishu:oc_1|main"`) {
		t.Fatalf("expected in-flight Stop button in card: %s", s)
	}
	if !strings.Contains(s, `"summary":{"content":`) {
		t.Fatalf("expected card summary set: %s", s)
	}
}
