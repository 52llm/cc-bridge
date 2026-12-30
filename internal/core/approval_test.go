package core

import (
	"context"
	"testing"
	"time"

	"github.com/52llm/cc-bridge/internal/harness"
	"github.com/52llm/cc-bridge/internal/types"
)

func TestApprovalBrokerAllowDenyAuthAndCancel(t *testing.T) {
	fp := &cujPlatform{}
	broker := newApprovalBroker(fp)
	broker.timeout = 2 * time.Second

	target := types.Target{Platform: "feishu", ChatID: "oc_1"}

	// 1. Allow flow + non-owner non-admin rejected.
	resCh := make(chan harness.ApprovalDecision, 1)
	go func() {
		dec, _ := broker.Request(context.Background(), target, "ou_owner", harness.ApprovalRequest{
			ID:       "apr_1",
			ToolName: "Bash",
			Summary:  "rm -rf /tmp/foo",
		})
		resCh <- dec
	}()

	// Wait until approval card is sent.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if len(fp.snapshot()) >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Stranger click rejected.
	denyResp := broker.HandleCallback(types.CardAction{
		Operator: "ou_stranger",
		Value:    map[string]any{"bridge_action": "approval_decision", "approval_id": "apr_1", "decision": "allow"},
	}, false)
	if denyResp.ToastType != "warning" {
		t.Fatalf("expected warning for stranger approval click, got %+v", denyResp)
	}

	// Owner click allowed.
	okResp := broker.HandleCallback(types.CardAction{
		Operator: "ou_owner",
		Value:    map[string]any{"bridge_action": "approval_decision", "approval_id": "apr_1", "decision": "allow"},
	}, false)
	if okResp.ToastType != "success" || okResp.Card == nil {
		t.Fatalf("expected success and updated card, got %+v", okResp)
	}

	select {
	case dec := <-resCh:
		if !dec.Allow {
			t.Fatalf("expected Allow=true, got %+v", dec)
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for approval decision")
	}

	// 2. Context cancellation denies cleanly.
	ctx, cancel := context.WithCancel(context.Background())
	cancelCh := make(chan harness.ApprovalDecision, 1)
	go func() {
		dec, _ := broker.Request(ctx, target, "ou_owner", harness.ApprovalRequest{
			ID:       "apr_2",
			ToolName: "Edit",
			Summary:  "edit main.go",
		})
		cancelCh <- dec
	}()
	time.Sleep(40 * time.Millisecond)
	cancel()

	select {
	case dec := <-cancelCh:
		if dec.Allow {
			t.Fatalf("expected Allow=false on cancelled turn, got %+v", dec)
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for cancelled approval")
	}
}
