package core

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/52llm/cc-bridge/internal/harness"
	"github.com/52llm/cc-bridge/internal/im"
	"github.com/52llm/cc-bridge/internal/types"
)

const defaultApprovalTimeout = 2 * time.Minute

type pendingApproval struct {
	id       string
	ownerID  string
	toolName string
	summary  string
	ch       chan harness.ApprovalDecision
	once     sync.Once
}

func (p *pendingApproval) resolve(dec harness.ApprovalDecision) bool {
	resolved := false
	p.once.Do(func() {
		resolved = true
		p.ch <- dec
	})
	return resolved
}

type approvalBroker struct {
	platform im.Platform
	timeout  time.Duration

	mu      sync.Mutex
	pending map[string]*pendingApproval
}

func newApprovalBroker(platform im.Platform) *approvalBroker {
	return &approvalBroker{
		platform: platform,
		timeout:  defaultApprovalTimeout,
		pending:  make(map[string]*pendingApproval),
	}
}

func (b *approvalBroker) Request(ctx context.Context, target types.Target, ownerID string, req harness.ApprovalRequest) (harness.ApprovalDecision, error) {
	id := strings.TrimSpace(req.ID)
	if id == "" {
		r, _ := randomHex(6)
		id = "apr_" + r
	}
	toolName := valueOr(strings.TrimSpace(req.ToolName), "tool")
	summary := strings.TrimSpace(req.Summary)
	if summary == "" {
		summary = strings.TrimSpace(req.RawInput)
	}
	summary = truncate(summary, 1000)

	pa := &pendingApproval{
		id:       id,
		ownerID:  ownerID,
		toolName: toolName,
		summary:  summary,
		ch:       make(chan harness.ApprovalDecision, 1),
	}
	b.mu.Lock()
	b.pending[id] = pa
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		delete(b.pending, id)
		b.mu.Unlock()
	}()

	card := buildApprovalCard(id, toolName, summary)
	sendCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	msgID, err := b.platform.Send(sendCtx, target, types.OutboundMsg{
		Title:   "🔐 权限审批请求",
		RawCard: card,
	})
	cancel()
	if err != nil {
		slog.Warn("approval card send failed; denying by default", "id", id, "tool", toolName, "err", err)
		return harness.ApprovalDecision{Allow: false, Reason: "failed to send approval card"}, err
	}

	timeout := b.timeout
	if timeout <= 0 {
		timeout = defaultApprovalTimeout
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case dec := <-pa.ch:
		return dec, nil
	case <-ctx.Done():
		b.updateExpiredCard(msgID, toolName, summary, "⏹ 任务已中断，审批自动取消")
		return harness.ApprovalDecision{Allow: false, Reason: "turn cancelled"}, ctx.Err()
	case <-timer.C:
		b.updateExpiredCard(msgID, toolName, summary, "⏱ 审批已超时，默认拒绝")
		return harness.ApprovalDecision{Allow: false, Reason: "approval timed out"}, nil
	}
}

func (b *approvalBroker) HandleCallback(act types.CardAction, isAdmin bool) *types.CardActionResp {
	id, _ := act.Value["approval_id"].(string)
	decStr, _ := act.Value["decision"].(string)
	id = strings.TrimSpace(id)

	b.mu.Lock()
	pa := b.pending[id]
	b.mu.Unlock()
	if pa == nil {
		return &types.CardActionResp{ToastType: "info", ToastContent: "该审批已处理或已失效"}
	}
	if pa.ownerID != "" && pa.ownerID != act.Operator && !isAdmin {
		return &types.CardActionResp{ToastType: "warning", ToastContent: "仅任务发起人或管理员可审批"}
	}

	allow := strings.EqualFold(decStr, "allow")
	dec := harness.ApprovalDecision{Allow: allow}
	if !allow {
		dec.Reason = "denied by user"
	}
	if !pa.resolve(dec) {
		return &types.CardActionResp{ToastType: "info", ToastContent: "该审批已被处理"}
	}

	slog.Info("approval resolved", "id", id, "tool", pa.toolName, "allow", allow, "operator", act.Operator)
	statusText := "❌ **已拒绝**"
	template := "red"
	toast := "已拒绝操作"
	if allow {
		statusText = "✅ **已允许**"
		template = "green"
		toast = "已允许操作"
	}
	return &types.CardActionResp{
		ToastType:    "success",
		ToastContent: toast,
		Card:         buildResolvedApprovalCard(pa.toolName, pa.summary, statusText, template),
	}
}

func (b *approvalBroker) updateExpiredCard(msgID, toolName, summary, notice string) {
	if msgID == "" {
		return
	}
	uCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = b.platform.Update(uCtx, msgID, types.OutboundMsg{
		Title:   "🔐 权限审批已结束",
		RawCard: buildResolvedApprovalCard(toolName, summary, notice, "grey"),
	})
}

func buildApprovalCard(id, toolName, summary string) map[string]any {
	body := fmt.Sprintf("**工具**: `%s`", toolName)
	if summary != "" {
		body += "\n\n```\n" + summary + "\n```"
	}
	return map[string]any{
		"schema": "2.0",
		"config": map[string]any{
			"wide_screen_mode": true,
			"update_multi":     true,
			"summary":          map[string]any{"content": "🔐 权限审批：" + toolName},
		},
		"header": map[string]any{
			"title":    map[string]any{"tag": "plain_text", "content": "🔐 权限审批请求"},
			"template": "orange",
		},
		"body": map[string]any{
			"elements": []map[string]any{
				{"tag": "markdown", "content": body},
				{
					"tag":                "column_set",
					"flex_mode":          "none",
					"horizontal_spacing": "small",
					"columns": []map[string]any{
						{
							"tag": "column", "width": "auto", "weight": 1,
							"elements": []map[string]any{
								{
									"tag":  "button",
									"type": "primary",
									"text": map[string]any{"tag": "plain_text", "content": "✅ 允许"},
									"value": map[string]any{
										"bridge_action": "approval_decision",
										"approval_id":   id,
										"decision":      "allow",
									},
								},
							},
						},
						{
							"tag": "column", "width": "auto", "weight": 1,
							"elements": []map[string]any{
								{
									"tag":  "button",
									"type": "danger",
									"text": map[string]any{"tag": "plain_text", "content": "❌ 拒绝"},
									"value": map[string]any{
										"bridge_action": "approval_decision",
										"approval_id":   id,
										"decision":      "deny",
									},
								},
							},
						},
					},
				},
			},
		},
	}
}

func buildResolvedApprovalCard(toolName, summary, statusLine, template string) map[string]any {
	body := fmt.Sprintf("**工具**: `%s`", toolName)
	if summary != "" {
		body += "\n\n```\n" + summary + "\n```"
	}
	body += "\n\n---\n" + statusLine
	return map[string]any{
		"schema": "2.0",
		"config": map[string]any{
			"wide_screen_mode": true,
			"update_multi":     true,
		},
		"header": map[string]any{
			"title":    map[string]any{"tag": "plain_text", "content": "🔐 权限审批"},
			"template": template,
		},
		"body": map[string]any{
			"elements": []map[string]any{
				{"tag": "markdown", "content": body},
			},
		},
	}
}
