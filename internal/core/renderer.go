package core

import (
	"context"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/52llm/cc-bridge/internal/im"
	"github.com/52llm/cc-bridge/internal/types"
)

type StreamResult struct {
	SessionID   string
	FinalText   string
	SentMsgID   string
	Usage       *types.Usage
	Suppressed  bool
	Err         error
	DeliveryErr error
	Duration    time.Duration
}

type RenderOptions struct {
	Stream            bool
	ShowTools         bool
	StopRunKey        string
	SuppressFinal     func(text string) bool
	OnCardCreated     func(msgID string)
	UpdateInterval    time.Duration
	HeartbeatInterval time.Duration
}

type StreamRenderer struct {
	platform          im.Platform
	target            types.Target
	title             string
	agentLabel        string
	stream            bool
	showTools         bool
	stopRunKey        string
	suppressFinal     func(text string) bool
	onCardCreated     func(msgID string)
	updateInterval    time.Duration
	heartbeatInterval time.Duration
}

func NewStreamRenderer(platform im.Platform, target types.Target, title, agentLabel string, opts RenderOptions) *StreamRenderer {
	interval := opts.UpdateInterval
	if interval <= 0 {
		interval = 400 * time.Millisecond
	}
	heartbeat := opts.HeartbeatInterval
	if heartbeat <= 0 {
		heartbeat = 5 * time.Second
	}
	stream := opts.Stream
	if opts.SuppressFinal != nil {
		// Suppress mid-turn progress cards so suppressible runs never emit orphan messages.
		stream = false
	}
	return &StreamRenderer{
		platform:          platform,
		target:            target,
		title:             title,
		agentLabel:        agentLabel,
		stream:            stream,
		showTools:         opts.ShowTools,
		stopRunKey:        opts.StopRunKey,
		suppressFinal:     opts.SuppressFinal,
		onCardCreated:     opts.OnCardCreated,
		updateInterval:    interval,
		heartbeatInterval: heartbeat,
	}
}

func formatElapsed(d time.Duration) string {
	sec := int(d.Seconds())
	if sec < 1 {
		return ""
	}
	if sec < 60 {
		return fmt.Sprintf("%ds", sec)
	}
	return fmt.Sprintf("%dm%02ds", sec/60, sec%60)
}

// Consume drains the harness event stream, throttles in-place Card 2.0 updates, and returns the final result.
func (r *StreamRenderer) Consume(ctx context.Context, events <-chan types.Event) StreamResult {
	start := time.Now()
	var (
		textBuf     strings.Builder
		finalText   string
		sessionID   string
		lastUsage   *types.Usage
		finalErr    error
		cardMsgID   string
		dirty       bool
		lastFlush   time.Time
		toolHistory     []string
		activeTool      string
		activeToolStart time.Time
	)

	sendOrUpdate := func(md, template string, inFlight bool, toolSteps []string, force bool, allowFallbackSend bool) error {
		if !force && !dirty {
			return nil
		}
		if !force && !lastFlush.IsZero() && time.Since(lastFlush) < r.updateInterval {
			return nil
		}
		msg := types.OutboundMsg{
			Title:     r.title,
			Markdown:  md,
			Template:  template,
			Streaming: inFlight,
			ToolSteps: toolSteps,
		}
		if inFlight {
			msg.StopRunKey = r.stopRunKey
		}
		uCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if cardMsgID == "" {
			id, err := r.platform.Send(uCtx, r.target, msg)
			if err != nil {
				log.Printf("[renderer] send initial card failed: %v", err)
				return err
			}
			cardMsgID = id
			if r.onCardCreated != nil && id != "" {
				r.onCardCreated(id)
			}
		} else {
			if err := r.platform.Update(uCtx, cardMsgID, msg); err != nil {
				log.Printf("[renderer] update card failed msg_id=%s: %v", cardMsgID, err)
				if !allowFallbackSend {
					return err
				}
				id, sendErr := r.platform.Send(uCtx, r.target, msg)
				if sendErr != nil {
					log.Printf("[renderer] fallback send after update failure also failed: %v", sendErr)
					return sendErr
				}
				if id != "" {
					cardMsgID = id
			if r.onCardCreated != nil && id != "" {
				r.onCardCreated(id)
			}
				}
			}
		}
		lastFlush = time.Now()
		dirty = false
		return nil
	}

	buildProgress := func() (string, []string) {
		var sb strings.Builder
		toolElapsed := ""
		if activeTool != "" && !activeToolStart.IsZero() {
			toolElapsed = formatElapsed(time.Since(activeToolStart))
		}
		var steps []string
		if r.showTools && len(toolHistory) > 0 {
			startIdx := 0
			if len(toolHistory) > 12 {
				startIdx = len(toolHistory) - 12
			}
			slice := toolHistory[startIdx:]
			steps = make([]string, len(slice))
			for i, item := range slice {
				if i == len(slice)-1 && toolElapsed != "" && strings.HasPrefix(item, "⏳ ") {
					steps[i] = item + "（" + toolElapsed + "）"
				} else {
					steps[i] = item
				}
			}
		}
		if textBuf.Len() > 0 {
			sb.WriteString(textBuf.String())
			if r.showTools && activeTool != "" {
				sb.WriteString("\n\n---\n⏳ *")
				sb.WriteString(activeTool)
				sb.WriteString("…")
				if toolElapsed != "" {
					sb.WriteString("（")
					sb.WriteString(toolElapsed)
					sb.WriteString("）")
				}
				sb.WriteString("*")
			} else {
				sb.WriteString("\n\n*▌ 生成中…*")
			}
			return sb.String(), steps
		}
		totalElapsed := formatElapsed(time.Since(start))
		if totalElapsed != "" {
			fmt.Fprintf(&sb, "⏳ **正在分析处理中…（%s）**\n", totalElapsed)
		} else {
			sb.WriteString("⏳ **正在分析处理中…**\n")
		}
		if r.showTools && len(steps) > 0 && len(steps) < 3 {
			sb.WriteByte('\n')
			for _, item := range steps {
				sb.WriteString("- ")
				sb.WriteString(item)
				sb.WriteByte('\n')
			}
			return sb.String(), nil
		}
		return sb.String(), steps
	}

	var (
		tickerC  <-chan time.Time
		initialC <-chan time.Time
	)
	if r.stream {
		ticker := time.NewTicker(r.updateInterval)
		defer ticker.Stop()
		tickerC = ticker.C

		// Show an initial placeholder if the model takes >800ms before first event.
		initialTimer := time.NewTimer(800 * time.Millisecond)
		defer initialTimer.Stop()
		initialC = initialTimer.C
	}

	for {
		select {
		case ev, ok := <-events:
			if !ok {
				goto FINISH
			}
			if ev.SessionID != "" {
				sessionID = ev.SessionID
			}
			switch ev.Kind {
			case types.EventDelta:
				textBuf.WriteString(ev.Text)
				activeTool = ""
				activeToolStart = time.Time{}
				if r.stream {
					dirty = true
					if cardMsgID == "" || time.Since(lastFlush) >= r.updateInterval {
						md, steps := buildProgress()
						_ = sendOrUpdate(md, "wathet", true, steps, true, false)
					}
				}
			case types.EventTool:
				if r.stream && r.showTools {
					switch ev.ToolState {
					case "start":
						activeTool = ev.ToolName
						activeToolStart = time.Now()
						toolHistory = append(toolHistory, "⏳ "+ev.ToolName)
					case "done":
						if activeTool == ev.ToolName {
							activeTool = ""
							activeToolStart = time.Time{}
						}
						if len(toolHistory) > 0 {
							last := len(toolHistory) - 1
							toolHistory[last] = "✓ " + strings.TrimPrefix(toolHistory[last], "⏳ ")
						}
					default:
						toolHistory = append(toolHistory, "ℹ️ "+ev.ToolName)
					}
					dirty = true
					if cardMsgID == "" || time.Since(lastFlush) >= r.updateInterval {
						md, steps := buildProgress()
						_ = sendOrUpdate(md, "wathet", true, steps, true, false)
					}
				}
			case types.EventUsage:
				lastUsage = ev.Usage
			case types.EventDone:
				finalText = strings.TrimSpace(ev.Text)
				if finalText == "" {
					finalText = strings.TrimSpace(textBuf.String())
				}
				goto FINISH
			case types.EventError:
				finalErr = ev.Err
				if ev.Text != "" {
					finalText = strings.TrimSpace(ev.Text)
				} else {
					finalText = strings.TrimSpace(textBuf.String())
				}
				goto FINISH
			}
		case <-initialC:
			if cardMsgID == "" {
				dirty = true
				md, steps := buildProgress()
				_ = sendOrUpdate(md, "wathet", true, steps, true, false)
			}
		case <-tickerC:
			if dirty {
				md, steps := buildProgress()
				_ = sendOrUpdate(md, "wathet", true, steps, false, false)
			} else if cardMsgID != "" && time.Since(lastFlush) >= r.heartbeatInterval {
				md, steps := buildProgress()
				_ = sendOrUpdate(md, "wathet", true, steps, true, false)
			}
		case <-ctx.Done():
			finalErr = ctx.Err()
			goto FINISH
		}
	}

FINISH:
	dur := time.Since(start)
	if finalErr != nil {
		body := finalText
		if body != "" {
			body += "\n\n---\n"
		}
		var deliveryErr error
		if strings.Contains(finalErr.Error(), "已中断") {
			body += "⏹ **任务已中断**"
			deliveryErr = sendOrUpdate(body, "grey", false, nil, true, true)
		} else {
			body += fmt.Sprintf("⚠️ **执行异常**：%s", finalErr.Error())
			deliveryErr = sendOrUpdate(body, "red", false, nil, true, true)
		}
		return StreamResult{
			SessionID:   sessionID,
			FinalText:   finalText,
			SentMsgID:   cardMsgID,
			Usage:       lastUsage,
			Err:         finalErr,
			DeliveryErr: deliveryErr,
			Duration:    dur,
		}
	}

	if r.suppressFinal != nil && r.suppressFinal(finalText) {
		return StreamResult{
			SessionID:  sessionID,
			FinalText:  finalText,
			SentMsgID:  cardMsgID,
			Usage:      lastUsage,
			Suppressed: true,
			Duration:   dur,
		}
	}

	if finalText == "" {
		finalText = "（已完成，无文本输出）"
	}
	const longContextWarningTokens int64 = 120000
	footer := fmt.Sprintf("\n\n---\n*`%s` · %.1fs*", r.agentLabel, dur.Seconds())
	if lastUsage != nil && lastUsage.InputTokens > 0 {
		hint := ""
		if lastUsage.InputTokens >= longContextWarningTokens {
			hint = " · 💡 上下文较长，可发 `/new` 开新会话提速"
		}
		footer = fmt.Sprintf(
			"\n\n---\n*`%s` · %.1fs · in %dk (cached %dk) / out %dk%s*",
			r.agentLabel,
			dur.Seconds(),
			lastUsage.InputTokens/1000,
			lastUsage.CachedTokens/1000,
			lastUsage.OutputTokens/1000,
			hint,
		)
	}
	deliveryErr := sendOrUpdate(finalText+footer, "blue", false, nil, true, true)

	return StreamResult{
		SessionID:   sessionID,
		FinalText:   finalText,
		SentMsgID:   cardMsgID,
		Usage:       lastUsage,
		DeliveryErr: deliveryErr,
		Duration:    dur,
	}
}
