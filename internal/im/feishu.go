package im

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	lark "github.com/larksuite/oapi-sdk-go/v3"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher/callback"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
	larkws "github.com/larksuite/oapi-sdk-go/v3/ws"
	"github.com/52llm/cc-bridge/internal/config"
	"github.com/52llm/cc-bridge/internal/types"
)

var mentionRe = regexp.MustCompile(`@_user_\d+\s*`)

type FeishuPlatform struct {
	cfg    config.FeishuConfig
	client *lark.Client

	botMu     sync.RWMutex
	botOpenID string

	seenMu  sync.Mutex
	seenMap map[string]struct{}
	seenQ   []string

	// Optional test hooks overriding Feishu SDK transport calls.
	sendPayloadFn func(ctx context.Context, target types.Target, msgType, content string) (string, error)
	patchCardFn   func(ctx context.Context, msgID, content string) error

	onSentMu sync.RWMutex
	onSent   SentCallback
}

func (f *FeishuPlatform) SetOnSent(fn SentCallback) {
	f.onSentMu.Lock()
	f.onSent = fn
	f.onSentMu.Unlock()
}

func (f *FeishuPlatform) notifySent(msgID string, target types.Target, msg types.OutboundMsg) {
	if msgID == "" {
		return
	}
	f.onSentMu.RLock()
	fn := f.onSent
	f.onSentMu.RUnlock()
	if fn != nil {
		fn(msgID, target, msg)
	}
}

func (f *FeishuPlatform) ensureBotOpenID(ctx context.Context) string {
	f.botMu.RLock()
	id := f.botOpenID
	f.botMu.RUnlock()
	if id != "" {
		return id
	}

	f.botMu.Lock()
	defer f.botMu.Unlock()
	if f.botOpenID != "" {
		return f.botOpenID
	}
	if f.client == nil {
		return ""
	}
	qctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	resp, err := f.client.Do(qctx, &larkcore.ApiReq{
		HttpMethod:                http.MethodGet,
		ApiPath:                   "/open-apis/bot/v3/info",
		SupportedAccessTokenTypes: []larkcore.AccessTokenType{larkcore.AccessTokenTypeTenant},
	})
	if err != nil {
		log.Printf("[feishu] fetch bot info failed: %v", err)
		return ""
	}
	var parsed struct {
		Code int    `json:"code"`
		Msg  string `json:"msg"`
		Bot  struct {
			OpenID  string `json:"open_id"`
			AppName string `json:"app_name"`
		} `json:"bot"`
	}
	if err := json.Unmarshal(resp.RawBody, &parsed); err != nil {
		log.Printf("[feishu] decode bot info failed: %v", err)
		return ""
	}
	if parsed.Code != 0 || strings.TrimSpace(parsed.Bot.OpenID) == "" {
		log.Printf("[feishu] bot info returned code=%d msg=%s open_id=%q", parsed.Code, parsed.Msg, parsed.Bot.OpenID)
		return ""
	}
	f.botOpenID = strings.TrimSpace(parsed.Bot.OpenID)
	log.Printf("[feishu] resolved bot identity open_id=%s app=%q", f.botOpenID, parsed.Bot.AppName)
	return f.botOpenID
}

// shouldIgnoreByMention returns true when a group message lacks an explicit @bot mention
// while require_mention_in_group is enabled (the default).
func (f *FeishuPlatform) shouldIgnoreByMention(chatType string, mentioned bool) bool {
	return chatType != "p2p" && f.cfg.RequireMentionInGroupEnabled() && !mentioned
}

// isBotMentioned returns true only when mentions explicitly include this bot's own open_id.
// Mentions of other users or @all (nil Id / @_all) return false.
func isBotMentioned(mentions []*larkim.MentionEvent, botOpenID string) bool {
	if botOpenID == "" || len(mentions) == 0 {
		return false
	}
	for _, m := range mentions {
		if m == nil || m.Id == nil {
			continue
		}
		if strings.TrimSpace(strPtr(m.Id.OpenId)) == botOpenID {
			return true
		}
	}
	return false
}

// stripBotMentions removes this bot's @ placeholder while turning mentions of other
// teammates into readable "@Name" so group prompts keep full context.
func stripBotMentions(text string, mentions []*larkim.MentionEvent, botOpenID string) string {
	out := text
	for _, m := range mentions {
		if m == nil {
			continue
		}
		key := strPtr(m.Key)
		if key == "" {
			continue
		}
		isSelf := botOpenID != "" && m.Id != nil && strings.TrimSpace(strPtr(m.Id.OpenId)) == botOpenID
		if isSelf {
			out = strings.ReplaceAll(out, key, "")
		} else if name := strings.TrimSpace(strPtr(m.Name)); name != "" {
			out = strings.ReplaceAll(out, key, "@"+name)
		}
	}
	out = mentionRe.ReplaceAllString(out, "")
	return strings.TrimSpace(out)
}

func NewFeishuPlatform(cfg config.FeishuConfig) (*FeishuPlatform, error) {
	if strings.TrimSpace(cfg.AppID) == "" || strings.TrimSpace(cfg.AppSecret) == "" {
		return nil, fmt.Errorf("feishu app_id / app_secret is empty")
	}
	httpClient := &http.Client{Timeout: 30 * time.Second}
	cli := lark.NewClient(cfg.AppID, cfg.AppSecret, lark.WithHttpClient(httpClient))
	return &FeishuPlatform{
		cfg:     cfg,
		client:  cli,
		seenMap: make(map[string]struct{}, 2048),
		seenQ:   make([]string, 0, 2048),
	}, nil
}

func (f *FeishuPlatform) Name() string { return "feishu" }

func (f *FeishuPlatform) dedup(msgID string) bool {
	if msgID == "" {
		return false
	}
	f.seenMu.Lock()
	defer f.seenMu.Unlock()
	if _, exists := f.seenMap[msgID]; exists {
		return false
	}
	f.seenMap[msgID] = struct{}{}
	f.seenQ = append(f.seenQ, msgID)
	if len(f.seenQ) > 2000 {
		oldest := f.seenQ[0]
		f.seenQ = f.seenQ[1:]
		delete(f.seenMap, oldest)
	}
	return true
}

func (f *FeishuPlatform) Start(ctx context.Context, onMsg MessageHandler, onCard CardActionHandler) error {
	coalescer := newInboundCoalescer(
		time.Duration(f.cfg.EffectiveCoalesceWindowMs())*time.Millisecond,
		time.Duration(f.cfg.EffectiveImageStageTimeoutSec())*time.Second,
		onMsg,
	)
	defer coalescer.Stop()

	handler := dispatcher.NewEventDispatcher("", "").
		OnP2MessageRecalledV1(func(_ context.Context, event *larkim.P2MessageRecalledV1) error {
			if event != nil && event.Event != nil {
				coalescer.MarkRecalled(strPtr(event.Event.MessageId))
			}
			return nil
		}).
		OnP2MessageReceiveV1(func(_ context.Context, event *larkim.P2MessageReceiveV1) error {
			if event == nil || event.Event == nil || event.Event.Message == nil || event.Event.Sender == nil {
				return nil
			}
			sender := event.Event.Sender
			if sender.SenderType != nil && *sender.SenderType == "app" {
				return nil
			}
			msg := event.Event.Message
			msgID := strPtr(msg.MessageId)
			if !f.dedup(msgID) {
				return nil
			}
			chatType := strPtr(msg.ChatType)
			if chatType == "" {
				chatType = "p2p"
			}
			var botOpenID string
			mentioned := false
			if len(msg.Mentions) > 0 {
				botOpenID = f.ensureBotOpenID(ctx)
				mentioned = isBotMentioned(msg.Mentions, botOpenID)
			}
			if f.shouldIgnoreByMention(chatType, mentioned) {
				return nil
			}

			var senderID string
			if sender.SenderId != nil {
				senderID = strPtr(sender.SenderId.OpenId)
			}
			text, atts := parseFeishuContent(strPtr(msg.MessageType), strPtr(msg.Content))
			cleanText := stripBotMentions(text, msg.Mentions, botOpenID)
			if cleanText == "" && len(atts) == 0 {
				return nil
			}

			in := types.InboundMsg{
				Platform:    "feishu",
				MessageID:   msgID,
				ChatID:      strPtr(msg.ChatId),
				ChatType:    chatType,
				ThreadID:    strPtr(msg.RootId),
				ParentID:    strPtr(msg.ParentId),
				SenderID:    senderID,
				Text:        cleanText,
				Mentioned:   mentioned,
				Attachments: atts,
				ReceivedAt:  time.Now(),
			}
			// Buffer through coalescer / image stager so WS event loop never stalls.
			coalescer.Submit(in)
			return nil
		}).
		OnP2CardActionTrigger(func(cctx context.Context, event *callback.CardActionTriggerEvent) (*callback.CardActionTriggerResponse, error) {
			resp := &callback.CardActionTriggerResponse{}
			if onCard == nil || event == nil || event.Event == nil || event.Event.Action == nil || event.Event.Operator == nil {
				resp.Toast = &callback.Toast{Type: "error", Content: "无效的卡片回调事件"}
				return resp, nil
			}
			act := types.CardAction{
				Platform: "feishu",
				Operator: event.Event.Operator.OpenID,
				Value:    event.Event.Action.Value,
			}
			if event.Event.Context != nil {
				act.ChatID = event.Event.Context.OpenChatID
				act.MessageID = event.Event.Context.OpenMessageID
			}
			res, err := onCard(cctx, act)
			if err != nil {
				resp.Toast = &callback.Toast{Type: "error", Content: err.Error()}
				return resp, nil
			}
			if res != nil {
				if res.ToastContent != "" {
					tType := res.ToastType
					if tType == "" {
						tType = "info"
					}
					resp.Toast = &callback.Toast{Type: tType, Content: res.ToastContent}
				}
				if res.Card != nil {
					resp.Card = &callback.Card{Type: "raw", Data: res.Card}
				}
			}
			return resp, nil
		})

	backoff := 2 * time.Second
	const maxBackoff = 30 * time.Second

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		wsClient := larkws.NewClient(
			f.cfg.AppID,
			f.cfg.AppSecret,
			larkws.WithEventHandler(handler),
			larkws.WithLogLevel(larkcore.LogLevelInfo),
			larkws.WithAutoReconnect(true),
			larkws.WithOnReady(func() {
				backoff = 2 * time.Second
				log.Printf("[feishu] WS connection ready")
				go f.ensureBotOpenID(ctx)
			}),
			larkws.WithOnReconnecting(func() {
				log.Printf("[feishu] WS connection dropped, SDK auto-reconnecting...")
			}),
			larkws.WithOnReconnected(func() {
				backoff = 2 * time.Second
				log.Printf("[feishu] WS reconnected successfully")
			}),
			larkws.WithOnDisconnected(func() {
				log.Printf("[feishu] WS disconnected")
			}),
			larkws.WithOnError(func(err error) {
				log.Printf("[feishu] WS error: %v", err)
			}),
		)

		log.Printf("[feishu] starting official WS long-connection client")
		err := wsClient.Start(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		log.Printf("[feishu] WS client exited unexpectedly (%v); recreating client in %s...", err, backoff)

		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

func (f *FeishuPlatform) Send(ctx context.Context, target types.Target, msg types.OutboundMsg) (string, error) {
	if msg.RawCard != nil {
		cardJSON, err := json.Marshal(msg.RawCard)
		if err != nil {
			return "", err
		}
		id, err := f.sendPayload(ctx, target, larkim.MsgTypeInteractive, string(cardJSON))
		if err == nil && id != "" {
			f.notifySent(id, target, msg)
		}
		return id, err
	}

	chunks := splitFeishuMarkdown(msg.Markdown, feishuMaxTablesPerCard, feishuMaxCardMarkdownBytes)
	var firstID string
	for i, chunk := range chunks {
		partTitle := formatPartTitle(msg.Title, i, len(chunks))
		partMsg := msg
		partMsg.Title = partTitle
		partMsg.Markdown = chunk
		if i < len(chunks)-1 {
			partMsg.StopRunKey = ""
			partMsg.ToolSteps = nil
		}
		id, err := f.sendMarkdownCardWithFallback(ctx, target, partMsg)
		if err != nil {
			return firstID, err
		}
		if id != "" {
			f.notifySent(id, target, types.OutboundMsg{
				Title:    partTitle,
				Markdown: chunk,
				Template: msg.Template,
			})
		}
		if firstID == "" {
			firstID = id
		}
	}
	return firstID, nil
}

func (f *FeishuPlatform) sendMarkdownCardWithFallback(ctx context.Context, target types.Target, msg types.OutboundMsg) (string, error) {
	cardJSON, err := json.Marshal(BuildMarkdownCardFromOutbound(msg))
	if err != nil {
		return "", err
	}
	id, sendErr := f.sendPayload(ctx, target, larkim.MsgTypeInteractive, string(cardJSON))
	if sendErr == nil {
		return id, nil
	}
	if ctx.Err() != nil {
		return "", sendErr
	}

	log.Printf("[feishu] card send failed (%v); attempting fallback delivery", sendErr)

	// Fallback 1: wrap markdown tables as code blocks to bypass Feishu card table limits.
	if countMarkdownTables(msg.Markdown) > 0 {
		degraded := msg
		degraded.Markdown = degradeMarkdownTablesToCodeBlocks(msg.Markdown)
		degradedJSON, mErr := json.Marshal(BuildMarkdownCardFromOutbound(degraded))
		if mErr == nil {
			if id2, err2 := f.sendPayload(ctx, target, larkim.MsgTypeInteractive, string(degradedJSON)); err2 == nil {
				log.Printf("[feishu] card send succeeded after degrading tables to code blocks")
				return id2, nil
			} else {
				log.Printf("[feishu] degraded card send also failed (%v); falling back to plain text", err2)
			}
		}
	}

	// Fallback 2: split and deliver as plain text messages so replies are never silently dropped.
	textID, textErr := f.sendPlainTextFallback(ctx, target, msg.Title, msg.Markdown)
	if textErr != nil {
		return "", fmt.Errorf("%w (plain text fallback failed: %v)", sendErr, textErr)
	}
	log.Printf("[feishu] delivered response via plain text fallback")
	return textID, nil
}

func (f *FeishuPlatform) sendPlainTextFallback(ctx context.Context, target types.Target, title, body string) (string, error) {
	full := strings.TrimSpace(body)
	if full == "" {
		full = "…"
	}
	if strings.TrimSpace(title) != "" {
		full = fmt.Sprintf("【%s】\n%s", strings.TrimSpace(title), full)
	}
	parts := splitTextByBytes(full, feishuMaxTextChunkBytes)
	var firstID string
	for _, part := range parts {
		payload, err := json.Marshal(map[string]string{"text": part})
		if err != nil {
			return firstID, err
		}
		id, err := f.sendPayload(ctx, target, larkim.MsgTypeText, string(payload))
		if err != nil {
			return firstID, err
		}
		if firstID == "" {
			firstID = id
		}
	}
	return firstID, nil
}

func (f *FeishuPlatform) sendPayload(ctx context.Context, target types.Target, msgType, content string) (string, error) {
	if f.sendPayloadFn != nil {
		return f.sendPayloadFn(ctx, target, msgType, content)
	}
	if target.ReplyToID != "" {
		req := larkim.NewReplyMessageReqBuilder().
			MessageId(target.ReplyToID).
			Body(larkim.NewReplyMessageReqBodyBuilder().
				MsgType(msgType).
				Content(content).
				Build()).
			Build()
		resp, err := f.client.Im.Message.Reply(ctx, req)
		if err != nil {
			return "", fmt.Errorf("feishu reply %s: %w", msgType, err)
		}
		if !resp.Success() {
			return "", fmt.Errorf("feishu reply %s failed code=%d msg=%s", msgType, resp.Code, resp.Msg)
		}
		if resp.Data != nil {
			return strPtr(resp.Data.MessageId), nil
		}
		return "", nil
	}

	receiveID := target.ChatID
	receiveType := "chat_id"
	if strings.HasPrefix(receiveID, "ou_") {
		receiveType = "open_id"
	}
	req := larkim.NewCreateMessageReqBuilder().
		ReceiveIdType(receiveType).
		Body(larkim.NewCreateMessageReqBodyBuilder().
			ReceiveId(receiveID).
			MsgType(msgType).
			Content(content).
			Build()).
		Build()
	resp, err := f.client.Im.Message.Create(ctx, req)
	if err != nil {
		return "", fmt.Errorf("feishu create %s: %w", msgType, err)
	}
	if !resp.Success() {
		return "", fmt.Errorf("feishu create %s failed code=%d msg=%s", msgType, resp.Code, resp.Msg)
	}
	if resp.Data != nil {
		return strPtr(resp.Data.MessageId), nil
	}
	return "", nil
}

func (f *FeishuPlatform) Update(ctx context.Context, msgID string, msg types.OutboundMsg) error {
	if msgID == "" {
		return nil
	}
	card := msg.RawCard
	if card == nil {
		card = BuildMarkdownCardFromOutbound(msg)
	}
	cardJSON, err := json.Marshal(card)
	if err != nil {
		return err
	}
	patchErr := f.patchCardPayload(ctx, msgID, string(cardJSON))
	if patchErr == nil {
		f.notifySent(msgID, types.Target{}, msg)
		return nil
	}
	if msg.RawCard != nil || ctx.Err() != nil {
		return patchErr
	}
	if countMarkdownTables(msg.Markdown) > 0 {
		degraded := msg
		degraded.Markdown = degradeMarkdownTablesToCodeBlocks(msg.Markdown)
		if degradedJSON, mErr := json.Marshal(BuildMarkdownCardFromOutbound(degraded)); mErr == nil {
			if err2 := f.patchCardPayload(ctx, msgID, string(degradedJSON)); err2 == nil {
				log.Printf("[feishu] card update succeeded after degrading tables msg_id=%s", msgID)
				f.notifySent(msgID, types.Target{}, msg)
				return nil
			}
		}
	}
	return patchErr
}

func (f *FeishuPlatform) patchCardPayload(ctx context.Context, msgID, content string) error {
	if f.patchCardFn != nil {
		return f.patchCardFn(ctx, msgID, content)
	}
	req := larkim.NewPatchMessageReqBuilder().
		MessageId(msgID).
		Body(larkim.NewPatchMessageReqBodyBuilder().
			Content(content).
			Build()).
		Build()
	resp, err := f.client.Im.Message.Patch(ctx, req)
	if err != nil {
		return fmt.Errorf("feishu patch card: %w", err)
	}
	if !resp.Success() {
		return fmt.Errorf("feishu patch card failed code=%d msg=%s", resp.Code, resp.Msg)
	}
	return nil
}

func (f *FeishuPlatform) Ack(ctx context.Context, msgID string) error {
	if msgID == "" || f.cfg.AckEmoji == "" {
		return nil
	}
	req := larkim.NewCreateMessageReactionReqBuilder().
		MessageId(msgID).
		Body(larkim.NewCreateMessageReactionReqBodyBuilder().
			ReactionType(larkim.NewEmojiBuilder().EmojiType(f.cfg.AckEmoji).Build()).
			Build()).
		Build()
	resp, err := f.client.Im.MessageReaction.Create(ctx, req)
	if err != nil {
		return err
	}
	if !resp.Success() {
		return fmt.Errorf("feishu ack reaction failed code=%d msg=%s", resp.Code, resp.Msg)
	}
	return nil
}

func (f *FeishuPlatform) GetMessageText(ctx context.Context, msgID string) (string, error) {
	if msgID == "" {
		return "", nil
	}
	req := larkim.NewGetMessageReqBuilder().MessageId(msgID).Build()
	resp, err := f.client.Im.Message.Get(ctx, req)
	if err != nil {
		return "", err
	}
	if !resp.Success() || resp.Data == nil || len(resp.Data.Items) == 0 {
		return "", nil
	}
	item := resp.Data.Items[0]
	if item.Body == nil {
		return "", nil
	}
	txt, _ := parseFeishuContent(strPtr(item.MsgType), strPtr(item.Body.Content))
	return strings.TrimSpace(txt), nil
}

func (f *FeishuPlatform) Download(ctx context.Context, msgID string, att types.Attachment, destDir string) (string, error) {
	if err := os.MkdirAll(destDir, 0o755); err != nil {
		return "", err
	}
	resType := "file"
	name := filepath.Base(att.Name)
	if att.IsImage {
		resType = "image"
		if name == "" || name == "." {
			name = att.Key + ".png"
		}
	} else if name == "" || name == "." {
		name = att.Key
	}

	req := larkim.NewGetMessageResourceReqBuilder().
		MessageId(msgID).
		FileKey(att.Key).
		Type(resType).
		Build()
	resp, err := f.client.Im.MessageResource.Get(ctx, req)
	if err != nil {
		return "", fmt.Errorf("feishu download resource: %w", err)
	}
	if !resp.Success() {
		return "", fmt.Errorf("feishu download resource failed code=%d msg=%s", resp.Code, resp.Msg)
	}

	destPath := filepath.Join(destDir, name)
	out, err := os.Create(destPath)
	if err != nil {
		return "", err
	}
	defer out.Close()
	if _, err := io.Copy(out, resp.File); err != nil {
		return "", err
	}
	return destPath, nil
}

func (f *FeishuPlatform) Upload(ctx context.Context, target types.Target, filePath string, isImage bool) error {
	file, err := os.Open(filePath)
	if err != nil {
		return fmt.Errorf("open %s: %w", filePath, err)
	}
	defer file.Close()

	var msgType string
	var content string
	if isImage {
		req := larkim.NewCreateImageReqBuilder().
			Body(larkim.NewCreateImageReqBodyBuilder().
				ImageType("message").
				Image(file).
				Build()).
			Build()
		resp, err := f.client.Im.Image.Create(ctx, req)
		if err != nil {
			return fmt.Errorf("feishu upload image: %w", err)
		}
		if !resp.Success() || resp.Data == nil {
			return fmt.Errorf("feishu upload image failed code=%d msg=%s", resp.Code, resp.Msg)
		}
		msgType = larkim.MsgTypeImage
		b, _ := json.Marshal(map[string]string{"image_key": strPtr(resp.Data.ImageKey)})
		content = string(b)
	} else {
		ext := strings.TrimPrefix(strings.ToLower(filepath.Ext(filePath)), ".")
		ft := mapFeishuFileType(ext)
		req := larkim.NewCreateFileReqBuilder().
			Body(larkim.NewCreateFileReqBodyBuilder().
				FileType(ft).
				FileName(filepath.Base(filePath)).
				File(file).
				Build()).
			Build()
		resp, err := f.client.Im.File.Create(ctx, req)
		if err != nil {
			return fmt.Errorf("feishu upload file: %w", err)
		}
		if !resp.Success() || resp.Data == nil {
			return fmt.Errorf("feishu upload file failed code=%d msg=%s", resp.Code, resp.Msg)
		}
		msgType = larkim.MsgTypeFile
		b, _ := json.Marshal(map[string]string{"file_key": strPtr(resp.Data.FileKey)})
		content = string(b)
	}

	if target.ReplyToID != "" {
		req := larkim.NewReplyMessageReqBuilder().
			MessageId(target.ReplyToID).
			Body(larkim.NewReplyMessageReqBodyBuilder().
				MsgType(msgType).
				Content(content).
				Build()).
			Build()
		resp, err := f.client.Im.Message.Reply(ctx, req)
		if err != nil {
			return err
		}
		if !resp.Success() {
			return fmt.Errorf("feishu reply attachment failed code=%d msg=%s", resp.Code, resp.Msg)
		}
		return nil
	}

	receiveID := target.ChatID
	receiveType := "chat_id"
	if strings.HasPrefix(receiveID, "ou_") {
		receiveType = "open_id"
	}
	req := larkim.NewCreateMessageReqBuilder().
		ReceiveIdType(receiveType).
		Body(larkim.NewCreateMessageReqBodyBuilder().
			ReceiveId(receiveID).
			MsgType(msgType).
			Content(content).
			Build()).
		Build()
	resp, err := f.client.Im.Message.Create(ctx, req)
	if err != nil {
		return err
	}
	if !resp.Success() {
		return fmt.Errorf("feishu send attachment failed code=%d msg=%s", resp.Code, resp.Msg)
	}
	return nil
}

// BuildMarkdownCard constructs a clean Feishu Card 2.0 payload.
func BuildMarkdownCard(title, markdown, template string) map[string]any {
	return BuildMarkdownCardFromOutbound(types.OutboundMsg{
		Title:    title,
		Markdown: markdown,
		Template: template,
	})
}

// BuildMarkdownCardFromOutbound builds a Feishu Card 2.0 payload with native
// streaming_mode, chat-list summary, email masking, collapsible tool panels,
// and an optional in-flight Stop button.
func BuildMarkdownCardFromOutbound(msg types.OutboundMsg) map[string]any {
	template := msg.Template
	if template == "" {
		template = "blue"
	}
	markdown := msg.Markdown
	// Keep within Feishu interactive card payload safety limit (~30KB JSON).
	const maxBodyBytes = 20000
	if len(markdown) > maxBodyBytes {
		markdown = truncateUTF8Bytes(markdown, maxBodyBytes) + "\n\n> ⚠️ 内容较长已截断显示，如需完整明细可让助手导出文件发送。"
	}
	if strings.TrimSpace(markdown) == "" {
		markdown = "…"
	}
	markdown = MaskEmails(markdown)
	summary := MaskEmails(buildCardSummary(msg.Summary, msg.Title, markdown))

	elements := make([]map[string]any, 0, 3)
	elements = append(elements, map[string]any{
		"tag":     "markdown",
		"content": markdown,
	})

	if len(msg.ToolSteps) > 0 {
		var tb strings.Builder
		for _, step := range msg.ToolSteps {
			tb.WriteString("- ")
			tb.WriteString(MaskEmails(step))
			tb.WriteByte('\n')
		}
		toolBody := strings.TrimSpace(tb.String())
		if len(msg.ToolSteps) >= 3 {
			elements = append(elements, map[string]any{
				"tag":      "collapsible_panel",
				"expanded": false,
				"header": map[string]any{
					"title": map[string]any{
						"tag":     "plain_text",
						"content": fmt.Sprintf("🔧 工具调用（%d 步）", len(msg.ToolSteps)),
					},
				},
				"elements": []map[string]any{
					{"tag": "markdown", "content": toolBody},
				},
			})
		} else {
			elements = append(elements, map[string]any{
				"tag":     "markdown",
				"content": toolBody,
			})
		}
	}

	if strings.TrimSpace(msg.StopRunKey) != "" {
		elements = append(elements, map[string]any{
			"tag":  "button",
			"type": "danger",
			"size": "small",
			"text": map[string]any{"tag": "plain_text", "content": "⏹ 停止"},
			"value": map[string]any{
				"bridge_action": "stop_turn",
				"run_key":       strings.TrimSpace(msg.StopRunKey),
			},
		})
	}

	card := map[string]any{
		"schema": "2.0",
		"config": map[string]any{
			"wide_screen_mode": true,
			"update_multi":     true,
			"streaming_mode":   msg.Streaming,
			"summary": map[string]any{
				"content": summary,
			},
		},
		"body": map[string]any{
			"elements": elements,
		},
	}
	if msg.Title != "" {
		card["header"] = map[string]any{
			"title": map[string]any{
				"tag":     "plain_text",
				"content": MaskEmails(msg.Title),
			},
			"template": template,
		}
	}
	return card
}

func parseFeishuContent(msgType, raw string) (string, []types.Attachment) {
	var data map[string]any
	if err := json.Unmarshal([]byte(raw), &data); err != nil {
		return raw, nil
	}
	switch msgType {
	case "text":
		t, _ := data["text"].(string)
		return t, nil
	case "image":
		k, _ := data["image_key"].(string)
		var atts []types.Attachment
		if k != "" {
			atts = append(atts, types.Attachment{Key: k, Name: k + ".png", IsImage: true})
		}
		return "[用户发送了一张图片]", atts
	case "file":
		k, _ := data["file_key"].(string)
		n, _ := data["file_name"].(string)
		if n == "" {
			n = "attachment"
		}
		var atts []types.Attachment
		if k != "" {
			atts = append(atts, types.Attachment{Key: k, Name: n, IsImage: false})
		}
		return fmt.Sprintf("[用户发送了文件: %s]", n), atts
	case "post":
		var parts []string
		var atts []types.Attachment
		if title, _ := data["title"].(string); title != "" {
			parts = append(parts, title)
		}
		if content, ok := data["content"].([]any); ok {
			for _, p := range content {
				row, ok := p.([]any)
				if !ok {
					continue
				}
				var line strings.Builder
				for _, elem := range row {
					m, ok := elem.(map[string]any)
					if !ok {
						continue
					}
					tag, _ := m["tag"].(string)
					switch tag {
					case "text":
						if s, _ := m["text"].(string); s != "" {
							line.WriteString(s)
						}
					case "a":
						t, _ := m["text"].(string)
						h, _ := m["href"].(string)
						line.WriteString(fmt.Sprintf("%s (%s)", t, h))
					case "img":
						if k, _ := m["image_key"].(string); k != "" {
							atts = append(atts, types.Attachment{Key: k, Name: k + ".png", IsImage: true})
						}
					}
				}
				if line.Len() > 0 {
					parts = append(parts, line.String())
				}
			}
		}
		return strings.Join(parts, "\n"), atts
	case "interactive":
		// Extract readable text when user quotes a bot card (supports both Card 2.0
		// payloads and Feishu im.v1.message.get degraded card JSON with title/text).
		title, body := ExtractCardText(data)
		switch {
		case title != "" && body != "":
			return title + "\n" + body, nil
		case title != "":
			return title, nil
		default:
			return body, nil
		}
	default:
		return raw, nil
	}
}

var feishuCardFallbackPlaceholders = map[string]struct{}{
	"请升级至最新版本客户端，以查看内容": {},
	"请升级至最新版本客户端,以查看内容": {},
	"please upgrade to the latest version to view this content": {},
}

func isFeishuCardPlaceholder(s string) bool {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return true
	}
	_, ok := feishuCardFallbackPlaceholders[strings.ToLower(trimmed)]
	return ok
}

// ExtractCardText extracts a readable (title, body) pair from either a full Feishu
// Card 2.0 / 1.0 JSON object or the degraded interactive JSON returned by
// im.v1.message.get, filtering out Feishu's Card 2.0 upgrade placeholder text.
func ExtractCardText(data map[string]any) (string, string) {
	if len(data) == 0 {
		return "", ""
	}
	var title string
	if t, ok := data["title"].(string); ok {
		title = strings.TrimSpace(t)
	}
	if title == "" {
		if hdr, ok := data["header"].(map[string]any); ok {
			if tObj, ok := hdr["title"].(map[string]any); ok {
				if c, ok := tObj["content"].(string); ok {
					title = strings.TrimSpace(c)
				}
			}
		}
	}

	var parts []string
	appendPart := func(s string) {
		s = strings.TrimSpace(s)
		if s == "" || isFeishuCardPlaceholder(s) {
			return
		}
		if title != "" && s == title {
			return
		}
		if len(parts) > 0 && parts[len(parts)-1] == s {
			return
		}
		parts = append(parts, s)
	}

	extractCardParts(data, appendPart)
	return title, strings.Join(parts, "\n")
}

func extractCardParts(v any, emit func(string)) {
	switch x := v.(type) {
	case map[string]any:
		// Skip header since title is extracted separately; skip button values/metadata.
		if tag, _ := x["tag"].(string); tag == "button" {
			if tObj, ok := x["text"].(map[string]any); ok {
				if c, ok := tObj["content"].(string); ok {
					emit("[" + strings.TrimSpace(c) + "]")
				}
			}
			return
		}
		if c, ok := x["content"].(string); ok && c != "" {
			emit(c)
		}
		if t, ok := x["text"].(string); ok && t != "" {
			emit(t)
		}
		// Walk body/elements/columns/text in a deterministic order where possible.
		for _, k := range []string{"body", "elements", "columns", "text", "fields", "note"} {
			if val, exists := x[k]; exists {
				extractCardParts(val, emit)
			}
		}
		for k, val := range x {
			switch k {
			case "header", "title", "content", "text", "body", "elements", "columns", "fields", "note", "config", "value", "schema", "tag", "template", "type", "image_key", "img_key":
				continue
			}
			extractCardParts(val, emit)
		}
	case []any:
		for _, item := range x {
			extractCardParts(item, emit)
		}
	case []map[string]any:
		for _, item := range x {
			extractCardParts(item, emit)
		}
	}
}

func mapFeishuFileType(ext string) string {
	switch ext {
	case "pdf", "doc", "docx", "xls", "xlsx", "ppt", "pptx", "mp4", "opus":
		if ext == "docx" {
			return "doc"
		}
		if ext == "xlsx" {
			return "xls"
		}
		if ext == "pptx" {
			return "ppt"
		}
		return ext
	default:
		return "stream"
	}
}

func strPtr(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}
