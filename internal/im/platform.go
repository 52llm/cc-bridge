package im

import (
	"context"

	"github.com/52llm/cc-bridge/internal/types"
)

type MessageHandler func(msg types.InboundMsg)
type CardActionHandler func(ctx context.Context, act types.CardAction) (*types.CardActionResp, error)

type SentCallback func(msgID string, target types.Target, msg types.OutboundMsg)

// SentRecorder is optionally implemented by platforms that can notify the engine
// whenever a message or split card part is sent or updated.
type SentRecorder interface {
	SetOnSent(fn SentCallback)
}

// Platform abstracts any IM backend (Feishu WS, Telegram Long Polling, Slack Socket Mode, etc.).
type Platform interface {
	Name() string
	Start(ctx context.Context, onMsg MessageHandler, onCard CardActionHandler) error
	Send(ctx context.Context, target types.Target, msg types.OutboundMsg) (msgID string, err error)
	Update(ctx context.Context, msgID string, msg types.OutboundMsg) error
	Ack(ctx context.Context, msgID string) error
	GetMessageText(ctx context.Context, msgID string) (string, error)
	Download(ctx context.Context, msgID string, att types.Attachment, destDir string) (localPath string, err error)
	Upload(ctx context.Context, target types.Target, filePath string, isImage bool) error
}
