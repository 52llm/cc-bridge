package types

import "time"

// AccessMode represents the unified permission tier mapped to each Harness.
type AccessMode string

const (
	ModeReadOnly  AccessMode = "ro"
	ModeWorkspace AccessMode = "ws"
	ModeFull      AccessMode = "full"
)

func ParseAccessMode(s string) (AccessMode, bool) {
	switch s {
	case string(ModeReadOnly):
		return ModeReadOnly, true
	case string(ModeWorkspace):
		return ModeWorkspace, true
	case string(ModeFull):
		return ModeFull, true
	default:
		return "", false
	}
}

// EventKind is the canonical streaming event category emitted by all Harnesses.
type EventKind string

const (
	EventDelta EventKind = "delta" // Incremental assistant reply text
	EventTool  EventKind = "tool"  // Tool invocation summary (start/done)
	EventUsage EventKind = "usage" // Token usage & context window
	EventDone  EventKind = "done"  // Turn finished, carries external session/thread ID & final text
	EventError EventKind = "error" // Failure, interruption, or timeout
)

type Usage struct {
	InputTokens        int64
	OutputTokens       int64
	CachedTokens       int64
	ModelContextWindow int64
}

type Event struct {
	Kind      EventKind
	Text      string
	ToolName  string
	ToolState string // "start" | "done" | "info"
	SessionID string // External harness thread_id / session_id
	TurnID    string // Optional active turn id (e.g. codex app-server)
	Usage     *Usage
	Err       error
}

// Target identifies a conversation destination on an IM platform.
type Target struct {
	Platform  string // "feishu"
	ChatID    string
	ChatType  string // "p2p" | "group"
	ThreadID  string // Root message / topic ID (empty in p2p)
	ReplyToID string // Specific message ID to reply to
}

type Attachment struct {
	Key      string
	Name     string
	IsImage  bool
	LocalDir string
}

type InboundMsg struct {
	Platform    string
	MessageID   string
	ChatID      string
	ChatType    string // "p2p" | "group"
	ThreadID    string // RootID for group topics
	ParentID    string // Quoted parent message ID
	SenderID    string // e.g. Feishu open_id
	Text        string
	Mentioned   bool
	Attachments []Attachment
	ReceivedAt  time.Time
}

type OutboundMsg struct {
	Title    string
	Markdown string
	Template string         // Feishu card header color: blue/green/orange/red/grey/wathet
	RawCard  map[string]any // Optional full Card 2.0 JSON (overrides Markdown/Title)
}

type CardAction struct {
	Platform  string
	Operator  string // Clicker open_id
	ChatID    string
	MessageID string
	Value     map[string]any
}

type CardActionResp struct {
	ToastType    string         `json:"toast_type,omitempty"` // info/success/warning/error
	ToastContent string         `json:"toast_content,omitempty"`
	ActionType   string         `json:"action_type,omitempty"` // optional audit label override
	Card         map[string]any `json:"card,omitempty"`
}

type Session struct {
	ID          string
	IMKey       string
	Workspace   string
	Agent       string // "codex" | "claude"
	ExternalSID string
	Model       string
	Effort      string
	Mode        AccessMode
	IsActive    bool
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

type ToolCall struct {
	Name   string `json:"name"`
	Status string `json:"status,omitempty"` // "done" | "started" | "info"
}

type Turn struct {
	ID            int64      `json:"id"`
	SessionID     string     `json:"session_id"`
	IMKey         string     `json:"im_key"`
	Workspace     string     `json:"workspace"`
	Agent         string     `json:"agent"`
	SenderID      string     `json:"sender_id,omitempty"`
	Trigger       string     `json:"trigger"` // "im" | "cron"
	Status        string     `json:"status"`  // "ok" | "error" | "aborted"
	DurationMs    int64      `json:"duration_ms"`
	InputTokens   int64      `json:"input_tokens,omitempty"`
	CachedTokens  int64      `json:"cached_tokens,omitempty"`
	OutputTokens  int64      `json:"output_tokens,omitempty"`
	ToolCalls     []ToolCall `json:"tool_calls,omitempty"`
	ErrorText     string     `json:"error_text,omitempty"`
	UserText      string     `json:"user_text"`
	AssistantText string     `json:"assistant_text"`
	CreatedAt     time.Time  `json:"created_at"`
}

type CardActionAudit struct {
	ID         int64     `json:"id"`
	Operator   string    `json:"operator"`
	ChatID     string    `json:"chat_id"`
	MessageID  string    `json:"message_id"`
	ActionType string    `json:"action_type"`
	ToastType  string    `json:"toast_type"`
	DurationMs int64     `json:"duration_ms"`
	ErrorText  string    `json:"error_text,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
}

type CronJob struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Expr        string `json:"expr"`
	Timezone    string `json:"timezone"`
	Workspace   string `json:"workspace"`
	Agent       string `json:"agent"`
	OwnerID     string `json:"owner_id"`
	Prompt      string `json:"prompt"`
	TargetIMKey string `json:"target_im_key"`
	Enabled     bool   `json:"enabled"`
	RunCount    int    `json:"run_count"`
	MaxRuns     int    `json:"max_runs,omitempty"`
	ExpiresAt   string `json:"expires_at,omitempty"`
	LastRunAt   string `json:"last_run_at"`
	LastStatus  string `json:"last_status"`
}

// OutboundRecord persists readable text of messages/cards sent by the bridge so
// quoting Feishu Card 2.0 messages restores full content even across restarts.
type OutboundRecord struct {
	MessageID string    `json:"message_id"`
	IMKey     string    `json:"im_key"`
	Title     string    `json:"title"`
	Body      string    `json:"body"`
	CreatedAt time.Time `json:"created_at"`
}

// ProactiveContext remembers a proactively pushed message so quoting it resumes context.
type ProactiveContext struct {
	JobName   string
	Workspace string
	Summary   string
	SentAt    time.Time
}
