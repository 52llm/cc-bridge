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
	Title      string
	Markdown   string
	Template   string         // Feishu card header color: blue/green/orange/red/grey/wathet
	Streaming  bool           // True while turn is in-flight (enables Card 2.0 streaming_mode)
	Summary    string         // Optional chat-list preview summary (avoids "[卡片消息]")
	StopRunKey string         // Optional run key to render an in-card Stop button while running
	ToolSteps  []string       // Optional tool progress lines (auto-collapsed when >= 3)
	RawCard    map[string]any // Optional full Card 2.0 JSON (overrides Markdown/Title)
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
	IsActive    bool
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

const (
	CronScheduleCron = "cron"
	CronScheduleOnce = "once"

	CronKindAgent  = "agent"
	CronKindRemind = "remind"
	CronKindExec   = "exec"

	CronSessionStateless = "stateless"
	CronSessionJob       = "job"
)

type CronJob struct {
	ID           string `json:"id"`
	Name         string `json:"name"`
	ScheduleType string `json:"schedule_type,omitempty"` // "cron" (default) | "once"
	Expr         string `json:"expr,omitempty"`          // 5-field cron expression (for schedule_type="cron")
	RunAt        string `json:"run_at,omitempty"`        // RFC3339 timestamp (for schedule_type="once")
	Timezone     string `json:"timezone"`
	Kind         string `json:"kind,omitempty"`          // "agent" (default) | "remind" | "exec"
	Workspace    string `json:"workspace"`
	Agent        string `json:"agent"`
	OwnerID      string `json:"owner_id"`
	Prompt       string `json:"prompt,omitempty"`        // AI prompt or remind text
	Command      string `json:"command,omitempty"`       // Shell command (for kind="exec")
	SessionMode  string `json:"session_mode,omitempty"`  // "stateless" (default) | "job"
	ExternalSID  string `json:"external_sid,omitempty"`  // Dedicated external session ID when session_mode="job"
	TargetIMKey  string `json:"target_im_key"`
	Enabled      bool   `json:"enabled"`
	RunCount     int    `json:"run_count"`
	MaxRuns      int    `json:"max_runs,omitempty"`
	ExpiresAt    string `json:"expires_at,omitempty"`
	LastRunAt    string `json:"last_run_at"`
	LastStatus   string `json:"last_status"`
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
