package harness

import (
	"context"
	"errors"
	"time"

	"github.com/52llm/cc-bridge/internal/types"
)

var (
	ErrSteerNotSupported = errors.New("harness does not support live turn steering")
	ErrSessionResumeFail = errors.New("external session resume failed")
)

// MCPBridgeEndpoint describes the daemon's local MCP Streamable HTTP endpoint
// projected into a turn with per-turn scoped or admin credentials.
type MCPBridgeEndpoint struct {
	URL         string
	BearerToken string
	SessionKey  string
	Workspace   string
}

// ApprovalRequest is emitted by a Harness when an action needs interactive user confirmation.
type ApprovalRequest struct {
	ID       string
	ToolName string
	Summary  string
	RawInput string
}

// ApprovalDecision is returned by the Host approval callback.
type ApprovalDecision struct {
	Allow  bool
	Reason string
}

type ApprovalFunc func(ctx context.Context, req ApprovalRequest) (ApprovalDecision, error)

type TurnReq struct {
	Prompt          string
	SessionID       string // Empty to start fresh, non-empty to resume
	WorkDir         string
	Mode            types.AccessMode
	Model           string
	ReasoningEffort string
	Images          []string
	Env             map[string]string // Per-turn runtime & IM context env vars
	MCPBridge       *MCPBridgeEndpoint
	OnApproval      ApprovalFunc
	IdleTimeout     time.Duration
	MaxTimeout      time.Duration
	Ephemeral       bool // Release harness thread state after turn completes (e.g. stateless cron)
}

// TurnHandle represents an active turn streaming canonical events.
type TurnHandle struct {
	Events      <-chan types.Event
	SteerFunc   func(ctx context.Context, text string) error
	CancelFunc  func(ctx context.Context) error
	SessionIDFn func() string
}

func (h *TurnHandle) Steer(ctx context.Context, text string) error {
	if h == nil || h.SteerFunc == nil {
		return ErrSteerNotSupported
	}
	return h.SteerFunc(ctx, text)
}

func (h *TurnHandle) Interrupt(ctx context.Context) error {
	if h == nil || h.CancelFunc == nil {
		return nil
	}
	return h.CancelFunc(ctx)
}

// Capabilities declares what runtime features a Harness supports so core
// never needs to branch on concrete agent names.
type Capabilities struct {
	Steer           bool
	Approval        bool
	ReasoningStream bool
	ToolStream      bool
	Resume          bool
}

type Runner interface {
	Name() string
	Capabilities() Capabilities
	StartTurn(ctx context.Context, req TurnReq) (*TurnHandle, error)
	Close() error
}
