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

type TurnReq struct {
	Prompt          string
	SessionID       string // Empty to start fresh, non-empty to resume
	WorkDir         string
	Mode            types.AccessMode
	Model           string
	ReasoningEffort string
	Images          []string
	Env             map[string]string // Per-turn runtime & IM context env vars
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

type Runner interface {
	Name() string
	StartTurn(ctx context.Context, req TurnReq) (*TurnHandle, error)
	Close() error
}
