package cron

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/52llm/cc-bridge/internal/store"
	"github.com/52llm/cc-bridge/internal/types"
)

var (
	ErrInvalidInput = errors.New("invalid cron input")
	ErrNotFound     = errors.New("cron job not found")
	ErrForbidden    = errors.New("forbidden cron operation")
)

// WorkspaceResolver looks up a configured workspace name and returns its default agent.
type WorkspaceResolver func(name string) (defaultAgent string, ok bool)

// Scope carries caller authorization context for both IM slash commands and IPC requests.
type Scope struct {
	IsAdmin           bool
	SenderID          string
	SessionKey        string
	ActiveSessionFunc func(imKey string) (senderID string, active bool)
	IsAdminUserFunc   func(userID string) bool
}

type AddRequest struct {
	Name         string
	ScheduleType string // "cron" (default) | "once"
	Expr         string // for schedule_type="cron"
	RunAt        string // for schedule_type="once" (e.g. "2h", "18:30", "2026-12-30 18:30", RFC3339)
	Timezone     string
	Kind         string // "agent" (default) | "remind" | "exec"
	Workspace    string
	Agent        string
	OwnerID      string
	Prompt       string // AI prompt (kind="agent") or reminder text (kind="remind")
	Command      string // Shell command (kind="exec", admin only)
	SessionMode  string // "stateless" (default) | "job" (for kind="agent")
	TargetIMKey  string
	MaxRuns      int
	ExpiresAt    string
}

// Service consolidates cron lifecycle, validation, and scope-based access control
// so slash commands and IPC endpoints stay thin adapters with zero duplicated policy.
type Service struct {
	store     *store.Store
	scheduler *Scheduler
	defaultWS string
	resolveWS WorkspaceResolver
}

func NewService(st *store.Store, defaultWS string, resolveWS WorkspaceResolver, runner JobRunnerFunc) *Service {
	return NewServiceWithGrace(st, defaultWS, resolveWS, runner, defaultMisfireGrace)
}

func NewServiceWithGrace(st *store.Store, defaultWS string, resolveWS WorkspaceResolver, runner JobRunnerFunc, grace time.Duration) *Service {
	return &Service{
		store:     st,
		scheduler: NewSchedulerWithGrace(st, runner, grace),
		defaultWS: defaultWS,
		resolveWS: resolveWS,
	}
}

func (s *Service) Start() error  { return s.scheduler.Start() }
func (s *Service) Stop()         { s.scheduler.Stop() }
func (s *Service) Reload() error { return s.scheduler.Reload() }

func (s *Service) CanAccess(scope Scope, job types.CronJob) bool {
	if scope.IsAdmin {
		return true
	}
	if scope.SessionKey != "" {
		if job.TargetIMKey != scope.SessionKey {
			return false
		}
		if job.OwnerID != "" && scope.SenderID != "" && job.OwnerID != scope.SenderID {
			return false
		}
		if job.OwnerID != "" && scope.IsAdminUserFunc != nil && scope.IsAdminUserFunc(job.OwnerID) {
			return false
		}
		return true
	}
	if scope.ActiveSessionFunc == nil {
		return false
	}
	if _, active := scope.ActiveSessionFunc(job.TargetIMKey); !active {
		return false
	}
	if job.OwnerID != "" && scope.IsAdminUserFunc != nil && scope.IsAdminUserFunc(job.OwnerID) {
		return false
	}
	return true
}

func (s *Service) List(scope Scope) ([]types.CronJob, error) {
	allJobs, err := s.store.ListCronJobs()
	if err != nil {
		return nil, err
	}
	jobs := make([]types.CronJob, 0, len(allJobs))
	for _, j := range allJobs {
		if s.CanAccess(scope, j) {
			jobs = append(jobs, j)
		}
	}
	return jobs, nil
}

func (s *Service) Add(scope Scope, req AddRequest) (types.CronJob, error) {
	name := strings.TrimSpace(req.Name)
	targetIMKey := strings.TrimSpace(req.TargetIMKey)
	if targetIMKey == "" {
		targetIMKey = strings.TrimSpace(scope.SessionKey)
	}
	if name == "" || targetIMKey == "" {
		return types.CronJob{}, fmt.Errorf("%w: name and target_im_key are required", ErrInvalidInput)
	}

	kind := strings.ToLower(strings.TrimSpace(req.Kind))
	if kind == "" {
		if strings.TrimSpace(req.Command) != "" && strings.TrimSpace(req.Prompt) == "" {
			kind = types.CronKindExec
		} else {
			kind = types.CronKindAgent
		}
	}
	switch kind {
	case types.CronKindAgent, types.CronKindRemind, types.CronKindExec:
	default:
		return types.CronJob{}, fmt.Errorf("%w: invalid kind %q (want agent, remind, or exec)", ErrInvalidInput, req.Kind)
	}

	// Shell exec jobs run directly on the host without harness sandboxing -> admin only.
	if kind == types.CronKindExec && !scope.IsAdmin {
		return types.CronJob{}, fmt.Errorf("%w: kind=exec is restricted to bridge admins", ErrForbidden)
	}

	prompt := strings.TrimSpace(req.Prompt)
	command := strings.TrimSpace(req.Command)
	if kind == types.CronKindExec {
		if command == "" {
			return types.CronJob{}, fmt.Errorf("%w: command is required for kind=exec", ErrInvalidInput)
		}
	} else if prompt == "" {
		return types.CronJob{}, fmt.Errorf("%w: prompt is required for kind=%s", ErrInvalidInput, kind)
	}

	schedType := strings.ToLower(strings.TrimSpace(req.ScheduleType))
	if schedType == "" {
		if strings.TrimSpace(req.RunAt) != "" && strings.TrimSpace(req.Expr) == "" {
			schedType = types.CronScheduleOnce
		} else {
			schedType = types.CronScheduleCron
		}
	}
	tz := strings.TrimSpace(req.Timezone)
	if tz == "" {
		tz = "Asia/Shanghai"
	}

	var expr, runAt string
	switch schedType {
	case types.CronScheduleCron:
		expr = strings.TrimSpace(req.Expr)
		if expr == "" {
			return types.CronJob{}, fmt.Errorf("%w: expr is required for schedule_type=cron", ErrInvalidInput)
		}
		if err := ValidateExpr(expr); err != nil {
			return types.CronJob{}, fmt.Errorf("%w: invalid cron expr: %v", ErrInvalidInput, err)
		}
	case types.CronScheduleOnce:
		var err error
		runAt, err = ParseRunAt(req.RunAt, tz)
		if err != nil {
			return types.CronJob{}, fmt.Errorf("%w: %v", ErrInvalidInput, err)
		}
	default:
		return types.CronJob{}, fmt.Errorf("%w: invalid schedule_type %q (want cron or once)", ErrInvalidInput, req.ScheduleType)
	}

	sessMode := strings.ToLower(strings.TrimSpace(req.SessionMode))
	if sessMode == "" {
		sessMode = types.CronSessionStateless
	}
	if sessMode != types.CronSessionStateless && sessMode != types.CronSessionJob {
		return types.CronJob{}, fmt.Errorf("%w: invalid session_mode %q (want stateless or job)", ErrInvalidInput, req.SessionMode)
	}

	ownerID := strings.TrimSpace(req.OwnerID)
	if !scope.IsAdmin {
		if scope.SessionKey != "" {
			if targetIMKey != scope.SessionKey {
				return types.CronJob{}, fmt.Errorf("%w: cannot create cron job for foreign session", ErrForbidden)
			}
			ownerID = strings.TrimSpace(scope.SenderID)
		} else {
			if scope.ActiveSessionFunc == nil {
				return types.CronJob{}, fmt.Errorf("%w: scoped token cannot verify active session", ErrForbidden)
			}
			activeSender, active := scope.ActiveSessionFunc(targetIMKey)
			if !active {
				return types.CronJob{}, fmt.Errorf("%w: scoped token can only create cron jobs for its own active session", ErrForbidden)
			}
			ownerID = activeSender
		}
	} else if ownerID == "" {
		ownerID = strings.TrimSpace(scope.SenderID)
	}

	if req.MaxRuns < 0 {
		return types.CronJob{}, fmt.Errorf("%w: max_runs must be >= 0", ErrInvalidInput)
	}
	expiresAt, err := ParseExpiresAt(req.ExpiresAt, tz)
	if err != nil {
		return types.CronJob{}, fmt.Errorf("%w: %v", ErrInvalidInput, err)
	}

	wsName := strings.TrimSpace(req.Workspace)
	if !scope.IsAdmin || wsName == "" {
		wsName = s.defaultWS
	}
	defaultAgent := ""
	if s.resolveWS != nil {
		var ok bool
		defaultAgent, ok = s.resolveWS(wsName)
		if !ok {
			return types.CronJob{}, fmt.Errorf("%w: unknown workspace: %s", ErrInvalidInput, wsName)
		}
	}
	agent := strings.TrimSpace(req.Agent)
	if agent == "" {
		agent = defaultAgent
	}

	job, err := s.store.UpsertCronJob(types.CronJob{
		Name:         name,
		ScheduleType: schedType,
		Expr:         expr,
		RunAt:        runAt,
		Timezone:     tz,
		Kind:         kind,
		Workspace:    wsName,
		Agent:        agent,
		OwnerID:      ownerID,
		Prompt:       prompt,
		Command:      command,
		SessionMode:  sessMode,
		TargetIMKey:  targetIMKey,
		Enabled:      true,
		MaxRuns:      req.MaxRuns,
		ExpiresAt:    expiresAt,
	})
	if err != nil {
		return types.CronJob{}, err
	}
	_ = s.scheduler.Reload()
	return job, nil
}

func (s *Service) getAuthorized(scope Scope, id string) (*types.CronJob, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return nil, fmt.Errorf("%w: id is required", ErrInvalidInput)
	}
	job, err := s.store.GetCronJob(id)
	if err != nil {
		return nil, err
	}
	if job == nil {
		return nil, ErrNotFound
	}
	if !s.CanAccess(scope, *job) {
		return nil, ErrForbidden
	}
	return job, nil
}

func (s *Service) Delete(scope Scope, id string) (bool, error) {
	if _, err := s.getAuthorized(scope, id); err != nil {
		return false, err
	}
	deleted, err := s.store.DeleteCronJob(id)
	if err != nil {
		return false, err
	}
	_ = s.scheduler.Reload()
	return deleted, nil
}

func (s *Service) SetEnabled(scope Scope, id string, enabled bool) (bool, error) {
	if _, err := s.getAuthorized(scope, id); err != nil {
		return false, err
	}
	updated, err := s.store.SetCronJobEnabled(id, enabled)
	if err != nil {
		return false, err
	}
	_ = s.scheduler.Reload()
	return updated, nil
}

func (s *Service) RunNow(ctx context.Context, scope Scope, id string) error {
	if _, err := s.getAuthorized(scope, id); err != nil {
		return err
	}
	return s.scheduler.RunNow(ctx, id)
}
