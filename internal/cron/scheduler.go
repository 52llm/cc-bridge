package cron

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/52llm/cc-bridge/internal/store"
	"github.com/52llm/cc-bridge/internal/types"
	robfigcron "github.com/robfig/cron/v3"
)

type JobRunnerFunc func(ctx context.Context, job types.CronJob) (summary string, sentMsgID string, err error)

const defaultMisfireGrace = 5 * time.Minute

type Scheduler struct {
	store        *store.Store
	runner       JobRunnerFunc
	misfireGrace time.Duration

	mu       sync.Mutex
	cron     *robfigcron.Cron
	entryIDs map[string][]robfigcron.EntryID
	timers   map[string]*time.Timer
	running  sync.Map // jobID -> struct{}
	started  bool
}

func NewScheduler(st *store.Store, runner JobRunnerFunc) *Scheduler {
	return NewSchedulerWithGrace(st, runner, defaultMisfireGrace)
}

func NewSchedulerWithGrace(st *store.Store, runner JobRunnerFunc, grace time.Duration) *Scheduler {
	if grace < 0 {
		grace = 0
	}
	return &Scheduler{
		store:        st,
		runner:       runner,
		misfireGrace: grace,
		cron:         robfigcron.New(),
		entryIDs:     make(map[string][]robfigcron.EntryID),
		timers:       make(map[string]*time.Timer),
	}
}

func (s *Scheduler) Start() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started {
		return nil
	}
	if err := s.reloadLocked(); err != nil {
		return err
	}
	s.cron.Start()
	s.started = true
	slog.Info("cron scheduler started", "cron_jobs", len(s.entryIDs), "once_timers", len(s.timers))
	return nil
}

func (s *Scheduler) Stop() {
	s.mu.Lock()
	for id, t := range s.timers {
		t.Stop()
		delete(s.timers, id)
	}
	if !s.started {
		s.mu.Unlock()
		return
	}
	s.started = false
	ctx := s.cron.Stop()
	s.mu.Unlock()
	<-ctx.Done()
}

func (s *Scheduler) Reload() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reloadLocked()
}

func (s *Scheduler) reloadLocked() error {
	for id, eids := range s.entryIDs {
		for _, eid := range eids {
			s.cron.Remove(eid)
		}
		delete(s.entryIDs, id)
	}
	for id, t := range s.timers {
		t.Stop()
		delete(s.timers, id)
	}

	jobs, err := s.store.ListCronJobs()
	if err != nil {
		return err
	}
	now := time.Now()
	for _, job := range jobs {
		if !job.Enabled {
			continue
		}
		if reason, expired := jobFinishedReason(job, now); expired {
			slog.Info("cron auto-disabling finished job", "job_id", job.ID, "name", job.Name, "reason", reason)
			_ = s.store.DisableCronJobWithStatus(job.ID, reason)
			continue
		}

		j := job
		if j.ScheduleType == types.CronScheduleOnce {
			s.scheduleOnceLocked(j, now)
			continue
		}

		exprs := splitExprs(j.Expr)
		if len(exprs) == 0 {
			slog.Warn("cron empty expression", "job_id", j.ID)
			continue
		}
		var registered []robfigcron.EntryID
		for _, raw := range exprs {
			spec := raw
			if j.Timezone != "" {
				spec = fmt.Sprintf("CRON_TZ=%s %s", j.Timezone, raw)
			}
			eid, err := s.cron.AddFunc(spec, func() {
				go s.executeJob(context.Background(), j)
			})
			if err != nil {
				slog.Warn("cron invalid expression", "job_id", j.ID, "expr", raw, "err", err)
				for _, prev := range registered {
					s.cron.Remove(prev)
				}
				registered = nil
				break
			}
			registered = append(registered, eid)
		}
		if len(registered) > 0 {
			s.entryIDs[j.ID] = registered
		}
	}
	return nil
}

func (s *Scheduler) scheduleOnceLocked(job types.CronJob, now time.Time) {
	runAt, ok := parseStoredTime(job.RunAt)
	if !ok {
		slog.Warn("cron invalid run_at for once job", "job_id", job.ID, "run_at", job.RunAt)
		_ = s.store.DisableCronJobWithStatus(job.ID, "invalid run_at")
		return
	}
	delay := runAt.Sub(now)
	if delay > 0 {
		s.timers[job.ID] = time.AfterFunc(delay, func() {
			go s.executeJob(context.Background(), job)
		})
		return
	}
	overdue := -delay
	if s.misfireGrace > 0 && overdue <= s.misfireGrace {
		slog.Info("cron running missed once job within grace window", "job_id", job.ID, "name", job.Name, "overdue", overdue.Round(time.Second))
		go s.executeJob(context.Background(), job)
		return
	}
	slog.Info("cron auto-disabling missed once job outside grace window", "job_id", job.ID, "name", job.Name, "overdue", overdue.Round(time.Second))
	_ = s.store.DisableCronJobWithStatus(job.ID, "missed")
}

func (s *Scheduler) RunNow(ctx context.Context, id string) error {
	job, err := s.store.GetCronJob(id)
	if err != nil {
		return err
	}
	if job == nil {
		return fmt.Errorf("cron job %q not found", id)
	}
	go s.executeJob(ctx, *job)
	return nil
}

func (s *Scheduler) executeJob(ctx context.Context, job types.CronJob) {
	if _, loaded := s.running.LoadOrStore(job.ID, struct{}{}); loaded {
		slog.Info("cron job already running, skipping", "job_id", job.ID, "name", job.Name)
		return
	}
	defer s.running.Delete(job.ID)

	if fresh, err := s.store.GetCronJob(job.ID); err == nil && fresh != nil {
		job = *fresh
	}
	if reason, finished := jobFinishedReason(job, time.Now()); finished {
		slog.Info("cron skipping finished job", "job_id", job.ID, "name", job.Name, "reason", reason)
		_ = s.store.DisableCronJobWithStatus(job.ID, reason)
		_ = s.Reload()
		return
	}

	slog.Info("cron executing job", "job_id", job.ID, "name", job.Name, "kind", job.Kind, "ws", job.Workspace, "agent", job.Agent)
	var (
		sentMsgID string
		err       error
	)
	if s.runner != nil {
		_, sentMsgID, err = s.runner(ctx, job)
	}
	status := "ok"
	if err != nil {
		status = "error: " + err.Error()
		slog.Warn("cron job failed", "job_id", job.ID, "err", err)
	} else if sentMsgID == "" {
		status = "ok (silent)"
	}

	disableAfter := job.ScheduleType == types.CronScheduleOnce
	nextCount := job.RunCount + 1
	if job.ScheduleType == types.CronScheduleOnce {
		if err == nil {
			status += " (once completed)"
		}
	} else if job.MaxRuns > 0 && nextCount >= job.MaxRuns {
		disableAfter = true
		if err == nil {
			status += fmt.Sprintf(" (completed %d/%d)", nextCount, job.MaxRuns)
		}
	} else if exp, ok := parseStoredTime(job.ExpiresAt); ok && !time.Now().Before(exp) {
		disableAfter = true
		if err == nil {
			status += " (expired)"
		}
	}
	_, _ = s.store.RecordCronJobRun(job.ID, status, disableAfter)
	if disableAfter {
		slog.Info("cron auto-disabled job after run", "job_id", job.ID, "name", job.Name, "runs", nextCount, "status", status)
		_ = s.Reload()
	}
}

func parseStoredTime(raw string) (time.Time, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return time.Time{}, false
	}
	return t, true
}

func jobFinishedReason(job types.CronJob, now time.Time) (string, bool) {
	if job.ScheduleType == types.CronScheduleOnce && job.RunCount >= 1 {
		return "completed (once)", true
	}
	if job.MaxRuns > 0 && job.RunCount >= job.MaxRuns {
		return fmt.Sprintf("completed (%d/%d)", job.RunCount, job.MaxRuns), true
	}
	if exp, ok := parseStoredTime(job.ExpiresAt); ok && !now.Before(exp) {
		return "expired", true
	}
	return "", false
}

// ParseRunAt parses a one-shot target time into canonical RFC3339.
// Accepts relative durations ("30m", "2h", "+15m", "1d"), time-of-day ("18:30", "18:30:00",
// rolling to tomorrow if already passed today), date+time ("2026-12-30 18:30"), or RFC3339.
func ParseRunAt(raw, tz string) (string, error) {
	return parseRunAtFrom(raw, tz, time.Now())
}

func parseRunAtFrom(raw, tz string, base time.Time) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", fmt.Errorf("run_at is required for once schedule")
	}
	loc := resolveLocation(tz)
	now := base.In(loc)

	rel := strings.TrimPrefix(s, "+")
	if strings.HasSuffix(rel, "d") {
		if days, err := strconv.Atoi(strings.TrimSuffix(rel, "d")); err == nil && days > 0 {
			return now.Add(time.Duration(days) * 24 * time.Hour).Format(time.RFC3339), nil
		}
	}
	if d, err := time.ParseDuration(rel); err == nil && d > 0 {
		return now.Add(d).Format(time.RFC3339), nil
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t.In(loc).Format(time.RFC3339), nil
	}
	for _, layout := range []string{"2006-01-02 15:04:05", "2006-01-02 15:04", "2006-01-02T15:04:05", "2006-01-02T15:04"} {
		if t, err := time.ParseInLocation(layout, s, loc); err == nil {
			return t.Format(time.RFC3339), nil
		}
	}
	for _, layout := range []string{"15:04:05", "15:04"} {
		if tod, err := time.ParseInLocation(layout, s, loc); err == nil {
			target := time.Date(now.Year(), now.Month(), now.Day(), tod.Hour(), tod.Minute(), tod.Second(), 0, loc)
			if !target.After(now) {
				target = target.AddDate(0, 0, 1)
			}
			return target.Format(time.RFC3339), nil
		}
	}
	return "", fmt.Errorf("invalid run_at %q (use 30m/2h/1d, HH:MM, YYYY-MM-DD HH:MM, or RFC3339)", raw)
}

// ParseExpiresAt parses an optional expiration specification into canonical RFC3339.
// Accepts RFC3339, "2006-01-02 15:04", "2006-01-02 15:04:05", "2006-01-02" (end of day),
// or relative durations like "2h", "+30m", "3d".
func ParseExpiresAt(raw, tz string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", nil
	}
	loc := resolveLocation(tz)
	now := time.Now().In(loc)

	rel := strings.TrimPrefix(s, "+")
	if strings.HasSuffix(rel, "d") {
		if days, err := strconv.Atoi(strings.TrimSuffix(rel, "d")); err == nil && days > 0 {
			return now.Add(time.Duration(days) * 24 * time.Hour).Format(time.RFC3339), nil
		}
	}
	if d, err := time.ParseDuration(rel); err == nil && d > 0 {
		return now.Add(d).Format(time.RFC3339), nil
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t.In(loc).Format(time.RFC3339), nil
	}
	for _, layout := range []string{"2006-01-02 15:04:05", "2006-01-02 15:04", "2006-01-02T15:04:05", "2006-01-02T15:04"} {
		if t, err := time.ParseInLocation(layout, s, loc); err == nil {
			return t.Format(time.RFC3339), nil
		}
	}
	if t, err := time.ParseInLocation("2006-01-02", s, loc); err == nil {
		endOfDay := t.Add(24*time.Hour - time.Second)
		return endOfDay.Format(time.RFC3339), nil
	}
	return "", fmt.Errorf("invalid expires_at %q (use RFC3339, YYYY-MM-DD HH:MM, YYYY-MM-DD, or duration like 2h / 3d)", raw)
}

func resolveLocation(tz string) *time.Location {
	if strings.TrimSpace(tz) != "" {
		if l, err := time.LoadLocation(strings.TrimSpace(tz)); err == nil {
			return l
		}
	}
	return time.Local
}

// IsSilentOutput returns true when a scheduled check outputs a sentinel indicating no alert should be sent.
func IsSilentOutput(text string) bool {
	cleaned := strings.Trim(strings.TrimSpace(text), "`\"' \t\r\n")
	if cleaned == "" {
		return true
	}
	return strings.EqualFold(cleaned, "NO_ALERT") ||
		strings.EqualFold(cleaned, "[NO_ALERT]") ||
		strings.EqualFold(cleaned, "SILENT") ||
		strings.EqualFold(cleaned, "[SILENT]")
}

func splitExprs(expr string) []string {
	parts := strings.Split(expr, ";")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

// ValidateExpr validates one or more semicolon-separated standard 5-field cron expressions.
func ValidateExpr(expr string) error {
	exprs := splitExprs(expr)
	if len(exprs) == 0 {
		return fmt.Errorf("empty cron expression")
	}
	parser := robfigcron.NewParser(robfigcron.Minute | robfigcron.Hour | robfigcron.Dom | robfigcron.Month | robfigcron.Dow | robfigcron.Descriptor)
	for _, e := range exprs {
		if _, err := parser.Parse(e); err != nil {
			return fmt.Errorf("%q: %w", e, err)
		}
	}
	return nil
}
