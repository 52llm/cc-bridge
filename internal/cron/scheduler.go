package cron

import (
	"context"
	"fmt"
	"log"
	"strconv"
	"strings"
	"sync"
	"time"

	robfigcron "github.com/robfig/cron/v3"
	"github.com/52llm/cc-bridge/internal/store"
	"github.com/52llm/cc-bridge/internal/types"
)

type JobRunnerFunc func(ctx context.Context, job types.CronJob) (summary string, sentMsgID string, err error)

type Scheduler struct {
	store  *store.Store
	runner JobRunnerFunc

	mu        sync.Mutex
	cron      *robfigcron.Cron
	entryIDs  map[string][]robfigcron.EntryID
	running   sync.Map // jobID -> struct{}
	proactive *proactiveCache
	started   bool
}

func NewScheduler(st *store.Store, runner JobRunnerFunc) *Scheduler {
	return &Scheduler{
		store:     st,
		runner:    runner,
		cron:      robfigcron.New(),
		entryIDs:  make(map[string][]robfigcron.EntryID),
		proactive: newProactiveCache(200),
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
	log.Printf("[cron] scheduler started (%d active jobs)", len(s.entryIDs))
	return nil
}

func (s *Scheduler) Stop() {
	s.mu.Lock()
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
	jobs, err := s.store.ListCronJobs()
	if err != nil {
		return err
	}
	for _, job := range jobs {
		if !job.Enabled {
			continue
		}
		if reason, expired := jobFinishedReason(job, time.Now()); expired {
			log.Printf("[cron] auto-disabling job %s (%s): %s", job.ID, job.Name, reason)
			_ = s.store.DisableCronJobWithStatus(job.ID, reason)
			continue
		}
		j := job
		exprs := splitExprs(j.Expr)
		if len(exprs) == 0 {
			log.Printf("[cron] empty expr for job %s", j.ID)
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
				log.Printf("[cron] invalid expr for job %s (%s): %v", j.ID, raw, err)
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
		log.Printf("[cron] job %s (%s) already running, skipping", job.ID, job.Name)
		return
	}
	defer s.running.Delete(job.ID)

	if fresh, err := s.store.GetCronJob(job.ID); err == nil && fresh != nil {
		job = *fresh
	}
	if reason, finished := jobFinishedReason(job, time.Now()); finished {
		log.Printf("[cron] skipping job %s (%s): %s", job.ID, job.Name, reason)
		_ = s.store.DisableCronJobWithStatus(job.ID, reason)
		_ = s.Reload()
		return
	}

	log.Printf("[cron] executing job %s (%s) ws=%s agent=%s", job.ID, job.Name, job.Workspace, job.Agent)
	summary, sentMsgID, err := s.runner(ctx, job)
	status := "ok"
	if err != nil {
		status = "error: " + err.Error()
		log.Printf("[cron] job %s failed: %v", job.ID, err)
	} else if sentMsgID == "" {
		status = "ok (silent)"
	}
	if sentMsgID != "" {
		s.RememberProactive(sentMsgID, types.ProactiveContext{
			JobName:   job.Name,
			Workspace: job.Workspace,
			Summary:   summary,
			SentAt:    time.Now(),
		})
	}

	disableAfter := false
	nextCount := job.RunCount + 1
	if job.MaxRuns > 0 && nextCount >= job.MaxRuns {
		disableAfter = true
		if err == nil {
			status += fmt.Sprintf(" (completed %d/%d)", nextCount, job.MaxRuns)
		}
	} else if exp, ok := parseStoredExpiry(job.ExpiresAt); ok && !time.Now().Before(exp) {
		disableAfter = true
		if err == nil {
			status += " (expired)"
		}
	}
	_, _ = s.store.RecordCronJobRun(job.ID, status, disableAfter)
	if disableAfter {
		log.Printf("[cron] job %s (%s) auto-disabled after run #%d (%s)", job.ID, job.Name, nextCount, status)
		_ = s.Reload()
	}
}

func parseStoredExpiry(raw string) (time.Time, bool) {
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
	if job.MaxRuns > 0 && job.RunCount >= job.MaxRuns {
		return fmt.Sprintf("completed (%d/%d)", job.RunCount, job.MaxRuns), true
	}
	if exp, ok := parseStoredExpiry(job.ExpiresAt); ok && !now.Before(exp) {
		return "expired", true
	}
	return "", false
}

// ParseExpiresAt parses an optional expiration specification into canonical RFC3339.
// Accepts RFC3339, "2006-01-02 15:04", "2006-01-02 15:04:05", "2006-01-02" (end of day),
// or relative durations like "2h", "+30m", "3d".
func ParseExpiresAt(raw, tz string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", nil
	}
	loc := time.Local
	if strings.TrimSpace(tz) != "" {
		if l, err := time.LoadLocation(strings.TrimSpace(tz)); err == nil {
			loc = l
		}
	}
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
		// End of the specified calendar day in target timezone.
		endOfDay := t.Add(24*time.Hour - time.Second)
		return endOfDay.Format(time.RFC3339), nil
	}
	return "", fmt.Errorf("invalid expires_at %q (use RFC3339, YYYY-MM-DD HH:MM, YYYY-MM-DD, or duration like 2h / 3d)", raw)
}

func (s *Scheduler) RememberProactive(msgID string, pctx types.ProactiveContext) {
	if msgID == "" {
		return
	}
	s.proactive.Put(msgID, pctx)
}

func (s *Scheduler) LookupProactive(msgID string) (types.ProactiveContext, bool) {
	if msgID == "" {
		return types.ProactiveContext{}, false
	}
	return s.proactive.Get(msgID)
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

// --- Bounded LRU-like ring cache for proactive messages ---

type proactiveCache struct {
	mu    sync.Mutex
	max   int
	order []string
	data  map[string]types.ProactiveContext
}

func newProactiveCache(max int) *proactiveCache {
	return &proactiveCache{
		max:   max,
		order: make([]string, 0, max),
		data:  make(map[string]types.ProactiveContext, max),
	}
}

func (c *proactiveCache) Put(key string, val types.ProactiveContext) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.data[key]; !exists {
		c.order = append(c.order, key)
		if len(c.order) > c.max {
			old := c.order[0]
			c.order = c.order[1:]
			delete(c.data, old)
		}
	}
	c.data[key] = val
}

func (c *proactiveCache) Get(key string) (types.ProactiveContext, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	v, ok := c.data[key]
	return v, ok
}
