package cron

import (
	"context"
	"fmt"
	"log"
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
	_ = s.store.UpdateCronJobRunStatus(job.ID, status)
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
