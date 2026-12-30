package cron

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/52llm/cc-bridge/internal/store"
	"github.com/52llm/cc-bridge/internal/types"
)

func TestValidateExprSingleAndMulti(t *testing.T) {
	valid := []string{
		"0 10 * * *",
		"0 10 * * *; 30 14 * * *",
		" 0 10 * * * ; 30 14 * * * ; ",
	}
	for _, expr := range valid {
		if err := ValidateExpr(expr); err != nil {
			t.Fatalf("expected valid expr %q, got error: %v", expr, err)
		}
	}

	invalid := []string{
		"",
		" ; ",
		"0 10 * * *; bad expr",
		"99 10 * * *",
	}
	for _, expr := range invalid {
		if err := ValidateExpr(expr); err == nil {
			t.Fatalf("expected error for invalid expr %q, got nil", expr)
		}
	}
}

func TestSchedulerRegistersMultiScheduleJob(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	_, err = st.UpsertCronJob(types.CronJob{
		ID:          "job1",
		Name:        "multi-slot",
		Expr:        "0 10 * * *; 30 14 * * *",
		Timezone:    "Asia/Shanghai",
		Workspace:   "main",
		Agent:       "codex",
		Prompt:      "ping",
		TargetIMKey: "feishu:oc_test",
		Enabled:     true,
	})
	if err != nil {
		t.Fatalf("insert cron job: %v", err)
	}

	sched := NewScheduler(st, nil)
	if err := sched.Reload(); err != nil {
		t.Fatalf("reload scheduler: %v", err)
	}
	if got := len(sched.entryIDs["job1"]); got != 2 {
		t.Fatalf("expected 2 cron entries for multi-schedule job, got %d", got)
	}
}

func TestCronMaxRunsAndExpiresAt(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// 1. ParseExpiresAt handles relative durations, dates, RFC3339, and rejects garbage.
	for _, raw := range []string{"2h", "+30m", "2d", "2099-01-02", "2099-01-02 18:30", "2099-01-02T18:30:00+08:00"} {
		out, err := ParseExpiresAt(raw, "Asia/Shanghai")
		if err != nil || out == "" {
			t.Fatalf("expected ParseExpiresAt(%q) to succeed, got out=%q err=%v", raw, out, err)
		}
	}
	if _, err := ParseExpiresAt("not-a-time", "Asia/Shanghai"); err == nil {
		t.Fatalf("expected error for invalid expires_at")
	}

	// 2. max_runs=2 executes twice then auto-disables.
	runs := 0
	sched := NewScheduler(st, func(_ context.Context, _ types.CronJob) (string, string, error) {
		runs++
		return "done", "om_cron", nil
	})
	job, err := st.UpsertCronJob(types.CronJob{
		ID:          "once2",
		Name:        "limited",
		Expr:        "*/10 * * * *",
		Timezone:    "Asia/Shanghai",
		Workspace:   "main",
		Agent:       "codex",
		Prompt:      "check",
		TargetIMKey: "feishu:oc_test",
		Enabled:     true,
		MaxRuns:     2,
	})
	if err != nil {
		t.Fatalf("upsert job: %v", err)
	}
	sched.executeJob(context.Background(), job)
	got1, _ := st.GetCronJob("once2")
	if !got1.Enabled || got1.RunCount != 1 {
		t.Fatalf("after run 1 expected enabled=true run_count=1, got %+v", got1)
	}
	sched.executeJob(context.Background(), *got1)
	got2, _ := st.GetCronJob("once2")
	if got2.Enabled || got2.RunCount != 2 || !strings.Contains(got2.LastStatus, "completed 2/2") {
		t.Fatalf("after run 2 expected auto-disabled run_count=2, got %+v", got2)
	}
	// Third attempt must be skipped.
	sched.executeJob(context.Background(), *got2)
	if runs != 2 {
		t.Fatalf("expected 2 total runs, got %d", runs)
	}

	// 3. Already-expired job is auto-disabled on Reload without registering entries.
	past := time.Now().Add(-10 * time.Minute).UTC().Format(time.RFC3339)
	_, err = st.UpsertCronJob(types.CronJob{
		ID:          "exp1",
		Name:        "expired",
		Expr:        "*/5 * * * *",
		Timezone:    "Asia/Shanghai",
		Workspace:   "main",
		Agent:       "codex",
		Prompt:      "check",
		TargetIMKey: "feishu:oc_test",
		Enabled:     true,
		ExpiresAt:   past,
	})
	if err != nil {
		t.Fatalf("upsert expired job: %v", err)
	}
	if err := sched.Reload(); err != nil {
		t.Fatalf("reload: %v", err)
	}
	if len(sched.entryIDs["exp1"]) != 0 {
		t.Fatalf("expected expired job not to be scheduled")
	}
	gotExp, _ := st.GetCronJob("exp1")
	if gotExp.Enabled || gotExp.LastStatus != "expired" {
		t.Fatalf("expected expired job disabled with status 'expired', got %+v", gotExp)
	}
}
