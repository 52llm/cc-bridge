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

func TestParseRunAtAndOnceMisfireGrace(t *testing.T) {
	base := time.Date(2026, 12, 30, 15, 0, 0, 0, time.FixedZone("CST", 8*3600))
	gotTOD, err := parseRunAtFrom("18:30", "Asia/Shanghai", base)
	if err != nil || !strings.Contains(gotTOD, "2026-12-30T18:30:00") {
		t.Fatalf("expected same-day 18:30, got %q err=%v", gotTOD, err)
	}
	gotNextDay, err := parseRunAtFrom("14:00", "Asia/Shanghai", base)
	if err != nil || !strings.Contains(gotNextDay, "2026-12-31T14:00:00") {
		t.Fatalf("expected next-day 14:00, got %q err=%v", gotNextDay, err)
	}
	if _, err := parseRunAtFrom("30m", "Asia/Shanghai", base); err != nil {
		t.Fatalf("expected 30m valid: %v", err)
	}
	if _, err := parseRunAtFrom("garbage", "Asia/Shanghai", base); err == nil {
		t.Fatalf("expected error for invalid run_at")
	}

	st, err := store.Open(filepath.Join(t.TempDir(), "once.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// 1. Missed within grace window -> executed immediately and auto-disabled.
	ran := make(chan string, 2)
	sched := NewSchedulerWithGrace(st, func(_ context.Context, j types.CronJob) (string, string, error) {
		ran <- j.ID
		return "ok", "om_1", nil
	}, 5*time.Minute)

	_, err = st.UpsertCronJob(types.CronJob{
		ID:           "grace_hit",
		Name:         "within-grace",
		ScheduleType: types.CronScheduleOnce,
		RunAt:        time.Now().Add(-30 * time.Second).UTC().Format(time.RFC3339),
		Kind:         types.CronKindRemind,
		Workspace:    "main",
		Prompt:       "ping",
		TargetIMKey:  "feishu:oc_1",
		Enabled:      true,
	})
	if err != nil {
		t.Fatalf("upsert grace_hit: %v", err)
	}
	// 2. Missed outside grace window -> marked missed without running.
	_, err = st.UpsertCronJob(types.CronJob{
		ID:           "grace_miss",
		Name:         "outside-grace",
		ScheduleType: types.CronScheduleOnce,
		RunAt:        time.Now().Add(-20 * time.Minute).UTC().Format(time.RFC3339),
		Kind:         types.CronKindRemind,
		Workspace:    "main",
		Prompt:       "old",
		TargetIMKey:  "feishu:oc_1",
		Enabled:      true,
	})
	if err != nil {
		t.Fatalf("upsert grace_miss: %v", err)
	}

	if err := sched.Reload(); err != nil {
		t.Fatalf("reload: %v", err)
	}
	select {
	case id := <-ran:
		if id != "grace_hit" {
			t.Fatalf("expected grace_hit to run, got %q", id)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for grace_hit misfire recovery")
	}

	// Wait briefly for DB status write.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		j, _ := st.GetCronJob("grace_hit")
		if j != nil && !j.Enabled && j.RunCount == 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	jHit, _ := st.GetCronJob("grace_hit")
	if jHit == nil || jHit.Enabled || jHit.RunCount != 1 {
		t.Fatalf("expected grace_hit auto-disabled after 1 run, got %+v", jHit)
	}
	jMiss, _ := st.GetCronJob("grace_miss")
	if jMiss == nil || jMiss.Enabled || jMiss.LastStatus != "missed" {
		t.Fatalf("expected grace_miss disabled with status=missed, got %+v", jMiss)
	}
}

func TestCronServiceExecAdminOnlyAndOnceDefaults(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "svc.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	svc := NewService(st, "main", func(name string) (string, bool) {
		return "codex", name == "main"
	}, nil)

	nonAdmin := Scope{IsAdmin: false, SenderID: "ou_u1", SessionKey: "feishu:oc_u1"}
	admin := Scope{IsAdmin: true, SenderID: "ou_admin", SessionKey: "feishu:oc_admin"}

	// Non-admin cannot create kind=exec.
	if _, err := svc.Add(nonAdmin, AddRequest{
		Name: "shell-bad", RunAt: "10m", Kind: types.CronKindExec, Command: "echo hi", TargetIMKey: "feishu:oc_u1",
	}); err == nil {
		t.Fatalf("expected error when non-admin adds kind=exec")
	}

	// Non-admin can create one-shot remind job.
	rem, err := svc.Add(nonAdmin, AddRequest{
		Name: "water", RunAt: "30m", Kind: types.CronKindRemind, Prompt: "喝水", TargetIMKey: "feishu:oc_u1",
	})
	if err != nil {
		t.Fatalf("expected non-admin remind job to succeed: %v", err)
	}
	if rem.ScheduleType != types.CronScheduleOnce || rem.Kind != types.CronKindRemind || rem.RunAt == "" {
		t.Fatalf("unexpected remind job: %+v", rem)
	}

	// Admin can create kind=exec with cron schedule.
	ex, err := svc.Add(admin, AddRequest{
		Name: "disk", Expr: "0 * * * *", Kind: types.CronKindExec, Command: "df -h", TargetIMKey: "feishu:oc_admin",
	})
	if err != nil {
		t.Fatalf("expected admin exec job to succeed: %v", err)
	}
	if ex.Kind != types.CronKindExec || ex.Command != "df -h" {
		t.Fatalf("unexpected exec job: %+v", ex)
	}
}
