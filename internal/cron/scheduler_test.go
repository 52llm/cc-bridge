package cron

import (
	"path/filepath"
	"testing"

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
