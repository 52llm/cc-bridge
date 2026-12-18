package store

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	"github.com/52llm/cc-bridge/internal/types"
)

func TestStoreSessionIsolationAndTurns(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "cc-bridge.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer st.Close()

	// Admin and user in the exact same group chat must have isolated sessions.
	adminSess, err := st.CreateSession("feishu:oc_group1", "admin", "demo", "codex", "gpt-6.2-sol", types.ModeWorkspace)
	if err != nil {
		t.Fatalf("CreateSession admin: %v", err)
	}
	userSess, err := st.CreateSession("feishu:oc_group1", "user", "demo", "codex", "gpt-6.2-sol", types.ModeFull)
	if err != nil {
		t.Fatalf("CreateSession user: %v", err)
	}
	if adminSess.ID == userSess.ID {
		t.Fatalf("expected distinct session IDs")
	}

	_ = st.UpdateSessionExternalSID(adminSess.ID, "thr_admin_1")
	_ = st.UpdateSessionExternalSID(userSess.ID, "thr_user_1")

	gotAdmin, _ := st.GetActiveSession("feishu:oc_group1", "admin", "demo")
	gotUser, _ := st.GetActiveSession("feishu:oc_group1", "user", "demo")
	if gotAdmin == nil || gotAdmin.ExternalSID != "thr_admin_1" {
		t.Fatalf("admin session mismatch: %+v", gotAdmin)
	}
	if gotUser == nil || gotUser.ExternalSID != "thr_user_1" {
		t.Fatalf("user session mismatch: %+v", gotUser)
	}

	// Turns chronological order
	_ = st.AppendTurn(adminSess.ID, "feishu:oc_group1", "demo", "codex", "Q1", "A1")
	_ = st.AppendTurn(adminSess.ID, "feishu:oc_group1", "demo", "codex", "Q2", "A2")
	turns, err := st.RecentTurns("feishu:oc_group1", "demo", 5)
	if err != nil || len(turns) != 2 || turns[0].UserText != "Q1" || turns[1].UserText != "Q2" {
		t.Fatalf("RecentTurns unexpected: %+v err=%v", turns, err)
	}

	// Cron CRUD
	job, err := st.UpsertCronJob(types.CronJob{
		Name:        "日报",
		Expr:        "0 9 * * *",
		Workspace:   "demo",
		Agent:       "codex",
		Profile:     "admin",
		Prompt:      "汇总昨日状态",
		TargetIMKey: "feishu:oc_group1",
		Enabled:     true,
	})
	if err != nil || job.ID == "" {
		t.Fatalf("UpsertCronJob failed: %v", err)
	}
	jobs, _ := st.ListCronJobs()
	if len(jobs) != 1 || !jobs[0].Enabled {
		t.Fatalf("ListCronJobs unexpected: %+v", jobs)
	}
	_, _ = st.SetCronJobEnabled(job.ID, false)
	gotJob, _ := st.GetCronJob(job.ID)
	if gotJob == nil || gotJob.Enabled {
		t.Fatalf("expected paused cron job: %+v", gotJob)
	}
	deleted, _ := st.DeleteCronJob(job.ID)
	if !deleted {
		t.Fatalf("expected delete true")
	}

	// Verify DB file permission is restricted (0600)
	fi, err := os.Stat(dbPath)
	if err != nil {
		t.Fatalf("stat db: %v", err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("db perm = %04o, want 0600", fi.Mode().Perm())
	}
}

func TestEffortMigrationAndCrossEngineDeltaTurns(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "legacy.db")
	// Simulate an older DB without the effort column.
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open legacy db: %v", err)
	}
	_, err = rawDB.Exec(`CREATE TABLE sessions (
		id TEXT PRIMARY KEY,
		im_key TEXT NOT NULL,
		profile TEXT NOT NULL DEFAULT 'default',
		workspace TEXT NOT NULL,
		agent TEXT NOT NULL,
		external_sid TEXT NOT NULL DEFAULT '',
		model TEXT NOT NULL DEFAULT '',
		mode TEXT NOT NULL DEFAULT 'ws',
		is_active INTEGER NOT NULL DEFAULT 1,
		created_at TEXT NOT NULL,
		updated_at TEXT NOT NULL
	)`)
	if err != nil {
		t.Fatalf("create legacy sessions: %v", err)
	}
	_ = rawDB.Close()

	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open migrated db failed: %v", err)
	}
	defer st.Close()

	codexSess, err := st.CreateSession("feishu:oc_1", "admin", "demo", "codex", "m1", types.ModeWorkspace)
	if err != nil {
		t.Fatalf("create codex session: %v", err)
	}
	if err := st.UpdateSessionEffort(codexSess.ID, "medium"); err != nil {
		t.Fatalf("UpdateSessionEffort: %v", err)
	}
	got, _ := st.GetSessionByID(codexSess.ID)
	if got == nil || got.Effort != "medium" {
		t.Fatalf("expected effort=medium, got %+v", got)
	}

	// Simulate A (codex) -> B (claude) -> A (codex)
	_ = st.AppendTurn(codexSess.ID, "feishu:oc_1", "demo", "codex", "codex Q1", "codex A1")
	claudeSess, _ := st.CreateSession("feishu:oc_1", "admin", "demo", "claude", "", types.ModeWorkspace)

	// Fresh claude session sees codex Q1
	deltaForB, err := st.RecentForeignTurnsAfterSession(claudeSess.ID, "feishu:oc_1", "demo", 5)
	if err != nil || len(deltaForB) != 1 || deltaForB[0].UserText != "codex Q1" {
		t.Fatalf("deltaForB unexpected: %+v err=%v", deltaForB, err)
	}

	_ = st.AppendTurn(claudeSess.ID, "feishu:oc_1", "demo", "claude", "claude Q2", "claude A2")
	_ = st.AppendTurn(claudeSess.ID, "feishu:oc_1", "demo", "claude", "claude Q3", "claude A3")

	// Switching back to codex sees ONLY claude Q2 & Q3 (not codex Q1)
	deltaForA, err := st.RecentForeignTurnsAfterSession(codexSess.ID, "feishu:oc_1", "demo", 5)
	if err != nil || len(deltaForA) != 2 || deltaForA[0].UserText != "claude Q2" || deltaForA[1].UserText != "claude Q3" {
		t.Fatalf("deltaForA unexpected: %+v err=%v", deltaForA, err)
	}

	// After codex speaks again, same-engine delta is empty
	_ = st.AppendTurn(codexSess.ID, "feishu:oc_1", "demo", "codex", "codex Q4", "codex A4")
	deltaEmpty, err := st.RecentForeignTurnsAfterSession(codexSess.ID, "feishu:oc_1", "demo", 5)
	if err != nil || len(deltaEmpty) != 0 {
		t.Fatalf("expected empty delta after same-engine turn, got %+v err=%v", deltaEmpty, err)
	}
}
