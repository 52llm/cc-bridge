package store

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	"github.com/52llm/cc-bridge/internal/types"
)

func TestStoreSessionsCronAndOutbound(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "cc-bridge.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer st.Close()

	sess1, err := st.CreateSession("feishu:oc_chat1", "demo", "codex")
	if err != nil {
		t.Fatalf("CreateSession chat1: %v", err)
	}
	sess2, err := st.CreateSession("feishu:oc_chat2", "demo", "codex")
	if err != nil {
		t.Fatalf("CreateSession chat2: %v", err)
	}
	if sess1.ID == sess2.ID {
		t.Fatalf("expected distinct session IDs")
	}

	_ = st.UpdateSessionExternalSID(sess1.ID, "thr_1")
	_ = st.UpdateSessionExternalSID(sess2.ID, "thr_2")

	got1, _ := st.GetActiveSession("feishu:oc_chat1", "demo")
	got2, _ := st.GetActiveSession("feishu:oc_chat2", "demo")
	if got1 == nil || got1.ExternalSID != "thr_1" {
		t.Fatalf("chat1 session mismatch: %+v", got1)
	}
	if got2 == nil || got2.ExternalSID != "thr_2" {
		t.Fatalf("chat2 session mismatch: %+v", got2)
	}

	// Switching agent preserves previous agent's session for later reactivation.
	claudeSess, err := st.CreateSession("feishu:oc_chat1", "demo", "claude")
	if err != nil {
		t.Fatalf("CreateSession claude: %v", err)
	}
	if found, _ := st.FindLatestSessionByAgent("feishu:oc_chat1", "demo", "codex"); found == nil || found.ID != sess1.ID {
		t.Fatalf("FindLatestSessionByAgent codex mismatch: %+v", found)
	}
	if err := st.ActivateSession(sess1); err != nil {
		t.Fatalf("ActivateSession: %v", err)
	}
	if active, _ := st.GetActiveSession("feishu:oc_chat1", "demo"); active == nil || active.ID != sess1.ID || active.ID == claudeSess.ID {
		t.Fatalf("expected reactivated codex session, got %+v", active)
	}

	// Cron CRUD
	job, err := st.UpsertCronJob(types.CronJob{
		Name:        "日报",
		Expr:        "0 9 * * *",
		Workspace:   "demo",
		Agent:       "codex",
		OwnerID:     "ou_owner_1",
		Prompt:      "汇总昨日状态",
		TargetIMKey: "feishu:oc_chat1",
		Enabled:     true,
	})
	if err != nil || job.ID == "" {
		t.Fatalf("UpsertCronJob failed: %v", err)
	}
	jobs, _ := st.ListCronJobs()
	if len(jobs) != 1 || !jobs[0].Enabled || jobs[0].OwnerID != "ou_owner_1" {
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

	// Outbound message persistence for quote restoration
	if err := st.SaveOutboundMessage(types.OutboundRecord{
		MessageID: "om_123",
		IMKey:     "feishu:oc_chat1",
		Title:     "告警卡片",
		Body:      "余额不足",
	}); err != nil {
		t.Fatalf("SaveOutboundMessage: %v", err)
	}
	rec, err := st.GetOutboundMessage("om_123")
	if err != nil || rec == nil || rec.Title != "告警卡片" || rec.Body != "余额不足" {
		t.Fatalf("GetOutboundMessage unexpected: %+v err=%v", rec, err)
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

func TestLegacyDBCompatibility(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "legacy.db")
	// Simulate an older DB with legacy columns (profile/model/mode/effort) and missing cron_jobs columns.
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open legacy db: %v", err)
	}
	_, err = rawDB.Exec(`
	CREATE TABLE sessions (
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
	);
	CREATE TABLE cron_jobs (
		id TEXT PRIMARY KEY,
		name TEXT NOT NULL,
		expr TEXT NOT NULL,
		timezone TEXT NOT NULL DEFAULT 'Asia/Shanghai',
		workspace TEXT NOT NULL,
		agent TEXT NOT NULL,
		profile TEXT NOT NULL DEFAULT 'admin',
		prompt TEXT NOT NULL,
		target_im_key TEXT NOT NULL,
		enabled INTEGER NOT NULL DEFAULT 1,
		last_run_at TEXT NOT NULL DEFAULT '',
		last_status TEXT NOT NULL DEFAULT ''
	);`)
	if err != nil {
		t.Fatalf("create legacy tables: %v", err)
	}
	_ = rawDB.Close()

	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open migrated db failed: %v", err)
	}
	defer st.Close()

	if _, err := st.CreateSession("feishu:oc_1", "demo", "codex"); err != nil {
		t.Fatalf("create session on legacy db: %v", err)
	}

	job, err := st.UpsertCronJob(types.CronJob{
		Name:        "legacy-test",
		Expr:        "0 8 * * *",
		Workspace:   "demo",
		Agent:       "codex",
		OwnerID:     "ou_u1",
		Prompt:      "ping",
		TargetIMKey: "feishu:oc_1",
		Enabled:     true,
		MaxRuns:     3,
	})
	if err != nil || job.OwnerID != "ou_u1" || job.MaxRuns != 3 {
		t.Fatalf("UpsertCronJob on migrated db failed: %+v err=%v", job, err)
	}
}
