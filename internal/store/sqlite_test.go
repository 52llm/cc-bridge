package store

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/52llm/cc-bridge/internal/types"
)

func TestStoreSessionsTurnsAndCron(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "cc-bridge.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer st.Close()

	sess1, err := st.CreateSession("feishu:oc_chat1", "demo", "codex", "gpt-6.2-sol", types.ModeWorkspace)
	if err != nil {
		t.Fatalf("CreateSession chat1: %v", err)
	}
	sess2, err := st.CreateSession("feishu:oc_chat2", "demo", "codex", "gpt-6.2-sol", types.ModeWorkspace)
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

	// Turns chronological order
	_ = st.AppendTurn(sess1.ID, "feishu:oc_chat1", "demo", "codex", "Q1", "A1")
	_ = st.AppendTurn(sess1.ID, "feishu:oc_chat1", "demo", "codex", "Q2", "A2")
	turns, err := st.RecentTurns("feishu:oc_chat1", "demo", 5)
	if err != nil || len(turns) != 2 || turns[0].UserText != "Q1" || turns[1].UserText != "Q2" {
		t.Fatalf("RecentTurns unexpected: %+v err=%v", turns, err)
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

	// Verify DB file permission is restricted (0600)
	fi, err := os.Stat(dbPath)
	if err != nil {
		t.Fatalf("stat db: %v", err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("db perm = %04o, want 0600", fi.Mode().Perm())
	}
}

func TestLegacyMigrationAndCrossEngineDeltaTurns(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "legacy.db")
	// Simulate an older DB with legacy profile column and without effort / owner_id columns.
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
	);
	CREATE TABLE turns (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		session_id TEXT NOT NULL,
		im_key TEXT NOT NULL,
		workspace TEXT NOT NULL,
		agent TEXT NOT NULL,
		user_text TEXT NOT NULL,
		assistant_text TEXT NOT NULL,
		created_at TEXT NOT NULL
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

	codexSess, err := st.CreateSession("feishu:oc_1", "demo", "codex", "m1", types.ModeWorkspace)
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

	// Verify migrated cron_jobs accepts owner_id
	job, err := st.UpsertCronJob(types.CronJob{
		Name:        "legacy-test",
		Expr:        "0 8 * * *",
		Workspace:   "demo",
		Agent:       "codex",
		OwnerID:     "ou_u1",
		Prompt:      "ping",
		TargetIMKey: "feishu:oc_1",
		Enabled:     true,
	})
	if err != nil || job.OwnerID != "ou_u1" {
		t.Fatalf("UpsertCronJob on migrated db failed: %+v err=%v", job, err)
	}

	// Simulate A (codex) -> B (claude) -> A (codex)
	_ = st.AppendTurn(codexSess.ID, "feishu:oc_1", "demo", "codex", "codex Q1", "codex A1")
	claudeSess, _ := st.CreateSession("feishu:oc_1", "demo", "claude", "", types.ModeWorkspace)

	deltaForB, err := st.RecentForeignTurnsAfterSession(claudeSess.ID, "feishu:oc_1", "demo", 5)
	if err != nil || len(deltaForB) != 1 || deltaForB[0].UserText != "codex Q1" {
		t.Fatalf("deltaForB unexpected: %+v err=%v", deltaForB, err)
	}

	_ = st.AppendTurn(claudeSess.ID, "feishu:oc_1", "demo", "claude", "claude Q2", "claude A2")
	_ = st.AppendTurn(claudeSess.ID, "feishu:oc_1", "demo", "claude", "claude Q3", "claude A3")

	deltaForA, err := st.RecentForeignTurnsAfterSession(codexSess.ID, "feishu:oc_1", "demo", 5)
	if err != nil || len(deltaForA) != 2 || deltaForA[0].UserText != "claude Q2" || deltaForA[1].UserText != "claude Q3" {
		t.Fatalf("deltaForA unexpected: %+v err=%v", deltaForA, err)
	}

	_ = st.AppendTurn(codexSess.ID, "feishu:oc_1", "demo", "codex", "codex Q4", "codex A4")
	deltaEmpty, err := st.RecentForeignTurnsAfterSession(codexSess.ID, "feishu:oc_1", "demo", 5)
	if err != nil || len(deltaEmpty) != 0 {
		t.Fatalf("expected empty delta after same-engine turn, got %+v err=%v", deltaEmpty, err)
	}

	// Structured turn records: error & cron turns should be queryable via QueryTurns
	// but excluded from interactive RecentTurns context resumption.
	now := time.Now().UTC()
	if err := st.AppendTurnRecord(types.Turn{
		SessionID:     codexSess.ID,
		IMKey:         "feishu:oc_1",
		Workspace:     "demo",
		Agent:         "codex",
		SenderID:      "ou_u1",
		Trigger:       "im",
		Status:        "error",
		DurationMs:    1230,
		InputTokens:   500,
		CachedTokens:  200,
		OutputTokens:  50,
		ToolCalls:     []types.ToolCall{{Name: "Bash", Status: "done"}},
		ErrorText:     "timeout",
		UserText:      "broken query",
		AssistantText: "",
		CreatedAt:     now,
	}); err != nil {
		t.Fatalf("AppendTurnRecord error turn: %v", err)
	}
	if err := st.AppendTurnRecord(types.Turn{
		SessionID:     "cron:job1",
		IMKey:         "feishu:oc_1",
		Workspace:     "demo",
		Agent:         "claude",
		SenderID:      "ou_u1",
		Trigger:       "cron",
		Status:        "ok",
		DurationMs:    840,
		ToolCalls:     []types.ToolCall{{Name: "Read", Status: "done"}, {Name: "Bash", Status: "done"}},
		UserText:      "daily check",
		AssistantText: "all green",
		CreatedAt:     now.Add(time.Second),
	}); err != nil {
		t.Fatalf("AppendTurnRecord cron turn: %v", err)
	}

	recentIM, err := st.RecentTurns("feishu:oc_1", "demo", 10)
	if err != nil {
		t.Fatalf("RecentTurns: %v", err)
	}
	for _, rt := range recentIM {
		if rt.Trigger != "im" || rt.Status != "ok" {
			t.Fatalf("RecentTurns leaked non-im or failed turn: %+v", rt)
		}
	}

	ro, err := OpenReadOnly(dbPath)
	if err != nil {
		t.Fatalf("OpenReadOnly: %v", err)
	}
	defer ro.Close()

	cronTurns, err := ro.QueryTurns(TurnFilter{Workspace: "demo", Trigger: "cron", Limit: 10})
	if err != nil || len(cronTurns) != 1 || len(cronTurns[0].ToolCalls) != 2 || cronTurns[0].DurationMs != 840 {
		t.Fatalf("QueryTurns cron unexpected: %+v err=%v", cronTurns, err)
	}
	errTurns, err := ro.QueryTurns(TurnFilter{Status: "error", Limit: 10})
	if err != nil || len(errTurns) != 1 || errTurns[0].ErrorText != "timeout" || errTurns[0].InputTokens != 500 {
		t.Fatalf("QueryTurns error unexpected: %+v err=%v", errTurns, err)
	}

	// Card action audit
	if err := st.AppendCardAction(types.CardActionAudit{
		Operator:   "ou_admin",
		ChatID:     "oc_1",
		MessageID:  "om_1",
		ActionType: "ws_use",
		ToastType:  "success",
		DurationMs: 12,
	}); err != nil {
		t.Fatalf("AppendCardAction: %v", err)
	}
	audits, err := ro.ListCardActions(5)
	if err != nil || len(audits) != 1 || audits[0].ActionType != "ws_use" || audits[0].ToastType != "success" {
		t.Fatalf("ListCardActions unexpected: %+v err=%v", audits, err)
	}
}
