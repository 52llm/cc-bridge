package core

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/52llm/cc-bridge/internal/config"
	"github.com/52llm/cc-bridge/internal/cron"
	"github.com/52llm/cc-bridge/internal/store"
	"github.com/52llm/cc-bridge/internal/types"
)

func TestCronScopeIsolationForNonPrivilegedProfile(t *testing.T) {
	tmp := t.TempDir()
	st, err := store.Open(filepath.Join(tmp, "cc-bridge.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	adminProfile := config.ProfileConfig{
		Name:            "admin",
		AllowedCommands: []string{"*"},
		AllowCron:       true,
	}
	userProfile := config.ProfileConfig{
		Name:            "user",
		Default:         true,
		LockWorkspace:   "main",
		AllowedCommands: []string{"/new", "/cron", "/status", "/stop", "/whoami", "/help"},
		AllowCron:       true,
	}

	cfg := &config.Config{
		Bridge: config.BridgeConfig{
			DataDir:          tmp,
			DefaultWorkspace: "main",
		},
		Profiles: map[string]config.ProfileConfig{
			"admin": adminProfile,
			"user":  userProfile,
		},
		Workspaces: map[string]config.WorkspaceConfig{
			"main": {Name: "main", Path: tmp, Agent: "codex", Mode: "ws"},
			"alt":  {Name: "alt", Path: tmp, Agent: "codex", Mode: "ws"},
		},
	}

	eng := &Engine{
		cfg:         cfg,
		store:       st,
		activeTurns: make(map[string]*activeRun),
	}
	eng.scheduler = cron.NewScheduler(st, nil)

	ipc, err := NewIPCServer(filepath.Join(tmp, "cc-bridge.sock"), eng, cfg.Profiles)
	if err != nil {
		t.Fatalf("new ipc: %v", err)
	}
	userTok := ipc.TokenForProfile("user")
	adminTok := ipc.TokenForProfile("admin")

	// Seed an admin job and another user's chat job.
	adminJob, err := st.UpsertCronJob(types.CronJob{
		Name: "admin-job", Expr: "0 9 * * *", Timezone: "Asia/Shanghai",
		Workspace: "main", Agent: "codex", Profile: "admin", Prompt: "admin check",
		TargetIMKey: "feishu:oc_admin", Enabled: true,
	})
	if err != nil {
		t.Fatalf("seed admin job: %v", err)
	}
	otherUserJob, err := st.UpsertCronJob(types.CronJob{
		Name: "other-chat-job", Expr: "0 10 * * *", Timezone: "Asia/Shanghai",
		Workspace: "main", Agent: "codex", Profile: "user", Prompt: "other chat",
		TargetIMKey: "feishu:oc_other", Enabled: true,
	})
	if err != nil {
		t.Fatalf("seed other job: %v", err)
	}

	// Simulate active turn for user in feishu:oc_u1.
	eng.activeTurns["feishu:oc_u1|user"] = &activeRun{
		profileName: "user",
		imKey:       "feishu:oc_u1",
	}

	// 1. User cannot create a cron job targeting another chat.
	addForeignBody, _ := json.Marshal(IPCCronAddReq{
		Name: "bad", Expr: "0 9 * * *", Workspace: "alt", Prompt: "hi", TargetIMKey: "feishu:oc_admin",
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/cron/add", bytes.NewReader(addForeignBody))
	req.Header.Set("X-CC-Bridge-Token", userTok)
	rec := httptest.NewRecorder()
	ipc.handleCronAdd(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for foreign target cron add, got %d: %s", rec.Code, rec.Body.String())
	}

	// 2. User can create a cron job for their own active session; locked workspace is enforced.
	addOwnBody, _ := json.Marshal(IPCCronAddReq{
		Name: "own-job", Expr: "0 9 * * *", Workspace: "alt", Prompt: "daily report", TargetIMKey: "feishu:oc_u1",
	})
	req = httptest.NewRequest(http.MethodPost, "/v1/cron/add", bytes.NewReader(addOwnBody))
	req.Header.Set("X-CC-Bridge-Token", userTok)
	rec = httptest.NewRecorder()
	ipc.handleCronAdd(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for own active session cron add, got %d: %s", rec.Code, rec.Body.String())
	}
	var addResp struct {
		OK  bool          `json:"ok"`
		Job types.CronJob `json:"job"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &addResp); err != nil {
		t.Fatalf("decode addResp: %v", err)
	}
	if addResp.Job.Profile != "user" || addResp.Job.Workspace != "main" {
		t.Fatalf("expected profile=user workspace=main (locked), got %+v", addResp.Job)
	}

	// 3. User list only returns jobs scoped to their active session & profile.
	req = httptest.NewRequest(http.MethodGet, "/v1/cron/list", nil)
	req.Header.Set("X-CC-Bridge-Token", userTok)
	rec = httptest.NewRecorder()
	ipc.handleCronList(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for list, got %d", rec.Code)
	}
	var listResp struct {
		Jobs []types.CronJob `json:"jobs"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &listResp)
	if len(listResp.Jobs) != 1 || listResp.Jobs[0].ID != addResp.Job.ID {
		t.Fatalf("user should only see own active session job, got %+v", listResp.Jobs)
	}

	// 4. User cannot delete admin job or another chat's job.
	for _, forbiddenID := range []string{adminJob.ID, otherUserJob.ID} {
		body, _ := json.Marshal(map[string]string{"id": forbiddenID})
		req = httptest.NewRequest(http.MethodPost, "/v1/cron/delete", bytes.NewReader(body))
		req.Header.Set("X-CC-Bridge-Token", userTok)
		rec = httptest.NewRecorder()
		ipc.handleCronDelete(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("expected 403 deleting foreign job %s, got %d: %s", forbiddenID, rec.Code, rec.Body.String())
		}
	}

	// 5. User still cannot send to a foreign chat even with AllowCron=true.
	sendForeign, _ := json.Marshal(IPCSendReq{SessionKey: "feishu:oc_admin", Text: "spam"})
	req = httptest.NewRequest(http.MethodPost, "/v1/send", bytes.NewReader(sendForeign))
	req.Header.Set("X-CC-Bridge-Token", userTok)
	rec = httptest.NewRecorder()
	ipc.handleSend(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 sending to foreign chat with AllowCron=true, got %d: %s", rec.Code, rec.Body.String())
	}

	// 6. Admin sees all 3 jobs and can delete any.
	req = httptest.NewRequest(http.MethodGet, "/v1/cron/list", nil)
	req.Header.Set("X-CC-Bridge-Token", adminTok)
	rec = httptest.NewRecorder()
	ipc.handleCronList(rec, req)
	var adminList struct {
		Jobs []types.CronJob `json:"jobs"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &adminList)
	if len(adminList.Jobs) != 3 {
		t.Fatalf("admin should see all 3 jobs, got %d", len(adminList.Jobs))
	}

	// 7. Slash command scope helper check.
	if !canManageCronJob(userProfile, "feishu:oc_u1", addResp.Job) {
		t.Fatalf("user should manage own chat job")
	}
	if canManageCronJob(userProfile, "feishu:oc_u1", adminJob) || canManageCronJob(userProfile, "feishu:oc_u1", otherUserJob) {
		t.Fatalf("user must NOT manage admin or other chat jobs")
	}
	if !canManageCronJob(adminProfile, "feishu:oc_any", otherUserJob) {
		t.Fatalf("admin should manage all jobs")
	}
}
