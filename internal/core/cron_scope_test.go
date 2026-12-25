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

func TestCronScopeIsolationForNonAdminUsers(t *testing.T) {
	tmp := t.TempDir()
	st, err := store.Open(filepath.Join(tmp, "cc-bridge.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	cfg := &config.Config{
		Bridge: config.BridgeConfig{
			DataDir:          tmp,
			DefaultWorkspace: "main",
		},
		IM: config.IMConfig{
			Feishu: config.FeishuConfig{
				AdminUsers: []string{"ou_admin"},
			},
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

	ipc, err := NewIPCServer(filepath.Join(tmp, "cc-bridge.sock"), eng)
	if err != nil {
		t.Fatalf("new ipc: %v", err)
	}
	userTok := ipc.TokenFor(false)
	adminTok := ipc.TokenFor(true)

	// Seed an admin job and another user's chat job.
	adminJob, err := st.UpsertCronJob(types.CronJob{
		Name: "admin-job", Expr: "0 9 * * *", Timezone: "Asia/Shanghai",
		Workspace: "main", Agent: "codex", OwnerID: "ou_admin", Prompt: "admin check",
		TargetIMKey: "feishu:oc_admin", Enabled: true,
	})
	if err != nil {
		t.Fatalf("seed admin job: %v", err)
	}
	otherUserJob, err := st.UpsertCronJob(types.CronJob{
		Name: "other-chat-job", Expr: "0 10 * * *", Timezone: "Asia/Shanghai",
		Workspace: "main", Agent: "codex", OwnerID: "ou_other", Prompt: "other chat",
		TargetIMKey: "feishu:oc_other", Enabled: true,
	})
	if err != nil {
		t.Fatalf("seed other job: %v", err)
	}

	// Simulate active turn for non-admin user in feishu:oc_u1.
	eng.activeTurns["feishu:oc_u1|main"] = &activeRun{
		senderID: "ou_u1",
		isAdmin:  false,
		imKey:    "feishu:oc_u1",
	}

	// 1. Scoped token cannot create a cron job targeting another chat.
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

	// 2. Scoped token can create a cron job for its own active session; default workspace & owner are enforced.
	addOwnBody, _ := json.Marshal(IPCCronAddReq{
		Name: "own-job", Expr: "0 9 * * *", Workspace: "alt", OwnerID: "ou_spoofed", Prompt: "daily report", TargetIMKey: "feishu:oc_u1",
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
	if addResp.Job.OwnerID != "ou_u1" || addResp.Job.Workspace != "main" {
		t.Fatalf("expected owner=ou_u1 workspace=main, got %+v", addResp.Job)
	}

	// 3. Scoped list only returns jobs for the active session.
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

	// 4. Scoped token cannot delete admin job or another chat's job.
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

	// 5. Scoped token cannot send to a foreign chat.
	sendForeign, _ := json.Marshal(IPCSendReq{SessionKey: "feishu:oc_admin", Text: "spam"})
	req = httptest.NewRequest(http.MethodPost, "/v1/send", bytes.NewReader(sendForeign))
	req.Header.Set("X-CC-Bridge-Token", userTok)
	rec = httptest.NewRecorder()
	ipc.handleSend(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 sending to foreign chat, got %d: %s", rec.Code, rec.Body.String())
	}

	// 6. Admin token sees all 3 jobs.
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

	// 7. Empty token must be rejected on state-changing and cron/send endpoints (no UID escalation).
	for _, tc := range []struct {
		method string
		path   string
		body   string
		fn     func(http.ResponseWriter, *http.Request)
	}{
		{http.MethodGet, "/v1/cron/list", "", ipc.handleCronList},
		{http.MethodPost, "/v1/cron/delete", `{"id":"` + adminJob.ID + `"}`, ipc.handleCronDelete},
		{http.MethodPost, "/v1/send", `{"session_key":"feishu:oc_admin","text":"hi"}`, ipc.handleSend},
	} {
		req = httptest.NewRequest(tc.method, tc.path, bytes.NewBufferString(tc.body))
		rec = httptest.NewRecorder()
		tc.fn(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401 for empty token on %s, got %d: %s", tc.path, rec.Code, rec.Body.String())
		}
	}

	// 8. Slash command scope helper check.
	if !eng.canManageCronJob("ou_u1", false, "feishu:oc_u1", addResp.Job) {
		t.Fatalf("user should manage own chat job")
	}
	if eng.canManageCronJob("ou_u1", false, "feishu:oc_u1", adminJob) || eng.canManageCronJob("ou_u1", false, "feishu:oc_u1", otherUserJob) {
		t.Fatalf("user must NOT manage admin or other chat jobs")
	}
	if !eng.canManageCronJob("ou_admin", true, "feishu:oc_any", otherUserJob) {
		t.Fatalf("admin should manage all jobs")
	}
}
