package core

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/52llm/cc-bridge/internal/config"
	"github.com/52llm/cc-bridge/internal/cron"
	"github.com/52llm/cc-bridge/internal/types"
)

type IPCServer struct {
	sockPath      string
	engine        *Engine
	server        *http.Server
	listener      net.Listener
	profileTokens map[string]string // profileName -> token
	tokenProfile  map[string]string // token -> profileName
}

type IPCSendReq struct {
	SessionKey string `json:"session_key"`
	Title      string `json:"title,omitempty"`
	Text       string `json:"text,omitempty"`
	ImagePath  string `json:"image_path,omitempty"`
	FilePath   string `json:"file_path,omitempty"`
}

type IPCCronAddReq struct {
	Name        string `json:"name"`
	Expr        string `json:"expr"`
	Timezone    string `json:"timezone,omitempty"`
	Workspace   string `json:"workspace"`
	Agent       string `json:"agent,omitempty"`
	Prompt      string `json:"prompt"`
	TargetIMKey string `json:"target_im_key"`
}

func NewIPCServer(sockPath string, engine *Engine, profiles map[string]config.ProfileConfig) (*IPCServer, error) {
	pTokens := make(map[string]string, len(profiles))
	tProfile := make(map[string]string, len(profiles))
	for name := range profiles {
		tok, err := randomHex(24)
		if err != nil {
			return nil, err
		}
		pTokens[name] = tok
		tProfile[tok] = name
	}

	s := &IPCServer{
		sockPath:      sockPath,
		engine:        engine,
		profileTokens: pTokens,
		tokenProfile:  tProfile,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/send", s.handleSend)
	mux.HandleFunc("/v1/cron/list", s.handleCronList)
	mux.HandleFunc("/v1/cron/add", s.handleCronAdd)
	mux.HandleFunc("/v1/cron/delete", s.handleCronDelete)
	mux.HandleFunc("/v1/cron/toggle", s.handleCronToggle)
	mux.HandleFunc("/v1/cron/run", s.handleCronRun)

	s.server = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	return s, nil
}

func (s *IPCServer) TokenForProfile(profileName string) string {
	return s.profileTokens[profileName]
}

func (s *IPCServer) Start() error {
	if err := os.MkdirAll(filepath.Dir(s.sockPath), 0o755); err != nil {
		return err
	}
	_ = os.Remove(s.sockPath)
	ln, err := net.Listen("unix", s.sockPath)
	if err != nil {
		return fmt.Errorf("listen unix %s: %w", s.sockPath, err)
	}
	perm := os.FileMode(0o600)
	if err := os.Chmod(s.sockPath, perm); err != nil {
		_ = ln.Close()
		return err
	}
	s.listener = ln
	go func() {
		if err := s.server.Serve(ln); err != nil && err != http.ErrServerClosed {
			log.Printf("[ipc] server error: %v", err)
		}
	}()
	log.Printf("[ipc] listening on %s (perm=%04o)", s.sockPath, perm)
	return nil
}

func (s *IPCServer) Stop(ctx context.Context) error {
	if s.server != nil {
		_ = s.server.Shutdown(ctx)
	}
	if s.listener != nil {
		_ = s.listener.Close()
	}
	_ = os.Remove(s.sockPath)
	return nil
}

func (s *IPCServer) authenticate(r *http.Request) (config.ProfileConfig, bool) {
	got := strings.TrimSpace(r.Header.Get("X-CC-Bridge-Token"))
	if got == "" {
		// Allow local CLI running directly under daemon UID without token (prefer privileged profile).
		for _, p := range s.engine.cfg.Profiles {
			if isPrivilegedProfile(p) {
				return p, true
			}
		}
		for _, p := range s.engine.cfg.Profiles {
			if p.AllowCron {
				return p, true
			}
		}
		return config.ProfileConfig{}, false
	}
	for tok, pName := range s.tokenProfile {
		if subtle.ConstantTimeCompare([]byte(got), []byte(tok)) == 1 {
			if p, ok := s.engine.cfg.Profiles[pName]; ok {
				return p, true
			}
		}
	}
	return config.ProfileConfig{}, false
}

func (s *IPCServer) handleSend(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	profile, ok := s.authenticate(r)
	if !ok {
		writeJSONError(w, http.StatusUnauthorized, "unauthorized bridge token")
		return
	}

	var req IPCSendReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid json: "+err.Error())
		return
	}
	if req.SessionKey == "" {
		writeJSONError(w, http.StatusBadRequest, "session_key is required")
		return
	}

	// Non-privileged profiles may only send to chats that currently have an active session owned by that profile.
	if !isPrivilegedProfile(profile) && !s.engine.IsProfileActiveInSession(profile.Name, req.SessionKey) {
		writeJSONError(w, http.StatusForbidden, "profile cannot send to inactive or foreign session")
		return
	}

	target := parseIMKeyToTarget(req.SessionKey)
	if target.ChatID == "" {
		writeJSONError(w, http.StatusBadRequest, "invalid session_key format")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()

	if req.Text != "" {
		title := req.Title
		if title == "" {
			title = s.engine.cfg.Bridge.BotTitle
		}
		if _, err := s.engine.platform.Send(ctx, target, types.OutboundMsg{
			Title:    title,
			Markdown: req.Text,
			Template: "blue",
		}); err != nil {
			writeJSONError(w, http.StatusBadGateway, "send text failed: "+err.Error())
			return
		}
	}
	if req.ImagePath != "" {
		if err := s.engine.platform.Upload(ctx, target, req.ImagePath, true); err != nil {
			writeJSONError(w, http.StatusBadGateway, "upload image failed: "+err.Error())
			return
		}
	}
	if req.FilePath != "" {
		if err := s.engine.platform.Upload(ctx, target, req.FilePath, false); err != nil {
			writeJSONError(w, http.StatusBadGateway, "upload file failed: "+err.Error())
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *IPCServer) requireCronProfile(w http.ResponseWriter, r *http.Request) (config.ProfileConfig, bool) {
	profile, ok := s.authenticate(r)
	if !ok {
		writeJSONError(w, http.StatusUnauthorized, "unauthorized bridge token")
		return config.ProfileConfig{}, false
	}
	if !profile.AllowCron {
		writeJSONError(w, http.StatusForbidden, "profile is not permitted to manage cron jobs")
		return config.ProfileConfig{}, false
	}
	return profile, true
}

func (s *IPCServer) canAccessCronJobIPC(profile config.ProfileConfig, job types.CronJob) bool {
	if isPrivilegedProfile(profile) {
		return true
	}
	return job.Profile == profile.Name && s.engine.IsProfileActiveInSession(profile.Name, job.TargetIMKey)
}

func (s *IPCServer) handleCronList(w http.ResponseWriter, r *http.Request) {
	profile, ok := s.requireCronProfile(w, r)
	if !ok {
		return
	}
	allJobs, err := s.engine.store.ListCronJobs()
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	jobs := make([]types.CronJob, 0, len(allJobs))
	for _, j := range allJobs {
		if s.canAccessCronJobIPC(profile, j) {
			jobs = append(jobs, j)
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "jobs": jobs})
}

func (s *IPCServer) handleCronAdd(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	profile, ok := s.requireCronProfile(w, r)
	if !ok {
		return
	}
	var req IPCCronAddReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid json: "+err.Error())
		return
	}
	if req.Name == "" || req.Expr == "" || req.Prompt == "" || req.TargetIMKey == "" {
		writeJSONError(w, http.StatusBadRequest, "name, expr, prompt, target_im_key are required")
		return
	}
	if !isPrivilegedProfile(profile) && !s.engine.IsProfileActiveInSession(profile.Name, req.TargetIMKey) {
		writeJSONError(w, http.StatusForbidden, "profile can only create cron jobs for its own active session")
		return
	}
	if err := cron.ValidateExpr(req.Expr); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid cron expr: "+err.Error())
		return
	}
	wsName := req.Workspace
	if profile.LockWorkspace != "" {
		wsName = profile.LockWorkspace
	}
	if wsName == "" {
		wsName = s.engine.cfg.Bridge.DefaultWorkspace
	}
	ws, exists := s.engine.cfg.Workspaces[wsName]
	if !exists {
		writeJSONError(w, http.StatusBadRequest, "unknown workspace: "+wsName)
		return
	}
	agent := req.Agent
	if agent == "" {
		agent = ws.Agent
	}
	job, err := s.engine.store.UpsertCronJob(types.CronJob{
		Name:        req.Name,
		Expr:        req.Expr,
		Timezone:    req.Timezone,
		Workspace:   wsName,
		Agent:       agent,
		Profile:     profile.Name,
		Prompt:      req.Prompt,
		TargetIMKey: req.TargetIMKey,
		Enabled:     true,
	})
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	_ = s.engine.scheduler.Reload()
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "job": job})
}

func (s *IPCServer) handleCronDelete(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	profile, ok := s.requireCronProfile(w, r)
	if !ok {
		return
	}
	var req struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.ID == "" {
		writeJSONError(w, http.StatusBadRequest, "id is required")
		return
	}
	job, err := s.engine.store.GetCronJob(req.ID)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if job == nil {
		writeJSONError(w, http.StatusNotFound, "cron job not found")
		return
	}
	if !s.canAccessCronJobIPC(profile, *job) {
		writeJSONError(w, http.StatusForbidden, "profile cannot delete foreign cron job")
		return
	}
	deleted, err := s.engine.store.DeleteCronJob(req.ID)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	_ = s.engine.scheduler.Reload()
	writeJSON(w, http.StatusOK, map[string]any{"ok": deleted})
}

func (s *IPCServer) handleCronToggle(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	profile, ok := s.requireCronProfile(w, r)
	if !ok {
		return
	}
	var req struct {
		ID      string `json:"id"`
		Enabled bool   `json:"enabled"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.ID == "" {
		writeJSONError(w, http.StatusBadRequest, "id is required")
		return
	}
	job, err := s.engine.store.GetCronJob(req.ID)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if job == nil {
		writeJSONError(w, http.StatusNotFound, "cron job not found")
		return
	}
	if !s.canAccessCronJobIPC(profile, *job) {
		writeJSONError(w, http.StatusForbidden, "profile cannot modify foreign cron job")
		return
	}
	updated, err := s.engine.store.SetCronJobEnabled(req.ID, req.Enabled)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	_ = s.engine.scheduler.Reload()
	writeJSON(w, http.StatusOK, map[string]any{"ok": updated})
}

func (s *IPCServer) handleCronRun(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	profile, ok := s.requireCronProfile(w, r)
	if !ok {
		return
	}
	var req struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.ID == "" {
		writeJSONError(w, http.StatusBadRequest, "id is required")
		return
	}
	job, err := s.engine.store.GetCronJob(req.ID)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if job == nil {
		writeJSONError(w, http.StatusNotFound, "cron job not found")
		return
	}
	if !s.canAccessCronJobIPC(profile, *job) {
		writeJSONError(w, http.StatusForbidden, "profile cannot trigger foreign cron job")
		return
	}
	if err := s.engine.scheduler.RunNow(context.Background(), req.ID); err != nil {
		writeJSONError(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeJSONError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]any{"ok": false, "error": msg})
}

func randomHex(nBytes int) (string, error) {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}
