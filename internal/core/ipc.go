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

	"github.com/52llm/cc-bridge/internal/cron"
	"github.com/52llm/cc-bridge/internal/types"
)

type IPCServer struct {
	sockPath    string
	engine      *Engine
	server      *http.Server
	listener    net.Listener
	adminToken  string
	scopedToken string
}

type IPCSendReq struct {
	SessionKey string         `json:"session_key"`
	Title      string         `json:"title,omitempty"`
	Text       string         `json:"text,omitempty"`
	Template   string         `json:"template,omitempty"`
	RawCard    map[string]any `json:"raw_card,omitempty"`
	Summary    string         `json:"summary,omitempty"`
	ImagePath  string         `json:"image_path,omitempty"`
	FilePath   string         `json:"file_path,omitempty"`
}

type IPCCronAddReq struct {
	Name        string `json:"name"`
	Expr        string `json:"expr"`
	Timezone    string `json:"timezone,omitempty"`
	Workspace   string `json:"workspace"`
	Agent       string `json:"agent,omitempty"`
	OwnerID     string `json:"owner_id,omitempty"`
	Prompt      string `json:"prompt"`
	TargetIMKey string `json:"target_im_key"`
	MaxRuns     int    `json:"max_runs,omitempty"`
	ExpiresAt   string `json:"expires_at,omitempty"`
}

func NewIPCServer(sockPath string, engine *Engine) (*IPCServer, error) {
	adminTok := strings.TrimSpace(os.Getenv("CC_BRIDGE_ADMIN_TOKEN"))
	if adminTok == "" {
		var err error
		adminTok, err = randomHex(24)
		if err != nil {
			return nil, err
		}
	}
	scopedTok, err := randomHex(24)
	if err != nil {
		return nil, err
	}

	s := &IPCServer{
		sockPath:    sockPath,
		engine:      engine,
		adminToken:  adminTok,
		scopedToken: scopedTok,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/status", s.handleStatus)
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

func (s *IPCServer) TokenFor(isAdmin bool) string {
	if isAdmin {
		return s.adminToken
	}
	return s.scopedToken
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

// authenticate validates X-CC-Bridge-Token.
// Returns (isAdmin, ok). Empty tokens are rejected for all state-changing endpoints so a
// sandboxed non-admin session running under the same UID cannot unset CC_BRIDGE_TOKEN to escalate.
func (s *IPCServer) authenticate(r *http.Request) (bool, bool) {
	got := strings.TrimSpace(r.Header.Get("X-CC-Bridge-Token"))
	if got == "" {
		return false, false
	}
	if subtle.ConstantTimeCompare([]byte(got), []byte(s.adminToken)) == 1 {
		return true, true
	}
	if subtle.ConstantTimeCompare([]byte(got), []byte(s.scopedToken)) == 1 {
		return false, true
	}
	return false, false
}

// authenticateStatus permits empty tokens for read-only local health probes (/v1/status),
// while still rejecting invalid non-empty tokens.
func (s *IPCServer) authenticateStatus(r *http.Request) bool {
	got := strings.TrimSpace(r.Header.Get("X-CC-Bridge-Token"))
	if got == "" {
		return true
	}
	_, ok := s.authenticate(r)
	return ok
}

func (s *IPCServer) handleStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if !s.authenticateStatus(r) {
		writeJSONError(w, http.StatusUnauthorized, "unauthorized bridge token")
		return
	}
	writeJSON(w, http.StatusOK, s.engine.Status())
}

func (s *IPCServer) handleSend(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	isAdmin, ok := s.authenticate(r)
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

	if !isAdmin && !s.engine.IsSessionActive(req.SessionKey) {
		writeJSONError(w, http.StatusForbidden, "scoped token cannot send to inactive or foreign session")
		return
	}

	target := parseIMKeyToTarget(req.SessionKey)
	if target.ChatID == "" {
		writeJSONError(w, http.StatusBadRequest, "invalid session_key format")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()

	var sentMsgID string
	if req.RawCard != nil {
		id, err := s.engine.platform.Send(ctx, target, types.OutboundMsg{
			Title:   req.Title,
			RawCard: req.RawCard,
		})
		if err != nil {
			writeJSONError(w, http.StatusBadGateway, "send raw_card failed: "+err.Error())
			return
		}
		sentMsgID = id
		if sentMsgID != "" && s.engine.store != nil {
			if strings.TrimSpace(req.Summary) != "" || strings.TrimSpace(req.Title) != "" {
				_ = s.engine.store.SaveOutboundMessage(types.OutboundRecord{
					MessageID: sentMsgID,
					IMKey:     req.SessionKey,
					Title:     req.Title,
					Body:      req.Summary,
				})
			}
		}
	} else if req.Text != "" {
		title := req.Title
		if title == "" {
			title = s.engine.cfg.Bridge.BotTitle
		}
		tmpl := strings.TrimSpace(req.Template)
		if tmpl == "" {
			tmpl = "blue"
		}
		id, err := s.engine.platform.Send(ctx, target, types.OutboundMsg{
			Title:    title,
			Markdown: req.Text,
			Template: tmpl,
		})
		if err != nil {
			writeJSONError(w, http.StatusBadGateway, "send text failed: "+err.Error())
			return
		}
		sentMsgID = id
		if sentMsgID != "" && s.engine.store != nil && strings.TrimSpace(req.Summary) != "" {
			_ = s.engine.store.SaveOutboundMessage(types.OutboundRecord{
				MessageID: sentMsgID,
				IMKey:     req.SessionKey,
				Title:     title,
				Body:      req.Summary,
			})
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
	resp := map[string]any{"ok": true}
	if sentMsgID != "" {
		resp["message_id"] = sentMsgID
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *IPCServer) canAccessCronJobIPC(isAdmin bool, job types.CronJob) bool {
	if isAdmin {
		return true
	}
	if !s.engine.IsSessionActive(job.TargetIMKey) {
		return false
	}
	if job.OwnerID != "" && s.engine.cfg.IsBridgeAdmin(job.OwnerID) {
		return false
	}
	return true
}

func (s *IPCServer) handleCronList(w http.ResponseWriter, r *http.Request) {
	isAdmin, ok := s.authenticate(r)
	if !ok {
		writeJSONError(w, http.StatusUnauthorized, "unauthorized bridge token")
		return
	}
	allJobs, err := s.engine.store.ListCronJobs()
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	jobs := make([]types.CronJob, 0, len(allJobs))
	for _, j := range allJobs {
		if s.canAccessCronJobIPC(isAdmin, j) {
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
	isAdmin, ok := s.authenticate(r)
	if !ok {
		writeJSONError(w, http.StatusUnauthorized, "unauthorized bridge token")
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

	ownerID := strings.TrimSpace(req.OwnerID)
	if !isAdmin {
		activeSender, active := s.engine.ActiveSessionSender(req.TargetIMKey)
		if !active {
			writeJSONError(w, http.StatusForbidden, "scoped token can only create cron jobs for its own active session")
			return
		}
		ownerID = activeSender
	}

	if err := cron.ValidateExpr(req.Expr); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid cron expr: "+err.Error())
		return
	}
	if req.MaxRuns < 0 {
		writeJSONError(w, http.StatusBadRequest, "max_runs must be >= 0")
		return
	}
	expiresAt, err := cron.ParseExpiresAt(req.ExpiresAt, req.Timezone)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	wsName := req.Workspace
	if !isAdmin {
		wsName = s.engine.cfg.Bridge.DefaultWorkspace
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
		OwnerID:     ownerID,
		Prompt:      req.Prompt,
		TargetIMKey: req.TargetIMKey,
		Enabled:     true,
		MaxRuns:     req.MaxRuns,
		ExpiresAt:   expiresAt,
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
	isAdmin, ok := s.authenticate(r)
	if !ok {
		writeJSONError(w, http.StatusUnauthorized, "unauthorized bridge token")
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
	if !s.canAccessCronJobIPC(isAdmin, *job) {
		writeJSONError(w, http.StatusForbidden, "cannot delete foreign cron job")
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
	isAdmin, ok := s.authenticate(r)
	if !ok {
		writeJSONError(w, http.StatusUnauthorized, "unauthorized bridge token")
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
	if !s.canAccessCronJobIPC(isAdmin, *job) {
		writeJSONError(w, http.StatusForbidden, "cannot modify foreign cron job")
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
	isAdmin, ok := s.authenticate(r)
	if !ok {
		writeJSONError(w, http.StatusUnauthorized, "unauthorized bridge token")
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
	if !s.canAccessCronJobIPC(isAdmin, *job) {
		writeJSONError(w, http.StatusForbidden, "cannot trigger foreign cron job")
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
