package store

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/52llm/cc-bridge/internal/types"
	"github.com/google/uuid"
	_ "modernc.org/sqlite"
)

type Store struct {
	db *sql.DB
}

const schemaSQL = `
CREATE TABLE IF NOT EXISTS chat_state (
	im_key           TEXT PRIMARY KEY,
	active_workspace TEXT NOT NULL,
	updated_at       TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS sessions (
	id           TEXT PRIMARY KEY,
	im_key       TEXT NOT NULL,
	workspace    TEXT NOT NULL,
	agent        TEXT NOT NULL,
	external_sid TEXT NOT NULL DEFAULT '',
	model        TEXT NOT NULL DEFAULT '',
	effort       TEXT NOT NULL DEFAULT '',
	mode         TEXT NOT NULL DEFAULT 'ws',
	is_active    INTEGER NOT NULL DEFAULT 1,
	created_at   TEXT NOT NULL,
	updated_at   TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_sessions_ws_lookup
	ON sessions(im_key, workspace, is_active, updated_at DESC);

CREATE TABLE IF NOT EXISTS turns (
	id              INTEGER PRIMARY KEY AUTOINCREMENT,
	session_id      TEXT NOT NULL,
	im_key          TEXT NOT NULL,
	workspace       TEXT NOT NULL,
	agent           TEXT NOT NULL,
	sender_id       TEXT NOT NULL DEFAULT '',
	trigger         TEXT NOT NULL DEFAULT 'im',
	status          TEXT NOT NULL DEFAULT 'ok',
	duration_ms     INTEGER NOT NULL DEFAULT 0,
	input_tokens    INTEGER NOT NULL DEFAULT 0,
	cached_tokens   INTEGER NOT NULL DEFAULT 0,
	output_tokens   INTEGER NOT NULL DEFAULT 0,
	tool_calls_json TEXT NOT NULL DEFAULT '[]',
	error_text      TEXT NOT NULL DEFAULT '',
	user_text       TEXT NOT NULL,
	assistant_text  TEXT NOT NULL,
	created_at      TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_turns_ws ON turns(im_key, workspace, id DESC);
CREATE INDEX IF NOT EXISTS idx_turns_created ON turns(created_at DESC);

CREATE TABLE IF NOT EXISTS card_actions (
	id          INTEGER PRIMARY KEY AUTOINCREMENT,
	operator    TEXT NOT NULL DEFAULT '',
	chat_id     TEXT NOT NULL DEFAULT '',
	message_id  TEXT NOT NULL DEFAULT '',
	action_type TEXT NOT NULL DEFAULT '',
	toast_type  TEXT NOT NULL DEFAULT '',
	duration_ms INTEGER NOT NULL DEFAULT 0,
	error_text  TEXT NOT NULL DEFAULT '',
	created_at  TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_card_actions_created ON card_actions(created_at DESC);

CREATE TABLE IF NOT EXISTS cron_jobs (
	id            TEXT PRIMARY KEY,
	name          TEXT NOT NULL,
	expr          TEXT NOT NULL,
	timezone      TEXT NOT NULL DEFAULT 'Asia/Shanghai',
	workspace     TEXT NOT NULL,
	agent         TEXT NOT NULL,
	owner_id      TEXT NOT NULL DEFAULT '',
	prompt        TEXT NOT NULL,
	target_im_key TEXT NOT NULL,
	enabled       INTEGER NOT NULL DEFAULT 1,
	run_count     INTEGER NOT NULL DEFAULT 0,
	max_runs      INTEGER NOT NULL DEFAULT 0,
	expires_at    TEXT NOT NULL DEFAULT '',
	last_run_at   TEXT NOT NULL DEFAULT '',
	last_status   TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS outbound_messages (
	message_id TEXT PRIMARY KEY,
	im_key     TEXT NOT NULL DEFAULT '',
	title      TEXT NOT NULL DEFAULT '',
	body       TEXT NOT NULL DEFAULT '',
	created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_outbound_messages_created
	ON outbound_messages(created_at DESC);
`

func Open(dbPath string) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o755); err != nil {
		return nil, fmt.Errorf("mkdir db dir: %w", err)
	}
	dsn := fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(ON)", dbPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	db.SetMaxOpenConns(1) // Serialize SQLite writes cleanly in-process
	if _, err := db.Exec(schemaSQL); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("init sqlite schema: %w", err)
	}
	if err := migrateSchema(db); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("migrate sqlite schema: %w", err)
	}
	for _, p := range []string{dbPath, dbPath + "-wal", dbPath + "-shm"} {
		if _, statErr := os.Stat(p); statErr == nil {
			_ = os.Chmod(p, 0o600)
		}
	}
	return &Store{db: db}, nil
}

// OpenReadOnly opens an existing SQLite database in read-only mode without schema mutations.
func OpenReadOnly(dbPath string) (*Store, error) {
	if _, err := os.Stat(dbPath); err != nil {
		return nil, fmt.Errorf("stat sqlite db: %w", err)
	}
	dsn := fmt.Sprintf("file:%s?mode=ro&_pragma=busy_timeout(5000)", dbPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite readonly: %w", err)
	}
	db.SetMaxOpenConns(1)
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping sqlite readonly: %w", err)
	}
	return &Store{db: db}, nil
}

func hasColumn(db *sql.DB, table, column string) (bool, error) {
	rows, err := db.Query(fmt.Sprintf(`PRAGMA table_info(%s)`, table))
	if err != nil {
		return false, err
	}
	defer rows.Close()

	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull, pk int
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			return false, err
		}
		if name == column {
			return true, nil
		}
	}
	return false, rows.Err()
}

func migrateSchema(db *sql.DB) error {
	migrations := []struct {
		table  string
		column string
		ddl    string
	}{
		{"sessions", "effort", `ALTER TABLE sessions ADD COLUMN effort TEXT NOT NULL DEFAULT ''`},
		{"cron_jobs", "owner_id", `ALTER TABLE cron_jobs ADD COLUMN owner_id TEXT NOT NULL DEFAULT ''`},
		{"cron_jobs", "run_count", `ALTER TABLE cron_jobs ADD COLUMN run_count INTEGER NOT NULL DEFAULT 0`},
		{"cron_jobs", "max_runs", `ALTER TABLE cron_jobs ADD COLUMN max_runs INTEGER NOT NULL DEFAULT 0`},
		{"cron_jobs", "expires_at", `ALTER TABLE cron_jobs ADD COLUMN expires_at TEXT NOT NULL DEFAULT ''`},
		{"turns", "sender_id", `ALTER TABLE turns ADD COLUMN sender_id TEXT NOT NULL DEFAULT ''`},
		{"turns", "trigger", `ALTER TABLE turns ADD COLUMN trigger TEXT NOT NULL DEFAULT 'im'`},
		{"turns", "status", `ALTER TABLE turns ADD COLUMN status TEXT NOT NULL DEFAULT 'ok'`},
		{"turns", "duration_ms", `ALTER TABLE turns ADD COLUMN duration_ms INTEGER NOT NULL DEFAULT 0`},
		{"turns", "input_tokens", `ALTER TABLE turns ADD COLUMN input_tokens INTEGER NOT NULL DEFAULT 0`},
		{"turns", "cached_tokens", `ALTER TABLE turns ADD COLUMN cached_tokens INTEGER NOT NULL DEFAULT 0`},
		{"turns", "output_tokens", `ALTER TABLE turns ADD COLUMN output_tokens INTEGER NOT NULL DEFAULT 0`},
		{"turns", "tool_calls_json", `ALTER TABLE turns ADD COLUMN tool_calls_json TEXT NOT NULL DEFAULT '[]'`},
		{"turns", "error_text", `ALTER TABLE turns ADD COLUMN error_text TEXT NOT NULL DEFAULT ''`},
	}
	for _, m := range migrations {
		ok, err := hasColumn(db, m.table, m.column)
		if err != nil {
			return err
		}
		if !ok {
			if _, err := db.Exec(m.ddl); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

func nowISO() string {
	return time.Now().UTC().Format(time.RFC3339)
}

func parseISO(raw string) time.Time {
	t, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return time.Time{}
	}
	return t
}

// --- chat_state ---

func (s *Store) GetChatWorkspace(imKey string) (workspace string, found bool, err error) {
	row := s.db.QueryRow(`SELECT active_workspace FROM chat_state WHERE im_key = ?`, imKey)
	if err := row.Scan(&workspace); err != nil {
		if err == sql.ErrNoRows {
			return "", false, nil
		}
		return "", false, err
	}
	return workspace, true, nil
}

func (s *Store) SetChatWorkspace(imKey, workspace string) error {
	_, err := s.db.Exec(
		`INSERT INTO chat_state(im_key, active_workspace, updated_at)
		 VALUES(?, ?, ?)
		 ON CONFLICT(im_key) DO UPDATE SET
		   active_workspace = excluded.active_workspace,
		   updated_at       = excluded.updated_at`,
		imKey, workspace, nowISO(),
	)
	return err
}

// --- sessions ---

func scanSession(row interface{ Scan(...any) error }) (*types.Session, error) {
	var sess types.Session
	var modeStr, createdRaw, updatedRaw string
	var isActive int
	if err := row.Scan(
		&sess.ID, &sess.IMKey, &sess.Workspace, &sess.Agent,
		&sess.ExternalSID, &sess.Model, &sess.Effort, &modeStr, &isActive, &createdRaw, &updatedRaw,
	); err != nil {
		return nil, err
	}
	sess.Mode = types.AccessMode(modeStr)
	sess.IsActive = isActive != 0
	sess.CreatedAt = parseISO(createdRaw)
	sess.UpdatedAt = parseISO(updatedRaw)
	return &sess, nil
}

func (s *Store) GetActiveSession(imKey, workspace string) (*types.Session, error) {
	row := s.db.QueryRow(
		`SELECT id, im_key, workspace, agent, external_sid, model, effort, mode, is_active, created_at, updated_at
		 FROM sessions
		 WHERE im_key = ? AND workspace = ? AND is_active = 1
		 ORDER BY updated_at DESC LIMIT 1`,
		imKey, workspace,
	)
	sess, err := scanSession(row)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	return sess, err
}

func (s *Store) GetSessionByID(id string) (*types.Session, error) {
	row := s.db.QueryRow(
		`SELECT id, im_key, workspace, agent, external_sid, model, effort, mode, is_active, created_at, updated_at
		 FROM sessions WHERE id = ?`,
		id,
	)
	sess, err := scanSession(row)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	return sess, err
}

func (s *Store) CreateSession(imKey, workspace, agent, model string, mode types.AccessMode) (*types.Session, error) {
	now := nowISO()
	tx, err := s.db.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	if _, err := tx.Exec(
		`UPDATE sessions SET is_active = 0, updated_at = ? WHERE im_key = ? AND workspace = ? AND is_active = 1`,
		now, imKey, workspace,
	); err != nil {
		return nil, err
	}

	id := uuid.NewString()[:8]
	if _, err := tx.Exec(
		`INSERT INTO sessions(id, im_key, workspace, agent, external_sid, model, effort, mode, is_active, created_at, updated_at)
		 VALUES(?, ?, ?, ?, '', ?, '', ?, 1, ?, ?)`,
		id, imKey, workspace, agent, model, string(mode), now, now,
	); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	t := parseISO(now)
	return &types.Session{
		ID:        id,
		IMKey:     imKey,
		Workspace: workspace,
		Agent:     agent,
		Model:     model,
		Mode:      mode,
		IsActive:  true,
		CreatedAt: t,
		UpdatedAt: t,
	}, nil
}

func (s *Store) ActivateSession(sess *types.Session) error {
	now := nowISO()
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if _, err := tx.Exec(
		`UPDATE sessions SET is_active = 0, updated_at = ? WHERE im_key = ? AND workspace = ? AND is_active = 1`,
		now, sess.IMKey, sess.Workspace,
	); err != nil {
		return err
	}
	if _, err := tx.Exec(
		`UPDATE sessions SET is_active = 1, updated_at = ? WHERE id = ?`,
		now, sess.ID,
	); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) FindLatestSessionByAgent(imKey, workspace, agent string) (*types.Session, error) {
	row := s.db.QueryRow(
		`SELECT id, im_key, workspace, agent, external_sid, model, effort, mode, is_active, created_at, updated_at
		 FROM sessions
		 WHERE im_key = ? AND workspace = ? AND agent = ?
		 ORDER BY updated_at DESC LIMIT 1`,
		imKey, workspace, agent,
	)
	sess, err := scanSession(row)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	return sess, err
}

func (s *Store) ListSessions(imKey, workspace string, limit int) ([]*types.Session, error) {
	if limit <= 0 {
		limit = 10
	}
	rows, err := s.db.Query(
		`SELECT id, im_key, workspace, agent, external_sid, model, effort, mode, is_active, created_at, updated_at
		 FROM sessions
		 WHERE im_key = ? AND workspace = ?
		 ORDER BY updated_at DESC LIMIT ?`,
		imKey, workspace, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []*types.Session
	for rows.Next() {
		sess, err := scanSession(rows)
		if err != nil {
			return nil, err
		}
		list = append(list, sess)
	}
	return list, rows.Err()
}

func (s *Store) UpdateSessionExternalSID(id, externalSID string) error {
	_, err := s.db.Exec(
		`UPDATE sessions SET external_sid = ?, updated_at = ? WHERE id = ?`,
		externalSID, nowISO(), id,
	)
	return err
}

func (s *Store) UpdateSessionModel(id, model string) error {
	_, err := s.db.Exec(
		`UPDATE sessions SET model = ?, updated_at = ? WHERE id = ?`,
		model, nowISO(), id,
	)
	return err
}

func (s *Store) UpdateSessionEffort(id, effort string) error {
	_, err := s.db.Exec(
		`UPDATE sessions SET effort = ?, updated_at = ? WHERE id = ?`,
		effort, nowISO(), id,
	)
	return err
}

func (s *Store) UpdateSessionMode(id string, mode types.AccessMode) error {
	_, err := s.db.Exec(
		`UPDATE sessions SET mode = ?, updated_at = ? WHERE id = ?`,
		string(mode), nowISO(), id,
	)
	return err
}

// --- turns ---

type TurnFilter struct {
	Workspace string
	SessionID string
	Trigger   string
	Status    string
	Since     time.Time
	Limit     int
}

func (s *Store) AppendTurn(sessionID, imKey, workspace, agent, userText, assistantText string) error {
	return s.AppendTurnRecord(types.Turn{
		SessionID:     sessionID,
		IMKey:         imKey,
		Workspace:     workspace,
		Agent:         agent,
		Trigger:       "im",
		Status:        "ok",
		UserText:      userText,
		AssistantText: assistantText,
	})
}

func (s *Store) AppendTurnRecord(t types.Turn) error {
	trigger := strings.TrimSpace(t.Trigger)
	if trigger == "" {
		trigger = "im"
	}
	status := strings.TrimSpace(t.Status)
	if status == "" {
		status = "ok"
	}
	toolsJSON := "[]"
	if len(t.ToolCalls) > 0 {
		if b, err := json.Marshal(t.ToolCalls); err == nil {
			toolsJSON = string(b)
		}
	}
	createdAt := nowISO()
	if !t.CreatedAt.IsZero() {
		createdAt = t.CreatedAt.UTC().Format(time.RFC3339)
	}
	_, err := s.db.Exec(
		`INSERT INTO turns(
			session_id, im_key, workspace, agent,
			sender_id, trigger, status, duration_ms,
			input_tokens, cached_tokens, output_tokens, tool_calls_json, error_text,
			user_text, assistant_text, created_at
		) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		t.SessionID, t.IMKey, t.Workspace, t.Agent,
		t.SenderID, trigger, status, t.DurationMs,
		t.InputTokens, t.CachedTokens, t.OutputTokens, toolsJSON, t.ErrorText,
		t.UserText, t.AssistantText, createdAt,
	)
	return err
}

func scanTurn(row interface{ Scan(...any) error }) (types.Turn, error) {
	var t types.Turn
	var toolsRaw, createdRaw string
	if err := row.Scan(
		&t.ID, &t.SessionID, &t.IMKey, &t.Workspace, &t.Agent,
		&t.SenderID, &t.Trigger, &t.Status, &t.DurationMs,
		&t.InputTokens, &t.CachedTokens, &t.OutputTokens, &toolsRaw, &t.ErrorText,
		&t.UserText, &t.AssistantText, &createdRaw,
	); err != nil {
		return types.Turn{}, err
	}
	if strings.TrimSpace(toolsRaw) != "" && toolsRaw != "[]" {
		_ = json.Unmarshal([]byte(toolsRaw), &t.ToolCalls)
	}
	t.CreatedAt = parseISO(createdRaw)
	return t, nil
}

const selectTurnCols = `id, session_id, im_key, workspace, agent,
	sender_id, trigger, status, duration_ms,
	input_tokens, cached_tokens, output_tokens, tool_calls_json, error_text,
	user_text, assistant_text, created_at`

func (s *Store) RecentTurns(imKey, workspace string, limit int) ([]types.Turn, error) {
	if limit <= 0 {
		limit = 5
	}
	rows, err := s.db.Query(
		`SELECT `+selectTurnCols+`
		 FROM turns
		 WHERE im_key = ? AND workspace = ?
		   AND trigger IN ('', 'im') AND status IN ('', 'ok')
		 ORDER BY id DESC LIMIT ?`,
		imKey, workspace, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var rev []types.Turn
	for rows.Next() {
		t, err := scanTurn(rows)
		if err != nil {
			return nil, err
		}
		rev = append(rev, t)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for i, j := 0, len(rev)-1; i < j; i, j = i+1, j-1 {
		rev[i], rev[j] = rev[j], rev[i]
	}
	return rev, nil
}

// RecentForeignTurnsAfterSession returns up to `limit` turns from OTHER sessions
// in the same (imKey, workspace) that happened after `sessionID`'s last recorded turn.
func (s *Store) RecentForeignTurnsAfterSession(sessionID, imKey, workspace string, limit int) ([]types.Turn, error) {
	if limit <= 0 {
		limit = 5
	}
	rows, err := s.db.Query(
		`SELECT `+selectTurnCols+`
		 FROM turns
		 WHERE im_key = ? AND workspace = ? AND session_id != ?
		   AND trigger IN ('', 'im') AND status IN ('', 'ok')
		   AND id > COALESCE((SELECT MAX(id) FROM turns WHERE session_id = ?), 0)
		 ORDER BY id DESC LIMIT ?`,
		imKey, workspace, sessionID, sessionID, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var rev []types.Turn
	for rows.Next() {
		t, err := scanTurn(rows)
		if err != nil {
			return nil, err
		}
		rev = append(rev, t)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for i, j := 0, len(rev)-1; i < j; i, j = i+1, j-1 {
		rev[i], rev[j] = rev[j], rev[i]
	}
	return rev, nil
}

// QueryTurns lists recorded turns in reverse chronological order with optional filters.
func (s *Store) QueryTurns(f TurnFilter) ([]types.Turn, error) {
	limit := f.Limit
	if limit <= 0 {
		limit = 20
	}
	var conds []string
	var args []any
	if ws := strings.TrimSpace(f.Workspace); ws != "" {
		conds = append(conds, "workspace = ?")
		args = append(args, ws)
	}
	if sid := strings.TrimSpace(f.SessionID); sid != "" {
		conds = append(conds, "session_id = ?")
		args = append(args, sid)
	}
	if trig := strings.TrimSpace(f.Trigger); trig != "" {
		conds = append(conds, "trigger = ?")
		args = append(args, trig)
	}
	if st := strings.TrimSpace(f.Status); st != "" {
		conds = append(conds, "status = ?")
		args = append(args, st)
	}
	if !f.Since.IsZero() {
		conds = append(conds, "created_at >= ?")
		args = append(args, f.Since.UTC().Format(time.RFC3339))
	}

	q := `SELECT ` + selectTurnCols + ` FROM turns`
	if len(conds) > 0 {
		q += " WHERE " + strings.Join(conds, " AND ")
	}
	q += " ORDER BY id DESC LIMIT ?"
	args = append(args, limit)

	rows, err := s.db.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []types.Turn
	for rows.Next() {
		t, err := scanTurn(rows)
		if err != nil {
			return nil, err
		}
		list = append(list, t)
	}
	return list, rows.Err()
}

// --- card_actions ---

func (s *Store) AppendCardAction(a types.CardActionAudit) error {
	createdAt := nowISO()
	if !a.CreatedAt.IsZero() {
		createdAt = a.CreatedAt.UTC().Format(time.RFC3339)
	}
	_, err := s.db.Exec(
		`INSERT INTO card_actions(operator, chat_id, message_id, action_type, toast_type, duration_ms, error_text, created_at)
		 VALUES(?, ?, ?, ?, ?, ?, ?, ?)`,
		a.Operator, a.ChatID, a.MessageID, a.ActionType, a.ToastType, a.DurationMs, a.ErrorText, createdAt,
	)
	return err
}

func (s *Store) ListCardActions(limit int) ([]types.CardActionAudit, error) {
	if limit <= 0 {
		limit = 20
	}
	rows, err := s.db.Query(
		`SELECT id, operator, chat_id, message_id, action_type, toast_type, duration_ms, error_text, created_at
		 FROM card_actions ORDER BY id DESC LIMIT ?`,
		limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []types.CardActionAudit
	for rows.Next() {
		var a types.CardActionAudit
		var createdRaw string
		if err := rows.Scan(&a.ID, &a.Operator, &a.ChatID, &a.MessageID, &a.ActionType, &a.ToastType, &a.DurationMs, &a.ErrorText, &createdRaw); err != nil {
			return nil, err
		}
		a.CreatedAt = parseISO(createdRaw)
		list = append(list, a)
	}
	return list, rows.Err()
}

// --- cron_jobs ---

const selectCronCols = `id, name, expr, timezone, workspace, agent, owner_id, prompt, target_im_key, enabled, run_count, max_runs, expires_at, last_run_at, last_status`

func scanCronJob(row interface{ Scan(...any) error }) (types.CronJob, error) {
	var j types.CronJob
	var enabled int
	if err := row.Scan(
		&j.ID, &j.Name, &j.Expr, &j.Timezone, &j.Workspace, &j.Agent, &j.OwnerID,
		&j.Prompt, &j.TargetIMKey, &enabled, &j.RunCount, &j.MaxRuns, &j.ExpiresAt,
		&j.LastRunAt, &j.LastStatus,
	); err != nil {
		return types.CronJob{}, err
	}
	j.Enabled = enabled != 0
	return j, nil
}

func (s *Store) ListCronJobs() ([]types.CronJob, error) {
	rows, err := s.db.Query(
		`SELECT ` + selectCronCols + ` FROM cron_jobs ORDER BY id ASC`,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var jobs []types.CronJob
	for rows.Next() {
		j, err := scanCronJob(rows)
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, j)
	}
	return jobs, rows.Err()
}

func (s *Store) GetCronJob(id string) (*types.CronJob, error) {
	row := s.db.QueryRow(
		`SELECT `+selectCronCols+` FROM cron_jobs WHERE id = ?`,
		id,
	)
	j, err := scanCronJob(row)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	return &j, nil
}

func (s *Store) UpsertCronJob(job types.CronJob) (types.CronJob, error) {
	if job.ID == "" {
		job.ID = uuid.NewString()[:8]
	}
	if job.Timezone == "" {
		job.Timezone = "Asia/Shanghai"
	}
	if job.MaxRuns < 0 {
		job.MaxRuns = 0
	}
	en := 0
	if job.Enabled {
		en = 1
	}
	_, err := s.db.Exec(
		`INSERT INTO cron_jobs(id, name, expr, timezone, workspace, agent, owner_id, prompt, target_im_key, enabled, run_count, max_runs, expires_at, last_run_at, last_status)
		 VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT(id) DO UPDATE SET
		   name = excluded.name,
		   expr = excluded.expr,
		   timezone = excluded.timezone,
		   workspace = excluded.workspace,
		   agent = excluded.agent,
		   owner_id = excluded.owner_id,
		   prompt = excluded.prompt,
		   target_im_key = excluded.target_im_key,
		   enabled = excluded.enabled,
		   max_runs = excluded.max_runs,
		   expires_at = excluded.expires_at`,
		job.ID, job.Name, job.Expr, job.Timezone, job.Workspace, job.Agent, job.OwnerID,
		job.Prompt, job.TargetIMKey, en, job.RunCount, job.MaxRuns, job.ExpiresAt,
		job.LastRunAt, job.LastStatus,
	)
	return job, err
}

func (s *Store) SetCronJobEnabled(id string, enabled bool) (bool, error) {
	en := 0
	if enabled {
		en = 1
	}
	res, err := s.db.Exec(`UPDATE cron_jobs SET enabled = ? WHERE id = ?`, en, id)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

func (s *Store) DeleteCronJob(id string) (bool, error) {
	res, err := s.db.Exec(`DELETE FROM cron_jobs WHERE id = ?`, id)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

func (s *Store) UpdateCronJobRunStatus(id, status string) error {
	_, err := s.db.Exec(
		`UPDATE cron_jobs SET last_run_at = ?, last_status = ? WHERE id = ?`,
		nowISO(), status, id,
	)
	return err
}

// RecordCronJobRun atomically increments run_count, updates last_run_at / last_status,
// and optionally disables the job when it reached max_runs or expires_at.
func (s *Store) RecordCronJobRun(id, status string, disable bool) (int, error) {
	now := nowISO()
	if disable {
		if _, err := s.db.Exec(
			`UPDATE cron_jobs SET run_count = run_count + 1, last_run_at = ?, last_status = ?, enabled = 0 WHERE id = ?`,
			now, status, id,
		); err != nil {
			return 0, err
		}
	} else {
		if _, err := s.db.Exec(
			`UPDATE cron_jobs SET run_count = run_count + 1, last_run_at = ?, last_status = ? WHERE id = ?`,
			now, status, id,
		); err != nil {
			return 0, err
		}
	}
	var count int
	if err := s.db.QueryRow(`SELECT run_count FROM cron_jobs WHERE id = ?`, id).Scan(&count); err != nil {
		if err == sql.ErrNoRows {
			return 0, nil
		}
		return 0, err
	}
	return count, nil
}

func (s *Store) DisableCronJobWithStatus(id, status string) error {
	_, err := s.db.Exec(
		`UPDATE cron_jobs SET enabled = 0, last_status = ? WHERE id = ?`,
		status, id,
	)
	return err
}

// --- outbound_messages ---

const (
	maxOutboundBodyRunes = 16000
	maxOutboundRows      = 5000
)

func trimRunes(s string, limit int) string {
	r := []rune(strings.TrimSpace(s))
	if len(r) <= limit {
		return string(r)
	}
	return string(r[:limit]) + "…"
}

func (s *Store) SaveOutboundMessage(rec types.OutboundRecord) error {
	msgID := strings.TrimSpace(rec.MessageID)
	if msgID == "" {
		return nil
	}
	title := trimRunes(rec.Title, 500)
	body := trimRunes(rec.Body, maxOutboundBodyRunes)
	if title == "" && body == "" {
		return nil
	}
	createdAt := nowISO()
	if !rec.CreatedAt.IsZero() {
		createdAt = rec.CreatedAt.UTC().Format(time.RFC3339)
	}
	if _, err := s.db.Exec(
		`INSERT INTO outbound_messages(message_id, im_key, title, body, created_at)
		 VALUES(?, ?, ?, ?, ?)
		 ON CONFLICT(message_id) DO UPDATE SET
		   im_key = CASE WHEN excluded.im_key != '' THEN excluded.im_key ELSE outbound_messages.im_key END,
		   title  = CASE WHEN excluded.title  != '' THEN excluded.title  ELSE outbound_messages.title  END,
		   body   = CASE WHEN excluded.body   != '' THEN excluded.body   ELSE outbound_messages.body   END`,
		msgID, strings.TrimSpace(rec.IMKey), title, body, createdAt,
	); err != nil {
		return err
	}
	_, _ = s.db.Exec(
		`DELETE FROM outbound_messages
		 WHERE message_id IN (
		   SELECT message_id FROM outbound_messages
		   ORDER BY created_at DESC LIMIT -1 OFFSET ?
		 )`,
		maxOutboundRows,
	)
	return nil
}

func (s *Store) GetOutboundMessage(msgID string) (*types.OutboundRecord, error) {
	msgID = strings.TrimSpace(msgID)
	if msgID == "" {
		return nil, nil
	}
	row := s.db.QueryRow(
		`SELECT message_id, im_key, title, body, created_at FROM outbound_messages WHERE message_id = ?`,
		msgID,
	)
	var rec types.OutboundRecord
	var createdRaw string
	if err := row.Scan(&rec.MessageID, &rec.IMKey, &rec.Title, &rec.Body, &createdRaw); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	rec.CreatedAt = parseISO(createdRaw)
	return &rec, nil
}
