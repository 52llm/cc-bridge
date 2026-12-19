package store

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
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
	custom_workdir   TEXT NOT NULL DEFAULT '',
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
	id             INTEGER PRIMARY KEY AUTOINCREMENT,
	session_id     TEXT NOT NULL,
	im_key         TEXT NOT NULL,
	workspace      TEXT NOT NULL,
	agent          TEXT NOT NULL,
	user_text      TEXT NOT NULL,
	assistant_text TEXT NOT NULL,
	created_at     TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_turns_ws ON turns(im_key, workspace, id DESC);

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
	last_run_at   TEXT NOT NULL DEFAULT '',
	last_status   TEXT NOT NULL DEFAULT ''
);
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
	if ok, err := hasColumn(db, "sessions", "effort"); err != nil {
		return err
	} else if !ok {
		if _, err := db.Exec(`ALTER TABLE sessions ADD COLUMN effort TEXT NOT NULL DEFAULT ''`); err != nil {
			return err
		}
	}
	if ok, err := hasColumn(db, "cron_jobs", "owner_id"); err != nil {
		return err
	} else if !ok {
		if _, err := db.Exec(`ALTER TABLE cron_jobs ADD COLUMN owner_id TEXT NOT NULL DEFAULT ''`); err != nil {
			return err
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

func (s *Store) GetChatWorkspace(imKey string) (workspace string, customWorkdir string, found bool, err error) {
	row := s.db.QueryRow(`SELECT active_workspace, custom_workdir FROM chat_state WHERE im_key = ?`, imKey)
	if err := row.Scan(&workspace, &customWorkdir); err != nil {
		if err == sql.ErrNoRows {
			return "", "", false, nil
		}
		return "", "", false, err
	}
	return workspace, customWorkdir, true, nil
}

func (s *Store) SetChatWorkspace(imKey, workspace, customWorkdir string) error {
	_, err := s.db.Exec(
		`INSERT INTO chat_state(im_key, active_workspace, custom_workdir, updated_at)
		 VALUES(?, ?, ?, ?)
		 ON CONFLICT(im_key) DO UPDATE SET
		   active_workspace = excluded.active_workspace,
		   custom_workdir   = excluded.custom_workdir,
		   updated_at       = excluded.updated_at`,
		imKey, workspace, customWorkdir, nowISO(),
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

func (s *Store) AppendTurn(sessionID, imKey, workspace, agent, userText, assistantText string) error {
	_, err := s.db.Exec(
		`INSERT INTO turns(session_id, im_key, workspace, agent, user_text, assistant_text, created_at)
		 VALUES(?, ?, ?, ?, ?, ?, ?)`,
		sessionID, imKey, workspace, agent, userText, assistantText, nowISO(),
	)
	return err
}

func (s *Store) RecentTurns(imKey, workspace string, limit int) ([]types.Turn, error) {
	if limit <= 0 {
		limit = 5
	}
	rows, err := s.db.Query(
		`SELECT id, session_id, im_key, workspace, agent, user_text, assistant_text, created_at
		 FROM turns
		 WHERE im_key = ? AND workspace = ?
		 ORDER BY id DESC LIMIT ?`,
		imKey, workspace, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var rev []types.Turn
	for rows.Next() {
		var t types.Turn
		var createdRaw string
		if err := rows.Scan(&t.ID, &t.SessionID, &t.IMKey, &t.Workspace, &t.Agent, &t.UserText, &t.AssistantText, &createdRaw); err != nil {
			return nil, err
		}
		t.CreatedAt = parseISO(createdRaw)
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
		`SELECT id, session_id, im_key, workspace, agent, user_text, assistant_text, created_at
		 FROM turns
		 WHERE im_key = ? AND workspace = ? AND session_id != ?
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
		var t types.Turn
		var createdRaw string
		if err := rows.Scan(&t.ID, &t.SessionID, &t.IMKey, &t.Workspace, &t.Agent, &t.UserText, &t.AssistantText, &createdRaw); err != nil {
			return nil, err
		}
		t.CreatedAt = parseISO(createdRaw)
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

// --- cron_jobs ---

func (s *Store) ListCronJobs() ([]types.CronJob, error) {
	rows, err := s.db.Query(
		`SELECT id, name, expr, timezone, workspace, agent, owner_id, prompt, target_im_key, enabled, last_run_at, last_status
		 FROM cron_jobs ORDER BY id ASC`,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var jobs []types.CronJob
	for rows.Next() {
		var j types.CronJob
		var enabled int
		if err := rows.Scan(&j.ID, &j.Name, &j.Expr, &j.Timezone, &j.Workspace, &j.Agent, &j.OwnerID, &j.Prompt, &j.TargetIMKey, &enabled, &j.LastRunAt, &j.LastStatus); err != nil {
			return nil, err
		}
		j.Enabled = enabled != 0
		jobs = append(jobs, j)
	}
	return jobs, rows.Err()
}

func (s *Store) GetCronJob(id string) (*types.CronJob, error) {
	row := s.db.QueryRow(
		`SELECT id, name, expr, timezone, workspace, agent, owner_id, prompt, target_im_key, enabled, last_run_at, last_status
		 FROM cron_jobs WHERE id = ?`,
		id,
	)
	var j types.CronJob
	var enabled int
	if err := row.Scan(&j.ID, &j.Name, &j.Expr, &j.Timezone, &j.Workspace, &j.Agent, &j.OwnerID, &j.Prompt, &j.TargetIMKey, &enabled, &j.LastRunAt, &j.LastStatus); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	j.Enabled = enabled != 0
	return &j, nil
}

func (s *Store) UpsertCronJob(job types.CronJob) (types.CronJob, error) {
	if job.ID == "" {
		job.ID = uuid.NewString()[:8]
	}
	if job.Timezone == "" {
		job.Timezone = "Asia/Shanghai"
	}
	en := 0
	if job.Enabled {
		en = 1
	}
	_, err := s.db.Exec(
		`INSERT INTO cron_jobs(id, name, expr, timezone, workspace, agent, owner_id, prompt, target_im_key, enabled, last_run_at, last_status)
		 VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT(id) DO UPDATE SET
		   name = excluded.name,
		   expr = excluded.expr,
		   timezone = excluded.timezone,
		   workspace = excluded.workspace,
		   agent = excluded.agent,
		   owner_id = excluded.owner_id,
		   prompt = excluded.prompt,
		   target_im_key = excluded.target_im_key,
		   enabled = excluded.enabled`,
		job.ID, job.Name, job.Expr, job.Timezone, job.Workspace, job.Agent, job.OwnerID, job.Prompt, job.TargetIMKey, en, job.LastRunAt, job.LastStatus,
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
