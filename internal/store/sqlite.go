package store

import (
	"database/sql"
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
CREATE TABLE IF NOT EXISTS sessions (
	id           TEXT PRIMARY KEY,
	im_key       TEXT NOT NULL,
	workspace    TEXT NOT NULL,
	agent        TEXT NOT NULL,
	external_sid TEXT NOT NULL DEFAULT '',
	is_active    INTEGER NOT NULL DEFAULT 1,
	created_at   TEXT NOT NULL,
	updated_at   TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_sessions_ws_lookup
	ON sessions(im_key, workspace, is_active, updated_at DESC);

CREATE TABLE IF NOT EXISTS cron_jobs (
	id            TEXT PRIMARY KEY,
	name          TEXT NOT NULL,
	schedule_type TEXT NOT NULL DEFAULT 'cron',
	expr          TEXT NOT NULL DEFAULT '',
	run_at        TEXT NOT NULL DEFAULT '',
	timezone      TEXT NOT NULL DEFAULT 'Asia/Shanghai',
	kind          TEXT NOT NULL DEFAULT 'agent',
	workspace     TEXT NOT NULL,
	agent         TEXT NOT NULL,
	owner_id      TEXT NOT NULL DEFAULT '',
	prompt        TEXT NOT NULL DEFAULT '',
	command       TEXT NOT NULL DEFAULT '',
	session_mode  TEXT NOT NULL DEFAULT 'stateless',
	external_sid  TEXT NOT NULL DEFAULT '',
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
		{"cron_jobs", "owner_id", `ALTER TABLE cron_jobs ADD COLUMN owner_id TEXT NOT NULL DEFAULT ''`},
		{"cron_jobs", "run_count", `ALTER TABLE cron_jobs ADD COLUMN run_count INTEGER NOT NULL DEFAULT 0`},
		{"cron_jobs", "max_runs", `ALTER TABLE cron_jobs ADD COLUMN max_runs INTEGER NOT NULL DEFAULT 0`},
		{"cron_jobs", "expires_at", `ALTER TABLE cron_jobs ADD COLUMN expires_at TEXT NOT NULL DEFAULT ''`},
		{"cron_jobs", "schedule_type", `ALTER TABLE cron_jobs ADD COLUMN schedule_type TEXT NOT NULL DEFAULT 'cron'`},
		{"cron_jobs", "run_at", `ALTER TABLE cron_jobs ADD COLUMN run_at TEXT NOT NULL DEFAULT ''`},
		{"cron_jobs", "kind", `ALTER TABLE cron_jobs ADD COLUMN kind TEXT NOT NULL DEFAULT 'agent'`},
		{"cron_jobs", "command", `ALTER TABLE cron_jobs ADD COLUMN command TEXT NOT NULL DEFAULT ''`},
		{"cron_jobs", "session_mode", `ALTER TABLE cron_jobs ADD COLUMN session_mode TEXT NOT NULL DEFAULT 'stateless'`},
		{"cron_jobs", "external_sid", `ALTER TABLE cron_jobs ADD COLUMN external_sid TEXT NOT NULL DEFAULT ''`},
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

// --- sessions ---

func scanSession(row interface{ Scan(...any) error }) (*types.Session, error) {
	var sess types.Session
	var createdRaw, updatedRaw string
	var isActive int
	if err := row.Scan(
		&sess.ID, &sess.IMKey, &sess.Workspace, &sess.Agent,
		&sess.ExternalSID, &isActive, &createdRaw, &updatedRaw,
	); err != nil {
		return nil, err
	}
	sess.IsActive = isActive != 0
	sess.CreatedAt = parseISO(createdRaw)
	sess.UpdatedAt = parseISO(updatedRaw)
	return &sess, nil
}

func (s *Store) GetActiveSession(imKey, workspace string) (*types.Session, error) {
	row := s.db.QueryRow(
		`SELECT id, im_key, workspace, agent, external_sid, is_active, created_at, updated_at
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

func (s *Store) CreateSession(imKey, workspace, agent string) (*types.Session, error) {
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
		`INSERT INTO sessions(id, im_key, workspace, agent, external_sid, is_active, created_at, updated_at)
		 VALUES(?, ?, ?, ?, '', 1, ?, ?)`,
		id, imKey, workspace, agent, now, now,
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
		`SELECT id, im_key, workspace, agent, external_sid, is_active, created_at, updated_at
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

func (s *Store) UpdateSessionExternalSID(id, externalSID string) error {
	_, err := s.db.Exec(
		`UPDATE sessions SET external_sid = ?, updated_at = ? WHERE id = ?`,
		externalSID, nowISO(), id,
	)
	return err
}

// --- cron_jobs ---

const selectCronCols = `id, name, schedule_type, expr, run_at, timezone, kind, workspace, agent, owner_id, prompt, command, session_mode, external_sid, target_im_key, enabled, run_count, max_runs, expires_at, last_run_at, last_status`

func scanCronJob(row interface{ Scan(...any) error }) (types.CronJob, error) {
	var j types.CronJob
	var enabled int
	if err := row.Scan(
		&j.ID, &j.Name, &j.ScheduleType, &j.Expr, &j.RunAt, &j.Timezone, &j.Kind,
		&j.Workspace, &j.Agent, &j.OwnerID, &j.Prompt, &j.Command, &j.SessionMode, &j.ExternalSID,
		&j.TargetIMKey, &enabled, &j.RunCount, &j.MaxRuns, &j.ExpiresAt,
		&j.LastRunAt, &j.LastStatus,
	); err != nil {
		return types.CronJob{}, err
	}
	j.Enabled = enabled != 0
	if j.ScheduleType == "" {
		j.ScheduleType = types.CronScheduleCron
	}
	if j.Kind == "" {
		j.Kind = types.CronKindAgent
	}
	if j.SessionMode == "" {
		j.SessionMode = types.CronSessionStateless
	}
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
	if job.ScheduleType == "" {
		job.ScheduleType = types.CronScheduleCron
	}
	if job.Kind == "" {
		job.Kind = types.CronKindAgent
	}
	if job.SessionMode == "" {
		job.SessionMode = types.CronSessionStateless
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
		`INSERT INTO cron_jobs(
			id, name, schedule_type, expr, run_at, timezone, kind,
			workspace, agent, owner_id, prompt, command, session_mode, external_sid,
			target_im_key, enabled, run_count, max_runs, expires_at, last_run_at, last_status
		)
		 VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT(id) DO UPDATE SET
		   name = excluded.name,
		   schedule_type = excluded.schedule_type,
		   expr = excluded.expr,
		   run_at = excluded.run_at,
		   timezone = excluded.timezone,
		   kind = excluded.kind,
		   workspace = excluded.workspace,
		   agent = excluded.agent,
		   owner_id = excluded.owner_id,
		   prompt = excluded.prompt,
		   command = excluded.command,
		   session_mode = excluded.session_mode,
		   target_im_key = excluded.target_im_key,
		   enabled = excluded.enabled,
		   max_runs = excluded.max_runs,
		   expires_at = excluded.expires_at`,
		job.ID, job.Name, job.ScheduleType, job.Expr, job.RunAt, job.Timezone, job.Kind,
		job.Workspace, job.Agent, job.OwnerID, job.Prompt, job.Command, job.SessionMode, job.ExternalSID,
		job.TargetIMKey, en, job.RunCount, job.MaxRuns, job.ExpiresAt,
		job.LastRunAt, job.LastStatus,
	)
	return job, err
}

func (s *Store) UpdateCronJobExternalSID(id, externalSID string) error {
	_, err := s.db.Exec(`UPDATE cron_jobs SET external_sid = ? WHERE id = ?`, externalSID, id)
	return err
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
