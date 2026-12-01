package store

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// MessageAge is how long a queued message is retried.
const MessageAge = 24 * time.Hour

const outSchema = `
CREATE TABLE IF NOT EXISTS outbox (
  seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE,
  app TEXT NOT NULL REFERENCES apps(name) ON DELETE CASCADE,
  idem TEXT, method TEXT NOT NULL, body BLOB NOT NULL,
  created_at INTEGER NOT NULL, deadline INTEGER NOT NULL, next_at INTEGER NOT NULL,
  done_at INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL DEFAULT 'pending',
  attempts INTEGER NOT NULL DEFAULT 0, last_status INTEGER NOT NULL DEFAULT 0,
  last_error TEXT NOT NULL DEFAULT '', UNIQUE (app, idem)
);
CREATE INDEX IF NOT EXISTS outbox_due ON outbox(status, next_at);
`

// Message is an outbound Bot API call waiting to be sent.
type Message struct {
	ID, App, Method, Status, LastError string
	Body                               []byte
	CreatedAt, Deadline                time.Time
	Attempts, LastStatus               int
}

// Enqueue stores a message. The same idempotency key returns the first message's ID.
func (s *Store) Enqueue(ctx context.Context, app, method, idem string, body []byte) (string, error) {
	now := time.Now()
	id := "out_" + RandomToken()[:22]
	key := sql.NullString{String: idem, Valid: idem != ""}
	r, err := s.db.ExecContext(ctx, `INSERT INTO outbox (id,app,idem,method,body,created_at,deadline,next_at)
		VALUES (?,?,?,?,?,?,?,?) ON CONFLICT (app,idem) DO NOTHING`,
		id, app, key, method, body, now.UnixMilli(), now.Add(MessageAge).UnixMilli(), now.UnixMilli())
	if err != nil {
		return "", err
	}
	if n, _ := r.RowsAffected(); n == 0 {
		err = s.db.QueryRowContext(ctx, `SELECT id FROM outbox WHERE app=? AND idem=?`, app, idem).Scan(&id)
	}
	return id, err
}

const outCols = `id,app,method,body,created_at,deadline,status,attempts,last_status,last_error FROM outbox`

func scanMessage(r interface{ Scan(...any) error }) (Message, error) {
	var m Message
	var created, dl int64
	err := r.Scan(&m.ID, &m.App, &m.Method, &m.Body, &created, &dl, &m.Status, &m.Attempts, &m.LastStatus, &m.LastError)
	if errors.Is(err, sql.ErrNoRows) {
		return m, ErrNotFound
	}
	m.CreatedAt, m.Deadline = time.UnixMilli(created), time.UnixMilli(dl)
	return m, err
}

// Messages lists the newest messages. Empty filters match everything.
func (s *Store) Messages(ctx context.Context, app, status string, limit int) ([]Message, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT "+outCols+
		` WHERE (?1='' OR app=?1) AND (?2='' OR status=?2) ORDER BY seq DESC LIMIT ?3`, app, status, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Message
	for rows.Next() {
		m, err := scanMessage(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

func (s *Store) OutDueApps(ctx context.Context, now time.Time) ([]string, error) {
	return s.dueApps(ctx, "outbox", now)
}

func (s *Store) OutNextDue(ctx context.Context, now time.Time) (time.Time, bool, error) {
	return s.nextDue(ctx, "outbox", now)
}

func (s *Store) OutDue(ctx context.Context, app string, now time.Time) (Message, error) {
	return scanMessage(s.db.QueryRowContext(ctx, "SELECT "+outCols+
		` WHERE app=? AND status='pending' AND next_at<=? ORDER BY seq LIMIT 1`, app, now.UnixMilli()))
}

func (s *Store) OutFinish(ctx context.Context, id, status string, attempted bool, code int, msg string, next time.Time) error {
	return s.finish(ctx, "outbox", id, status, attempted, code, msg, next)
}

// Resend queues a failed message again.
func (s *Store) Resend(ctx context.Context, id string) error {
	now := time.Now()
	return one(s.db.ExecContext(ctx, `UPDATE outbox SET status='pending',attempts=0,done_at=0,next_at=?,deadline=?
		WHERE id=? AND status='failed'`, now.UnixMilli(), now.Add(MessageAge).UnixMilli(), id))
}
