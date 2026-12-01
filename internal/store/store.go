// Package store keeps apps and events in SQLite. Secrets are encrypted with AES-GCM.
package store

import (
	"context"
	"crypto/cipher"
	"database/sql"
	"errors"
	"net/url"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

var (
	ErrNotFound = errors.New("not found")
	ErrExists   = errors.New("app name or bot is already registered")
)

const (
	Pending   = "pending"
	Delivered = "delivered"
	Failed    = "failed"
)

type App struct {
	Name, TargetURL, BotUsername     string
	BotID                            int64
	BotToken, HookSecret, SigningKey string
	MaxAge                           time.Duration // stop retrying an event after this long
	CreatedAt                        time.Time
}

type Event struct {
	ID, App, Dedupe, ContentType, Status, LastError string
	Body                                            []byte
	ReceivedAt, Deadline, NextAt, DoneAt            time.Time
	Attempts, LastStatus                            int
}

type Store struct {
	db   *sql.DB
	aead cipher.AEAD
}

const schema = `
CREATE TABLE IF NOT EXISTS apps (
  name TEXT PRIMARY KEY, target_url TEXT NOT NULL,
  bot_id INTEGER NOT NULL UNIQUE, bot_username TEXT NOT NULL,
  token_enc BLOB NOT NULL, hook_enc BLOB NOT NULL, sign_enc BLOB NOT NULL,
  key_hash BLOB NOT NULL UNIQUE, max_age_ms INTEGER NOT NULL, created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS events (
  seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE,
  app TEXT NOT NULL REFERENCES apps(name) ON DELETE CASCADE, dedupe TEXT NOT NULL,
  content_type TEXT NOT NULL, body BLOB NOT NULL,
  received_at INTEGER NOT NULL, deadline INTEGER NOT NULL, next_at INTEGER NOT NULL,
  done_at INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL DEFAULT 'pending',
  attempts INTEGER NOT NULL DEFAULT 0, last_status INTEGER NOT NULL DEFAULT 0,
  last_error TEXT NOT NULL DEFAULT '', UNIQUE (app, dedupe)
);
CREATE INDEX IF NOT EXISTS events_due ON events(status, next_at);
`

func Open(path string, key []byte) (*Store, error) {
	aead, err := newAEAD(key)
	if err != nil {
		return nil, err
	}
	// synchronous=FULL: a 200 to the sender means the event is on disk.
	q := url.Values{"_pragma": {"journal_mode(WAL)", "synchronous(FULL)", "foreign_keys(1)", "busy_timeout(5000)"}}
	db, err := sql.Open("sqlite", "file:"+path+"?"+q.Encode())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(schema + outSchema); err != nil {
		db.Close()
		return nil, err
	}
	s := &Store{db: db, aead: aead}
	// Fail at startup, not at the first webhook, if the key does not match the data.
	if _, err := s.Apps(context.Background()); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) Ping(ctx context.Context) error {
	var n int
	return s.db.QueryRowContext(ctx, "SELECT 1").Scan(&n)
}

// --- apps ----------------------------------------------------------------------

func (s *Store) CreateApp(ctx context.Context, a App, apiKey string) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO apps VALUES (?,?,?,?,?,?,?,?,?,?)`,
		a.Name, a.TargetURL, a.BotID, a.BotUsername,
		s.seal(a.Name, "token", a.BotToken), s.seal(a.Name, "hook", a.HookSecret),
		s.seal(a.Name, "sign", a.SigningKey), hashKey(apiKey),
		a.MaxAge.Milliseconds(), time.Now().UnixMilli())
	if err != nil && strings.Contains(err.Error(), "UNIQUE") {
		return ErrExists
	}
	return err
}

const appCols = `name,target_url,bot_id,bot_username,token_enc,hook_enc,sign_enc,max_age_ms,created_at FROM apps`

func (s *Store) scanApp(r interface{ Scan(...any) error }) (App, error) {
	var a App
	var tok, hook, sign []byte
	var age, created int64
	err := r.Scan(&a.Name, &a.TargetURL, &a.BotID, &a.BotUsername, &tok, &hook, &sign, &age, &created)
	if errors.Is(err, sql.ErrNoRows) {
		return a, ErrNotFound
	}
	if err != nil {
		return a, err
	}
	a.MaxAge, a.CreatedAt = time.Duration(age)*time.Millisecond, time.UnixMilli(created)
	var e1, e2, e3 error
	a.BotToken, e1 = s.open(a.Name, "token", tok)
	a.HookSecret, e2 = s.open(a.Name, "hook", hook)
	a.SigningKey, e3 = s.open(a.Name, "sign", sign)
	return a, errors.Join(e1, e2, e3)
}

func (s *Store) App(ctx context.Context, name string) (App, error) {
	return s.scanApp(s.db.QueryRowContext(ctx, "SELECT "+appCols+" WHERE name=?", name))
}

func (s *Store) AppByKey(ctx context.Context, apiKey string) (App, error) {
	return s.scanApp(s.db.QueryRowContext(ctx, "SELECT "+appCols+" WHERE key_hash=?", hashKey(apiKey)))
}

func (s *Store) Apps(ctx context.Context) ([]App, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT "+appCols+" ORDER BY name")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []App
	for rows.Next() {
		a, err := s.scanApp(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (s *Store) UpdateApp(ctx context.Context, name, target string, maxAge time.Duration) error {
	return one(s.db.ExecContext(ctx, `UPDATE apps SET target_url=?,max_age_ms=? WHERE name=?`,
		target, maxAge.Milliseconds(), name))
}

func (s *Store) SetAPIKey(ctx context.Context, name, apiKey string) error {
	return one(s.db.ExecContext(ctx, `UPDATE apps SET key_hash=? WHERE name=?`, hashKey(apiKey), name))
}

func (s *Store) DeleteApp(ctx context.Context, name string) error {
	return one(s.db.ExecContext(ctx, `DELETE FROM apps WHERE name=?`, name))
}

func one(r sql.Result, err error) error {
	if err != nil {
		return err
	}
	if n, _ := r.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

// --- events --------------------------------------------------------------------

// AddEvent stores an event. It reports false when the sender already delivered it before.
func (s *Store) AddEvent(ctx context.Context, a App, dedupe, contentType string, body []byte) (bool, error) {
	now := time.Now()
	r, err := s.db.ExecContext(ctx, `INSERT INTO events
		(id,app,dedupe,content_type,body,received_at,deadline,next_at) VALUES (?,?,?,?,?,?,?,?)
		ON CONFLICT (app,dedupe) DO NOTHING`,
		"evt_"+RandomToken()[:22], a.Name, dedupe, contentType, body,
		now.UnixMilli(), now.Add(a.MaxAge).UnixMilli(), now.UnixMilli())
	if err != nil {
		return false, err
	}
	n, _ := r.RowsAffected()
	return n == 1, nil
}

const eventCols = `id,app,dedupe,content_type,body,received_at,deadline,next_at,done_at,status,attempts,last_status,last_error FROM events`

func scanEvent(r interface{ Scan(...any) error }) (Event, error) {
	var e Event
	var rec, dl, next, done int64
	err := r.Scan(&e.ID, &e.App, &e.Dedupe, &e.ContentType, &e.Body, &rec, &dl, &next, &done,
		&e.Status, &e.Attempts, &e.LastStatus, &e.LastError)
	if errors.Is(err, sql.ErrNoRows) {
		return e, ErrNotFound
	}
	e.ReceivedAt, e.Deadline, e.NextAt = time.UnixMilli(rec), time.UnixMilli(dl), time.UnixMilli(next)
	if done > 0 {
		e.DoneAt = time.UnixMilli(done)
	}
	return e, err
}

func (s *Store) Event(ctx context.Context, id string) (Event, error) {
	return scanEvent(s.db.QueryRowContext(ctx, "SELECT "+eventCols+" WHERE id=?", id))
}

// Events lists the newest events. Empty filters match everything.
func (s *Store) Events(ctx context.Context, app, status string, limit int) ([]Event, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT "+eventCols+
		` WHERE (?1='' OR app=?1) AND (?2='' OR status=?2) ORDER BY seq DESC LIMIT ?3`, app, status, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Event
	for rows.Next() {
		e, err := scanEvent(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// Counts returns counts[app][status].
func (s *Store) Counts(ctx context.Context) (map[string]map[string]int, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT app,status,COUNT(*) FROM events GROUP BY app,status`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]map[string]int{}
	for rows.Next() {
		var a, st string
		var n int
		if err := rows.Scan(&a, &st, &n); err != nil {
			return nil, err
		}
		if out[a] == nil {
			out[a] = map[string]int{}
		}
		out[a][st] = n
	}
	return out, rows.Err()
}

// DueApps lists apps with an event due now.
func (s *Store) DueApps(ctx context.Context, now time.Time) ([]string, error) {
	return s.dueApps(ctx, "events", now)
}

func (s *Store) dueApps(ctx context.Context, table string, now time.Time) ([]string, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT DISTINCT app FROM `+table+` WHERE status='pending' AND next_at<=?`, now.UnixMilli())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var a string
		if err := rows.Scan(&a); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// NextDue is the earliest retry after now; ok is false when nothing is scheduled.
func (s *Store) NextDue(ctx context.Context, now time.Time) (time.Time, bool, error) {
	return s.nextDue(ctx, "events", now)
}

func (s *Store) nextDue(ctx context.Context, table string, now time.Time) (t time.Time, ok bool, err error) {
	var n sql.NullInt64
	err = s.db.QueryRowContext(ctx,
		`SELECT MIN(next_at) FROM `+table+` WHERE status='pending' AND next_at>?`, now.UnixMilli()).Scan(&n)
	return time.UnixMilli(n.Int64), n.Valid, err
}

func (s *Store) DueEvent(ctx context.Context, app string, now time.Time) (Event, error) {
	return scanEvent(s.db.QueryRowContext(ctx, "SELECT "+eventCols+
		` WHERE app=? AND status='pending' AND next_at<=? ORDER BY seq LIMIT 1`, app, now.UnixMilli()))
}

// Finish records one delivery result. A zero next means the event is done.
func (s *Store) Finish(ctx context.Context, id, status string, attempted bool, code int, msg string, next time.Time) error {
	return s.finish(ctx, "events", id, status, attempted, code, msg, next)
}

func (s *Store) finish(ctx context.Context, table, id, status string, attempted bool, code int, msg string, next time.Time) error {
	inc, done := 0, time.Now().UnixMilli()
	if attempted {
		inc = 1
	}
	if status == Pending {
		done = 0
	}
	return one(s.db.ExecContext(ctx, `UPDATE `+table+` SET status=?,attempts=attempts+?,last_status=?,
		last_error=?,done_at=?,next_at=CASE WHEN ?='pending' THEN ? ELSE next_at END WHERE id=?`,
		status, inc, code, msg, done, status, next.UnixMilli(), id))
}

// Replay queues a finished event again with a fresh deadline.
func (s *Store) Replay(ctx context.Context, id string) error {
	now := time.Now().UnixMilli()
	return one(s.db.ExecContext(ctx, `UPDATE events SET status='pending',attempts=0,done_at=0,next_at=?,
		deadline=?+(SELECT max_age_ms FROM apps WHERE name=events.app) WHERE id=? AND status<>'pending'`, now, now, id))
}

// Prune removes finished events and messages from before t.
func (s *Store) Prune(ctx context.Context, t time.Time) (int64, error) {
	var total int64
	for _, q := range []string{
		`DELETE FROM events WHERE status<>'pending' AND received_at<?`,
		`DELETE FROM outbox WHERE status<>'pending' AND created_at<?`,
	} {
		r, err := s.db.ExecContext(ctx, q, t.UnixMilli())
		if err != nil {
			return total, err
		}
		n, _ := r.RowsAffected()
		total += n
	}
	return total, nil
}
