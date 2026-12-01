package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"relaydepot/internal/store"
	"relaydepot/internal/telegram"
)

// Outbox sends queued messages to Telegram and retries temporary failures.
type Outbox struct {
	*worker
	tg *telegram.Client
}

func NewOutbox(s *store.Store, tg *telegram.Client, log *slog.Logger) *Outbox {
	o := &Outbox{tg: tg}
	o.worker = newWorker(s, log, s.OutDueApps, s.OutNextDue, func(ctx context.Context, app string) error {
		m, err := s.OutDue(ctx, app, time.Now())
		if err != nil {
			return err
		}
		return o.send(ctx, m)
	})
	return o
}

func (o *Outbox) send(ctx context.Context, m store.Message) error {
	if time.Now().After(m.Deadline) {
		return o.store.OutFinish(ctx, m.ID, store.Failed, false, m.LastStatus, "expired before it could be sent", time.Time{})
	}
	a, err := o.store.App(ctx, m.App)
	if errors.Is(err, store.ErrNotFound) {
		return nil // deleted meanwhile, its messages are gone too
	}
	if err != nil {
		return err
	}
	code, body, err := o.tg.Call(ctx, a.BotToken, m.Method, m.Body)
	if ctx.Err() != nil {
		return ctx.Err() // shutting down: the message stays queued
	}
	var r struct {
		OK          bool   `json:"ok"`
		Description string `json:"description"`
		Parameters  struct {
			RetryAfter int `json:"retry_after"`
		} `json:"parameters"`
	}
	json.Unmarshal(body, &r) // a proxy error page leaves r empty
	if err == nil && code == 200 && r.OK {
		return o.store.OutFinish(ctx, m.ID, store.Delivered, true, code, "", time.Time{})
	}
	msg := fmt.Sprintf("HTTP %d %s", code, r.Description)
	if err != nil {
		code, msg = 0, err.Error()
	}
	next := time.Now().Add(max(o.delay(m.Attempts), time.Duration(r.Parameters.RetryAfter)*time.Second))
	status := store.Pending
	// Other 4xx answers will not change by trying again.
	if (code >= 400 && code < 500 && code != 429) || next.After(m.Deadline) {
		status = store.Failed
	}
	o.log.Warn("send failed", "app", a.Name, "message", m.ID, "attempt", m.Attempts+1, "code", code, "status", status)
	return o.store.OutFinish(ctx, m.ID, status, true, code, msg, next)
}
