package gateway

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"relaydepot/internal/store"
)

// Backoff between attempts. The last value repeats until the deadline.
var backoff = []time.Duration{5 * time.Second, 15 * time.Second, 30 * time.Second,
	time.Minute, 2 * time.Minute, 5 * time.Minute, 10 * time.Minute}

// Dispatcher forwards inbound events to apps.
type Dispatcher struct {
	*worker
	http *http.Client
}

func NewDispatcher(s *store.Store, log *slog.Logger) *Dispatcher {
	d := &Dispatcher{
		http: &http.Client{
			Timeout: 15 * time.Second,
			// A redirect would carry a signed event to an address nobody configured.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
	d.worker = newWorker(s, log, s.DueApps, s.NextDue, func(ctx context.Context, app string) error {
		e, err := s.DueEvent(ctx, app, time.Now())
		if err != nil {
			return err
		}
		return d.handle(ctx, e)
	})
	return d
}

func (d *Dispatcher) handle(ctx context.Context, e store.Event) error {
	if time.Now().After(e.Deadline) {
		return d.store.Finish(ctx, e.ID, store.Failed, false, e.LastStatus,
			"kedaluwarsa sebelum sempat dikirim", time.Time{})
	}
	a, err := d.store.App(ctx, e.App)
	if errors.Is(err, store.ErrNotFound) {
		return nil // deleted meanwhile, its events are gone too
	}
	if err != nil {
		return err
	}
	code, msg := d.post(ctx, a, e)
	if ctx.Err() != nil {
		return ctx.Err() // shutting down: the event stays pending and is sent again
	}
	if code >= 200 && code < 300 {
		return d.store.Finish(ctx, e.ID, store.Delivered, true, code, "", time.Time{})
	}
	next := time.Now().Add(d.delay(e.Attempts))
	status := store.Pending
	if next.After(e.Deadline) {
		status = store.Failed
	}
	d.log.Warn("delivery failed", "app", a.Name, "event", e.ID, "attempt", e.Attempts+1, "code", code, "status", status)
	return d.store.Finish(ctx, e.ID, status, true, code, msg, next)
}

// Sign returns the X-Relaydepot-Signature value. Apps compute the same over the raw body.
func Sign(key, id, ts string, body []byte) string {
	m := hmac.New(sha256.New, []byte(key))
	io.WriteString(m, id+"."+ts+".")
	m.Write(body)
	return "v1=" + hex.EncodeToString(m.Sum(nil))
}

func (d *Dispatcher) post(ctx context.Context, a store.App, e store.Event) (int, string) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.TargetURL, bytes.NewReader(e.Body))
	if err != nil {
		return 0, "alamat tujuan tidak valid"
	}
	ts := strconv.FormatInt(time.Now().Unix(), 10)
	req.Header.Set("Content-Type", e.ContentType)
	req.Header.Set("User-Agent", "relaydepot")
	req.Header.Set("X-Relaydepot-Id", e.ID)
	req.Header.Set("X-Relaydepot-App", a.Name)
	req.Header.Set("X-Relaydepot-Received", strconv.FormatInt(e.ReceivedAt.Unix(), 10))
	req.Header.Set("X-Relaydepot-Timestamp", ts)
	req.Header.Set("X-Relaydepot-Signature", Sign(a.SigningKey, e.ID, ts, e.Body))
	resp, err := d.http.Do(req)
	if err != nil {
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err
		}
		return 0, err.Error()
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 300))
	return resp.StatusCode, strings.TrimSpace(fmt.Sprintf("HTTP %d %s", resp.StatusCode, strings.ToValidUTF8(string(b), "?")))
}
