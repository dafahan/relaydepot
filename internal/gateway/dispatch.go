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
	"sync"
	"time"

	"relaydepot/internal/store"
)

// Backoff between attempts. The last value repeats until the event's deadline.
var backoff = []time.Duration{5 * time.Second, 15 * time.Second, 30 * time.Second,
	time.Minute, 2 * time.Minute, 5 * time.Minute, 10 * time.Minute}

// idle is how often to look for events queued by another process (the replay command).
const idle = 5 * time.Second

// Dispatcher forwards events: one at a time per app, apps in parallel.
type Dispatcher struct {
	store   *store.Store
	log     *slog.Logger
	http    *http.Client
	wake    chan struct{}
	backoff []time.Duration

	mu   sync.Mutex
	busy map[string]bool
	wg   sync.WaitGroup
}

func NewDispatcher(s *store.Store, log *slog.Logger) *Dispatcher {
	return &Dispatcher{
		store: s, log: log, wake: make(chan struct{}, 1), backoff: backoff, busy: map[string]bool{},
		http: &http.Client{
			Timeout: 15 * time.Second,
			// A redirect would carry a signed event to an address nobody configured.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

func (d *Dispatcher) Wake() {
	select {
	case d.wake <- struct{}{}:
	default:
	}
}

// Run blocks until ctx ends, then waits for deliveries in progress.
func (d *Dispatcher) Run(ctx context.Context) {
	defer d.wg.Wait()
	for ctx.Err() == nil {
		wait, err := d.dispatch(ctx)
		if err != nil && ctx.Err() == nil {
			d.log.Error("dispatch", "err", err)
			wait = time.Second
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
		case <-d.wake:
		case <-t.C:
		}
		t.Stop()
	}
}

func (d *Dispatcher) dispatch(ctx context.Context) (time.Duration, error) {
	now := time.Now()
	apps, err := d.store.DueApps(ctx, now)
	if err != nil {
		return 0, err
	}
	for _, app := range apps {
		d.mu.Lock()
		if !d.busy[app] {
			d.busy[app] = true
			d.wg.Add(1)
			go d.drain(ctx, app)
		}
		d.mu.Unlock()
	}
	next, ok, err := d.store.NextDue(ctx, now)
	if err != nil {
		return 0, err
	}
	if !ok {
		return idle, nil
	}
	return max(min(time.Until(next), idle), time.Millisecond), nil
}

func (d *Dispatcher) drain(ctx context.Context, app string) {
	defer d.wg.Done()
	defer func() {
		d.mu.Lock()
		delete(d.busy, app)
		d.mu.Unlock()
		d.Wake() // an event may have arrived after the last check
	}()
	for ctx.Err() == nil {
		e, err := d.store.DueEvent(ctx, app, time.Now())
		if errors.Is(err, store.ErrNotFound) {
			return
		}
		if err == nil {
			err = d.handle(ctx, e)
		}
		if errors.Is(err, store.ErrNotFound) {
			continue // the app was deleted meanwhile
		}
		if err != nil && ctx.Err() == nil {
			d.log.Error("deliver", "app", app, "err", err)
			select { // do not spin on a database error
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
		}
	}
}

func (d *Dispatcher) handle(ctx context.Context, e store.Event) error {
	if time.Now().After(e.Deadline) {
		return d.store.Finish(ctx, e.ID, store.Failed, false, e.LastStatus,
			"kedaluwarsa sebelum sempat dikirim", time.Time{})
	}
	a, err := d.store.App(ctx, e.App)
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
	next := time.Now().Add(d.backoff[min(e.Attempts, len(d.backoff)-1)])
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
