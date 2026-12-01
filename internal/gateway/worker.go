package gateway

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"relaydepot/internal/store"
)

// idle is how often to look for work queued by another process (the CLI).
const idle = 5 * time.Second

// worker runs due work one item at a time per app, with apps in parallel.
type worker struct {
	store   *store.Store
	log     *slog.Logger
	backoff []time.Duration
	wake    chan struct{}

	due  func(context.Context, time.Time) ([]string, error)
	next func(context.Context, time.Time) (time.Time, bool, error)
	step func(ctx context.Context, app string) error // ErrNotFound: nothing due

	mu   sync.Mutex
	busy map[string]bool
	wg   sync.WaitGroup
}

func newWorker(s *store.Store, log *slog.Logger,
	due func(context.Context, time.Time) ([]string, error),
	next func(context.Context, time.Time) (time.Time, bool, error),
	step func(context.Context, string) error) *worker {
	return &worker{store: s, log: log, backoff: backoff, wake: make(chan struct{}, 1),
		due: due, next: next, step: step, busy: map[string]bool{}}
}

func (w *worker) Wake() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func (w *worker) delay(attempts int) time.Duration {
	return w.backoff[min(attempts, len(w.backoff)-1)]
}

// Run blocks until ctx ends, then waits for work in progress.
func (w *worker) Run(ctx context.Context) {
	defer w.wg.Wait()
	for ctx.Err() == nil {
		wait, err := w.dispatch(ctx)
		if err != nil && ctx.Err() == nil {
			w.log.Error("dispatch", "err", err)
			wait = time.Second
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
		case <-w.wake:
		case <-t.C:
		}
		t.Stop()
	}
}

func (w *worker) dispatch(ctx context.Context) (time.Duration, error) {
	now := time.Now()
	apps, err := w.due(ctx, now)
	if err != nil {
		return 0, err
	}
	for _, app := range apps {
		w.mu.Lock()
		if !w.busy[app] {
			w.busy[app] = true
			w.wg.Add(1)
			go w.drain(ctx, app)
		}
		w.mu.Unlock()
	}
	next, ok, err := w.next(ctx, now)
	if err != nil {
		return 0, err
	}
	if !ok {
		return idle, nil
	}
	return max(min(time.Until(next), idle), time.Millisecond), nil
}

func (w *worker) drain(ctx context.Context, app string) {
	defer w.wg.Done()
	defer func() {
		w.mu.Lock()
		delete(w.busy, app)
		w.mu.Unlock()
		w.Wake() // work may have arrived after the last check
	}()
	for ctx.Err() == nil {
		err := w.step(ctx, app)
		if errors.Is(err, store.ErrNotFound) {
			return
		}
		if err != nil && ctx.Err() == nil {
			w.log.Error("work", "app", app, "err", err)
			select { // do not spin on a database error
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
		}
	}
}
