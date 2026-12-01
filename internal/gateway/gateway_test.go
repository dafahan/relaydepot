package gateway

import (
	"context"
	"crypto/hmac"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"relaydepot/internal/store"
	"relaydepot/internal/telegram"
)

var (
	quiet = slog.New(slog.NewTextHandler(io.Discard, nil))
	key   = make([]byte, 32)
	bg    = context.Background()
)

func open(t *testing.T, path string) *store.Store {
	t.Helper()
	s, err := store.Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func newStore(t *testing.T) *store.Store { return open(t, filepath.Join(t.TempDir(), "p.db")) }

func addApp(t *testing.T, s *store.Store, name, target string, bot int64) store.App {
	t.Helper()
	a := store.App{Name: name, TargetURL: target, BotID: bot, BotUsername: name, BotToken: fmt.Sprintf("%d:TOKEN-%s", bot, name),
		HookSecret: "hook-" + name, SigningKey: "sign-" + name, MaxAge: time.Hour}
	if err := s.CreateApp(bg, a, "key-"+name); err != nil {
		t.Fatal(err)
	}
	return a
}

func send(h http.Handler, app, secret, body string) int {
	r := httptest.NewRequest("POST", "/in/"+app, strings.NewReader(body))
	r.Header.Set("X-Telegram-Bot-Api-Secret-Token", secret)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w.Code
}

// start runs a dispatcher with short backoff until the test ends.
func start(t *testing.T, s *store.Store, bo ...time.Duration) (*Dispatcher, func()) {
	d := NewDispatcher(s, quiet)
	if len(bo) == 0 {
		bo = []time.Duration{10 * time.Millisecond}
	}
	d.backoff = bo
	ctx, cancel := context.WithCancel(bg)
	done := make(chan struct{})
	go func() { defer close(done); d.Run(ctx) }()
	stop := func() { cancel(); <-done }
	t.Cleanup(stop)
	return d, stop
}

func waitFor(t *testing.T, what string, f func() bool) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if f() {
			return
		}
	}
	t.Fatal("timeout: " + what)
}

func count(s *store.Store, app, status string) int {
	l, _ := s.Events(bg, app, status, 1000)
	return len(l)
}

func TestInboundChecks(t *testing.T) {
	s := newStore(t)
	addApp(t, s, "a", "http://x", 1)
	h := Public(s, quiet, func() {})
	for _, c := range []struct {
		name, app, secret, body string
		want                    int
	}{
		{"ok", "a", "hook-a", `{"update_id":1}`, 200},
		{"duplicate", "a", "hook-a", `{"update_id":1}`, 200},
		{"update id 0", "a", "hook-a", `{"update_id":0}`, 200},
		{"wrong secret", "a", "nope", `{"update_id":2}`, 401},
		{"no secret", "a", "", `{"update_id":2}`, 401},
		{"unknown app", "zzz", "hook-a", `{"update_id":2}`, 401},
		{"not json", "a", "hook-a", `hello`, 400},
		{"no update_id", "a", "hook-a", `{}`, 400},
		{"too large", "a", "hook-a", `{"update_id":3,"x":"` + strings.Repeat("a", maxBody) + `"}`, 413},
	} {
		if got := send(h, c.app, c.secret, c.body); got != c.want {
			t.Errorf("%s: %d, want %d", c.name, got, c.want)
		}
	}
	if n := count(s, "a", ""); n != 2 {
		t.Fatalf("stored %d events, want 2", n)
	}
	for _, p := range []string{"/v1/telegram/sendMessage", "/"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", p, nil))
		if w.Code != 404 {
			t.Errorf("public %s: %d, want 404", p, w.Code)
		}
	}
}

func TestForwardBodyAndSignature(t *testing.T) {
	s := newStore(t)
	const body = `{"update_id":5,  "message":{"text":"héllo 🤖"}}`
	var ok atomic.Bool
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		want := Sign("sign-a", r.Header.Get("X-Relaydepot-Id"), r.Header.Get("X-Relaydepot-Timestamp"), b)
		ok.Store(string(b) == body && hmac.Equal([]byte(want), []byte(r.Header.Get("X-Relaydepot-Signature"))) &&
			r.Header.Get("X-Telegram-Bot-Api-Secret-Token") == "")
	}))
	defer app.Close()
	addApp(t, s, "a", app.URL, 1)
	d, _ := start(t, s)
	send(Public(s, quiet, d.Wake), "a", "hook-a", body)
	waitFor(t, "delivery", func() bool { return count(s, "a", store.Delivered) == 1 })
	if !ok.Load() {
		t.Fatal("body changed, signature wrong, or hook secret leaked to the app")
	}
}

func TestRetrySameIDThenDelivered(t *testing.T) {
	s := newStore(t)
	var mu sync.Mutex
	ids := map[string]int{}
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		id := r.Header.Get("X-Relaydepot-Id")
		if ids[id]++; ids[id] < 3 {
			w.WriteHeader(503)
		}
	}))
	defer app.Close()
	addApp(t, s, "a", app.URL, 1)
	d, _ := start(t, s)
	send(Public(s, quiet, d.Wake), "a", "hook-a", `{"update_id":1}`)
	waitFor(t, "delivery", func() bool { return count(s, "a", store.Delivered) == 1 })
	if len(ids) != 1 {
		t.Fatalf("ids=%v, want one ID reused", ids)
	}
	if l, _ := s.Events(bg, "a", "", 1); l[0].Attempts != 3 {
		t.Fatalf("attempts=%d", l[0].Attempts)
	}
}

// docs/04 steps 5 and 6: nothing is lost while the app or the gateway is down.
func TestNothingLostAcrossRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "p.db")
	var up atomic.Bool
	var mu sync.Mutex
	got := map[string]int{}
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !up.Load() {
			w.WriteHeader(500)
			return
		}
		mu.Lock()
		got[r.Header.Get("X-Relaydepot-Id")]++
		mu.Unlock()
	}))
	defer app.Close()

	s1, err := store.Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	addApp(t, s1, "a", app.URL, 1)
	d, stop := start(t, s1)
	h := Public(s1, quiet, d.Wake)
	for i := range 20 {
		if c := send(h, "a", "hook-a", fmt.Sprintf(`{"update_id":%d}`, i)); c != 200 {
			t.Fatal(c)
		}
	}
	stop()
	s1.Close()

	up.Store(true)
	s2 := open(t, path)
	start(t, s2)
	waitFor(t, "20 deliveries", func() bool { return count(s2, "a", store.Delivered) == 20 })
	if len(got) != 20 {
		t.Fatalf("app got %d distinct events, want 20", len(got))
	}
}

func TestShutdownMidDeliveryKeepsEvent(t *testing.T) {
	s := newStore(t)
	started := make(chan struct{})
	var once sync.Once
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		once.Do(func() { close(started) })
		<-r.Context().Done()
	}))
	defer app.Close()
	addApp(t, s, "a", app.URL, 1)
	d, stop := start(t, s)
	send(Public(s, quiet, d.Wake), "a", "hook-a", `{"update_id":1}`)
	<-started
	stop()
	l, _ := s.Events(bg, "a", "", 1)
	if l[0].Status != store.Pending || l[0].Attempts != 0 {
		t.Fatalf("%+v", l[0])
	}
}

func TestSlowAppDoesNotBlockOthers(t *testing.T) {
	s := newStore(t)
	release := make(chan struct{})
	slow := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	defer slow.Close()
	defer close(release)
	fast := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer fast.Close()
	addApp(t, s, "slow", slow.URL, 1)
	addApp(t, s, "fast", fast.URL, 2)
	d, _ := start(t, s)
	h := Public(s, quiet, d.Wake)
	send(h, "slow", "hook-slow", `{"update_id":1}`)
	time.Sleep(30 * time.Millisecond)
	send(h, "fast", "hook-fast", `{"update_id":1}`)
	waitFor(t, "fast app", func() bool { return count(s, "fast", store.Delivered) == 1 })
}

func TestOrderPerApp(t *testing.T) {
	s := newStore(t)
	var mu sync.Mutex
	var got []string
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		got = append(got, string(b))
		mu.Unlock()
	}))
	defer app.Close()
	addApp(t, s, "a", app.URL, 1)
	d, _ := start(t, s)
	h := Public(s, quiet, d.Wake)
	for i := range 30 {
		send(h, "a", "hook-a", fmt.Sprintf(`{"update_id":%d}`, i))
	}
	waitFor(t, "all", func() bool { return count(s, "a", store.Delivered) == 30 })
	for i, b := range got {
		if b != fmt.Sprintf(`{"update_id":%d}`, i) {
			t.Fatalf("position %d: %s", i, b)
		}
	}
}

// An old button press must not run hours later.
func TestExpiredIsNotSentButCanBeReplayed(t *testing.T) {
	s := newStore(t)
	var hits atomic.Int32
	app := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
	defer app.Close()
	a := addApp(t, s, "a", app.URL, 1)
	a.MaxAge = -time.Second
	s.AddEvent(bg, a, "1", "application/json", []byte(`{}`))
	d, _ := start(t, s)
	waitFor(t, "failed", func() bool { return count(s, "a", store.Failed) == 1 })
	if hits.Load() != 0 {
		t.Fatal("expired event was sent")
	}
	l, _ := s.Events(bg, "a", "", 1)
	if err := s.Replay(bg, l[0].ID); err != nil {
		t.Fatal(err)
	}
	d.Wake()
	waitFor(t, "replay", func() bool { return count(s, "a", store.Delivered) == 1 })
}

func TestGivesUpAtDeadline(t *testing.T) {
	s := newStore(t)
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(500) }))
	defer app.Close()
	addApp(t, s, "a", app.URL, 1)
	d, _ := start(t, s, 2*time.Hour) // next attempt would be past the 1h deadline
	send(Public(s, quiet, d.Wake), "a", "hook-a", `{"update_id":1}`)
	waitFor(t, "failed", func() bool { return count(s, "a", store.Failed) == 1 })
}

func TestRedirectIsNotFollowed(t *testing.T) {
	s := newStore(t)
	var hits atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
	defer other.Close()
	app := httptest.NewServer(http.RedirectHandler(other.URL, http.StatusTemporaryRedirect))
	defer app.Close()
	addApp(t, s, "a", app.URL, 1)
	d, _ := start(t, s, 2*time.Hour)
	send(Public(s, quiet, d.Wake), "a", "hook-a", `{"update_id":1}`)
	waitFor(t, "failed", func() bool { return count(s, "a", store.Failed) == 1 })
	if hits.Load() != 0 {
		t.Fatal("redirect followed")
	}
}

func TestAPI(t *testing.T) {
	s := newStore(t)
	addApp(t, s, "a", "http://x", 1)
	addApp(t, s, "b", "http://x", 2)
	var path, body atomic.Value
	tgs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		path.Store(r.URL.Path)
		body.Store(string(b))
		w.WriteHeader(429)
		io.WriteString(w, `{"ok":false,"parameters":{"retry_after":3}}`)
	}))
	defer tgs.Close()
	h := API(s, telegram.New(tgs.URL), quiet, func() {})
	call := func(key, method, b string) *httptest.ResponseRecorder {
		r := httptest.NewRequest("POST", "/v1/telegram/"+method, strings.NewReader(b))
		if key != "" {
			r.Header.Set("Authorization", "Bearer "+key)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	const kb = `{"chat_id":1,"reply_markup":{"inline_keyboard":[[{"text":"x"}],[{"text":"y"}],[{"text":"z"}]]}}`
	w := call("key-b", "sendMessage", kb)
	if w.Code != 429 || !strings.Contains(w.Body.String(), "retry_after") {
		t.Fatalf("Telegram's answer was not passed through: %d %s", w.Code, w.Body)
	}
	if path.Load() != "/bot2:TOKEN-b/sendMessage" || body.Load() != kb {
		t.Fatalf("path=%v body=%v", path.Load(), body.Load())
	}
	for _, c := range []struct {
		key, method, body string
		want              int
	}{
		{"", "sendMessage", "{}", 401}, {"wrong", "sendMessage", "{}", 401},
		{"key-a", "setWebhook", "{}", 403}, {"key-a", "getUpdates", "{}", 403}, {"key-a", "logOut", "{}", 403},
		{"key-a", "sendMessage", "nope", 400},
	} {
		if got := call(c.key, c.method, c.body).Code; got != c.want {
			t.Errorf("%q %s: %d, want %d", c.key, c.method, got, c.want)
		}
	}
}

func TestTelegramErrorHidesToken(t *testing.T) {
	tg := telegram.New("http://127.0.0.1:1")
	_, err := tg.GetMe(bg, "1:VERYSECRET")
	if err == nil || strings.Contains(err.Error(), "VERYSECRET") {
		t.Fatalf("err=%v", err)
	}
	if _, err = tg.GetMe(bg, "1:VERY/SECRET"); err == nil || strings.Contains(err.Error(), "SECRET") {
		t.Fatalf("err=%v", err)
	}
}

func TestSecretsEncryptedAndKeyChecked(t *testing.T) {
	path := filepath.Join(t.TempDir(), "p.db")
	s := open(t, path)
	addApp(t, s, "a", "http://x", 1)
	for _, f := range []string{path, path + "-wal"} {
		b, _ := os.ReadFile(f)
		for _, secret := range []string{"TOKEN-a", "hook-a", "sign-a", "key-a"} {
			if strings.Contains(string(b), secret) {
				t.Errorf("%s stored in clear in %s", secret, filepath.Base(f))
			}
		}
	}
	bad := make([]byte, 32)
	bad[0] = 1
	if _, err := store.Open(path, bad); err == nil {
		t.Fatal("wrong key accepted")
	}
	dup := store.App{Name: "other", TargetURL: "http://x", BotID: 1, MaxAge: time.Hour}
	if err := s.CreateApp(bg, dup, "k2"); !errors.Is(err, store.ErrExists) {
		t.Fatalf("same bot registered twice: %v", err)
	}
}

// --- outbox --------------------------------------------------------------------

// tgServer answers each call with the next scripted status; after that, 200.
func tgServer(t *testing.T, script ...int) (*telegram.Client, *atomic.Int32) {
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		i := int(n.Add(1)) - 1
		if i < len(script) {
			w.WriteHeader(script[i])
			io.WriteString(w, `{"ok":false,"description":"scripted"}`)
			return
		}
		io.WriteString(w, `{"ok":true,"result":{}}`)
	}))
	t.Cleanup(srv.Close)
	return telegram.New(srv.URL), &n
}

func startOutbox(t *testing.T, s *store.Store, tg *telegram.Client) (*Outbox, func()) {
	o := NewOutbox(s, tg, quiet)
	o.backoff = []time.Duration{10 * time.Millisecond}
	ctx, cancel := context.WithCancel(bg)
	done := make(chan struct{})
	go func() { defer close(done); o.Run(ctx) }()
	stop := func() { cancel(); <-done }
	t.Cleanup(stop)
	return o, stop
}

func queue(h http.Handler, key, path, idem string) *httptest.ResponseRecorder {
	r := httptest.NewRequest("POST", "/v1/telegram/"+path, strings.NewReader(`{"chat_id":1,"text":"hi"}`))
	r.Header.Set("Authorization", "Bearer "+key)
	if idem != "" {
		r.Header.Set("Idempotency-Key", idem)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func outCount(s *store.Store, status string) int {
	l, _ := s.Messages(bg, "", status, 1000)
	return len(l)
}

func TestOutboxRetriesTemporaryErrors(t *testing.T) {
	s := newStore(t)
	addApp(t, s, "a", "http://x", 1)
	tg, n := tgServer(t, 502, 500, 429)
	o, _ := startOutbox(t, s, tg)
	if w := queue(API(s, tg, quiet, o.Wake), "key-a", "sendMessage?queue=1", ""); w.Code != 202 {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	waitFor(t, "sent", func() bool { return outCount(s, store.Delivered) == 1 })
	if n.Load() != 4 {
		t.Fatalf("%d calls, want 4", n.Load())
	}
}

func TestOutboxGivesUpOnPermanentErrorThenResend(t *testing.T) {
	s := newStore(t)
	addApp(t, s, "a", "http://x", 1)
	tg, n := tgServer(t, 403)
	o, _ := startOutbox(t, s, tg)
	queue(API(s, tg, quiet, o.Wake), "key-a", "sendMessage?queue=1", "")
	waitFor(t, "failed", func() bool { return outCount(s, store.Failed) == 1 })
	if n.Load() != 1 {
		t.Fatalf("%d calls, want 1", n.Load())
	}
	l, _ := s.Messages(bg, "", "", 1)
	if err := s.Resend(bg, l[0].ID); err != nil {
		t.Fatal(err)
	}
	o.Wake()
	waitFor(t, "resent", func() bool { return outCount(s, store.Delivered) == 1 })
	if err := s.Resend(bg, l[0].ID); err == nil {
		t.Fatal("a delivered message was queued again")
	}
}

func TestOutboxIdempotencyPerApp(t *testing.T) {
	s := newStore(t)
	addApp(t, s, "a", "http://x", 1)
	addApp(t, s, "b", "http://x", 2)
	tg, n := tgServer(t)
	o, _ := startOutbox(t, s, tg)
	h := API(s, tg, quiet, o.Wake)
	first := queue(h, "key-a", "sendMessage?queue=1", "k").Body.String()
	if again := queue(h, "key-a", "sendMessage?queue=1", "k").Body.String(); again != first {
		t.Fatalf("%s != %s", again, first)
	}
	queue(h, "key-b", "sendMessage?queue=1", "k") // another app may use the same key
	queue(h, "key-a", "sendMessage?queue=1", "")  // no key: always a new message
	queue(h, "key-a", "sendMessage?queue=1", "")
	waitFor(t, "sent", func() bool { return outCount(s, store.Delivered) == 4 })
	if n.Load() != 4 {
		t.Fatalf("%d calls, want 4", n.Load())
	}
}

func TestOutboxSurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "p.db")
	s1, err := store.Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	addApp(t, s1, "a", "http://x", 1)
	down := telegram.New("http://127.0.0.1:1")
	o, stop := startOutbox(t, s1, down)
	h := API(s1, down, quiet, o.Wake)
	for range 10 {
		queue(h, "key-a", "sendMessage?queue=1", "")
	}
	waitFor(t, "an attempt", func() bool { l, _ := s1.Messages(bg, "", "", 10); return l[9].Attempts > 0 })
	stop()
	s1.Close()

	s2 := open(t, path)
	tg, n := tgServer(t)
	startOutbox(t, s2, tg)
	waitFor(t, "sent", func() bool { return outCount(s2, store.Delivered) == 10 })
	if n.Load() != 10 {
		t.Fatalf("%d calls, want 10", n.Load())
	}
	l, _ := s2.Messages(bg, "", "", 10)
	for _, m := range l {
		if strings.Contains(m.LastError, "TOKEN") {
			t.Fatal("token stored in an error")
		}
	}
}

func TestOutboxRefusals(t *testing.T) {
	s := newStore(t)
	addApp(t, s, "a", "http://x", 1)
	tg, n := tgServer(t)
	h := API(s, tg, quiet, func() {})
	for path, want := range map[string]int{
		"answerCallbackQuery?queue=1": 400, "sendMessage?queue=yes": 400, "setWebhook?queue=1": 403,
	} {
		if got := queue(h, "key-a", path, "").Code; got != want {
			t.Errorf("%s: %d, want %d", path, got, want)
		}
	}
	if queue(h, "nope", "sendMessage?queue=1", "").Code != 401 ||
		queue(h, "key-a", "sendMessage?queue=1", strings.Repeat("k", 201)).Code != 400 {
		t.Error("bad key or long Idempotency-Key accepted")
	}
	if n.Load() != 0 || outCount(s, "") != 0 {
		t.Error("a refused call was sent or stored")
	}
}
