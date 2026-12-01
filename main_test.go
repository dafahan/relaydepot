package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// fakeTelegram keeps one bot's webhook state.
type fakeTelegram struct {
	url     string
	pending int
	set     map[string]any
}

func (f *fakeTelegram) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var result any = true
	switch path.Base(r.URL.Path) {
	case "getMe":
		result = map[string]any{"id": 42, "username": "test_bot"}
	case "getWebhookInfo":
		result = map[string]any{"url": f.url, "pending_update_count": f.pending}
	case "setWebhook":
		f.set = nil
		json.NewDecoder(r.Body).Decode(&f.set)
		f.url, _ = f.set["url"].(string)
	case "deleteWebhook":
		f.url = ""
	}
	json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": result})
}

func setup(t *testing.T) (*fakeTelegram, func(in string, args ...string) (string, error)) {
	f := &fakeTelegram{}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	var key bytes.Buffer
	if err := run(context.Background(), []string{"genkey"}, nil, &key); err != nil {
		t.Fatal(err)
	}
	t.Setenv("RELAYDEPOT_KEY", strings.TrimSpace(key.String()))
	t.Setenv("RELAYDEPOT_DB", filepath.Join(t.TempDir(), "p.db"))
	t.Setenv("RELAYDEPOT_TELEGRAM_API", srv.URL)
	t.Setenv("RELAYDEPOT_PUBLIC_URL", "https://hooks.example.com/")
	return f, func(in string, args ...string) (string, error) {
		var out bytes.Buffer
		err := run(context.Background(), args, strings.NewReader(in), &out)
		return out.String(), err
	}
}

func TestWebhookLifecycle(t *testing.T) {
	f, cmd := setup(t)
	must := func(in string, args ...string) string {
		t.Helper()
		out, err := cmd(in, args...)
		if err != nil {
			t.Fatalf("%v: %v", args, err)
		}
		return out
	}
	refuse := func(want string, args ...string) {
		t.Helper()
		if _, err := cmd("", args...); err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("%v: err=%v, want %q", args, err, want)
		}
	}
	const token = "42:ABC"
	out := must(token+"\n", "app", "add", "demo", "-target", "http://demo:8080/hook")
	if strings.Contains(out, token) || !regexp.MustCompile(`RELAYDEPOT_API_KEY=rd_\S{43}\n`).MatchString(out) {
		t.Fatalf("output: %s", out)
	}
	if _, err := cmd(token, "app", "add", "again", "-target", "http://x"); err == nil {
		t.Fatal("same bot registered twice")
	}

	f.url = "https://someone-else.example/hook"
	refuse("another service", "webhook", "set", "demo")
	refuse("another service", "webhook", "delete", "demo")
	f.url, f.pending = "", 3
	refuse("-pending", "webhook", "set", "demo")
	refuse("drop or keep", "webhook", "set", "demo", "-pending", "maybe")

	must("", "webhook", "set", "demo", "-pending", "drop")
	if f.set["url"] != "https://hooks.example.com/in/demo" || f.set["drop_pending_updates"] != true ||
		len(fmt.Sprint(f.set["secret_token"])) != 43 {
		t.Fatalf("setWebhook: %v", f.set)
	}
	refuse("-yes", "app", "delete", "demo")
	refuse("still active", "app", "delete", "demo", "-yes")
	must("", "webhook", "delete", "demo")
	must("", "app", "delete", "demo", "-yes")
	refuse("not found", "webhook", "info", "demo")
}

func TestBadInput(t *testing.T) {
	_, cmd := setup(t)
	for _, args := range [][]string{
		{"app", "add", "Bad/Name", "-target", "http://x"},
		{"app", "add", "a", "-target", "ftp://x"},
		{"app", "add", "a", "-target", "http://user:pw@x"},
		{"app", "add", "a"},
		{"app", "add", "a", "-target", "http://x", "-max-age", "1s"},
		{"app"}, {"nope"}, {"replay", "evt_none"},
	} {
		if _, err := cmd("42:ABC", args...); err == nil {
			t.Errorf("%v accepted", args)
		}
	}
	t.Setenv("RELAYDEPOT_KEY", "short")
	if _, err := cmd("", "app", "list"); err == nil {
		t.Error("bad key accepted")
	}
}
