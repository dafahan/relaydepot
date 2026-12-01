// Package gateway receives webhooks, forwards them, and proxies outbound calls.
package gateway

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"

	"relaydepot/internal/store"
	"relaydepot/internal/telegram"
)

const maxBody = 1 << 20

func health(s *store.Store) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if err := s.Ping(r.Context()); err != nil {
			http.Error(w, "database", http.StatusServiceUnavailable)
			return
		}
		io.WriteString(w, "ok\n")
	}
}

// Public is the only handler reachable from the internet.
func Public(s *store.Store, log *slog.Logger, wake func()) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", health(s))
	mux.HandleFunc("POST /in/{app}", func(w http.ResponseWriter, r *http.Request) {
		a, err := s.App(r.Context(), r.PathValue("app"))
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			log.Error("load app", "err", err)
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}
		// Unknown app and wrong secret look the same, so names cannot be probed.
		got := r.Header.Get("X-Telegram-Bot-Api-Secret-Token")
		if err != nil || a.HookSecret == "" || subtle.ConstantTimeCompare([]byte(got), []byte(a.HookSecret)) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
		if err != nil {
			http.Error(w, "body too large or unreadable", http.StatusRequestEntityTooLarge)
			return
		}
		var u struct {
			UpdateID *int64 `json:"update_id"`
		}
		if json.Unmarshal(body, &u) != nil || u.UpdateID == nil {
			http.Error(w, "not a Telegram update", http.StatusBadRequest)
			return
		}
		fresh, err := s.AddEvent(r.Context(), a, strconv.FormatInt(*u.UpdateID, 10), "application/json", body)
		if err != nil {
			log.Error("store event", "app", a.Name, "err", err)
			http.Error(w, "internal error", http.StatusInternalServerError) // the sender retries
			return
		}
		if fresh {
			wake()
		}
		w.WriteHeader(http.StatusOK)
	})
	return mux
}

// allowed lists the methods an app may call. Webhook and bot settings stay with the admin.
var allowed = map[string]bool{
	"sendMessage": true, "answerCallbackQuery": true, "editMessageText": true,
	"editMessageReplyMarkup": true, "deleteMessage": true, "sendChatAction": true,
}

// API is for apps inside the cluster.
func API(s *store.Store, tg *telegram.Client, log *slog.Logger) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", health(s))
	mux.HandleFunc("POST /v1/telegram/{method}", func(w http.ResponseWriter, r *http.Request) {
		key, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || key == "" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		a, err := s.AppByKey(r.Context(), key)
		if errors.Is(err, store.ErrNotFound) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if err != nil {
			log.Error("load app by key", "err", err)
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}
		method := r.PathValue("method")
		if !allowed[method] {
			http.Error(w, "method not allowed for apps", http.StatusForbidden)
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
		if err != nil {
			http.Error(w, "body too large or unreadable", http.StatusRequestEntityTooLarge)
			return
		}
		if !json.Valid(body) {
			http.Error(w, "body must be JSON", http.StatusBadRequest)
			return
		}
		status, resp, err := tg.Call(r.Context(), a.BotToken, method, body)
		if err != nil {
			log.Warn("telegram call", "app", a.Name, "method", method, "err", err)
			http.Error(w, "telegram unreachable", http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		w.Write(resp)
	})
	return mux
}
