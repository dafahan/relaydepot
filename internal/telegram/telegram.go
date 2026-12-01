// Package telegram is a minimal Bot API client. Errors never contain the bot token.
package telegram

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"time"
)

type Client struct {
	Base string // default https://api.telegram.org
	HTTP *http.Client
}

func New(base string) *Client {
	if base == "" {
		base = "https://api.telegram.org"
	}
	return &Client{Base: base, HTTP: &http.Client{Timeout: 30 * time.Second}}
}

var tokenRe = regexp.MustCompile(`^\d+:[A-Za-z0-9_-]+$`)

// Call posts raw JSON and returns Telegram's status and body unchanged.
func (c *Client) Call(ctx context.Context, token, method string, body []byte) (int, []byte, error) {
	if !tokenRe.MatchString(token) {
		return 0, nil, errors.New("bot token has the wrong format")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.Base+"/bot"+token+"/"+method, bytes.NewReader(body))
	if err != nil {
		return 0, nil, redact(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return 0, nil, redact(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	return resp.StatusCode, b, err
}

func redact(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		return ue.Err
	}
	return err
}

func (c *Client) do(ctx context.Context, token, method string, in, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	status, b, err := c.Call(ctx, token, method, body)
	if err != nil {
		return fmt.Errorf("telegram %s: %w", method, err)
	}
	var r struct {
		OK          bool            `json:"ok"`
		Result      json.RawMessage `json:"result"`
		Description string          `json:"description"`
	}
	if json.Unmarshal(b, &r) != nil || status != http.StatusOK || !r.OK {
		return fmt.Errorf("telegram %s: HTTP %d %s", method, status, r.Description)
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(r.Result, out)
}

type User struct {
	ID       int64  `json:"id"`
	Username string `json:"username"`
}

type WebhookInfo struct {
	URL              string `json:"url"`
	PendingCount     int    `json:"pending_update_count"`
	LastErrorDate    int64  `json:"last_error_date"`
	LastErrorMessage string `json:"last_error_message"`
}

func (c *Client) GetMe(ctx context.Context, token string) (u User, err error) {
	err = c.do(ctx, token, "getMe", struct{}{}, &u)
	return u, err
}

func (c *Client) GetWebhookInfo(ctx context.Context, token string) (w WebhookInfo, err error) {
	err = c.do(ctx, token, "getWebhookInfo", struct{}{}, &w)
	return w, err
}

func (c *Client) SetWebhook(ctx context.Context, token, hook, secret string, dropPending bool) error {
	return c.do(ctx, token, "setWebhook", map[string]any{
		"url": hook, "secret_token": secret, "allowed_updates": []string{"message", "callback_query"},
		"drop_pending_updates": dropPending,
	}, nil)
}

func (c *Client) DeleteWebhook(ctx context.Context, token string) error {
	return c.do(ctx, token, "deleteWebhook", struct{}{}, nil)
}
