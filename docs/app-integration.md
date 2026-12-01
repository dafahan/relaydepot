# App integration

## Receive events
hookdepot sends a `POST` to your target URL. The body is the original Telegram update, unchanged.

| Header | Meaning |
|---|---|
| `X-Hookdepot-Id` | Event ID. The same on every retry and replay |
| `X-Hookdepot-App` | App name |
| `X-Hookdepot-Received` | Unix time hookdepot received the event |
| `X-Hookdepot-Timestamp` | Unix time of this attempt |
| `X-Hookdepot-Signature` | `v1=` + hex HMAC-SHA256 of `id + "." + timestamp + "." + body` |

Your app must:
1. **Verify** the signature over the raw body, and reject timestamps older than 5 minutes.
2. **Dedupe** on `X-Hookdepot-Id`. Events can arrive more than once.
3. **Answer 2xx within 15 seconds.** Do slow work afterwards. Any other answer is retried.

A button press can be old if hookdepot was down, because Telegram keeps it and sends it later.
Check before running actions that should not happen late.

```go
func verify(r *http.Request, body []byte, key string) bool {
	id, ts := r.Header.Get("X-Hookdepot-Id"), r.Header.Get("X-Hookdepot-Timestamp")
	sec, err := strconv.ParseInt(ts, 10, 64)
	if err != nil || time.Since(time.Unix(sec, 0)).Abs() > 5*time.Minute {
		return false
	}
	m := hmac.New(sha256.New, []byte(key)) // HOOKDEPOT_SIGNING_KEY, used as text
	m.Write([]byte(id + "." + ts + "."))
	m.Write(body)
	want := "v1=" + hex.EncodeToString(m.Sum(nil))
	return hmac.Equal([]byte(want), []byte(r.Header.Get("X-Hookdepot-Signature")))
}
```

## Send messages
Call the Bot API through hookdepot. The body and the answer are passed through unchanged, so
inline keyboards and `parse_mode` work as usual.

```bash
curl http://hookdepot.hookdepot.svc:8081/v1/telegram/sendMessage \
  -H "Authorization: Bearer $HOOKDEPOT_API_KEY" -H 'Content-Type: application/json' \
  -d '{"chat_id": 123, "text": "Hello"}'
```

Allowed methods: `sendMessage`, `answerCallbackQuery`, `editMessageText`,
`editMessageReplyMarkup`, `deleteMessage`, `sendChatAction`.

hookdepot does not retry outbound calls. On 429, wait for `retry_after`.
