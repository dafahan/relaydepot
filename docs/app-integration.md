# App integration

## Receive events
relaydepot sends a `POST` to your target URL. The body is the original Telegram update, unchanged.

| Header | Meaning |
|---|---|
| `X-Relaydepot-Id` | Event ID. The same on every retry and replay |
| `X-Relaydepot-App` | App name |
| `X-Relaydepot-Received` | Unix time relaydepot received the event |
| `X-Relaydepot-Timestamp` | Unix time of this attempt |
| `X-Relaydepot-Signature` | `v1=` + hex HMAC-SHA256 of `id + "." + timestamp + "." + body` |

Your app must:
1. **Verify** the signature over the raw body, and reject timestamps older than 5 minutes.
2. **Dedupe** on `X-Relaydepot-Id`. Events can arrive more than once.
3. **Answer 2xx within 15 seconds.** Do slow work afterwards. Any other answer is retried.

A button press can be old if relaydepot was down, because Telegram keeps it and sends it later.
Check before running actions that should not happen late.

```go
func verify(r *http.Request, body []byte, key string) bool {
	id, ts := r.Header.Get("X-Relaydepot-Id"), r.Header.Get("X-Relaydepot-Timestamp")
	sec, err := strconv.ParseInt(ts, 10, 64)
	if err != nil || time.Since(time.Unix(sec, 0)).Abs() > 5*time.Minute {
		return false
	}
	m := hmac.New(sha256.New, []byte(key)) // RELAYDEPOT_SIGNING_KEY, used as text
	m.Write([]byte(id + "." + ts + "."))
	m.Write(body)
	want := "v1=" + hex.EncodeToString(m.Sum(nil))
	return hmac.Equal([]byte(want), []byte(r.Header.Get("X-Relaydepot-Signature")))
}
```

## Send messages
Call the Bot API through relaydepot. The body and the answer are passed through unchanged, so
inline keyboards and `parse_mode` work as usual.

```bash
curl http://relaydepot.relaydepot.svc:8081/v1/telegram/sendMessage \
  -H "Authorization: Bearer $RELAYDEPOT_API_KEY" -H 'Content-Type: application/json' \
  -d '{"chat_id": 123, "text": "Hello"}'
```

Allowed methods: `sendMessage`, `answerCallbackQuery`, `editMessageText`,
`editMessageReplyMarkup`, `deleteMessage`, `sendChatAction`.

Direct calls are not retried. On 429, wait for `retry_after`.

### Queued messages
Add `?queue=1` to `sendMessage` for notifications that must arrive but may be a little late.

```bash
curl "http://relaydepot.relaydepot.svc:8081/v1/telegram/sendMessage?queue=1" \
  -H "Authorization: Bearer $RELAYDEPOT_API_KEY" -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: report-2026-12-01' \
  -d '{"chat_id": 123, "text": "Daily report"}'
```

- The answer is `202` with an `id` once the message is stored. Telegram's answer is not returned.
- Network errors, 429 and 5xx are retried for up to 24 hours. Other 4xx answers fail at once.
- With the same `Idempotency-Key`, your app can repeat the call without queueing it twice. Keys
  are remembered for 14 days. Keep them under 200 characters.
- If a connection breaks after Telegram accepted a message, the retry can send it twice.

Use direct calls for replies to a button or command, and queued ones for notifications.
