# How it works

## Delivery
1. The sender's secret is checked. An unknown app and a wrong secret both return 401.
2. The event is written to SQLite with full sync, then relaydepot answers 200.
3. Events go to the app one at a time, oldest first. Apps do not block each other.
4. 2xx means delivered. Anything else, including a redirect, is retried after 5s, 15s, 30s,
   1m, 2m, 5m, then every 10m until the app's maximum age.
5. While one event waits for a retry, newer events are still sent, so order can change.

Inbound delivery is at-least-once. Repeated Telegram updates are dropped by `update_id`.
Finished events and messages are deleted after 14 days.

## Sending
A direct call is passed to Telegram once. A queued message is written to SQLite first, then sent
oldest first per app. A message that waits for a retry does not hold back newer ones.

## Security
- Bot tokens, webhook secrets and signing keys are encrypted. API keys are stored as hashes.
  **Event and message bodies are not encrypted.**
- An API key reaches only its own bot, and cannot change the webhook or read updates.
- Bot tokens are removed from error messages.
- There is no admin network interface. Managing relaydepot needs access to the server.
- Target URLs can point anywhere, including private addresses. Only the admin can set them.

## Limits
- One instance only. While it is down, inbound events depend on the sender's retries.
- Request bodies up to 1 MB.
- Telegram `message` and `callback_query` updates only.
- The sender always gets an empty 200. An app cannot answer in the webhook response.
