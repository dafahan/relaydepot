# Setup

## 1. Requirements
- A hostname with HTTPS that points to your server
- A Telegram bot from [@BotFather](https://t.me/BotFather), one bot per app

## 2. Configuration

| Variable | Default | Meaning |
|---|---|---|
| `RELAYDEPOT_KEY` | required | 32-byte base64 key from `relaydepot genkey`. **Back it up.** Stored secrets cannot be read without it |
| `RELAYDEPOT_PUBLIC_URL` | required for `webhook set` | Public base URL, such as `https://hooks.example.com` |
| `RELAYDEPOT_DB` | `relaydepot.db` (`/data/relaydepot.db` in the image) | SQLite file |
| `RELAYDEPOT_PUBLIC_ADDR` | `:8080` | Receives webhooks |
| `RELAYDEPOT_API_ADDR` | `:8081` | Used by your apps. **Never expose it to the internet** |

## 3. Run it
**Kubernetes:** edit and apply [deploy/k8s.yaml](../deploy/k8s.yaml). Only `/in/` is public.

**Docker:**
```bash
docker run -d --name relaydepot --restart unless-stopped -v relaydepot-data:/data --user 0 \
  -e RELAYDEPOT_KEY -e RELAYDEPOT_PUBLIC_URL=https://hooks.example.com \
  -p 127.0.0.1:8080:8080 -p 127.0.0.1:8081:8081 ghcr.io/dafahan/relaydepot:TAG
```
The image runs as a non-root user, which cannot write to a new Docker volume. `--user 0` avoids that.

Point your HTTPS reverse proxy at port 8080, for the path `/in/` only.

## 4. Register an app
Commands run next to the server and use the same database. In Kubernetes, put
`kubectl -n relaydepot exec -i deploy/relaydepot --` in front and call `/relaydepot`.

```bash
relaydepot app add demo -target http://demo.demo.svc:8080/webhook < token.txt
```
The token is read from stdin so it stays out of your shell history. The command prints
`RELAYDEPOT_API_KEY` and `RELAYDEPOT_SIGNING_KEY` **once**. Store both in the app's secrets.

## 5. Turn on the webhook
> `getUpdates` stops working for a bot while its webhook is set. Stop any poller first.

```bash
relaydepot webhook info demo
relaydepot webhook set demo
```
- If the bot already has another webhook, the command stops. `-force` replaces it.
- If updates are waiting at Telegram, choose `-pending drop` or `-pending keep`.

## Daily use

```bash
relaydepot app list                          # apps and event counts
relaydepot events -status failed             # what went wrong
relaydepot event evt_...                     # one event; prints the message content
relaydepot replay evt_...                    # send it again
relaydepot outbox -status failed            # queued messages that were not sent
relaydepot resend out_...                   # try one again
relaydepot app set demo -target URL -max-age 30m
relaydepot app rotate-key demo
relaydepot webhook delete demo               # back to getUpdates
relaydepot app delete demo -yes              # after the webhook is removed
```

## Backup
Back up the database and keep `RELAYDEPOT_KEY` somewhere else. With SQLite in WAL mode, copy
the file while relaydepot is stopped, or use `sqlite3 relaydepot.db ".backup copy.db"`.
