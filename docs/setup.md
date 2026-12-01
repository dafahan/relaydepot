# Setup

## 1. Requirements
- A hostname with HTTPS that points to your server
- A Telegram bot from [@BotFather](https://t.me/BotFather), one bot per app

## 2. Configuration

| Variable | Default | Meaning |
|---|---|---|
| `HOOKDEPOT_KEY` | required | 32-byte base64 key from `hookdepot genkey`. **Back it up.** Stored secrets cannot be read without it |
| `HOOKDEPOT_PUBLIC_URL` | required for `webhook set` | Public base URL, such as `https://hooks.example.com` |
| `HOOKDEPOT_DB` | `hookdepot.db` (`/data/hookdepot.db` in the image) | SQLite file |
| `HOOKDEPOT_PUBLIC_ADDR` | `:8080` | Receives webhooks |
| `HOOKDEPOT_API_ADDR` | `:8081` | Used by your apps. **Never expose it to the internet** |

## 3. Run it
**Kubernetes:** edit and apply [deploy/k8s.yaml](../deploy/k8s.yaml). Only `/in/` is public.

**Docker:**
```bash
docker run -d --name hookdepot --restart unless-stopped -v hookdepot-data:/data --user 0 \
  -e HOOKDEPOT_KEY -e HOOKDEPOT_PUBLIC_URL=https://hooks.example.com \
  -p 127.0.0.1:8080:8080 -p 127.0.0.1:8081:8081 ghcr.io/dafahan/hookdepot:TAG
```
The image runs as a non-root user, which cannot write to a new Docker volume. `--user 0` avoids that.

Point your HTTPS reverse proxy at port 8080, for the path `/in/` only.

## 4. Register an app
Commands run next to the server and use the same database. In Kubernetes, put
`kubectl -n hookdepot exec -i deploy/hookdepot --` in front and call `/hookdepot`.

```bash
hookdepot app add demo -target http://demo.demo.svc:8080/webhook < token.txt
```
The token is read from stdin so it stays out of your shell history. The command prints
`HOOKDEPOT_API_KEY` and `HOOKDEPOT_SIGNING_KEY` **once**. Store both in the app's secrets.

## 5. Turn on the webhook
> `getUpdates` stops working for a bot while its webhook is set. Stop any poller first.

```bash
hookdepot webhook info demo
hookdepot webhook set demo
```
- If the bot already has another webhook, the command stops. `-force` replaces it.
- If updates are waiting at Telegram, choose `-pending drop` or `-pending keep`.

## Daily use

```bash
hookdepot app list                          # apps and event counts
hookdepot events -status failed             # what went wrong
hookdepot event evt_...                     # one event; prints the message content
hookdepot replay evt_...                    # send it again
hookdepot app set demo -target URL -max-age 30m
hookdepot app rotate-key demo
hookdepot webhook delete demo               # back to getUpdates
hookdepot app delete demo -yes              # after the webhook is removed
```

## Backup
Back up the database and keep `HOOKDEPOT_KEY` somewhere else. With SQLite in WAL mode, copy
the file while hookdepot is stopped, or use `sqlite3 hookdepot.db ".backup copy.db"`.
