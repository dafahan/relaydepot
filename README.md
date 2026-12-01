# hookdepot

A small self-hosted webhook gateway. One public URL receives webhooks, stores them, and
forwards them to your private apps. Apps need no public URL, no bot token and no polling.

```
Telegram ──> https://hooks.example.com/in/{app} ──> hookdepot ──POST──> app (private address)
                                                       │  ^
                                                    SQLite └── POST /v1/telegram/{method} ── app
```

- **Stores before replying.** The sender gets 200 only after the event is on disk.
- **Retries and replay.** Failed deliveries back off until a deadline. Any finished event can be replayed.
- **Old commands do not run late.** Each app has a maximum event age, 1 hour by default.
- **One signature format.** hookdepot checks the sender, then signs each event with HMAC-SHA256.
- **Outbound proxy.** Apps call a short list of Bot API methods with their own API key.
- **Single binary.** Go and SQLite, no CGO. Secrets are encrypted with AES-GCM.

**Status:** early. Telegram is the only source so far, and no production use yet.

## Documentation

| Guide | For |
|---|---|
| [Setup](docs/setup.md) | Running hookdepot and registering a bot |
| [App integration](docs/app-integration.md) | Receiving events and sending messages from your app |
| [How it works](docs/how-it-works.md) | Delivery rules, security and limits |

## Try it locally

Needs Go and a Telegram test bot. Without a public URL you can send but not receive.

```bash
go build -o hookdepot .
export HOOKDEPOT_KEY="$(./hookdepot genkey)"   # keep it: the data cannot be read without it
./hookdepot app add demo -target http://127.0.0.1:9000/webhook < token.txt
./hookdepot serve
```

Run `./hookdepot help` for all commands.

## License

[MIT](LICENSE)
