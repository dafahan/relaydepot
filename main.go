// relaydepot receives webhooks on one public URL and forwards them to the right app.
package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"relaydepot/internal/gateway"
	"relaydepot/internal/store"
	"relaydepot/internal/telegram"
)

const usage = `relaydepot serve                                   run the gateway
relaydepot genkey                                  print a new RELAYDEPOT_KEY

relaydepot app add NAME -target URL [-max-age 1h]  register a bot; token is read from stdin
relaydepot app list
relaydepot app set NAME [-target URL] [-max-age D]
relaydepot app rotate-key NAME                     replace the API key
relaydepot app delete NAME -yes                    delete the app and its events

relaydepot webhook info NAME
relaydepot webhook set NAME [-force] [-pending drop|keep]
relaydepot webhook delete NAME

relaydepot events [-app NAME] [-status pending|delivered|failed] [-n 20]
relaydepot event ID                                show one event with its body
relaydepot replay ID                               send a finished event again

relaydepot outbox [-app NAME] [-status pending|delivered|failed] [-n 20]
relaydepot resend ID                             send a failed message again

Environment: RELAYDEPOT_KEY, RELAYDEPOT_DB, RELAYDEPOT_PUBLIC_URL,
             RELAYDEPOT_PUBLIC_ADDR (:8080), RELAYDEPOT_API_ADDR (:8081)
`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "relaydepot:", err)
		os.Exit(1)
	}
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

type cli struct {
	s   *store.Store
	tg  *telegram.Client
	in  io.Reader
	out io.Writer
}

func run(ctx context.Context, args []string, in io.Reader, out io.Writer) error {
	if len(args) == 0 || args[0] == "help" || args[0] == "-h" || args[0] == "--help" {
		fmt.Fprint(out, usage)
		return nil
	}
	if args[0] == "genkey" {
		raw, _ := base64.RawURLEncoding.DecodeString(store.RandomToken())
		fmt.Fprintln(out, base64.StdEncoding.EncodeToString(raw))
		return nil
	}
	key, err := store.ParseKey(os.Getenv("RELAYDEPOT_KEY"))
	if err != nil {
		return err
	}
	s, err := store.Open(env("RELAYDEPOT_DB", "relaydepot.db"), key)
	if err != nil {
		return err
	}
	defer s.Close()
	c := &cli{s: s, tg: telegram.New(os.Getenv("RELAYDEPOT_TELEGRAM_API")), in: in, out: out}

	sub := ""
	if len(args) > 1 {
		sub = args[1]
	}
	switch args[0] {
	case "serve":
		return c.serve(ctx)
	case "app":
		switch sub {
		case "list":
			return c.appList(ctx)
		case "add", "set", "rotate-key", "delete":
			return c.app(ctx, sub, args[2:])
		}
	case "webhook":
		switch sub {
		case "info", "set", "delete":
			return c.webhook(ctx, sub, args[2:])
		}
	case "events":
		return c.events(ctx, args[1:])
	case "event":
		return c.event(ctx, sub)
	case "outbox":
		return c.outbox(ctx, args[1:])
	case "resend":
		if err := s.Resend(ctx, sub); err != nil {
			return fmt.Errorf("resend %q: %w (or not failed)", sub, err)
		}
		fmt.Fprintln(out, "queued")
		return nil
	case "replay":
		if err := s.Replay(ctx, sub); err != nil {
			return fmt.Errorf("replay %q: %w (or still pending)", sub, err)
		}
		fmt.Fprintln(out, "queued")
		return nil
	}
	return errors.New("unknown command; run `relaydepot help`")
}

// --- serve ---------------------------------------------------------------------

func (c *cli) serve(ctx context.Context) error {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	d := gateway.NewDispatcher(c.s, log)
	o := gateway.NewOutbox(c.s, c.tg, log)
	done := make(chan struct{}, 2)
	go func() { d.Run(ctx); done <- struct{}{} }()
	go func() { o.Run(ctx); done <- struct{}{} }()
	go c.prune(ctx, log)

	servers := []*http.Server{
		newServer(env("RELAYDEPOT_PUBLIC_ADDR", ":8080"), gateway.Public(c.s, log, d.Wake)),
		newServer(env("RELAYDEPOT_API_ADDR", ":8081"), gateway.API(c.s, c.tg, log, o.Wake)),
	}
	errc := make(chan error, len(servers))
	for _, srv := range servers {
		go func() { errc <- srv.ListenAndServe() }()
	}
	log.Info("relaydepot running", "public", servers[0].Addr, "api", servers[1].Addr)

	var err error
	select {
	case <-ctx.Done():
	case err = <-errc:
	}
	sctx, scancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer scancel()
	for _, srv := range servers {
		srv.Shutdown(sctx)
	}
	cancel()
	<-done
	<-done
	return err
}

func newServer(addr string, h http.Handler) *http.Server {
	return &http.Server{Addr: addr, Handler: h, ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 15 * time.Second, WriteTimeout: 45 * time.Second, IdleTimeout: time.Minute, MaxHeaderBytes: 16 << 10}
}

const retention = 14 * 24 * time.Hour

func (c *cli) prune(ctx context.Context, log *slog.Logger) {
	t := time.NewTicker(time.Hour)
	defer t.Stop()
	for {
		if n, err := c.s.Prune(ctx, time.Now().Add(-retention)); err != nil && ctx.Err() == nil {
			log.Error("prune", "err", err)
		} else if n > 0 {
			log.Info("pruned old events", "n", n)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// --- apps ----------------------------------------------------------------------

var nameRe = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,39}$`)

func checkTarget(t string) error {
	u, err := url.Parse(t)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
		return errors.New("-target must be an http(s) URL without credentials")
	}
	return nil
}

// parse reads "NAME [flags]" so the name can come before the flags.
func parse(fs *flag.FlagSet, args []string) (string, error) {
	fs.SetOutput(io.Discard)
	if len(args) == 0 || !nameRe.MatchString(args[0]) {
		return "", errors.New("app name is required: lowercase letters, digits and dashes")
	}
	if err := fs.Parse(args[1:]); err != nil {
		return "", err
	}
	if fs.NArg() > 0 {
		return "", fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	return args[0], nil
}

func newAPIKey() string { return "rd_" + store.RandomToken() }

func (c *cli) app(ctx context.Context, sub string, args []string) error {
	fs := flag.NewFlagSet("app "+sub, flag.ContinueOnError)
	target := fs.String("target", "", "")
	age := fs.Duration("max-age", 0, "")
	yes := fs.Bool("yes", false, "")
	name, err := parse(fs, args)
	if err != nil {
		return err
	}
	if *age != 0 && *age < time.Minute {
		return errors.New("-max-age must be at least 1m")
	}

	if sub == "add" {
		if err := checkTarget(*target); err != nil {
			return err
		}
		if *age == 0 {
			*age = time.Hour
		}
		raw, err := io.ReadAll(io.LimitReader(c.in, 256))
		if err != nil {
			return err
		}
		token := strings.TrimSpace(string(raw))
		u, err := c.tg.GetMe(ctx, token)
		if err != nil {
			return err
		}
		key := newAPIKey()
		a := store.App{Name: name, TargetURL: *target, BotID: u.ID, BotUsername: u.Username, BotToken: token,
			HookSecret: store.RandomToken(), SigningKey: store.RandomToken(), MaxAge: *age}
		if err := c.s.CreateApp(ctx, a, key); err != nil {
			return err
		}
		fmt.Fprintf(c.out, "app %s uses @%s\n\nShown once, put these in the app's secrets:\nRELAYDEPOT_API_KEY=%s\nRELAYDEPOT_SIGNING_KEY=%s\n\nNext: relaydepot webhook set %s\n",
			name, u.Username, key, a.SigningKey, name)
		return nil
	}

	a, err := c.s.App(ctx, name)
	if err != nil {
		return fmt.Errorf("app %s: %w", name, err)
	}
	switch sub {
	case "set":
		if *target == "" && *age == 0 {
			return errors.New("nothing to change: use -target or -max-age")
		}
		if *target == "" {
			*target = a.TargetURL
		}
		if *age == 0 {
			*age = a.MaxAge
		}
		if err := checkTarget(*target); err != nil {
			return err
		}
		if err := c.s.UpdateApp(ctx, name, *target, *age); err != nil {
			return err
		}
	case "rotate-key":
		key := newAPIKey()
		if err := c.s.SetAPIKey(ctx, name, key); err != nil {
			return err
		}
		fmt.Fprintf(c.out, "Shown once; the old key no longer works:\nRELAYDEPOT_API_KEY=%s\n", key)
		return nil
	case "delete":
		if !*yes {
			return errors.New("this also deletes the app's events; add -yes to confirm")
		}
		info, err := c.tg.GetWebhookInfo(ctx, a.BotToken)
		if err != nil {
			return fmt.Errorf("cannot check the webhook, nothing deleted: %w", err)
		}
		if hook, err := hookURL(name); err == nil && info.URL == hook {
			return fmt.Errorf("the webhook is still active; run `relaydepot webhook delete %s` first", name)
		}
		if err := c.s.DeleteApp(ctx, name); err != nil {
			return err
		}
	}
	fmt.Fprintln(c.out, "ok")
	return nil
}

func (c *cli) appList(ctx context.Context) error {
	apps, err := c.s.Apps(ctx)
	if err != nil {
		return err
	}
	counts, err := c.s.Counts(ctx)
	if err != nil {
		return err
	}
	w := tabwriter.NewWriter(c.out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "APP\tBOT\tTARGET\tMAX AGE\tPENDING\tDELIVERED\tFAILED")
	for _, a := range apps {
		n := counts[a.Name]
		fmt.Fprintf(w, "%s\t@%s\t%s\t%s\t%d\t%d\t%d\n", a.Name, a.BotUsername, a.TargetURL, a.MaxAge,
			n[store.Pending], n[store.Delivered], n[store.Failed])
	}
	return w.Flush()
}

// --- webhook -------------------------------------------------------------------

func hookURL(name string) (string, error) {
	base := os.Getenv("RELAYDEPOT_PUBLIC_URL")
	u, err := url.Parse(base)
	if err != nil || u.Scheme != "https" || u.Host == "" {
		return "", errors.New("RELAYDEPOT_PUBLIC_URL must be an https URL")
	}
	return strings.TrimRight(base, "/") + "/in/" + name, nil
}

func (c *cli) webhook(ctx context.Context, sub string, args []string) error {
	fs := flag.NewFlagSet("webhook "+sub, flag.ContinueOnError)
	force := fs.Bool("force", false, "")
	pending := fs.String("pending", "", "")
	name, err := parse(fs, args)
	if err != nil {
		return err
	}
	a, err := c.s.App(ctx, name)
	if err != nil {
		return fmt.Errorf("app %s: %w", name, err)
	}
	info, err := c.tg.GetWebhookInfo(ctx, a.BotToken)
	if err != nil {
		return err
	}
	if sub == "info" {
		shown := info.URL
		if shown == "" {
			shown = "(not set)"
		}
		fmt.Fprintf(c.out, "bot: @%s\nurl: %s\npending at Telegram: %d\n", a.BotUsername, shown, info.PendingCount)
		if info.LastErrorMessage != "" {
			fmt.Fprintf(c.out, "last error: %s (%s)\n", info.LastErrorMessage, time.Unix(info.LastErrorDate, 0).Format(time.DateTime))
		}
		return nil
	}
	hook, err := hookURL(name)
	if err != nil {
		return err
	}
	if info.URL != "" && info.URL != hook && !*force {
		return fmt.Errorf("this bot's webhook belongs to another service (%s); -force overrides it", info.URL)
	}
	if sub == "delete" {
		if err := c.tg.DeleteWebhook(ctx, a.BotToken); err != nil {
			return err
		}
		fmt.Fprintln(c.out, "webhook removed")
		return nil
	}
	// Queued updates may be old commands, so sending them now must be a choice.
	if info.PendingCount > 0 && info.URL != hook && *pending == "" {
		return fmt.Errorf("%d updates are waiting at Telegram; choose -pending drop or -pending keep", info.PendingCount)
	}
	if *pending != "" && *pending != "drop" && *pending != "keep" {
		return errors.New("-pending must be drop or keep")
	}
	if err := c.tg.SetWebhook(ctx, a.BotToken, hook, a.HookSecret, *pending == "drop"); err != nil {
		return err
	}
	fmt.Fprintf(c.out, "webhook: %s\ngetUpdates no longer works for @%s\n", hook, a.BotUsername)
	return nil
}

// --- events --------------------------------------------------------------------

func (c *cli) events(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("events", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	app, status, n := fs.String("app", "", ""), fs.String("status", "", ""), fs.Int("n", 20, "")
	if err := fs.Parse(args); err != nil {
		return err
	}
	list, err := c.s.Events(ctx, *app, *status, *n)
	if err != nil {
		return err
	}
	w := tabwriter.NewWriter(c.out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "RECEIVED\tID\tAPP\tSTATUS\tTRIES\tLAST ERROR")
	for _, e := range list {
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%d\t%q\n", e.ReceivedAt.Format(time.DateTime), e.ID, e.App, e.Status, e.Attempts, cut(e.LastError, 60))
	}
	return w.Flush()
}

func (c *cli) outbox(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("outbox", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	app, status, n := fs.String("app", "", ""), fs.String("status", "", ""), fs.Int("n", 20, "")
	if err := fs.Parse(args); err != nil {
		return err
	}
	list, err := c.s.Messages(ctx, *app, *status, *n)
	if err != nil {
		return err
	}
	w := tabwriter.NewWriter(c.out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "CREATED\tID\tAPP\tMETHOD\tSTATUS\tTRIES\tLAST ERROR")
	for _, m := range list {
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%d\t%q\n", m.CreatedAt.Format(time.DateTime), m.ID, m.App, m.Method, m.Status, m.Attempts, cut(m.LastError, 60))
	}
	return w.Flush()
}

func cut(s string, n int) string {
	if r := []rune(s); len(r) > n {
		return string(r[:n]) + "…"
	}
	return s
}

func (c *cli) event(ctx context.Context, id string) error {
	e, err := c.s.Event(ctx, id)
	if err != nil {
		return fmt.Errorf("event %q: %w", id, err)
	}
	var body bytes.Buffer
	if json.Indent(&body, e.Body, "", "  ") != nil {
		fmt.Fprintf(&body, "%q", e.Body)
	}
	fmt.Fprintf(c.out, "id: %s\napp: %s\nstatus: %s\nattempts: %d\nreceived: %s\ndeadline: %s\nlast error: %q\n\n%s\n",
		e.ID, e.App, e.Status, e.Attempts, e.ReceivedAt.Format(time.DateTime), e.Deadline.Format(time.DateTime), e.LastError, body.String())
	return nil
}
