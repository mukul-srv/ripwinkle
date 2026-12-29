// Command ripwinkle runs the workflow engine.
//
//	ripwinkle serve   [-addr host:port] [-dsn url] [-redis url] [gateway flags]
//	ripwinkle gateway [-dsn url] [-redis url] [gateway flags]
//	ripwinkle migrate [-dsn url]
//	ripwinkle vet     [packages]
//	ripwinkle bench   [-dsn url] [-runs n] [-steps n]
//	ripwinkle chaos   [-dsn url] [-redis url] [-runs n] [-shards n] [-calm]
//
// bench measures throughput, and chaos runs thousands of runs while it kills
// workers and servers and cuts Redis and Postgres, then checks that nothing was
// lost or done twice. Both use schemas of their own, which they drop.
// serve sends a trace of each run to OTEL_EXPORTER_OTLP_ENDPOINT if it is set,
// and serves Prometheus metrics at /metrics.
//
// vet reports code in Go workflow functions that can give another result in a
// replay. It needs the go command.
//
// The gateway makes the HTTP calls of workflows. It runs inside serve if there
// are allowed hosts, or alone. Its flags are -http-allow, -http-private,
// -http-secrets and -spool.
//
// The flags default to RIPWINKLE_ADDR, RIPWINKLE_DSN, RIPWINKLE_REDIS,
// RIPWINKLE_HTTP_ALLOW, RIPWINKLE_HTTP_PRIVATE, RIPWINKLE_HTTP_SECRETS and
// RIPWINKLE_SPOOL. Tokens come
// from the environment only: RIPWINKLE_ADMIN_TOKEN, RIPWINKLE_WORKER_TOKEN and
// RIPWINKLE_READ_TOKEN. RIPWINKLE_HOSTS, if set, lists the only Host headers
// that serve accepts. RIPWINKLE_RETENTION is how long serve keeps a finished or
// dismissed run: a duration of at least 1h, 720h if not set. The secrets of HTTP
// calls come from the environment too: {{secret:NAME}} is the
// value of RIPWINKLE_SECRET_NAME, sent only over https and to the hosts that
// -http-secrets binds NAME to.
package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mukul-srv/ripwinkle/internal/gateway"
	"github.com/mukul-srv/ripwinkle/internal/server"
	"github.com/mukul-srv/ripwinkle/internal/store"
	"github.com/mukul-srv/ripwinkle/internal/telemetry"
	"github.com/mukul-srv/ripwinkle/internal/vet"
	"github.com/mukul-srv/ripwinkle/internal/wake"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	context.AfterFunc(ctx, stop) // a second signal kills
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "ripwinkle:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	// an old setting that is silently ignored could be a token or an allow list
	for _, setting := range os.Environ() {
		if name, _, _ := strings.Cut(setting, "="); strings.HasPrefix(name, "STEPWELL_") {
			return fmt.Errorf("%s is an old name: rename it to RIPWINKLE_%s", name, strings.TrimPrefix(name, "STEPWELL_"))
		}
	}
	if len(args) > 0 {
		switch args[0] {
		case "vet":
			return check(ctx, args[1:])
		case "bench":
			return bench(ctx, args[1:])
		case "chaos":
			return chaos(ctx, args[1:])
		case "chaos-worker": // a process that chaos starts and kills
			return chaosWorker(ctx)
		}
	}
	if len(args) == 0 || args[0] != "serve" && args[0] != "gateway" && args[0] != "migrate" {
		return errors.New("usage: ripwinkle serve|gateway|migrate|bench|chaos [flags], or ripwinkle vet [packages]")
	}
	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	dsn := flags.String("dsn", "", "Postgres URL, or the URLs of all shards in a fixed order, "+
		"separated by spaces (RIPWINKLE_DSN)")
	var addr, redis, allow, private, secrets, spool string
	if args[0] == "serve" {
		flags.StringVar(&addr, "addr", "", "listen address (RIPWINKLE_ADDR, default 127.0.0.1:7233)")
	}
	if args[0] != "migrate" {
		flags.StringVar(&redis, "redis", "", "Redis URL, optional (RIPWINKLE_REDIS)")
		flags.StringVar(&allow, "http-allow", "", "hosts that HTTP calls may reach: host, *.host or host:port, "+
			"comma-separated (RIPWINKLE_HTTP_ALLOW)")
		flags.StringVar(&private, "http-private", "", "CIDRs of non-public addresses that HTTP calls may reach, "+
			"comma-separated (RIPWINKLE_HTTP_PRIVATE)")
		flags.StringVar(&secrets, "http-secrets", "", "NAME=host pairs that bind each secret to the hosts "+
			"that may get it, comma-separated (RIPWINKLE_HTTP_SECRETS)")
		flags.StringVar(&spool, "spool", "", "directory for HTTP results while Postgres is down; keep it across "+
			"restarts (RIPWINKLE_SPOOL, default ripwinkle-spool)")
	}
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	// flags default to empty so that -help never prints a password
	*dsn = cmp.Or(*dsn, os.Getenv("RIPWINKLE_DSN"))
	if *dsn == "" {
		return errors.New("set -dsn or RIPWINKLE_DSN")
	}
	calls, err := gateway.ParseConfig(cmp.Or(allow, os.Getenv("RIPWINKLE_HTTP_ALLOW")),
		cmp.Or(private, os.Getenv("RIPWINKLE_HTTP_PRIVATE")),
		cmp.Or(secrets, os.Getenv("RIPWINKLE_HTTP_SECRETS")),
		cmp.Or(spool, os.Getenv("RIPWINKLE_SPOOL"), "ripwinkle-spool"))
	if err != nil {
		return err
	}
	var pools []*pgxpool.Pool
	for _, one := range databases(*dsn) {
		config, err := pgxpool.ParseConfig(one)
		if err != nil {
			return err
		}
		if !strings.Contains(one, "pool_max_conns") {
			config.MaxConns = 20
		}
		pool, err := pgxpool.NewWithConfig(ctx, config)
		if err != nil {
			return err
		}
		defer pool.Close()
		// migrations only add, and servers take turns
		if err := store.Migrate(ctx, pool); err != nil {
			return err
		}
		pools = append(pools, pool)
	}
	st, err := store.Open(ctx, pools...)
	if err != nil {
		return err
	}
	redis = cmp.Or(redis, os.Getenv("RIPWINKLE_REDIS"))
	switch args[0] {
	case "migrate":
		return nil
	case "gateway":
		return runGateway(ctx, st, redis, calls)
	}
	return serve(ctx, st, cmp.Or(addr, os.Getenv("RIPWINKLE_ADDR"), "127.0.0.1:7233"), redis, calls)
}

// databases splits a list of URLs. A key=value DSN has spaces of its own, so it
// is always one database.
func databases(dsn string) []string {
	if strings.HasPrefix(strings.TrimSpace(dsn), "postgres") && strings.Contains(dsn, "://") {
		return strings.Fields(dsn)
	}
	return []string{dsn}
}

func check(ctx context.Context, packages []string) error {
	if len(packages) == 0 {
		packages = []string{"./..."}
	}
	problems, err := vet.Check(ctx, ".", packages...)
	if err != nil {
		return err
	}
	for _, p := range problems {
		fmt.Println(p)
	}
	if len(problems) > 0 {
		return fmt.Errorf("%d problems in workflow functions", len(problems))
	}
	return nil
}

func runGateway(ctx context.Context, st *store.Store, redisURL string, calls gateway.Config) error {
	bus, err := wake.New(redisURL)
	if err != nil {
		return err
	}
	g, err := gateway.New(st, bus, calls, slog.Default())
	if err != nil {
		return err
	}
	go bus.Run(ctx)
	slog.Info("gateway running", "hosts", calls.Allow)
	g.Run(ctx)
	return nil
}

// retention reads RIPWINKLE_RETENTION. Zero means that it is not set.
func retention(v string) (time.Duration, error) {
	if v == "" {
		return 0, nil
	}
	keep, err := time.ParseDuration(v)
	if err != nil || keep < time.Hour {
		return 0, fmt.Errorf("RIPWINKLE_RETENTION is %q: want a duration of at least 1h, such as 720h", v)
	}
	return keep, nil
}

func serve(ctx context.Context, st *store.Store, addr, redisURL string, calls gateway.Config) error {
	log := slog.Default()
	tokens := server.Tokens{Admin: os.Getenv("RIPWINKLE_ADMIN_TOKEN"), Worker: os.Getenv("RIPWINKLE_WORKER_TOKEN"),
		Read: os.Getenv("RIPWINKLE_READ_TOKEN")}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return err
	}
	if tokens == (server.Tokens{}) && !server.Loopback(host) {
		return errors.New("without tokens the server listens on loopback only: set RIPWINKLE_ADMIN_TOKEN")
	}
	keep, err := retention(os.Getenv("RIPWINKLE_RETENTION"))
	if err != nil {
		return err
	}
	if keep != 0 {
		st.Retention = keep // before Shards, which copies it
	}
	for _, one := range st.Shards() {
		setting, err := one.SynchronousCommit(ctx)
		if err != nil {
			return err
		}
		if setting == "off" {
			log.Warn("synchronous_commit is off: a Postgres crash can lose recorded results", "shard", one.Num())
		}
	}
	bus, err := wake.New(redisURL)
	if err != nil {
		return err
	}
	var calling *gateway.Gateway
	if len(calls.Allow) > 0 {
		if calling, err = gateway.New(st, bus, calls, log); err != nil {
			return err
		}
	} else {
		log.Info("no allowed hosts: HTTP calls wait for another gateway")
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	api := server.New(st, bus, tokens, log)
	if calling != nil {
		api.GatewayMetrics = calling.Metrics
	}
	if hosts := os.Getenv("RIPWINKLE_HOSTS"); hosts != "" {
		api.Hosts = strings.Split(hosts, ",")
	}
	api.Traces = telemetry.NewExporter(os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"))
	web := &http.Server{Handler: api.Handler(), ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout: time.Minute, IdleTimeout: 2 * time.Minute}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var loops sync.WaitGroup
	loops.Go(func() { api.Run(ctx) })
	if calling != nil {
		loops.Go(func() { calling.Run(ctx) })
	}
	failed := make(chan error, 1)
	go func() { failed <- web.Serve(listener) }()
	log.Info("listening", "addr", listener.Addr().String())
	select {
	case err = <-failed:
		cancel()
	case <-ctx.Done():
		grace, done := context.WithTimeout(context.Background(), 10*time.Second)
		defer done()
		err = web.Shutdown(grace)
	}
	loops.Wait()
	return err
}
