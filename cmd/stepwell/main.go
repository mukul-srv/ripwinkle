// Command stepwell runs the workflow engine.
//
//	stepwell serve   [-addr host:port] [-dsn url] [-redis url] [gateway flags]
//	stepwell gateway [-dsn url] [-redis url] [gateway flags]
//	stepwell migrate [-dsn url]
//	stepwell vet     [packages]
//	stepwell bench   [-dsn url] [-runs n] [-steps n]
//	stepwell chaos   [-dsn url] [-redis url] [-runs n] [-shards n] [-calm]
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
// The flags default to STEPWELL_ADDR, STEPWELL_DSN, STEPWELL_REDIS,
// STEPWELL_HTTP_ALLOW, STEPWELL_HTTP_PRIVATE, STEPWELL_HTTP_SECRETS and
// STEPWELL_SPOOL. Tokens come
// from the environment only: STEPWELL_ADMIN_TOKEN, STEPWELL_WORKER_TOKEN and
// STEPWELL_READ_TOKEN. STEPWELL_HOSTS, if set, lists the only Host headers
// that serve accepts. So do the secrets of HTTP calls: {{secret:NAME}} is the
// value of STEPWELL_SECRET_NAME, sent only over https and to the hosts that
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

	"github.com/mukul-srv/stepwell/internal/gateway"
	"github.com/mukul-srv/stepwell/internal/server"
	"github.com/mukul-srv/stepwell/internal/store"
	"github.com/mukul-srv/stepwell/internal/telemetry"
	"github.com/mukul-srv/stepwell/internal/vet"
	"github.com/mukul-srv/stepwell/internal/wake"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	context.AfterFunc(ctx, stop) // a second signal kills
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "stepwell:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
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
		return errors.New("usage: stepwell serve|gateway|migrate|bench|chaos [flags], or stepwell vet [packages]")
	}
	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	dsn := flags.String("dsn", "", "Postgres URL, or the URLs of all shards in a fixed order, "+
		"separated by spaces (STEPWELL_DSN)")
	var addr, redis, allow, private, secrets, spool string
	if args[0] == "serve" {
		flags.StringVar(&addr, "addr", "", "listen address (STEPWELL_ADDR, default 127.0.0.1:7233)")
	}
	if args[0] != "migrate" {
		flags.StringVar(&redis, "redis", "", "Redis URL, optional (STEPWELL_REDIS)")
		flags.StringVar(&allow, "http-allow", "", "hosts that HTTP calls may reach: host, *.host or host:port, "+
			"comma-separated (STEPWELL_HTTP_ALLOW)")
		flags.StringVar(&private, "http-private", "", "CIDRs of non-public addresses that HTTP calls may reach, "+
			"comma-separated (STEPWELL_HTTP_PRIVATE)")
		flags.StringVar(&secrets, "http-secrets", "", "NAME=host pairs that bind each secret to the hosts "+
			"that may get it, comma-separated (STEPWELL_HTTP_SECRETS)")
		flags.StringVar(&spool, "spool", "", "directory for HTTP results while Postgres is down; keep it across "+
			"restarts (STEPWELL_SPOOL, default stepwell-spool)")
	}
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	// flags default to empty so that -help never prints a password
	*dsn = cmp.Or(*dsn, os.Getenv("STEPWELL_DSN"))
	if *dsn == "" {
		return errors.New("set -dsn or STEPWELL_DSN")
	}
	calls, err := gateway.ParseConfig(cmp.Or(allow, os.Getenv("STEPWELL_HTTP_ALLOW")),
		cmp.Or(private, os.Getenv("STEPWELL_HTTP_PRIVATE")),
		cmp.Or(secrets, os.Getenv("STEPWELL_HTTP_SECRETS")),
		cmp.Or(spool, os.Getenv("STEPWELL_SPOOL"), "stepwell-spool"))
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
	redis = cmp.Or(redis, os.Getenv("STEPWELL_REDIS"))
	switch args[0] {
	case "migrate":
		return nil
	case "gateway":
		return runGateway(ctx, st, redis, calls)
	}
	return serve(ctx, st, cmp.Or(addr, os.Getenv("STEPWELL_ADDR"), "127.0.0.1:7233"), redis, calls)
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

func serve(ctx context.Context, st *store.Store, addr, redisURL string, calls gateway.Config) error {
	log := slog.Default()
	tokens := server.Tokens{Admin: os.Getenv("STEPWELL_ADMIN_TOKEN"), Worker: os.Getenv("STEPWELL_WORKER_TOKEN"),
		Read: os.Getenv("STEPWELL_READ_TOKEN")}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return err
	}
	if tokens == (server.Tokens{}) && !server.Loopback(host) {
		return errors.New("without tokens the server listens on loopback only: set STEPWELL_ADMIN_TOKEN")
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
	if hosts := os.Getenv("STEPWELL_HOSTS"); hosts != "" {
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
