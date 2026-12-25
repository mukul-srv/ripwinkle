// Command stepwell runs the workflow engine.
//
//	stepwell serve   [-addr host:port] [-dsn url] [-redis url]
//	stepwell migrate [-dsn url]
//
// The flags default to STEPWELL_ADDR, STEPWELL_DSN and STEPWELL_REDIS. Tokens
// come from the environment only: STEPWELL_ADMIN_TOKEN, STEPWELL_WORKER_TOKEN
// and STEPWELL_READ_TOKEN.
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
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mukul-srv/stepwell/internal/server"
	"github.com/mukul-srv/stepwell/internal/store"
	"github.com/mukul-srv/stepwell/internal/wake"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "stepwell:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 || args[0] != "serve" && args[0] != "migrate" {
		return errors.New("usage: stepwell serve|migrate [flags]")
	}
	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	dsn := flags.String("dsn", "", "Postgres URL (STEPWELL_DSN)")
	var addr, redis *string
	if args[0] == "serve" {
		addr = flags.String("addr", "", "listen address (STEPWELL_ADDR, default 127.0.0.1:7233)")
		redis = flags.String("redis", "", "Redis URL, optional (STEPWELL_REDIS)")
	}
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	// flags default to empty so that -help never prints a password
	*dsn = cmp.Or(*dsn, os.Getenv("STEPWELL_DSN"))
	if *dsn == "" {
		return errors.New("set -dsn or STEPWELL_DSN")
	}
	config, err := pgxpool.ParseConfig(*dsn)
	if err != nil {
		return err
	}
	if !strings.Contains(*dsn, "pool_max_conns") {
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
	if args[0] == "migrate" {
		return nil
	}
	return serve(ctx, store.New(pool), cmp.Or(*addr, os.Getenv("STEPWELL_ADDR"), "127.0.0.1:7233"),
		cmp.Or(*redis, os.Getenv("STEPWELL_REDIS")))
}

func serve(ctx context.Context, st *store.Store, addr, redisURL string) error {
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
	setting, err := st.SynchronousCommit(ctx)
	if err != nil {
		return err
	}
	if setting == "off" {
		log.Warn("synchronous_commit is off: a Postgres crash can lose recorded results")
	}
	bus, err := wake.New(redisURL)
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	api := server.New(st, bus, tokens, log)
	web := &http.Server{Handler: api.Handler(), ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout: time.Minute, IdleTimeout: 2 * time.Minute}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	loops := make(chan struct{})
	go func() {
		api.Run(ctx)
		close(loops)
	}()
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
	<-loops
	return err
}
