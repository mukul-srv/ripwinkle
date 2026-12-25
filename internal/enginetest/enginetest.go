// Package enginetest runs a real server on a Postgres schema of its own.
package enginetest

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http/httptest"
	"net/url"
	"os"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mukul-srv/ripwinkle/internal/server"
	"github.com/mukul-srv/ripwinkle/internal/store"
	"github.com/mukul-srv/ripwinkle/internal/wake"
)

// Engine stops at the end of the test.
type Engine struct {
	URL   string // of the server
	DSN   string // of the schema
	Pool  *pgxpool.Pool
	Store *store.Store
	Bus   *wake.Bus
}

// New starts an engine without Redis, which it must not need.
func New(t *testing.T) *Engine {
	t.Helper()
	must := func(err error) {
		if err != nil {
			t.Helper()
			t.Fatal(err)
		}
	}
	ctx := context.Background()
	dsn := os.Getenv("RIPWINKLE_TEST_DSN")
	if dsn == "" {
		dsn = "postgres://ripwinkle:ripwinkle@127.0.0.1:55432/ripwinkle"
	}
	u, err := url.Parse(dsn)
	must(err)
	schema := fmt.Sprintf("ripwinkle_engine_%d", rand.Int64())
	q := u.Query()
	q.Set("search_path", schema)
	q.Set("pool_max_conns", "6")
	u.RawQuery = q.Encode()
	e := &Engine{DSN: u.String()}
	e.Pool, err = pgxpool.New(ctx, e.DSN)
	must(err)
	t.Cleanup(e.Pool.Close)
	_, err = e.Pool.Exec(ctx, "CREATE SCHEMA "+schema)
	must(err)
	t.Cleanup(func() {
		if _, err := e.Pool.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	must(store.Migrate(ctx, e.Pool))

	e.Store = store.New(e.Pool)
	e.Bus, err = wake.New("redis://127.0.0.1:1")
	must(err)
	s := server.New(e.Store, e.Bus, server.Tokens{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	running, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Go(func() { s.Run(running) })
	web := httptest.NewServer(s.Handler())
	e.URL = web.URL
	t.Cleanup(func() { cancel(); web.Close(); wg.Wait() })
	return e
}
