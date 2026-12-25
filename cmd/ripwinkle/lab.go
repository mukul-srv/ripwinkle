package main

import (
	"cmp"
	"context"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/url"
	"os"

	"github.com/jackc/pgx/v5/pgxpool"
)

// What bench and chaos share.

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func labDSN(flag string) string {
	return cmp.Or(flag, os.Getenv("RIPWINKLE_DSN"), "postgres://ripwinkle:ripwinkle@127.0.0.1:55432/ripwinkle") // NOSONAR: the local development database
}

// scratch makes n schemas in the database and returns a URL for each.
func scratch(ctx context.Context, dsn string, n int) (dsns []string, drop func(), err error) {
	u, err := url.Parse(dsn)
	if err != nil || u.Host == "" {
		return nil, nil, fmt.Errorf("-dsn must be a postgres:// URL")
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, nil, err
	}
	var schemas []string
	drop = func() {
		for _, s := range schemas {
			if _, err := pool.Exec(context.Background(), "DROP SCHEMA "+s+" CASCADE"); err != nil {
				fmt.Fprintln(os.Stderr, "ripwinkle: drop schema:", err)
			}
		}
		pool.Close()
	}
	name := fmt.Sprintf("ripwinkle_lab_%d", rand.Int64())
	for i := range n {
		schema := fmt.Sprintf("%s_%d", name, i)
		if _, err := pool.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
			drop()
			return nil, nil, err
		}
		schemas = append(schemas, schema)
		q := u.Query()
		q.Set("search_path", schema)
		q.Set("pool_max_conns", "20")
		one := *u
		one.RawQuery = q.Encode()
		dsns = append(dsns, one.String())
	}
	return dsns, drop, nil
}
