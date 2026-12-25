package main

import (
	"context"
	"net"
	"net/http"
	"net/url"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// The server is killed while a message to the other shard waits, and again after
// it arrived but before the sender knows.
func TestServerKilledAroundDelivery(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	w := newWorld(t, false)
	u, err := url.Parse(w.dsn)
	must(t, err)
	q := u.Query()
	second := q.Get("search_path") + "_b"
	q.Set("search_path", second)
	u.RawQuery = q.Encode()
	w.sql("CREATE SCHEMA " + second)
	t.Cleanup(func() { w.sql("DROP SCHEMA " + second + " CASCADE") })
	far, err := pgxpool.New(ctx, u.String())
	must(t, err)
	t.Cleanup(far.Close)

	l, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	addr := l.Addr().String()
	l.Close()
	api := "http://" + addr
	serve := func() *process {
		p := spawn(t, "cli", w.env(w.dsn+" "+u.String()), "serve", "-addr", addr)
		eventually(t, "the server", func() bool {
			res, err := http.Get(api + "/readyz")
			if err != nil {
				return false
			}
			res.Body.Close()
			return res.StatusCode == 200
		})
		return p
	}
	hold := func(pool *pgxpool.Pool, lock string) pgx.Tx {
		tx, err := pool.Begin(ctx)
		must(t, err)
		_, err = tx.Exec(ctx, "LOCK TABLE "+lock)
		must(t, err)
		return tx
	}
	children := func() (n int) {
		must(t, far.QueryRow(ctx, `SELECT count(*) FROM runs`).Scan(&n))
		return n
	}

	server := serve()
	_, err = post(api, "/v1/runs", obj{"workflow": "parent"})
	must(t, err)
	parent, err := claim(api, "parent")
	must(t, err)

	arrive := hold(far, "runs IN EXCLUSIVE MODE")
	must(t, parent.call(api, "children", obj{"seq": 0, "name": "child", "fp": "f",
		"run": obj{"workflow": "child", "queue": "far"}}))
	must(t, parent.call(api, "suspend", obj{}))
	server.kill()
	must(t, arrive.Rollback(ctx))
	if n := children(); n != 0 {
		t.Fatalf("%d children before the delivery", n)
	}

	acknowledge := hold(w.pool, "outbox IN SHARE MODE")
	server = serve()
	eventually(t, "the child", func() bool { return children() == 1 })
	server.kill()
	must(t, acknowledge.Rollback(ctx))
	eventually(t, "the end of the killed transaction", func() bool {
		return w.count(`SELECT count(*) FROM pg_locks WHERE relation = 'outbox'::regclass AND NOT granted`) == 0
	})
	if n := w.count(`SELECT count(*) FROM outbox`); n != 1 {
		t.Fatalf("%d messages after the kill, want the one that is not acknowledged", n)
	}

	serve()
	eventually(t, "the acknowledgement", func() bool { return w.count(`SELECT count(*) FROM outbox`) == 0 })
	if n := children(); n != 1 {
		t.Fatalf("%d children, want 1", n)
	}
	out, err := post(api, "/v1/worker/claim", obj{"worker_id": "w", "queue": "far", "workflows": []string{"child"},
		"max": 1, "wait_ms": 20000})
	must(t, err)
	got := out["tasks"].([]any)[0].(obj)
	child := task{got["run"].(obj)["id"].(string), got["epoch"].(float64), nil}
	must(t, child.call(api, "finish", obj{"status": "succeeded", "output": 7}))
	parent, err = claim(api, "parent")
	must(t, err)
	if done := parent.last("child_done"); done == nil || done["data"].(obj)["result"] != 7.0 {
		t.Fatalf("child_done = %v", done)
	}
}
