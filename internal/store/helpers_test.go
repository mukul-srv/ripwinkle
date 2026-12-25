package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	dsn     = "postgres://ripwinkle:ripwinkle@127.0.0.1:55432/ripwinkle"
	schemas atomic.Int64
	// limits open stores, to stay under the server's connection limit
	slots = make(chan struct{}, 5)
	ctx   = context.Background()
)

func TestMain(m *testing.M) {
	if v := os.Getenv("RIPWINKLE_TEST_DSN"); v != "" {
		dsn = v
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err == nil {
		err = pool.Ping(ctx)
		pool.Close()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "Postgres is required:", err)
		os.Exit(1)
	}
	os.Exit(m.Run())
}

// newStore returns a store on its own schema, dropped when the test ends.
func newStore(t *testing.T) *Store {
	t.Helper()
	slots <- struct{}{}
	t.Cleanup(func() { <-slots })
	return New(newDatabase(t, 16))
}

// newDatabase returns a pool on a new schema, dropped when the test ends.
func newDatabase(t *testing.T, conns int32) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(dsn)
	must(t, err)
	schema := fmt.Sprintf("ripwinkle_test_%d_%d", time.Now().UnixNano(), schemas.Add(1))
	cfg.MaxConns = conns
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	cfg.ConnConfig.RuntimeParams["synchronous_commit"] = "off" // speed only
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	must(t, err)
	t.Cleanup(pool.Close)
	_, err = pool.Exec(ctx, "CREATE SCHEMA "+schema)
	must(t, err)
	t.Cleanup(func() {
		if _, err := pool.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	must(t, Migrate(ctx, pool))
	return pool
}

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func wantErr(t testing.TB, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("error = %v, want %v", got, want)
	}
}

func js(s string) json.RawMessage { return json.RawMessage(s) }

func create(t testing.TB, s *Store, n NewRun) *Run {
	t.Helper()
	if n.Workflow == "" {
		n.Workflow = "wf"
	}
	r, _, err := s.CreateRun(ctx, n)
	must(t, err)
	return r
}

func claim(t testing.TB, s *Store, workflow string, max int) []Task {
	t.Helper()
	tasks, err := s.Claim(ctx, ClaimParams{WorkerID: "w", Workflows: []string{workflow}, Max: max})
	must(t, err)
	return tasks
}

func claimOne(t testing.TB, s *Store) Task {
	t.Helper()
	tasks := claim(t, s, "wf", 1)
	if len(tasks) != 1 {
		t.Fatalf("claimed %d runs, want 1", len(tasks))
	}
	return tasks[0]
}

// running creates a run and claims it. Nothing else may be claimable.
func running(t testing.TB, s *Store) Task {
	t.Helper()
	create(t, s, NewRun{})
	return claimOne(t, s)
}

func get(t testing.TB, s *Store, id string) *Run {
	t.Helper()
	r, err := s.GetRun(ctx, id)
	must(t, err)
	return r
}

func status(t testing.TB, s *Store, id, want string) *Run {
	t.Helper()
	r := get(t, s, id)
	if r.Status != want {
		t.Fatalf("status = %s, want %s", r.Status, want)
	}
	return r
}

func sql(t testing.TB, s *Store, query string, args ...any) {
	t.Helper()
	_, err := s.pool.Exec(ctx, query, args...)
	must(t, err)
}

func expire(t testing.TB, s *Store, id string) {
	t.Helper()
	sql(t, s, `UPDATE runs SET lease_until = now() - interval '1 second' WHERE id = $1`, id)
}

func overdue(t testing.TB, s *Store, id string) {
	t.Helper()
	sql(t, s, `UPDATE runs SET deadline_at = now() - interval '1 second' WHERE id = $1`, id)
}

func appendEv(s *Store, task Task, seq int, typ, name, data string) (*Event, error) {
	evs, err := s.AppendEvents(ctx, task.Run.ID, task.Epoch, []NewEvent{{seq, typ, name, js(data), ""}})
	if err != nil {
		return nil, err
	}
	return evs[0], nil
}

func add(t testing.TB, s *Store, task Task, seq int, typ, name, data string) *Event {
	t.Helper()
	e, err := appendEv(s, task, seq, typ, name, data)
	must(t, err)
	return e
}

func finish(s *Store, id string, epoch int64, status string, output, errData json.RawMessage) error {
	_, err := s.Finish(ctx, id, epoch, Result{Status: status, Output: output, Error: errData})
	return err
}

func cancel(s *Store, id string) error {
	_, err := s.Cancel(ctx, id, false)
	return err
}

func retry(s *Store, id string) error { return s.Retry(ctx, id, 0) }

// history is the live history as "seq:type" strings.
func history(t testing.TB, s *Store, id string) string {
	t.Helper()
	evs, err := s.LiveHistory(ctx, id)
	must(t, err)
	return summary(evs)
}

func summary(evs []*Event) string {
	out := []string{}
	for _, e := range evs {
		if e.Seq == nil {
			out = append(out, e.Type)
			continue
		}
		out = append(out, fmt.Sprintf("%d:%s", *e.Seq, e.Type))
	}
	return fmt.Sprint(out)
}

func equal[T comparable](t testing.TB, got, want T) {
	t.Helper()
	if got != want {
		t.Fatalf("got %v, want %v", got, want)
	}
}
