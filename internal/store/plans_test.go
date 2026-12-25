package store

import (
	"fmt"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// TestPlans checks the query plans of the read side on many runs, and times
// migration 004 on them:
//
//	RIPWINKLE_PLANS=1000000 go test ./internal/store -run '^TestPlans$' -v -timeout 60m
func TestPlans(t *testing.T) {
	n, _ := strconv.Atoi(os.Getenv("RIPWINKLE_PLANS"))
	if n <= 0 {
		t.Skip("set RIPWINKLE_PLANS to a number of runs")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	must(t, err)
	schema := fmt.Sprintf("ripwinkle_plans_%d", time.Now().UnixNano())
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	cfg.ConnConfig.RuntimeParams["synchronous_commit"] = "off" // the seed only
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	must(t, err)
	defer pool.Close()
	exec := func(sql string, args ...any) {
		t.Helper()
		_, err := pool.Exec(ctx, sql, args...)
		must(t, err)
	}
	exec("CREATE SCHEMA " + schema)
	defer exec("DROP SCHEMA " + schema + " CASCADE")

	// the schema as it was before 004, so that 004 finds the runs
	exec("CREATE TABLE schema_version (version int PRIMARY KEY)")
	files, err := migrations.ReadDir("migrations")
	must(t, err)
	for i, f := range files[:3] {
		sql, err := migrations.ReadFile("migrations/" + f.Name())
		must(t, err)
		exec(string(sql))
		exec("INSERT INTO schema_version VALUES ($1)", i+1)
	}
	seed := time.Now()
	for _, sql := range seedSQL {
		exec(strings.ReplaceAll(sql, ":n", strconv.Itoa(n)))
	}
	t.Logf("seeded %d runs in %s", n, time.Since(seed).Round(time.Second))
	exec("VACUUM ANALYZE")

	migrate := time.Now()
	must(t, Migrate(ctx, pool))
	t.Logf("MIGRATION 004 on %d runs: %s", n, time.Since(migrate).Round(time.Millisecond))
	exec("UPDATE runs SET dismissed_at = now() WHERE status = 'dead' AND num % 2 = 0")
	exec("VACUUM ANALYZE")

	var waiting, parent string
	must(t, pool.QueryRow(ctx, "SELECT id FROM runs WHERE waiting_for IS NOT NULL LIMIT 1").Scan(&waiting))
	must(t, pool.QueryRow(ctx, "SELECT parent_id FROM runs WHERE parent_id IS NOT NULL LIMIT 1").Scan(&parent))

	var summary []string
	took := regexp.MustCompile(`Execution Time: ([0-9.]+) ms`)
	explain := func(name, sql string, args ...any) {
		t.Helper()
		var plan []string
		for range 2 { // the second run reads a warm cache
			rows, err := pool.Query(ctx, "EXPLAIN (ANALYZE, BUFFERS) "+sql, args...)
			must(t, err)
			plan, err = pgx.CollectRows(rows, pgx.RowTo[string])
			must(t, err)
		}
		text := strings.Join(plan, "\n")
		t.Logf("%s\n%s", name, text)
		summary = append(summary, fmt.Sprintf("%10s ms  %s", took.FindStringSubmatch(text)[1], name))
	}
	list := func(name string, f RunFilter, before int) {
		t.Helper()
		f.Summary = true
		query, args := f.query()
		explain("list "+name, query, append(slices.Clone(args), before, 51)...)
	}
	yes, no := true, false
	hour, old := time.Now().Add(-time.Hour), time.Now().Add(-29*24*time.Hour)
	list("all", RunFilter{}, 0)
	list("all, deep page", RunFilter{}, n/10)
	for _, s := range []string{"queued", "running", "waiting", "succeeded", "dead", "cancelled", "blocked", "continued", "dead,blocked"} {
		list("status="+s, RunFilter{Status: s}, 0)
	}
	list("workflow", RunFilter{Workflow: "wf1"}, 0)
	list("workflow with no runs", RunFilter{Workflow: "none"}, 0)
	list("queue", RunFilter{Queue: "q1"}, 0)
	list("queue with no runs", RunFilter{Queue: "none"}, 0)
	list("queue+status", RunFilter{Queue: "q1", Status: "dead"}, 0)
	list("worker", RunFilter{Worker: "w1"}, 0)
	list("worker with no runs", RunFilter{Worker: "none"}, 0)
	list("parent", RunFilter{Parent: parent}, 0)
	list("concurrency_key", RunFilter{ConcurrencyKey: "c1"}, 0)
	list("idempotency_key", RunFilter{IdempotencyKey: "k5"}, 0)
	list("waiting_for=*", RunFilter{WaitingFor: "*"}, 0)
	list("waiting_for=name", RunFilter{WaitingFor: "approve"}, 0)
	list("waiting_for with no runs", RunFilter{WaitingFor: "none"}, 0)
	list("created_after", RunFilter{CreatedAfter: hour}, 0)
	list("created_after with no runs", RunFilter{CreatedAfter: time.Now().Add(time.Hour)}, 0)
	list("created_before", RunFilter{CreatedBefore: old}, 0)
	list("created in one old hour", RunFilter{CreatedAfter: old, CreatedBefore: old.Add(time.Hour)}, 0)
	list("dismissed=false", RunFilter{Dismissed: &no}, 0)
	list("dismissed=true", RunFilter{Dismissed: &yes}, 0)
	list("needs action", RunFilter{Status: "dead,blocked", Dismissed: &no}, 0)

	explain("overview: counts", countsQuery)
	explain("overview: signal waits", signalWaitsQuery)
	queues := []string{}
	for i := range 20 {
		queues = append(queues, "q"+strconv.Itoa(i))
	}
	explain("overview: oldest due", oldestDueQuery, queues)
	explain("overview: unserved", unservedQuery)
	explain("overview: ended", endedQuery)
	explain("overview: outbox", outboxQuery)
	explain("workers", workersQuery)
	explain("signals of a run", signalsQuery, waiting, 0, 20)
	// last, as they change the data: one prune batch and its cascades
	explain("prune", pruneQuery, (7 * 24 * time.Hour).Milliseconds(), pruneBatch)
	explain("delete 100 runs", `DELETE FROM runs WHERE id IN (SELECT id FROM runs WHERE status = 'succeeded' LIMIT 100)`)

	t.Log("SUMMARY\n" + strings.Join(summary, "\n"))
}

// seedSQL makes :n runs spread over 30 days: 88% succeeded, 3% continued, 3%
// waiting (half of them for a signal), 2% each cancelled and dead, 1.5% queued,
// 0.3% running, 0.2% blocked, on 20 queues and 50 workflows.
var seedSQL = []string{
	`INSERT INTO queues (name, shard) SELECT 'q' || i, 0 FROM generate_series(0, 19) i`,
	`INSERT INTO runs (id, workflow, queue, status, input, output, error, run_at, sort_at, lease_until, worker_id,
		max_crashes, idempotency_key, concurrency_key, parent_id, parent_seq, created_at, finished_at)
	SELECT md5(i::text)::uuid::text, 'wf' || h % 50, 'q' || (h / 50) % 20, status,
		json_build_object('order', i, 'note', repeat('x', 150)),
		CASE WHEN status = 'succeeded' THEN '{"ok":true}'::json END,
		CASE WHEN status IN ('dead','blocked') THEN '{"message":"card declined"}'::json END,
		CASE WHEN status = 'waiting' AND i % 2 = 0 THEN 'infinity' WHEN status = 'waiting' OR i % 10 = 0 AND status = 'queued'
			THEN now() + interval '1 day' ELSE at END, at,
		CASE WHEN status = 'running' THEN now() + interval '1 hour' END,
		CASE WHEN status <> 'queued' THEN 'w' || h % 200 END,
		5, 'k' || i, CASE WHEN h % 10 < 3 THEN 'c' || h % 1000 END,
		CASE WHEN i % 10 = 1 THEN md5((i - 1)::text)::uuid::text END, CASE WHEN i % 10 = 1 THEN 0 END,
		at, CASE WHEN status IN ('succeeded','continued','cancelled','dead') THEN at + interval '1 second' END
	FROM (SELECT i, (hashint4(i) & 2147483647) AS h, now() - (:n - i) * (interval '30 days' / :n) AS at,
		CASE WHEN r < 880 THEN 'succeeded' WHEN r < 910 THEN 'continued' WHEN r < 940 THEN 'waiting'
			WHEN r < 960 THEN 'cancelled' WHEN r < 980 THEN 'dead' WHEN r < 995 THEN 'queued'
			WHEN r < 998 THEN 'running' ELSE 'blocked' END AS status
		FROM (SELECT i, (hashint4(-i) & 2147483647) % 1000 AS r FROM generate_series(1, :n) i) g) g
	ORDER BY i`,
	`INSERT INTO events (run_id, epoch, seq, type, name, data)
	SELECT r.id, 1, e.seq, e.type, e.name, '{"result":"ok"}' FROM runs r CROSS JOIN (VALUES
		(NULL::int, 'run_claimed', ''), (0, 'step_completed', 'charge'), (NULL, 'run_finished', '')) e (seq, type, name)
	WHERE r.status <> 'waiting'`,
	`INSERT INTO events (run_id, epoch, seq, type, name, data)
	SELECT id, 1, 0, 'signal_waiting', CASE WHEN num % 4 = 0 THEN 'approve' ELSE 'paid' END, '{}'
	FROM runs WHERE status = 'waiting' AND run_at = 'infinity'`,
	`INSERT INTO signals (run_id, name, payload, consumed_at, consumed_seq)
	SELECT id, 'go', '{"ok":true}', now(), 0 FROM runs WHERE num % 10 = 0`,
	// queue q19 has no worker; the others stay seen for as long as this runs
	`INSERT INTO workers (id, queue, workflows, last_seen_at)
	SELECT 'w' || i, 'q' || i % 19, ARRAY(SELECT 'wf' || w FROM generate_series(0, 49) w), now() + interval '1 hour'
	FROM generate_series(0, 199) i`,
	`INSERT INTO outbox (shard, run_id, kind, data) SELECT 1, i::text, 'done', '{}' FROM generate_series(1, 100) i`,
}
