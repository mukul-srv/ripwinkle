package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mukul-srv/ripwinkle/internal/store"
)

const (
	chaosQueue   = "chaos"
	limitedQueue = "chaos-limited"
	maxRunning   = 20
	maxPerKey    = 3
	chaosServers = 2
	chaosWorkers = 4
)

// The kinds of the runs, by their number.
func isShip(n int) bool    { return n%4 == 1 }                // one step, on the limited queue
func hasChild(n int) bool  { return !isShip(n) && n%5 == 0 }  // ships in a child run
func fails(n int) bool     { return !isShip(n) && n%10 == 7 } // a saga that ends in an error
func cancels(n int) bool   { return !isShip(n) && n%25 == 13 }
func shipKey(n int) string { return "k" + strconv.Itoa(n%5) }

func expected(n int) string {
	switch {
	case isShip(n):
		return fmt.Sprintf(`"shipped-%d"`, n)
	case hasChild(n):
		return fmt.Sprintf(`"order-%d shipped-%d"`, n, n)
	}
	return fmt.Sprintf(`"order-%d"`, n)
}

// effects is the service that the steps call. It honours the idempotency key and
// never goes down.
type effects struct {
	mu   sync.Mutex
	done map[int]map[string]map[string]bool // run number, step, keys
}

func (e *effects) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	n, err := strconv.Atoi(q.Get("n"))
	if err != nil {
		http.Error(w, "n", http.StatusBadRequest)
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.done == nil {
		e.done = map[int]map[string]map[string]bool{}
	}
	if e.done[n] == nil {
		e.done[n] = map[string]map[string]bool{}
	}
	if e.done[n][q.Get("step")] == nil {
		e.done[n][q.Get("step")] = map[string]bool{}
	}
	e.done[n][q.Get("step")][q.Get("key")] = true
}

// node is a child process that is started again when it dies.
type node struct {
	mu      sync.Mutex
	cmd     *exec.Cmd
	exited  chan struct{}
	start   func() *exec.Cmd
	stopped bool // stays dead until revive
}

func (n *node) ensure() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return nil
	}
	if n.cmd != nil {
		select {
		case <-n.exited:
		default:
			return nil
		}
	}
	cmd, exited := n.start(), make(chan struct{})
	if err := cmd.Start(); err != nil {
		return err
	}
	n.cmd, n.exited = cmd, exited
	go func() { _ = cmd.Wait(); close(exited) }()
	return nil
}

func (n *node) kill(stay bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.stopped = stay
	if n.cmd != nil {
		_ = n.cmd.Process.Kill()
		<-n.exited
	}
}

func (n *node) revive() {
	n.mu.Lock()
	n.stopped = false
	n.mu.Unlock()
}

type lab struct {
	pools   []*pgxpool.Pool // direct, not through the proxies
	urls    []string        // of the servers
	effects *effects

	mu       sync.Mutex
	accepted map[string]int // run number by ID
	peak     int            // most runs seen on the limited queue at once
	peakKey  int
	samples  int
	probes   int
	bad      []string
}

func (l *lab) violation(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.bad = append(l.bad, fmt.Sprintf(format, args...))
}

// call makes one API request, to any server.
func (l *lab) call(ctx context.Context, path string, body any) (int, []byte, error) {
	raw, err := json.Marshal(body)
	if err != nil {
		return 0, nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "POST", l.urls[rand.IntN(len(l.urls))]+path, bytes.NewReader(raw))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Ripwinkle-Protocol", "1")
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer res.Body.Close()
	out, err := io.ReadAll(res.Body)
	return res.StatusCode, out, err
}

// accept starts run n, again until a server accepts it.
func (l *lab) accept(ctx context.Context, n int) {
	body := map[string]any{"workflow": "order", "queue": chaosQueue, "input": n, "idempotency_key": strconv.Itoa(n)}
	if isShip(n) {
		body["workflow"], body["queue"], body["concurrency_key"] = "ship", limitedQueue, shipKey(n)
	}
	for ctx.Err() == nil {
		status, out, err := l.call(ctx, "/v1/runs", body)
		var run struct{ ID string }
		if err == nil && (status == 200 || status == 201) && json.Unmarshal(out, &run) == nil {
			l.mu.Lock()
			l.accepted[run.ID] = n
			l.mu.Unlock()
			if cancels(n) {
				time.Sleep(rand.N(2 * time.Second))
				for ctx.Err() == nil {
					status, _, err := l.call(ctx, "/v1/runs/"+run.ID+"/cancel", map[string]any{})
					if err == nil && (status == 200 || status == 409) { // 409: it has ended
						return
					}
					time.Sleep(200 * time.Millisecond)
				}
			}
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// watch samples the live leases for I5 and writes like a zombie for I3.
func (l *lab) watch(ctx context.Context) {
	for ctx.Err() == nil {
		time.Sleep(50 * time.Millisecond)
		for _, pool := range l.pools {
			var all, key int
			err := pool.QueryRow(ctx, `SELECT coalesce(sum(c), 0), coalesce(max(c), 0) FROM (
				SELECT count(*) AS c FROM runs WHERE queue = $1 AND status = 'running'
				AND lease_until > clock_timestamp() GROUP BY concurrency_key) k`, limitedQueue).Scan(&all, &key)
			if err != nil {
				continue
			}
			l.mu.Lock()
			l.peak, l.peakKey = max(l.peak, all), max(l.peakKey, key)
			l.samples++
			l.mu.Unlock()

			var id string
			var epoch int64
			if pool.QueryRow(ctx, `SELECT id, epoch FROM runs WHERE status = 'running' AND epoch > 1
				ORDER BY random() LIMIT 1`).Scan(&id, &epoch) != nil {
				continue
			}
			status, out, err := l.call(ctx, "/v1/worker/runs/"+id+"/finish",
				map[string]any{"epoch": epoch - 1, "status": "succeeded", "output": "zombie"})
			if err != nil || status == http.StatusServiceUnavailable {
				continue
			}
			l.mu.Lock()
			l.probes++
			l.mu.Unlock()
			if status != http.StatusConflict {
				l.violation("I3: a write with an old epoch got %d %s", status, out)
			}
		}
	}
}

func chaos(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("chaos", flag.ContinueOnError)
	dsnFlag := flags.String("dsn", "", "Postgres URL (RIPWINKLE_DSN); the shards are schemas in it")
	redisFlag := flags.String("redis", "redis://127.0.0.1:56379", "Redis URL")
	runs := flags.Int("runs", 3000, "runs to start")
	shards := flags.Int("shards", 1, "1 or 2")
	calm := flags.Bool("calm", false, "no faults, to check the lab itself")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *runs < 1 || *shards < 1 || *shards > 2 {
		return errors.New("-runs must be at least 1, and -shards 1 or 2")
	}
	began := time.Now()
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	logs, err := os.MkdirTemp("", "ripwinkle-chaos-")
	if err != nil {
		return err
	}
	dsns, drop, err := scratch(ctx, labDSN(*dsnFlag), *shards)
	if err != nil {
		return err
	}
	defer drop()
	l := &lab{effects: &effects{}, accepted: map[string]int{}}
	for _, dsn := range dsns {
		pool, err := pgxpool.New(ctx, dsn)
		if err != nil {
			return err
		}
		defer pool.Close()
		if err := store.Migrate(ctx, pool); err != nil {
			return err
		}
		l.pools = append(l.pools, pool)
	}
	// the database of the workflow author, for TxStep
	for _, sql := range []string{`CREATE TABLE booked (n int)`, effectsSchema} {
		if _, err := l.pools[0].Exec(ctx, sql); err != nil {
			return err
		}
	}
	st, err := store.Open(ctx, l.pools...)
	if err != nil {
		return err
	}
	running, perKey := maxRunning, maxPerKey
	for _, q := range []store.Queue{{Name: chaosQueue}, {Name: limitedQueue, MaxRunning: &running, MaxRunningPerKey: &perKey}} {
		if err := st.SetQueue(ctx, q); err != nil {
			return err
		}
	}

	pgURL, err := url.Parse(dsns[0])
	if err != nil {
		return err
	}
	postgres, err := newCutProxy(pgURL.Host)
	if err != nil {
		return err
	}
	defer postgres.close()
	redisURL, err := url.Parse(*redisFlag)
	if err != nil {
		return err
	}
	if !*calm {
		// the engine works without Redis, so nothing else would notice
		c, err := net.DialTimeout("tcp", redisURL.Host, 5*time.Second)
		if err != nil {
			return fmt.Errorf("Redis is needed for the Redis faults: %w", err)
		}
		c.Close()
	}
	redis, err := newCutProxy(redisURL.Host)
	if err != nil {
		return err
	}
	defer redis.close()
	redisURL.Host = redis.addr()
	var cutDSNs []string
	for _, dsn := range dsns {
		u, err := url.Parse(dsn)
		if err != nil {
			return err
		}
		u.Host = postgres.addr()
		cutDSNs = append(cutDSNs, u.String())
	}

	target, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	web := &http.Server{Handler: l.effects}
	go func() { _ = web.Serve(target) }()
	defer web.Close()

	command := func(name string, env []string, args ...string) func() *exec.Cmd {
		return func() *exec.Cmd {
			cmd := exec.Command(exe, args...)
			cmd.Env = append(os.Environ(), env...)
			// the last process of each name keeps its log
			if f, err := os.Create(filepath.Join(logs, name+".log")); err == nil {
				cmd.Stdout, cmd.Stderr = f, f
			}
			return cmd
		}
	}
	var servers, workers []*node
	defer func() {
		for _, n := range slices.Concat(servers, workers) {
			n.kill(true)
		}
	}()
	for i := range chaosServers {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return err
		}
		addr := listener.Addr().String()
		listener.Close()
		l.urls = append(l.urls, "http://"+addr) // NOSONAR: loopback
		servers = append(servers, &node{start: command("server"+strconv.Itoa(i), []string{
			"RIPWINKLE_DSN=" + strings.Join(cutDSNs, " "), "RIPWINKLE_REDIS=" + redisURL.String(),
			"RIPWINKLE_ADMIN_TOKEN=", "RIPWINKLE_WORKER_TOKEN=", "RIPWINKLE_READ_TOKEN=", "RIPWINKLE_HTTP_ALLOW=",
		}, "serve", "-addr", addr)})
	}
	for i := range chaosWorkers {
		workers = append(workers, &node{start: command("worker"+strconv.Itoa(i), []string{
			"RIPWINKLE_CHAOS_URL=" + l.urls[i%chaosServers], "RIPWINKLE_CHAOS_TARGET=http://" + target.Addr().String(),
			"RIPWINKLE_CHAOS_DSN=" + cutDSNs[0],
		}, "chaos-worker")})
	}
	ensure := func() error {
		for _, n := range slices.Concat(servers, workers) {
			if err := n.ensure(); err != nil {
				return err
			}
		}
		return nil
	}
	if err := ensure(); err != nil {
		return err
	}

	work, stop := context.WithTimeout(ctx, 4*time.Minute)
	defer stop()
	var starting, watching sync.WaitGroup
	watched, unwatch := context.WithCancel(work)
	defer unwatch()
	watching.Go(func() { l.watch(watched) })
	// spread out, so that runs are under way when each fault comes
	spread := 35 * time.Second
	if *calm {
		spread = 0
	}
	starting.Go(func() {
		slots := make(chan struct{}, 64)
		for n := range *runs {
			time.Sleep(time.Until(began.Add(spread * time.Duration(n) / time.Duration(*runs))))
			slots <- struct{}{}
			starting.Go(func() {
				defer func() { <-slots }()
				l.accept(work, n)
			})
		}
	})

	if !*calm {
		if err := faults(work, servers, workers, postgres, redis, ensure); err != nil {
			return err
		}
	}
	fmt.Println("all faults over; waiting for the runs to end")
	starting.Wait()
	for {
		if err := ensure(); err != nil {
			return err
		}
		left, err := l.left(work)
		if err == nil && left == 0 {
			break
		}
		if work.Err() != nil {
			l.violation("I1: %d runs or messages are left after 4 minutes (%v)", left, err)
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	unwatch()
	watching.Wait()
	// the checks have their own time, also if the runs used all of it
	check, done := context.WithTimeout(ctx, time.Minute)
	defer done()
	total, err := l.verify(check, *runs)
	if err != nil {
		return err
	}
	if l.probes == 0 {
		l.violation("I3: no write with an old epoch was tried")
	}
	if !*calm && redis.answered.Load() == 0 {
		l.violation("no traffic went through Redis, so its faults tested nothing")
	}
	fmt.Printf("%d accepted, %d runs on %d shards, %d old-epoch writes refused, limited queue peaked at %d/%d and %d/%d per key, %s\n",
		len(l.accepted), total, *shards, l.probes, l.peak, maxRunning, l.peakKey, maxPerKey, time.Since(began).Round(time.Second))
	if len(l.bad) > 0 {
		for _, v := range l.bad[:min(len(l.bad), 20)] {
			fmt.Println(v)
		}
		return fmt.Errorf("%d invariant violations; process logs are in %s", len(l.bad), logs)
	}
	_ = os.RemoveAll(logs)
	fmt.Println("I1 I2 I3 I4 I5 I6 I8 I9 hold")
	return nil
}

// faults kills processes and cuts connections for 40 s, then leaves all up.
func faults(ctx context.Context, servers, workers []*node, postgres, redis *cutProxy, ensure func() error) error {
	type fault struct {
		at   float64 // seconds
		what string
		do   func()
	}
	plan := []fault{
		// longer than the 10 s after which the reapers call it an outage
		{3, "cut Postgres", postgres.cut}, {15, "Postgres is back", postgres.heal},
		{17, "cut Redis", redis.cut},
		{19, "kill server 0", func() { servers[0].kill(true) }}, {22, "server 0 is back", servers[0].revive},
		{23, "kill server 1", func() { servers[1].kill(true) }}, {26, "server 1 is back", servers[1].revive},
		{27, "Redis is back", redis.heal},
		{28, "cut Postgres", postgres.cut}, {31, "Postgres is back", postgres.heal},
		{33, "kill all servers", func() { servers[0].kill(true); servers[1].kill(true) }},
		{36, "servers are back", func() { servers[0].revive(); servers[1].revive() }},
	}
	for at := 1.5; at < 40; at += 2.5 {
		plan = append(plan, fault{at, "kill a worker", func() { workers[rand.IntN(len(workers))].kill(false) }})
	}
	plan = append(plan, fault{40, "", func() {}})
	slices.SortStableFunc(plan, func(a, b fault) int { return int((a.at - b.at) * 1000) })
	began := time.Now()
	for _, f := range plan {
		for time.Since(began).Seconds() < f.at {
			if err := ensure(); err != nil {
				return err
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(100 * time.Millisecond):
			}
		}
		if f.what != "" {
			fmt.Printf("%5.1fs %s\n", time.Since(began).Seconds(), f.what)
		}
		f.do()
	}
	return ensure()
}

// left counts the unfinished runs and the messages between shards.
func (l *lab) left(ctx context.Context) (n int, err error) {
	for _, pool := range l.pools {
		var one int
		if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM runs
			WHERE status IN ('queued','running','waiting')) + (SELECT count(*) FROM outbox)`).Scan(&one); err != nil {
			return 0, err
		}
		n += one
	}
	return n, nil
}

// verify checks what the runs left behind.
func (l *lab) verify(ctx context.Context, want int) (total int, err error) {
	l.mu.Lock()
	accepted := l.accepted
	l.mu.Unlock()
	if len(accepted) != want {
		l.violation("I1: %d of %d runs were accepted", len(accepted), want)
	}
	if l.peak > maxRunning || l.peakKey > maxPerKey || l.samples == 0 {
		l.violation("I5: %d live leases and %d for one key in %d samples", l.peak, l.peakKey, l.samples)
	}
	type row struct {
		ID, Status, Workflow, Input, Output, Code string
	}
	seen := map[string]bool{}
	ended := map[int]string{} // status of the run that was started, by number
	booked := map[int]int{}
	for _, pool := range l.pools {
		rows, err := pool.Query(ctx, `SELECT id, status, workflow, input::text, coalesce(output::text, ''),
			coalesce(error->>'code', '') FROM runs`)
		if err != nil {
			return 0, err
		}
		found, err := pgx.CollectRows(rows, pgx.RowToStructByPos[row])
		if err != nil {
			return 0, err
		}
		for _, r := range found {
			total++
			n, err := strconv.Atoi(r.Input)
			if err != nil {
				return 0, err
			}
			top, isTop := accepted[r.ID]
			if isTop {
				seen[r.ID] = true
				ended[top] = r.Status
			}
			switch {
			case r.Status != "succeeded" && r.Status != "dead" && r.Status != "cancelled":
				l.violation("I1: run %d (%s) is %s", n, r.ID, r.Status)
			case r.Code == "max_crashes":
				l.violation("I9: run %d (%s) used up its crashes", n, r.ID)
			case r.Status == "dead" && !(r.Workflow == "order" && fails(n)):
				l.violation("I9: run %d (%s, %s) is dead: %s", n, r.ID, r.Workflow, r.Code)
			case r.Status == "cancelled" && !cancels(n):
				l.violation("I4: run %d (%s) is cancelled", n, r.ID)
			case r.Status == "succeeded" && isTop && fails(n) && !cancels(n):
				l.violation("I4: run %d (%s) succeeded and should have failed", n, r.ID)
			case r.Status == "succeeded":
				want := expected(n)
				if r.Workflow == "ship" {
					want = fmt.Sprintf(`"shipped-%d"`, n)
				}
				if r.Output != want {
					l.violation("I4: run %d (%s) has output %s, want %s", n, r.ID, r.Output, want)
				}
			}
		}
		for sql, invariant := range map[string]string{
			`SELECT run_id || ' position ' || seq FROM events WHERE type IN ('step_completed','step_failed','marker',
				'sleep_done','signal_received','signal_timeout','child_done','http_done')
				GROUP BY run_id, seq HAVING count(*) > 1`: "I2: two results",
			`SELECT DISTINCT run_id FROM (SELECT run_id, epoch, max(epoch) OVER (PARTITION BY run_id ORDER BY id) AS top
				FROM events) e WHERE epoch < top`: "I3: an event of an old epoch",
		} {
			rows, err := pool.Query(ctx, sql)
			if err != nil {
				return 0, err
			}
			bad, err := pgx.CollectRows(rows, pgx.RowTo[string])
			if err != nil {
				return 0, err
			}
			for _, b := range bad {
				l.violation("%s: %s", invariant, b)
			}
		}
	}
	for id, n := range accepted {
		if !seen[id] {
			l.violation("I1: run %d (%s) is gone", n, id)
		}
	}
	rows, err := l.pools[0].Query(ctx, `SELECT n, count(*) FROM booked GROUP BY n`)
	if err != nil {
		return 0, err
	}
	var n, count int
	if _, err := pgx.ForEachRow(rows, []any{&n, &count}, func() error { booked[n] = count; return nil }); err != nil {
		return 0, err
	}

	l.effects.mu.Lock()
	defer l.effects.mu.Unlock()
	for n, status := range ended {
		done := l.effects.done[n]
		for step, keys := range done {
			if len(keys) != 1 {
				l.violation("I6: step %s of run %d happened %d times", step, n, len(keys))
			}
		}
		if booked[n] > 1 {
			l.violation("I6: the TxStep of run %d happened %d times", n, booked[n])
		}
		if status == "succeeded" {
			need := []string{"reserve", "charge"}
			if isShip(n) {
				need = []string{"ship"}
			} else if booked[n] != 1 {
				l.violation("I6: run %d succeeded with %d bookings", n, booked[n])
			}
			if hasChild(n) {
				need = append(need, "ship")
			}
			for _, step := range need {
				if len(done[step]) == 0 {
					l.violation("I4: run %d succeeded without step %s", n, step)
				}
			}
			continue
		}
		for _, step := range []string{"reserve", "charge"} {
			if len(done[step]) > 0 && len(done["undo-"+step]) == 0 {
				l.violation("I8: run %d is %s and step %s was not undone", n, status, step)
			}
		}
	}
	return total, nil
}
