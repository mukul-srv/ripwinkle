package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/mukul-srv/ripwinkle/internal/gateway"
	"github.com/mukul-srv/ripwinkle/internal/store"
	"github.com/mukul-srv/ripwinkle/internal/telemetry"
	"github.com/mukul-srv/ripwinkle/internal/wake"
)

var (
	dsn      = "postgres://ripwinkle:ripwinkle@127.0.0.1:55432/ripwinkle"
	redisUp  = "redis://127.0.0.1:56379"
	schemas  atomic.Int64
	slots    = make(chan struct{}, 4) // of open stores: the server limits connections
	redisOff = "redis://127.0.0.1:1"  // nothing listens there
)

func TestMain(m *testing.M) {
	if v := os.Getenv("RIPWINKLE_TEST_DSN"); v != "" {
		dsn = v
	}
	if v := os.Getenv("RIPWINKLE_TEST_REDIS"); v != "" {
		redisUp = v
	}
	opts, err := redis.ParseURL(redisUp)
	if err == nil {
		c := redis.NewClient(opts)
		err = c.Ping(context.Background()).Err()
		c.Close()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "Redis is required:", err)
		os.Exit(1)
	}
	redis.SetLogger(quiet{}) // the down mode would fill the output
	os.Exit(m.Run())
}

type quiet struct{}

func (quiet) Printf(context.Context, string, ...any) {}

// bothRedis runs a test with Redis up and with Redis down.
func bothRedis(t *testing.T, test func(t *testing.T, redisURL string)) {
	for name, url := range map[string]string{"redis_up": redisUp, "redis_down": redisOff} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			test(t, url)
		})
	}
}

func newStore(t *testing.T) *store.Store {
	t.Helper()
	slots <- struct{}{}
	t.Cleanup(func() { <-slots })
	ctx := context.Background()
	cfg, err := pgxpool.ParseConfig(dsn)
	must(t, err)
	schema := fmt.Sprintf("ripwinkle_test_%d_%d", time.Now().UnixNano(), schemas.Add(1))
	cfg.MaxConns = 10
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
	must(t, store.Migrate(ctx, pool))
	return store.New(pool)
}

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// api is a running server and a client for it.
type api struct {
	t     *testing.T
	url   string
	token string
}

func start(t *testing.T, st *store.Store, redisURL string, tokens Tokens) api {
	t.Helper()
	bus, err := wake.New(redisURL)
	must(t, err)
	s := New(st, bus, tokens, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		s.Run(ctx)
		close(done)
	}()
	web := httptest.NewServer(s.Handler())
	t.Cleanup(func() {
		cancel()
		web.Close()
		<-done
	})
	return api{t: t, url: web.URL}
}

type obj = map[string]any

type response struct {
	status int
	header http.Header
	body   obj
}

func (a api) send(method, path string, body any, header map[string]string) response {
	a.t.Helper()
	var raw []byte
	switch b := body.(type) {
	case nil:
	case string:
		raw = []byte(b)
	default:
		var err error
		raw, err = json.Marshal(b)
		must(a.t, err)
	}
	req, err := http.NewRequest(method, a.url+path, bytes.NewReader(raw))
	must(a.t, err)
	req.Header.Set("Ripwinkle-Protocol", "1")
	req.Header.Set("Content-Type", "application/json")
	if a.token != "" {
		req.Header.Set("Authorization", "Bearer "+a.token)
	}
	for k, v := range header {
		if k == "Host" {
			req.Host = v
		}
		req.Header.Set(k, v)
	}
	res, err := http.DefaultClient.Do(req)
	must(a.t, err)
	defer res.Body.Close()
	out := response{status: res.StatusCode, header: res.Header}
	must(a.t, json.NewDecoder(res.Body).Decode(&out.body))
	return out
}

// do sends a request and requires the status.
func (a api) do(want int, method, path string, body any) obj {
	a.t.Helper()
	res := a.send(method, path, body, nil)
	if res.status != want {
		a.t.Fatalf("%s %s: %d %v, want %d", method, path, res.status, res.body, want)
	}
	return res.body
}

// fails requires an error response.
func (a api) fails(status int, code, method, path string, body any) {
	a.t.Helper()
	e, _ := a.do(status, method, path, body)["error"].(obj)
	if e["code"] != code {
		a.t.Fatalf("%s %s: error %v, want %s", method, path, e, code)
	}
}

type claimed struct {
	id     string
	epoch  float64
	events []any
	next   string
	run    obj
}

func (a api) claim(queue, workflow string, waitMS int) []claimed {
	a.t.Helper()
	body := a.do(200, "POST", "/v1/worker/claim",
		obj{"worker_id": "w-" + queue, "queue": queue, "workflows": []string{workflow}, "max": 10, "wait_ms": waitMS})
	out := []claimed{}
	for _, v := range body["tasks"].([]any) {
		t := v.(obj)
		run := t["run"].(obj)
		next, _ := t["next"].(string)
		out = append(out, claimed{run["id"].(string), t["epoch"].(float64), t["events"].([]any), next, run})
	}
	return out
}

func (a api) claimOne(workflow string) claimed {
	a.t.Helper()
	tasks := a.claim("default", workflow, 5000)
	if len(tasks) != 1 {
		a.t.Fatalf("claimed %d runs, want 1", len(tasks))
	}
	return tasks[0]
}

func (a api) create(body obj) string {
	a.t.Helper()
	return a.do(201, "POST", "/v1/runs", body)["id"].(string)
}

func (a api) worker(c claimed, call string, body obj) obj {
	a.t.Helper()
	body["epoch"] = c.epoch
	return a.do(200, "POST", "/v1/worker/runs/"+c.id+"/"+call, body)
}

func (a api) step(c claimed, seq int, typ, name string, data obj) {
	a.t.Helper()
	a.worker(c, "events", obj{"events": []obj{{"seq": seq, "type": typ, "name": name, "data": data}}})
}

func (a api) status(id, want string) obj {
	a.t.Helper()
	run := a.do(200, "GET", "/v1/runs/"+id, nil)
	if run["status"] != want {
		a.t.Fatalf("status = %v, want %s", run["status"], want)
	}
	return run
}

// eventually waits for a background loop.
func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(15 * time.Second); !ok(); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("timed out waiting for " + what)
		}
	}
}

func TestLifecycle(t *testing.T) {
	bothRedis(t, func(t *testing.T, redisURL string) {
		st := newStore(t)
		a, b := start(t, st, redisURL, Tokens{}), start(t, st, redisURL, Tokens{})

		// a waiting claim on one server sees a run created on the other
		got := make(chan []claimed)
		go func() { got <- b.claim("default", "wf", 10000) }()
		time.Sleep(300 * time.Millisecond)
		before := time.Now()
		req := obj{"workflow": "wf", "input": obj{"n": 1}, "idempotency_key": "k"}
		id := a.create(req)
		tasks := <-got
		if len(tasks) != 1 || tasks[0].id != id || time.Since(before) > 3*time.Second {
			t.Fatalf("claim: %v after %v", tasks, time.Since(before))
		}
		c := tasks[0]
		a.do(200, "POST", "/v1/runs", req)
		req["input"] = obj{"n": 2}
		a.fails(409, "idempotency_conflict", "POST", "/v1/runs", req)

		a.step(c, 0, "step_completed", "a", obj{"result": "<ok>"})
		a.step(c, 1, "sleep_started", "nap", obj{"delay_ms": 200})
		a.fails(400, "invalid", "POST", "/v1/worker/runs/"+id+"/events",
			obj{"epoch": c.epoch, "events": []obj{{"type": "marker"}}})
		a.worker(c, "suspend", obj{"wake_at": time.Now().Add(200 * time.Millisecond)})
		c = a.claimOne("wf") // at its wake time
		if len(c.events) != 3 {
			t.Fatalf("events: %v", c.events)
		}
		a.fails(409, "stale_lease", "POST", "/v1/worker/runs/"+id+"/release", obj{"epoch": c.epoch - 1})
		a.worker(c, "release", obj{})
		c = a.claimOne("wf")
		a.worker(c, "finish", obj{"status": "succeeded", "output": 7})
		if run := a.status(id, "succeeded"); run["output"] != 7.0 || run["history_len"] != 3.0 {
			t.Fatal(run)
		}
		if evs := a.do(200, "GET", "/v1/runs/"+id+"/events?after=0", nil)["events"].([]any); len(evs) < 5 {
			t.Fatal(evs)
		}
		if runs := a.do(200, "GET", "/v1/runs?status=succeeded&limit=1", nil)["runs"].([]any); len(runs) != 1 {
			t.Fatal(runs)
		}
		if w := a.do(200, "GET", "/v1/workers", nil)["workers"].([]any); len(w) != 1 {
			t.Fatal(w)
		}
		if tasks := a.claim("default", "wf", 100); len(tasks) != 0 {
			t.Fatal(tasks)
		}
		a.do(200, "GET", "/readyz", nil)
		a.fails(404, "not_found", "GET", "/v1/runs/nope", nil)
		a.fails(404, "not_found", "GET", "/v1/nope", nil)
	})
}

func TestClientActions(t *testing.T) {
	bothRedis(t, func(t *testing.T, redisURL string) {
		a := start(t, newStore(t), redisURL, Tokens{})

		// signal wakes a waiting run
		id := a.create(obj{"workflow": "wf"})
		c := a.claimOne("wf")
		a.step(c, 0, "signal_waiting", "go", obj{})
		a.worker(c, "suspend", obj{})
		a.do(200, "POST", "/v1/runs/"+id+"/signals", obj{"name": "go", "payload": 1, "idempotency_key": "s"})
		c = a.claimOne("wf")
		if last := c.events[len(c.events)-1].(obj); last["type"] != "signal_received" {
			t.Fatal(c.events)
		}

		// children, on the parent's queue
		child := a.worker(c, "children", obj{"seq": 1, "name": "kid", "fp": "f", "run": obj{"workflow": "kid"}})
		a.worker(c, "suspend", obj{})
		k := a.claimOne("kid")
		a.worker(k, "finish", obj{"status": "succeeded", "output": 2})
		c = a.claimOne("wf")
		if last := c.events[len(c.events)-1].(obj); last["type"] != "child_done" || k.id != child["id"] {
			t.Fatal(c.events)
		}

		// cancel: heartbeat says unwind; a run without its lease is lost
		a.do(200, "POST", "/v1/runs/"+id+"/cancel", nil)
		beat := a.do(200, "POST", "/v1/worker/heartbeat", obj{"worker_id": "w-default",
			"leases": []obj{{"run_id": id, "epoch": c.epoch}, {"run_id": k.id, "epoch": k.epoch}}})
		if u := beat["unwind"].([]any); len(u) != 1 || len(beat["lost"].([]any)) != 1 {
			t.Fatal(beat)
		}
		a.worker(c, "events", obj{"events": []obj{{"type": "unwind_started"}}})
		a.worker(c, "finish", obj{"status": "cancelled"})
		a.status(id, "cancelled")
		a.fails(409, "invalid_state", "POST", "/v1/runs/"+id+"/retry", nil)

		// fork
		fork := a.do(201, "POST", "/v1/runs/"+id+"/fork", obj{"from_seq": 1})
		f := a.claimOne("wf")
		if f.id != fork["id"] || len(f.events) != 1 {
			t.Fatal(f)
		}
		a.worker(f, "finish", obj{"status": "dead", "error": obj{"code": "boom"}})
		a.do(200, "POST", "/v1/runs/"+f.id+"/retry", nil)
		f = a.claimOne("wf")

		// continue as new; signals to the old ID follow
		next := a.worker(f, "finish", obj{"status": "continued", "input": 5})["next"].(obj)
		n := a.claimOne("wf")
		a.step(n, 0, "signal_waiting", "again", obj{})
		a.worker(n, "suspend", obj{})
		a.do(200, "POST", "/v1/runs/"+f.id+"/signals", obj{"name": "again"})
		if n.id != next["id"] || a.claimOne("wf").id != n.id {
			t.Fatal("chain")
		}

		// compensated and deadline_passed
		id = a.create(obj{"workflow": "saga", "deadline_ms": 60000})
		c = a.claimOne("saga")
		a.step(c, 0, "step_intent", "pay", obj{"undo": true})
		a.worker(c, "events", obj{"events": []obj{{"type": "unwind_started"}}})
		a.worker(c, "finish", obj{"status": "dead"})
		a.fails(409, "compensated", "POST", "/v1/runs/"+id+"/retry", nil)
		id = a.create(obj{"workflow": "late", "deadline_ms": 200})
		eventually(t, "the deadline", func() bool {
			return a.do(200, "GET", "/v1/runs/"+id, nil)["status"] == "dead"
		})
		a.fails(409, "deadline_passed", "POST", "/v1/runs/"+id+"/retry", nil)
		a.do(200, "POST", "/v1/runs/"+id+"/retry", obj{"deadline_ms": 60000})

		// queue depth
		a.do(200, "PUT", "/v1/queues/small", obj{"max_depth": 1})
		a.create(obj{"workflow": "wf", "queue": "small"})
		res := a.send("POST", "/v1/runs", obj{"workflow": "wf", "queue": "small"}, nil)
		if res.status != 429 || res.header.Get("Retry-After") == "" {
			t.Fatal(res)
		}
		if q := a.do(200, "GET", "/v1/queues", nil)["queues"].([]any); len(q) < 2 {
			t.Fatal(q)
		}

		// limits
		a.fails(413, "too_large", "POST", "/v1/runs", `{"workflow":"wf","input":"`+strings.Repeat("x", MaxBody)+`"}`)
		a.fails(413, "too_large", "POST", "/v1/runs", obj{"workflow": "wf", "input": strings.Repeat("x", store.MaxPayload)})
		a.fails(400, "invalid", "POST", "/v1/runs", "{")
		a.fails(400, "invalid", "POST", "/v1/runs", obj{"workflow": "a\x00b"})
		a.fails(400, "invalid", "PUT", "/v1/schedules/x", obj{"cron": "no", "workflow": "wf", "overlap": "skip"})
	})
}

func TestHistoryPages(t *testing.T) {
	bothRedis(t, func(t *testing.T, redisURL string) {
		a := start(t, newStore(t), redisURL, Tokens{})
		id := a.create(obj{"workflow": "wf"})
		c := a.claimOne("wf")
		for seq := range 6 {
			a.step(c, seq, "step_completed", "a", obj{"result": strings.Repeat("x", 1<<20-100)})
		}
		a.worker(c, "release", obj{})
		c = a.claimOne("wf")
		if c.next == "" || len(c.events) >= 6 {
			t.Fatalf("%d events, next %q", len(c.events), c.next)
		}
		page := a.do(200, "GET", fmt.Sprintf("/v1/worker/runs/%s/history?epoch=%.0f&cursor=%s", id, c.epoch, c.next), nil)
		if len(c.events)+len(page["events"].([]any)) != 6 || page["next"] != "" {
			t.Fatal("pages do not add up")
		}
	})
}

// Two schedules and an expired lease, all left to the background loops.
func TestLoops(t *testing.T) {
	bothRedis(t, func(t *testing.T, redisURL string) {
		st := newStore(t)
		st.Lease = time.Second
		a := start(t, st, redisURL, Tokens{})

		id := a.create(obj{"workflow": "wf"})
		first := a.claimOne("wf")
		second := a.claimOne("wf") // no heartbeat: reaped and claimed again
		if second.id != id || second.epoch <= first.epoch {
			t.Fatal(second)
		}
		a.fails(409, "stale_lease", "POST", "/v1/worker/runs/"+id+"/finish",
			obj{"epoch": first.epoch, "status": "succeeded"})

		for _, overlap := range []string{"skip", "allow"} {
			a.do(200, "PUT", "/v1/schedules/"+overlap,
				obj{"cron": "@every 1s", "workflow": "cron-" + overlap, "overlap": overlap})
		}
		count := func(workflow string) int {
			return len(a.do(200, "GET", "/v1/runs?workflow="+workflow, nil)["runs"].([]any))
		}
		eventually(t, "two runs of the overlapping schedule", func() bool { return count("cron-allow") >= 2 })
		if n := count("cron-skip"); n != 1 {
			t.Fatalf("overlap skip made %d runs", n)
		}
		if s := a.do(200, "GET", "/v1/schedules", nil)["schedules"].([]any); len(s) != 2 {
			t.Fatal(s)
		}
		a.do(200, "DELETE", "/v1/schedules/skip", nil)
		a.fails(404, "not_found", "DELETE", "/v1/schedules/skip", nil)
	})
}

func TestStream(t *testing.T) {
	bothRedis(t, func(t *testing.T, redisURL string) {
		st := newStore(t)
		a, b := start(t, st, redisURL, Tokens{}), start(t, st, redisURL, Tokens{})
		other := b
		if redisURL == redisOff {
			other = a // without Redis a stream sees only its own server
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, "GET", other.url+"/v1/stream", nil)
		must(t, err)
		req.Header.Set("Ripwinkle-Protocol", "1")
		res, err := http.DefaultClient.Do(req)
		must(t, err)
		defer res.Body.Close()
		lines := bufio.NewScanner(res.Body)
		lines.Scan()                       // connected
		time.Sleep(500 * time.Millisecond) // for the Redis subscription
		id := a.create(obj{"workflow": "wf"})
		for lines.Scan() {
			if strings.Contains(lines.Text(), id) {
				return
			}
		}
		t.Fatal("no event:", lines.Err())
	})
}

func TestAuth(t *testing.T) {
	st := newStore(t)
	open := start(t, st, "", Tokens{})
	for want, header := range map[int]map[string]string{
		403: {"Host": "evil.example:7233"},
		415: {"Content-Type": "text/plain"},
		400: {"Ripwinkle-Protocol": "2"},
		201: {"Host": "localhost:7233"},
	} {
		if res := open.send("POST", "/v1/runs", obj{"workflow": "wf"}, header); res.status != want {
			t.Errorf("%v: %d %v, want %d", header, res.status, res.body, want)
		}
	}

	a := start(t, st, "", Tokens{Admin: "A", Worker: "W", Read: "R"})
	as := func(token string) api { c := a; c.token = token; return c }
	claim := obj{"worker_id": "w", "workflows": []string{"wf"}, "max": 1}
	as("").fails(401, "unauthorized", "GET", "/v1/runs", nil)
	as("nope").fails(401, "unauthorized", "GET", "/v1/runs", nil)
	as("R").do(200, "GET", "/v1/runs", nil)
	as("R").fails(403, "forbidden", "POST", "/v1/runs", obj{"workflow": "wf"})
	as("R").fails(403, "forbidden", "POST", "/v1/worker/claim", claim)
	as("W").do(201, "POST", "/v1/runs", obj{"workflow": "wf"})
	as("W").do(200, "POST", "/v1/worker/claim", claim)
	as("W").fails(403, "forbidden", "GET", "/v1/runs", nil)
	as("W").fails(403, "forbidden", "PUT", "/v1/queues/q", obj{})
	as("A").do(200, "PUT", "/v1/queues/q", obj{})
	as("A").do(200, "POST", "/v1/worker/claim", claim)
	as("").do(200, "GET", "/healthz", nil)
}

func TestAllowedHosts(t *testing.T) {
	s := &Server{tokens: Tokens{Admin: "t"}, Hosts: []string{"localhost", " ::1"}}
	h := s.Handler()
	for host, want := range map[string]int{"localhost:7233": 200, "[::1]:7233": 200, "LOCALHOST": 200, "evil.example:7233": 403} {
		r := httptest.NewRequest("GET", "/healthz", nil)
		r.Host = host
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want {
			t.Errorf("Host %s: %d, want %d", host, w.Code, want)
		}
	}
}

func TestTracesKeepTheirPlace(t *testing.T) {
	st := newStore(t)
	ctx := context.Background()
	var answer, got atomic.Int64
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		got.Add(1)
		w.WriteHeader(int(answer.Load()))
	}))
	defer collector.Close()
	s := &Server{store: st, log: slog.New(slog.NewTextHandler(io.Discard, nil)), Traces: telemetry.NewExporter(collector.URL)}
	pass := s.traces(st)
	must(t, pass(ctx)) // notes where to start
	// more than one batch of ended runs
	for range store.EndedBatch + 1 {
		run, _, err := st.CreateRun(ctx, store.NewRun{Workflow: "wf"})
		must(t, err)
		_, err = st.Cancel(ctx, run.ID, false)
		must(t, err)
		_, err = st.Claim(ctx, store.ClaimParams{WorkerID: "w", Workflows: []string{"wf"}, Max: 1})
		must(t, err)
	}
	time.Sleep(2100 * time.Millisecond) // Ended holds back the newest

	answer.Store(503)
	if pass(ctx) == nil || got.Load() != 1 {
		t.Fatalf("a failed export: %d requests", got.Load())
	}
	answer.Store(400) // dropped, and all batches in one pass
	must(t, pass(ctx))
	must(t, pass(ctx))
	if n := got.Load(); n != store.EndedBatch+2 {
		t.Fatalf("%d requests, want %d", n, store.EndedBatch+2)
	}
}

func TestDismiss(t *testing.T) {
	a := start(t, newStore(t), redisOff, Tokens{})
	a.fails(404, "not_found", "POST", "/v1/runs/00000000-0000-0000-0000-000000000000/dismiss", nil)
	id := a.create(obj{"workflow": "wf"})
	a.fails(409, "invalid_state", "POST", "/v1/runs/"+id+"/dismiss", nil)
	a.worker(a.claimOne("wf"), "finish", obj{"status": "dead"})
	if run := a.do(200, "POST", "/v1/runs/"+id+"/dismiss", nil); run["status"] != "dead" || run["dismissed_at"] == nil {
		t.Fatal(run)
	}
	if run := a.do(200, "POST", "/v1/runs/"+id+"/retry", nil); run["dismissed_at"] != nil {
		t.Fatal(run)
	}
}

func TestPausedScheduleStaysPausedAcrossRestart(t *testing.T) {
	st := newStore(t)
	sc := obj{"cron": "@every 1s", "workflow": "wf", "overlap": "allow"}
	paused := func(a api, want bool) {
		t.Helper()
		if list := a.do(200, "GET", "/v1/schedules", nil)["schedules"].([]any); list[0].(obj)["paused"] != want {
			t.Fatal(list)
		}
	}
	t.Run("first server", func(t *testing.T) {
		a := start(t, st, redisOff, Tokens{})
		sc["paused"] = true
		a.do(200, "PUT", "/v1/schedules/n", sc)
		paused(a, true)
	})
	a := start(t, st, redisOff, Tokens{})
	delete(sc, "paused")
	a.do(200, "PUT", "/v1/schedules/n", sc)
	paused(a, true)
	time.Sleep(2500 * time.Millisecond) // two times of the schedule
	if runs := a.do(200, "GET", "/v1/runs", nil)["runs"].([]any); len(runs) != 0 {
		t.Fatal("a paused schedule fired", runs)
	}
	sc["paused"] = false
	a.do(200, "PUT", "/v1/schedules/n", sc)
	paused(a, false)
	eventually(t, "the resumed schedule fires", func() bool {
		return len(a.do(200, "GET", "/v1/runs", nil)["runs"].([]any)) > 0
	})
}

func TestAdminWritesAreLogged(t *testing.T) {
	bus, err := wake.New(redisOff)
	must(t, err)
	var log bytes.Buffer
	tokens := Tokens{Admin: "SECRET-A", Worker: "SECRET-W", Read: "SECRET-R"}
	web := httptest.NewServer(New(newStore(t), bus, tokens, slog.New(slog.NewJSONHandler(&log, nil))).Handler())
	as := func(token string) api { return api{t: t, url: web.URL, token: token} }

	// neither a read nor the start of a run is an admin write
	id := as(tokens.Admin).create(obj{"workflow": "wf"})
	as(tokens.Read).do(200, "GET", "/v1/queues", nil)

	as(tokens.Admin).do(200, "POST", "/v1/runs/"+id+"/signals", obj{"name": "go", "payload": "SECRET-P"})
	as(tokens.Read).do(403, "POST", "/v1/runs/"+id+"/cancel", nil)
	as("SECRET-nope").do(401, "DELETE", "/v1/schedules/nightly", nil)
	as(tokens.Admin).do(400, "PUT", "/v1/queues/q", `{"SECRET-B`)
	web.Close() // waits for the handlers

	if strings.Contains(log.String(), "SECRET") {
		t.Fatal("a token or a body is in the log", log.String())
	}
	var got []string
	for line := range strings.Lines(log.String()) {
		var l obj
		must(t, json.Unmarshal([]byte(line), &l))
		if l["msg"] != "admin write" || l["remote"] == "" {
			t.Fatal(line)
		}
		got = append(got, fmt.Sprint(l["route"], " ", l["target"], " ", l["status"]))
	}
	want := []string{
		"POST /v1/runs/{id}/signals " + id + " 200",
		"POST /v1/runs/{id}/cancel " + id + " 403",
		"DELETE /v1/schedules/{name} nightly 401",
		"PUT /v1/queues/{name} q 400",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("log = %q, want %q", got, want)
	}
}

func TestQueueGaugesAndSampleAlerts(t *testing.T) {
	st := newStore(t)
	a := start(t, st, redisOff, Tokens{})
	metrics := func() string {
		t.Helper()
		res, err := http.Get(a.url + "/metrics")
		must(t, err)
		defer res.Body.Close()
		text, err := io.ReadAll(res.Body)
		must(t, err)
		return string(text)
	}
	gauge := func(name, queue string) float64 {
		t.Helper()
		_, rest, ok := strings.Cut(metrics(), "\n"+name+`{queue="`+queue+`"} `)
		if !ok {
			t.Fatalf("no %s of %s in %s", name, queue, metrics())
		}
		value, _, _ := strings.Cut(rest, "\n")
		n, err := strconv.ParseFloat(value, 64)
		must(t, err)
		return n
	}
	check := func(queue string, workers float64, waiting bool) {
		t.Helper()
		if w, s := gauge("ripwinkle_workers", queue), gauge("ripwinkle_oldest_due_seconds", queue); w != workers || (s > 0) != waiting {
			t.Fatalf("%s: %v workers, oldest due %v s", queue, w, s)
		}
	}

	a.create(obj{"workflow": "wf"})
	time.Sleep(20 * time.Millisecond)
	check("default", 0, true)
	a.claim("idle", "wf", 0) // a worker on a queue without runs
	check("idle", 1, false)

	// every metric that the sample alerts use exists
	alerts, err := os.ReadFile("../../examples/prometheus-alerts.yml")
	must(t, err)
	names := regexp.MustCompile(`ripwinkle_[a-z_]+`).FindAllString(string(alerts), -1)
	if len(names) == 0 {
		t.Fatal("no metric in the alerts")
	}
	config, err := gateway.ParseConfig("api.example.com", "", "", t.TempDir())
	must(t, err)
	g, err := gateway.New(st, nil, config, slog.Default())
	must(t, err)
	s := New(st, nil, Tokens{}, slog.Default())
	defer s.stop()
	s.GatewayMetrics = g.Metrics
	res := httptest.NewRecorder()
	s.Handler().ServeHTTP(res, httptest.NewRequest("GET", a.url+"/metrics", nil))
	if res.Code != http.StatusOK {
		t.Fatalf("metrics: %d %s", res.Code, res.Body.String())
	}
	text := res.Body.String()
	for _, name := range names {
		if !strings.Contains(text, "\n"+name+"{") && !strings.Contains(text, "\n"+name+" ") {
			t.Error("no metric", name)
		}
	}

	a.claimOne("wf")
	check("default", 1, false)
}
