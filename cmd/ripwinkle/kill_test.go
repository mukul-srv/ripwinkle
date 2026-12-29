package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// These tests kill real processes: this test binary, started again as the CLI
// or as a worker.
func TestMain(m *testing.M) {
	switch os.Getenv("RIPWINKLE_TEST_ROLE") {
	case "cli":
		main()
		os.Exit(0)
	case "worker":
		if err := work(os.Args[1], os.Args[2]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

type obj = map[string]any

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func eventually(t testing.TB, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(30 * time.Second); !ok(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("timed out waiting for " + what)
		}
	}
}

// process is a child process. Its output shows when the test fails.
type process struct {
	*exec.Cmd
	mu  sync.Mutex
	out bytes.Buffer
}

func (p *process) Write(b []byte) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.out.Write(b)
}

func (p *process) output() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.out.String()
}

func (p *process) kill() {
	_ = p.Process.Kill() // TerminateProcess or SIGKILL: nothing can clean up
	_ = p.Wait()
}

func spawn(t *testing.T, role string, env []string, args ...string) *process {
	t.Helper()
	p := &process{Cmd: exec.Command(os.Args[0], args...)}
	p.Env = append(append(os.Environ(), "RIPWINKLE_TEST_ROLE="+role), env...)
	p.Stdout, p.Stderr = p, p
	must(t, p.Start())
	t.Cleanup(func() {
		p.kill()
		if t.Failed() {
			t.Logf("%s %v:\n%s", role, args, p.output())
		}
	})
	return p
}

// world is a database, a server and a target that counts requests.
type world struct {
	t      *testing.T
	pool   *pgxpool.Pool
	dsn    string
	api    string
	target *httptest.Server
	spool  string

	mu   sync.Mutex
	hits map[string]int // by path
	keys map[string]bool
	slow time.Duration
	hold chan struct{} // if not nil, the target answers when it closes
}

func newWorld(t *testing.T, gatewayInServer bool) *world {
	t.Helper()
	ctx := context.Background()
	dsn := os.Getenv("RIPWINKLE_TEST_DSN")
	if dsn == "" {
		dsn = "postgres://ripwinkle:ripwinkle@127.0.0.1:55432/ripwinkle"
	}
	u, err := url.Parse(dsn)
	must(t, err)
	schema := fmt.Sprintf("ripwinkle_kill_%d", rand.Int64())
	q := u.Query()
	q.Set("search_path", schema)
	q.Set("pool_max_conns", "8")
	u.RawQuery = q.Encode()
	w := &world{t: t, dsn: u.String(), spool: t.TempDir(), hits: map[string]int{}, keys: map[string]bool{}}
	w.pool, err = pgxpool.New(ctx, w.dsn)
	must(t, err)
	t.Cleanup(w.pool.Close)
	_, err = w.pool.Exec(ctx, "CREATE SCHEMA "+schema)
	must(t, err)
	t.Cleanup(func() {
		if _, err := w.pool.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	w.target = httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		w.mu.Lock()
		w.hits[r.URL.Path]++
		w.keys[r.Header.Get("Idempotency-Key")] = true
		hold := w.hold
		w.mu.Unlock()
		if hold != nil {
			<-hold
		}
		time.Sleep(w.slow)
		_, _ = rw.Write([]byte("done"))
	}))
	t.Cleanup(w.target.Close)
	var flags []string
	if gatewayInServer {
		flags = w.gatewayFlags()
	}
	_, w.api = startServer(t, w.env(w.dsn), flags...)
	return w
}

// Let the child bind its own port. Closing a probe listener lets a parallel test steal it.
func startServer(t *testing.T, env []string, flags ...string) (*process, string) {
	t.Helper()
	p := spawn(t, "cli", env, append([]string{"serve", "-addr", "127.0.0.1:0"}, flags...)...)
	var api string
	eventually(t, "the server", func() bool {
		_, rest, ok := strings.Cut(p.output(), "listening addr=")
		addr, _, complete := strings.Cut(rest, "\n")
		if !ok || !complete {
			return false
		}
		api = "http://" + strings.TrimSpace(addr)
		res, err := http.Get(api + "/readyz")
		if err != nil {
			return false
		}
		res.Body.Close()
		return res.StatusCode == 200
	})
	return p, api
}

func (w *world) gatewayFlags() []string {
	return []string{"-http-allow", strings.TrimPrefix(w.target.URL, "http://"), "-http-private", "127.0.0.1/32",
		"-spool", w.spool}
}

func (w *world) env(dsn string) []string {
	return []string{"RIPWINKLE_DSN=" + dsn, "RIPWINKLE_REDIS=", "RIPWINKLE_ADMIN_TOKEN=", "RIPWINKLE_WORKER_TOKEN=",
		"RIPWINKLE_READ_TOKEN=", "RIPWINKLE_HTTP_ALLOW=", "RIPWINKLE_HTTP_PRIVATE="}
}

func (w *world) gateway(dsn string) *process {
	w.t.Helper()
	p := spawn(w.t, "cli", w.env(dsn), append([]string{"gateway"}, w.gatewayFlags()...)...)
	eventually(w.t, "the gateway", func() bool { return strings.Contains(p.output(), "gateway running") })
	return p
}

func (w *world) sql(query string, args ...any) {
	w.t.Helper()
	_, err := w.pool.Exec(context.Background(), query, args...)
	must(w.t, err)
}

func (w *world) count(query string, args ...any) (n int) {
	w.t.Helper()
	must(w.t, w.pool.QueryRow(context.Background(), query, args...).Scan(&n))
	return n
}

// lapse ends the leases of dead gateways, and any pause after an outage.
func (w *world) lapse() {
	w.t.Helper()
	w.sql(`UPDATE reaper SET last_reap_at = clock_timestamp(), quiet_until = NULL WHERE name = 'calls'`)
	w.sql(`UPDATE http_calls SET lease_until = now() - interval '1 second', run_at = now()
		WHERE state IN ('claimed','sending')`)
}

func (w *world) requests(path string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.hits[path]
}

func (w *world) events(typ string) int {
	w.t.Helper()
	return w.count(`SELECT count(*) FROM events WHERE type = $1`, typ)
}

// post is one call of the worker API.
func post(api, path string, body any) (out obj, err error) {
	raw, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequest("POST", api+path, bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Ripwinkle-Protocol", "1")
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if err := json.NewDecoder(res.Body).Decode(&out); err != nil {
		return nil, err
	}
	if res.StatusCode >= 300 {
		return nil, fmt.Errorf("%s: %d %v", path, res.StatusCode, out)
	}
	return out, nil
}

type task struct {
	id     string
	epoch  float64
	events []any
}

func (w *world) start(workflow string) string {
	w.t.Helper()
	run, err := post(w.api, "/v1/runs", obj{"workflow": workflow})
	must(w.t, err)
	return run["id"].(string)
}

func claim(api, workflow string) (task, error) {
	out, err := post(api, "/v1/worker/claim", obj{"worker_id": "w", "queue": "default",
		"workflows": []string{workflow}, "max": 1, "wait_ms": 20000})
	if err != nil {
		return task{}, err
	}
	tasks := out["tasks"].([]any)
	if len(tasks) == 0 {
		return task{}, errors.New("nothing to claim")
	}
	c := tasks[0].(obj)
	return task{c["run"].(obj)["id"].(string), c["epoch"].(float64), c["events"].([]any)}, nil
}

func (c task) last(typ string) obj {
	var found obj
	for _, e := range c.events {
		if e := e.(obj); e["type"] == typ {
			found = e
		}
	}
	return found
}

func (c task) call(api, what string, body obj) error {
	body["epoch"] = c.epoch
	_, err := post(api, "/v1/worker/runs/"+c.id+"/"+what, body)
	return err
}

func (c task) ask(api string, seq int, data obj) error {
	return c.call(api, "events", obj{"events": []obj{{"seq": seq, "type": "http_requested", "name": "call", "data": data}}})
}

// begin starts a run that makes one call and waits for it.
func (w *world) begin(path string, extra obj) (workflow string) {
	w.t.Helper()
	workflow = "wf" + strings.ReplaceAll(path, "/", "-")
	w.start(workflow)
	c, err := claim(w.api, workflow)
	must(w.t, err)
	data := obj{"method": "POST", "url": w.target.URL + path, "body": "x"}
	for k, v := range extra {
		data[k] = v
	}
	must(w.t, c.ask(w.api, 0, data))
	must(w.t, c.call(w.api, "suspend", obj{}))
	return workflow
}

func (w *world) resume(workflow string) task {
	w.t.Helper()
	c, err := claim(w.api, workflow)
	must(w.t, err)
	return c
}

func (w *world) outcome(c task, want string) {
	w.t.Helper()
	done := c.last("http_done")
	if done == nil || done["data"].(obj)["outcome"] != want {
		w.t.Fatalf("http_done = %v, want %s", done, want)
	}
}

func TestGatewayKilledDuringCall(t *testing.T) {
	for _, mode := range []string{"at_most_once", "key", "check"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			w := newWorld(t, false)
			release := make(chan struct{})
			free := sync.OnceFunc(func() { close(release) })
			t.Cleanup(free) // runs before the target closes
			w.hold = release
			extra := obj{"mode": mode}
			if mode == "key" {
				extra["key"] = "the-key"
			}
			g := w.gateway(w.dsn)
			workflow := w.begin("/x", extra)
			eventually(t, "the request", func() bool { return w.requests("/x") == 1 })
			g.kill()
			if n := w.events("http_sending"); n != 1 {
				t.Fatalf("%d http_sending events", n)
			}
			w.mu.Lock()
			w.hold = nil
			w.mu.Unlock()
			free()

			w.gateway(w.dsn)
			time.Sleep(3 * time.Second) // passes of the new gateway: the lease still holds
			if n := w.requests("/x"); n != 1 {
				t.Fatalf("%d requests while the first may be running", n)
			}
			w.lapse()
			c := w.resume(workflow)
			switch mode {
			case "at_most_once":
				w.outcome(c, "unknown")
				time.Sleep(1500 * time.Millisecond)
				if n := w.requests("/x"); n != 1 {
					t.Fatalf("%d requests, want 1", n)
				}
			case "key":
				w.outcome(c, "answered")
				w.mu.Lock()
				defer w.mu.Unlock()
				if w.hits["/x"] != 2 || len(w.keys) != 1 || !w.keys["the-key"] {
					t.Fatalf("%d requests with keys %v", w.hits["/x"], w.keys)
				}
			case "check":
				unknown := c.last("http_unknown")
				if unknown == nil || c.last("http_done") != nil {
					t.Fatalf("events: %v", c.events)
				}
				time.Sleep(1500 * time.Millisecond)
				if n := w.requests("/x"); n != 1 {
					t.Fatalf("%d requests before the check, want 1", n)
				}
				must(t, c.ask(w.api, 0, obj{"method": "POST", "url": w.target.URL + "/x", "body": "x", "mode": "check",
					"after": unknown["id"]}))
				must(t, c.call(w.api, "suspend", obj{}))
				w.outcome(w.resume(workflow), "answered")
				if n := w.requests("/x"); n != 2 {
					t.Fatalf("%d requests after the check, want 2", n)
				}
			}
		})
	}
}

// Before the first byte a kill is harmless, whatever the mode.
func TestGatewayKilledDuringHandshake(t *testing.T) {
	w := newWorld(t, false)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	defer l.Close()
	reached := make(chan struct{}, 10)
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			defer c.Close()
			reached <- struct{}{} // and never answer the handshake
		}
	}()
	flags := []string{"gateway", "-http-allow", l.Addr().String(), "-http-private", "127.0.0.1/32", "-spool", w.spool}
	g := spawn(t, "cli", w.env(w.dsn), flags...)
	w.start("tls")
	c, err := claim(w.api, "tls")
	must(t, err)
	must(t, c.ask(w.api, 0, obj{"method": "POST", "url": "https://" + l.Addr().String()}))
	<-reached
	g.kill()
	spawn(t, "cli", w.env(w.dsn), flags...)
	eventually(t, "a pass", func() bool {
		return w.count(`SELECT count(*) FROM http_calls WHERE state = 'claimed'`) == 1
	})
	w.lapse()
	<-reached // the call is claimed again
	if n := w.events("http_sending") + w.events("http_done"); n != 0 {
		t.Fatalf("%d events of a call that was never sent", n)
	}
}

// Kills at random moments: every request is announced in Postgres first, and
// without a key there is never a second one.
func TestGatewayKilledAtRandom(t *testing.T) {
	w := newWorld(t, false)
	w.slow = 50 * time.Millisecond
	const calls = 60
	w.start("many")
	c, err := claim(w.api, "many")
	must(t, err)
	for i := range calls {
		data := obj{"method": "POST", "url": w.target.URL + "/" + strconv.Itoa(i)}
		if i%2 == 1 {
			data["mode"], data["key"], data["max_attempts"] = "key", strconv.Itoa(i), 100
		}
		must(t, c.ask(w.api, i, data))
	}
	kills := 0
	for w.events("http_done") < calls {
		if kills++; kills > 200 {
			t.Fatal("the calls do not end")
		}
		// calls become due bit by bit, so that a kill hits some at every stage
		w.sql(`UPDATE http_calls SET run_at = now() + random() * interval '1 second' WHERE state = 'pending'`)
		w.lapse()
		g := w.gateway(w.dsn)
		if kills > 12 { // enough: let the rest finish
			eventually(t, "the rest", func() bool {
				w.due()
				return w.events("http_done") == calls
			})
		} else {
			time.Sleep(time.Duration(rand.IntN(400)) * time.Millisecond)
		}
		g.kill()
	}
	for i := range calls {
		sent := w.count(`SELECT count(*) FROM events WHERE type = 'http_sending' AND seq = $1`, i)
		got := w.requests("/" + strconv.Itoa(i))
		if got > sent || i%2 == 0 && got > 1 || i%2 == 1 && got < 1 {
			t.Errorf("call %d: %d requests, %d announced", i, got, sent)
		}
	}
	t.Logf("%d kills, %d calls cut off", kills, w.count(`SELECT count(DISTINCT seq) FROM events
		WHERE data->>'outcome' = 'unknown'`))
}

// due makes waiting calls due.
func (w *world) due() {
	w.t.Helper()
	w.sql(`UPDATE http_calls SET run_at = now() WHERE state = 'pending'`)
}

// An answer that Postgres did not get survives the gateway.
func TestSpoolOutlivesGateway(t *testing.T) {
	w := newWorld(t, false)
	release := make(chan struct{})
	free := sync.OnceFunc(func() { close(release) })
	t.Cleanup(free)
	w.hold = release
	proxy := newProxy(t, w.dsn)
	g := w.gateway(proxy.dsn)
	workflow := w.begin("/x", nil)
	eventually(t, "the request", func() bool { return w.requests("/x") == 1 })
	proxy.cut() // Postgres is gone for the gateway
	free()
	spooled := func() int {
		files, err := os.ReadDir(w.spool)
		must(t, err)
		n := 0
		for _, f := range files {
			if strings.HasSuffix(f.Name(), ".json") {
				n++
			}
		}
		return n
	}
	eventually(t, "the spool file", func() bool { return spooled() == 1 })
	g.kill()
	if n := w.events("http_done"); n != 0 {
		t.Fatal("the answer got through the cut")
	}
	w.gateway(w.dsn)
	c := w.resume(workflow)
	w.outcome(c, "answered")
	if body := c.last("http_done")["data"].(obj)["body"]; body != "done" {
		t.Fatalf("body = %v", body)
	}
	eventually(t, "an empty spool", func() bool { return spooled() == 0 })
	if n := w.requests("/x"); n != 1 {
		t.Fatalf("%d requests, want 1", n)
	}
}

// proxy passes TCP to Postgres until it is cut.
type proxy struct {
	dsn   string
	l     net.Listener
	mu    sync.Mutex
	conns []net.Conn
	off   bool
}

func newProxy(t *testing.T, dsn string) *proxy {
	t.Helper()
	u, err := url.Parse(dsn)
	must(t, err)
	host := u.Host
	l, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	u.Host = l.Addr().String()
	p := &proxy{dsn: u.String(), l: l}
	t.Cleanup(p.cut)
	go func() {
		for {
			in, err := l.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", host)
			if err != nil {
				in.Close()
				continue
			}
			p.mu.Lock()
			p.conns = append(p.conns, in, out)
			if p.off {
				in.Close()
				out.Close()
			}
			p.mu.Unlock()
			go func() { _, _ = io.Copy(in, out); in.Close() }()
			go func() { _, _ = io.Copy(out, in); out.Close() }()
		}
	}()
	return p
}

func (p *proxy) cut() {
	p.l.Close()
	p.mu.Lock()
	defer p.mu.Unlock()
	p.off = true
	for _, c := range p.conns {
		c.Close()
	}
}

// work is a worker process for a workflow of one HTTP call. At point stopAt it
// says so and waits to be killed. Points are before and after every API call.
func work(api, workflow string) error {
	stopAt, _ := strconv.Atoi(os.Getenv("STOP_AT"))
	point := 0
	reach := func() {
		if point++; point == stopAt {
			fmt.Println("at the point")
			time.Sleep(time.Hour)
		}
	}
	for {
		reach()
		c, err := claim(api, workflow)
		reach()
		if err != nil {
			return err
		}
		if c.last("http_done") != nil {
			err = c.call(api, "finish", obj{"status": "succeeded", "output": 1})
			reach()
			if err == nil {
				fmt.Println("finished")
			}
			return err
		}
		if err := c.ask(api, 0, obj{"method": "POST", "url": os.Getenv("TARGET") + "/" + workflow}); err != nil {
			return err
		}
		reach()
		if err := c.call(api, "suspend", obj{}); err != nil {
			return err
		}
	}
}

func TestWorkerKilledAroundCall(t *testing.T) {
	w := newWorld(t, true)
	const points = 6 // of a worker that runs to the end; 0 is no kill
	for stop := range points + 1 {
		workflow := "worker-" + strconv.Itoa(stop)
		id := w.start(workflow)
		env := append(w.env(w.dsn), "TARGET="+w.target.URL)
		p := spawn(t, "worker", append(env, "STOP_AT="+strconv.Itoa(stop)), w.api, workflow)
		if stop > 0 {
			eventually(t, fmt.Sprintf("point %d", stop), func() bool { return strings.Contains(p.output(), "at the point") })
			p.kill()
			w.sql(`UPDATE reaper SET last_reap_at = clock_timestamp(), quiet_until = NULL WHERE name = 'runs'`)
			w.sql(`UPDATE runs SET lease_until = now() - interval '1 second' WHERE status = 'running'`)
			w.sql(`UPDATE runs SET run_at = now() WHERE status = 'queued'`)
		}
		done := func() bool {
			w.sql(`UPDATE runs SET run_at = now() WHERE status = 'queued'`) // skip the pause after a crash
			return w.count(`SELECT count(*) FROM runs WHERE id = $1 AND status = 'succeeded'`, id) == 1
		}
		if stop > 0 && !done() {
			spawn(t, "worker", append(env, "STOP_AT=0"), w.api, workflow)
		}
		eventually(t, fmt.Sprintf("the run killed at point %d", stop), done)
		if n := w.requests("/" + workflow); n != 1 {
			t.Errorf("killed at point %d: %d requests, want 1", stop, n)
		}
	}
	// the last point is after the finish, so there are no more
	p := spawn(t, "worker", append(w.env(w.dsn), "TARGET="+w.target.URL, "STOP_AT="+strconv.Itoa(points+1)), w.api, "extra")
	w.start("extra")
	eventually(t, "the last worker", func() bool { return strings.Contains(p.output(), "finished") })
}
