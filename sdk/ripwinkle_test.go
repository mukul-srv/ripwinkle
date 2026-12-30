package ripwinkle

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mukul-srv/ripwinkle/internal/enginetest"
	"github.com/mukul-srv/ripwinkle/internal/gateway"
)

// These tests use a real server and Postgres. Some kill a real worker process:
// this test binary, started again.
func TestMain(m *testing.M) {
	if os.Getenv("RIPWINKLE_TEST_ROLE") == "worker" {
		pool, err := pgxpool.New(context.Background(), os.Args[2])
		if err == nil {
			w := NewWorker(NewClient(os.Args[1], ""), WorkerOptions{})
			crashFlows(w, pool)
			err = w.Run(context.Background())
		}
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Exit(m.Run())
}

var (
	ctx   = context.Background()
	quiet = slog.New(slog.NewTextHandler(io.Discard, nil))
	quick = WithRetry(Retry{First: time.Millisecond})
)

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func equal[T any](t testing.TB, what string, got, want T) {
	t.Helper()
	if g, w := fmt.Sprintf("%+v", got), fmt.Sprintf("%+v", want); g != w {
		t.Errorf("%s: got %s, want %s", what, g, w)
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

type world struct {
	*Client
	t      *testing.T
	pool   *pgxpool.Pool
	dsn    string
	target *httptest.Server
	log    calls
}

// calls is a list of what steps did, in order.
type calls struct {
	mu   sync.Mutex
	list []string
}

func (c *calls) add(format string, a ...any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.list = append(c.list, fmt.Sprintf(format, a...))
}

func (c *calls) all() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.list)
}

func newWorld(t *testing.T, target http.HandlerFunc) *world {
	t.Helper()
	t.Parallel()
	e := enginetest.New(t)
	w := &world{t: t, pool: e.Pool, dsn: e.DSN, Client: NewClient(e.URL, "")}
	w.sql(EffectsSchema)
	w.sql("CREATE TABLE calls (id bigserial, what text)")
	if target != nil {
		w.target = httptest.NewServer(target)
		t.Cleanup(w.target.Close)
		config, err := gateway.ParseConfig(strings.TrimPrefix(w.target.URL, "http://"), "127.0.0.0/8", "", t.TempDir())
		must(t, err)
		g, err := gateway.New(e.Store, e.Bus, config, quiet)
		must(t, err)
		running, cancel := context.WithCancel(ctx)
		var wg sync.WaitGroup
		wg.Go(func() { g.Run(running) })
		t.Cleanup(func() { cancel(); wg.Wait() })
	}
	return w
}

func (w *world) sql(q string, args ...any) {
	w.t.Helper()
	_, err := w.pool.Exec(ctx, q, args...)
	must(w.t, err)
}

// work runs a worker until the test ends or stop is called.
func (w *world) work(client *Client, register func(*Worker)) (stop func()) {
	worker := NewWorker(client, WorkerOptions{Logger: quiet, Development: true})
	register(worker)
	running, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- worker.Run(running) }()
	stop = sync.OnceFunc(func() {
		cancel()
		if err := <-done; err != nil {
			w.t.Error(err)
		}
	})
	w.t.Cleanup(stop)
	return stop
}

func (w *world) start(name string, input any) string {
	w.t.Helper()
	run, err := w.Start(ctx, name, input, StartOptions{})
	must(w.t, err)
	return run.ID
}

func (w *world) result(id string, out any) error {
	w.t.Helper()
	limited, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	err := w.Result(limited, id, out)
	if limited.Err() != nil {
		run, _ := w.Get(ctx, id)
		w.t.Fatalf("no result: %+v %v", run, w.events(id))
	}
	return err
}

func (w *world) events(id string) (types []string) {
	w.t.Helper()
	var out struct{ Events []event }
	must(w.t, w.do(ctx, callTimeout, 1, "GET", "/v1/runs/"+id+"/events", nil, &out))
	for _, e := range out.Events {
		if e.Seq != nil {
			types = append(types, fmt.Sprint(*e.Seq, " ", e.Type))
		}
	}
	return types
}

func (w *world) status(id, want string) {
	w.t.Helper()
	eventually(w.t, want, func() bool {
		run, err := w.Get(ctx, id)
		must(w.t, err)
		return run.Status == want
	})
}

// history gives a run events as if a worker had written them and died.
func (w *world) history(name string, input any, events ...event) string {
	w.t.Helper()
	run, err := w.Start(ctx, name, input, StartOptions{Queue: "dead"}) // out of reach of the test's worker
	must(w.t, err)
	id := run.ID
	var out struct{ Tasks []task }
	must(w.t, w.do(ctx, callTimeout, 1, "POST", "/v1/worker/claim", object{"worker_id": "dead", "queue": "dead", "workflows": []string{name}, "max": 1}, &out))
	path := "/v1/worker/runs/" + id
	epoch := out.Tasks[0].Epoch
	must(w.t, w.do(ctx, callTimeout, 1, "POST", path+"/events", object{"epoch": epoch, "events": events}, nil))
	must(w.t, w.do(ctx, callTimeout, 1, "POST", path+"/release", object{"epoch": epoch}, nil))
	w.sql("UPDATE runs SET queue = 'default' WHERE id = $1", id)
	return id
}

func record(seq int, name string, input any, typ string, data object) event {
	raw, _ := json.Marshal(input)
	return newEvent(&position{seq: seq, name: name, fp: fingerprint("step", name, raw)}, typ, data)
}

func echo(_ context.Context, in string) (string, error) { return in, nil }

// crashFlows are for processes that get killed. Every step writes to the table
// calls; one named "hang" does not return the first time.
func crashFlows(w *Worker, pool *pgxpool.Pool) {
	do := func(ctx context.Context, what string) (string, error) {
		var before int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM calls WHERE what LIKE $1 || ' %'", what).Scan(&before); err != nil {
			return "", err
		}
		if _, err := pool.Exec(ctx, "INSERT INTO calls (what) VALUES ($1)", what+" "+Key(ctx)); err != nil {
			return "", err
		}
		if strings.HasPrefix(what, "hang") && before == 0 {
			<-ctx.Done()
			return "", ctx.Err()
		}
		return what, nil
	}
	Register(w, "gap", func(c *Context, _ string) ([]string, error) {
		out := make([]string, 2)
		read := func(ctx context.Context, _ string) (string, error) {
			if os.Getenv("RIPWINKLE_HOLD_READ") == "1" {
				<-ctx.Done()
			}
			return "read", nil
		}
		err := Parallel(c, Into(&out[0], "same", "write", read, ReadOnly()), Into(&out[1], "same", "write", do))
		return out, err
	})
	Register(w, "chain", func(c *Context, _ string) (string, error) {
		id := c.UUID()
		a, err := Step(c, "a", "first", do)
		if err != nil {
			return "", err
		}
		b, err := Step(c, "b", "hang "+id, do)
		if err != nil {
			return "", err
		}
		return a + "," + b, nil
	})
	Register(w, "saga", func(c *Context, _ string) (string, error) {
		undo := func(what string) Option {
			return WithCompensation(func(ctx context.Context, result *string) error {
				_, err := do(ctx, what+" of "+*result)
				return err
			})
		}
		if _, err := Step(c, "a", "first", do, undo("undo")); err != nil {
			return "", err
		}
		if _, err := Step(c, "b", "second", do, undo("hang")); err != nil {
			return "", err
		}
		return Step(c, "c", "", func(context.Context, string) (string, error) {
			return "", Permanent(&Error{Code: "no_stock", Message: "sold out"})
		})
	})
}

type process struct {
	*exec.Cmd
	out bytes.Buffer // read after Wait only
}

func (p *process) kill() {
	_ = p.Process.Kill() // TerminateProcess or SIGKILL: nothing can clean up
	_ = p.Wait()
}

func (w *world) spawn(env ...string) *process {
	w.t.Helper()
	p := &process{Cmd: exec.Command(os.Args[0], w.URL, w.dsn)}
	p.Env = append(append(os.Environ(), "RIPWINKLE_TEST_ROLE=worker"), env...)
	p.Stdout, p.Stderr = &p.out, &p.out
	must(w.t, p.Start())
	w.t.Cleanup(func() {
		p.kill()
		if w.t.Failed() {
			w.t.Log(p.out.String())
		}
	})
	return p
}

// killed runs a workflow whose worker is killed while a call hangs, and returns
// the calls in order, after another worker process has ended the run.
func (w *world) killed(name string, out any) (id string, made []string, err error) {
	w.t.Helper()
	first := w.spawn()
	id = w.start(name, "")
	eventually(w.t, "the hanging call", func() bool {
		var n int
		must(w.t, w.pool.QueryRow(ctx, "SELECT count(*) FROM calls WHERE what LIKE 'hang%'").Scan(&n))
		return n == 1
	})
	first.kill()
	w.sql(`UPDATE runs SET lease_until = now() - interval '1 second' WHERE status = 'running'`)
	w.spawn()
	err = w.result(id, out)
	run, getErr := w.Get(ctx, id)
	must(w.t, getErr)
	var crashed int
	must(w.t, w.pool.QueryRow(ctx, "SELECT count(*) FROM events WHERE type = 'run_crashed'").Scan(&crashed))
	equal(w.t, "crashes of run "+run.Status, crashed, 1)
	rows, qerr := w.pool.Query(ctx, "SELECT what FROM calls ORDER BY id")
	must(w.t, qerr)
	made, qerr = pgx.CollectRows(rows, pgx.RowTo[string])
	must(w.t, qerr)
	return id, made, err
}

func TestKilledWorker(t *testing.T) {
	w := newWorld(t, nil)
	var out string
	id, made, err := w.killed("chain", &out)
	must(t, err)
	if len(made) != 3 || made[0] != "first "+id+":1:0" || made[1] != made[2] || !strings.HasSuffix(made[1], id+":2:0") {
		t.Errorf("calls: %q", made)
	}
	if !strings.HasPrefix(out, "first,hang ") {
		t.Errorf("output %q", out)
	}
}

func TestKilledParallelGap(t *testing.T) {
	w := newWorld(t, nil)
	first := w.spawn("RIPWINKLE_HOLD_READ=1")
	id := w.start("gap", "")
	eventually(t, "only the write is durable", func() bool {
		return slices.Equal(w.events(id), []string{"1 step_intent", "1 step_completed"})
	})
	first.kill()
	w.sql(`UPDATE runs SET lease_until = now() - interval '1 second' WHERE status = 'running'`)
	w.spawn("RIPWINKLE_HOLD_READ=0")
	var out []string
	must(t, w.result(id, &out))
	equal(t, "results", out, []string{"read", "write"})
	var writes []string
	must(t, w.pool.QueryRow(ctx, "SELECT array_agg(what) FROM calls").Scan(&writes))
	equal(t, "writes", writes, []string{"write " + id + ":1:0"})
}

func TestKilledInCompensation(t *testing.T) {
	w := newWorld(t, nil)
	id, made, err := w.killed("saga", nil)
	if !errors.Is(err, &Error{Code: "no_stock"}) {
		t.Errorf("error %v", err)
	}
	equal(t, "calls", made, []string{"first " + id + ":0:0", "second " + id + ":1:0", "hang of second " + id + ":1:0:undo",
		"hang of second " + id + ":1:0:undo", "undo of first " + id + ":0:0:undo"})
}

func TestCompensationFails(t *testing.T) {
	w := newWorld(t, nil)
	w.work(w.Client, func(k *Worker) {
		Register(k, "wf", func(c *Context, _ string) (string, error) {
			undo := func(ctx context.Context, r *string) error {
				w.log.add("undo %s", *r)
				if *r == "b" {
					return errors.New("no luck")
				}
				return nil
			}
			for _, s := range []string{"a", "b"} {
				if _, err := Step(c, s, s, echo, WithCompensation(undo), WithRetry(Retry{Attempts: 2, First: time.Millisecond})); err != nil {
					return "", err
				}
			}
			return "", errors.New("broken")
		})
	})
	err := w.result(w.start("wf", ""), nil)
	if !errors.Is(err, &Error{Code: "compensation_failed"}) || !strings.Contains(err.Error(), "b: ") {
		t.Errorf("error %v", err)
	}
	equal(t, "undone", w.log.all(), []string{"undo b", "undo b", "undo a"})
}

func TestCancel(t *testing.T) {
	w := newWorld(t, nil)
	begun := make(chan struct{}, 1)
	w.work(w.Client, func(k *Worker) {
		undo := WithCompensation(func(ctx context.Context, r *string) error {
			w.log.add("undo %v %v", r != nil, strings.HasSuffix(Key(ctx), ":undo"))
			return nil
		})
		Register(k, "waiting", func(c *Context, _ string) (string, error) {
			child, err := StartChild[string](c, "child", "", ChildOptions{})
			if err != nil {
				return "", err
			}
			if _, err := Step(c, "a", "a", echo, undo); err != nil {
				return "", err
			}
			out, err := child.Result()
			w.log.add("raised %v", errors.Is(err, ErrCancelled))
			return out, err
		})
		Register(k, "child", func(c *Context, _ string) (string, error) { return "", c.Sleep(time.Hour) })
		Register(k, "running", func(c *Context, _ string) (string, error) {
			_, err := Step(c, "b", "", func(ctx context.Context, _ string) (string, error) {
				begun <- struct{}{}
				<-ctx.Done()
				return "", ctx.Err()
			}, undo)
			return "", err
		})
	})
	id := w.start("waiting", "")
	w.status(id, "waiting")
	must(t, w.Cancel(ctx, id, false))
	if err := w.result(id, nil); !errors.Is(err, ErrCancelled) {
		t.Errorf("error %v, events %v", err, w.events(id))
	}
	equal(t, "waiting run", w.log.all(), []string{"raised true", "undo true true", "raised true"}) // the last is the replay

	id = w.start("running", "")
	<-begun
	must(t, w.Cancel(ctx, id, false))
	if err := w.result(id, nil); !errors.Is(err, ErrCancelled) {
		t.Errorf("error %v, events %v", err, w.events(id))
	}
	equal(t, "running run", w.log.all()[3:], []string{"undo false true"})
}

func TestModesAfterCrash(t *testing.T) {
	w := newWorld(t, nil)
	var happened atomic.Bool
	w.work(w.Client, func(k *Worker) {
		run := func(context.Context, string) (string, error) { w.log.add("run"); return "ran", nil }
		Register(k, "once", func(c *Context, _ string) (string, error) { return Step(c, "s", "", run, AtMostOnce()) })
		Register(k, "check", func(c *Context, _ string) (string, error) {
			return Step(c, "s", "", run, WithCheck(func(context.Context) (string, bool, error) {
				w.log.add("check")
				return "found", happened.Load(), nil
			}))
		})
	})
	intent := record(0, "s", "", "step_intent", object{})
	if err := w.result(w.history("once", "", intent), nil); !errors.Is(err, ErrOutcomeUnknown) {
		t.Errorf("error %v", err)
	}
	equal(t, "at most once", len(w.log.all()), 0)
	var out string
	must(t, w.result(w.history("check", "", intent), &out))
	equal(t, "did not happen", out, "ran")
	happened.Store(true)
	must(t, w.result(w.history("check", "", intent), &out))
	equal(t, "happened", out, "found")
	equal(t, "calls", w.log.all(), []string{"check", "run", "check"})
}

func TestTxStep(t *testing.T) {
	w := newWorld(t, nil)
	w.work(w.Client, func(k *Worker) {
		insert := func(tx pgx.Tx, what string) (int, error) {
			_, err := tx.Exec(ctx, "INSERT INTO calls (what) VALUES ($1)", what)
			return 7, err
		}
		Register(k, "wf", func(c *Context, _ string) (int, error) {
			a, err := TxStep(c, w.pool, "a", "tx", func(_ context.Context, tx pgx.Tx, in string) (int, error) { return insert(tx, in) })
			if err != nil {
				return 0, err
			}
			b, err := Step(c, "b", "lost", func(ctx context.Context, in string) (int, error) {
				n, err := Tx(ctx, w.pool, func(tx pgx.Tx) (int, error) { return insert(tx, in) })
				if err == nil && len(w.log.all()) == 0 {
					w.log.add("committed")
					return 0, errors.New("the answer was lost")
				}
				return n, err
			}, quick)
			return a + b, err
		})
	})
	var out, rows int
	must(t, w.result(w.start("wf", ""), &out))
	equal(t, "output", out, 14)
	must(t, w.pool.QueryRow(ctx, "SELECT count(*) FROM calls").Scan(&rows))
	equal(t, "effects", rows, 2)
}

func TestEffectsSchemaKeepsTheOldTable(t *testing.T) {
	w := newWorld(t, nil)
	w.sql("DROP TABLE ripwinkle_effects")
	w.sql("CREATE TABLE stepwell_effects (key text PRIMARY KEY, result json, created_at timestamptz NOT NULL DEFAULT now())")
	w.sql("INSERT INTO stepwell_effects (key, result) VALUES ('done', '1')")
	w.sql(EffectsSchema)
	w.sql(EffectsSchema) // and again, as every start does
	var rows int
	must(t, w.pool.QueryRow(ctx, "SELECT count(*) FROM ripwinkle_effects WHERE key = 'done'").Scan(&rows))
	equal(t, "kept keys", rows, 1)
}

// everything uses each kind of command that needs no gateway.
func everything(k *Worker, log *calls) {
	Register(k, "double", func(c *Context, n int) (int, error) { return n * 2, c.Sleep(time.Millisecond) })
	Register(k, "everything", func(c *Context, round int) (string, error) {
		defer func() { _ = c.Sleep(0) }() // runs at every wait: must not disturb it
		at, id, version := c.Now(), c.UUID(), c.Version("v")
		read, err := Step(c, "read", "r", echo, ReadOnly())
		if err != nil {
			return "", err
		}
		if err := c.Sleep(5 * time.Millisecond); err != nil {
			return "", err
		}
		if _, err := WaitSignal[int](c, "never", time.Millisecond); !errors.Is(err, ErrTimeout) {
			return "", fmt.Errorf("signal: %v", err)
		}
		child, err := StartChild[int](c, "double", 21, ChildOptions{})
		if err != nil {
			return "", err
		}
		var a, b string
		if err := Parallel(c, Into(&a, "p", "a", echo), Into(&b, "p", "b", echo)); err != nil {
			return "", err
		}
		n, err := child.Result()
		if err != nil {
			return "", err
		}
		log.add("%v %v %v", at, id, version)
		if err := c.SleepUntil(at.Add(time.Millisecond)); err != nil {
			return "", err
		}
		log.add("%v %v %v", at, id, version)
		if round < 1 {
			return "", ContinueAsNew(round + 1)
		}
		go_, err := WaitSignal[string](c, "go", 0)
		return fmt.Sprint(round, read, a, b, n, version, go_), err
	})
}

func (w *world) everything() {
	w.t.Helper()
	id := w.start("everything", 0)
	must(w.t, w.Signal(ctx, id, "go", "!", ""))
	var out string
	if err := w.result(id, &out); err != nil {
		w.t.Fatal(err, w.events(id))
	}
	equal(w.t, "output", out, "1rab42 true!")
	run, err := w.Get(ctx, id)
	must(w.t, err)
	equal(w.t, "first run", run.Status, "continued")
}

func TestCommands(t *testing.T) {
	w := newWorld(t, nil)
	w.work(w.Client, func(k *Worker) { everything(k, &w.log) })
	w.everything()
	log := w.log.all()
	if log[0] != log[1] || log[0] == log[len(log)-1] {
		t.Errorf("recorded values change: %q", log)
	}
}

// flaky loses requests and answers.
type flaky struct{ next http.RoundTripper }

func (f flaky) RoundTrip(r *http.Request) (*http.Response, error) {
	if strings.HasSuffix(r.URL.Path, "/claim") {
		return f.next.RoundTrip(r)
	}
	switch rand.N(8) {
	case 0:
		return nil, errors.New("request lost")
	case 1:
		return &http.Response{StatusCode: 503, Body: io.NopCloser(strings.NewReader(`{"error":{"code":"unavailable"}}`)), Request: r}, nil
	case 2:
		// The last call of a claim gives the lease up, so its repeat is stale.
		if res, err := f.next.RoundTrip(r); err == nil {
			res.Body.Close()
		}
		return nil, errors.New("answer lost")
	}
	return f.next.RoundTrip(r)
}

func TestLostRequests(t *testing.T) {
	w := newWorld(t, nil)
	client := NewClient(w.URL, "")
	client.HTTP = &http.Client{Transport: flaky{client.HTTP.Transport}}
	w.work(client, func(k *Worker) { everything(k, &w.log) })
	w.everything()
}

func TestRetryOfFailedBranch(t *testing.T) {
	w := newWorld(t, nil)
	var fixed atomic.Bool
	w.work(w.Client, func(k *Worker) {
		step := func(ctx context.Context, in string) (string, error) {
			w.log.add("%s %s", in, Key(ctx)[strings.Index(Key(ctx), ":"):])
			if in == "a" && !fixed.Load() {
				return "", Permanent(errors.New("broken"))
			}
			return in, nil
		}
		Register(k, "wf", func(c *Context, _ string) (string, error) {
			var a, b string
			if err := Parallel(c, Into(&a, "s", "a", step), Into(&b, "s", "b", step)); err != nil {
				return "", fmt.Errorf("both: %w", err)
			}
			return Step(c, "s", a+b, step)
		})
	})
	id := w.start("wf", "")
	if err := w.result(id, nil); err == nil || !strings.Contains(err.Error(), "broken") {
		t.Errorf("error %v", err)
	}
	fixed.Store(true)
	must(t, w.do(ctx, callTimeout, 1, "POST", "/v1/runs/"+id+"/retry", object{}, nil))
	var out string
	must(t, w.result(id, &out))
	equal(t, "output", out, "ab")
	log := w.log.all()
	slices.Sort(log[:2])
	equal(t, "calls", log, []string{"a :0:0", "b :1:0", "a :0:0", "ab :2:1"})
}

func TestMatching(t *testing.T) {
	w := newWorld(t, nil)
	done := func(seq int, name string, data object) event {
		data["result"] = "old " + name
		return record(seq, name, name, "step_completed", data)
	}
	steps := func(names ...string) func(*Context, string) (string, error) {
		return func(c *Context, _ string) (out string, err error) {
			for _, name := range names {
				var opts []Option
				if strings.HasPrefix(name, "read") {
					opts = append(opts, ReadOnly())
				}
				s, err := Step(c, name, name, echo, opts...)
				if err != nil {
					return "", err
				}
				out += s + ";"
			}
			return out, nil
		}
	}
	w.work(w.Client, func(k *Worker) {
		Register(k, "reordered", steps("b", "a", "c"))
		Register(k, "removed", steps("b"))
		Register(k, "inserted", steps("new", "a", "b"))
		Register(k, "read", steps("read new", "a", "b"))
		Register(k, "version", func(c *Context, _ string) (string, error) {
			if c.Version("change") {
				return "new", nil
			}
			return steps("a", "b")(c, "")
		})
	})
	for name, want := range map[string]string{"reordered": "old b;old a;c;", "removed": "", "inserted": "",
		"read": "read new;old a;old b;", "version": "old a;old b;"} {
		events := []event{done(0, "a", object{}), done(1, "b", object{})}
		if name == "read" {
			events = append(events, done(2, "read old", object{"read_only": true}))
		}
		var out string
		err := w.result(w.history(name, "", events...), &out)
		if want == "" && !errors.Is(err, &Error{Code: "blocked"}) || want != "" && err != nil {
			t.Errorf("%s: %v", name, err)
		}
		equal(t, name, out, want)
	}
}

func TestPanicAndExit(t *testing.T) {
	w := newWorld(t, nil)
	w.work(w.Client, func(k *Worker) {
		Register(k, "panic", func(c *Context, _ string) (string, error) { panic("oops") })
		Register(k, "inside", func(c *Context, _ string) (string, error) {
			return Step(c, "s", "", func(context.Context, string) (string, error) { return "", c.Sleep(0) }, WithRetry(Retry{Attempts: 1}))
		})
	})
	if err := w.result(w.start("panic", ""), nil); !errors.Is(err, &Error{Code: "panic"}) {
		t.Errorf("error %v", err)
	}
	if err := w.result(w.start("inside", ""), nil); err == nil || !strings.Contains(err.Error(), "inside a step") {
		t.Errorf("error %v", err)
	}
}

func TestStop(t *testing.T) {
	w := newWorld(t, nil)
	begun, finish := make(chan struct{}), make(chan struct{})
	register := func(k *Worker) {
		step := func(_ context.Context, in string) (string, error) {
			w.log.add("%s", in)
			if in == "a" {
				close(begun)
				<-finish
			}
			return in, nil
		}
		Register(k, "wf", func(c *Context, _ string) (string, error) {
			a, err := Step(c, "s", "a", step)
			if err != nil {
				return "", err
			}
			b, err := Step(c, "s", "b", step)
			return a + b, err
		})
	}
	stop := w.work(w.Client, register)
	id := w.start("wf", "")
	<-begun
	stopped := make(chan struct{})
	go func() { stop(); close(stopped) }()
	time.Sleep(100 * time.Millisecond) // the signal to stop comes before the step ends
	close(finish)
	<-stopped
	equal(t, "calls", w.log.all(), []string{"a"})
	w.work(w.Client, register)
	var out string
	must(t, w.result(id, &out))
	equal(t, "output", out, "ab")
	run, err := w.Get(ctx, id)
	must(t, err)
	equal(t, "crashes", run.Crashes, 0)
	equal(t, "all calls", w.log.all(), []string{"a", "b"})
}

func TestHTTPStep(t *testing.T) {
	var w *world
	var dropped atomic.Bool
	w = newWorld(t, func(rw http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		key := r.Header.Get("Idempotency-Key")
		w.log.add("%s %s %s", r.URL.Path, body, key[strings.Index(key, ":")+1:])
		if r.URL.Path == "/drop" && dropped.CompareAndSwap(false, true) || r.URL.Path == "/lost" {
			panic(http.ErrAbortHandler)
		}
		rw.WriteHeader(http.StatusCreated)
		_, _ = rw.Write([]byte("made"))
	})
	w.work(w.Client, func(k *Worker) {
		call := func(path, body string) Request {
			return Request{Method: "POST", URL: w.target.URL + path, Body: []byte(body)}
		}
		Register(k, "wf", func(c *Context, _ string) (string, error) {
			res, err := HTTPStep(c, "make", call("/make", "x"), WithKey(""),
				WithHTTPCompensation(func(r *Response) Request { return call("/undo", string(r.Body)) }, WithKey("")))
			if err != nil {
				return "", err
			}
			equal(t, "status", res.Status, 201)
			if _, err := HTTPStep(c, "drop", call("/drop", "y"), WithKey("")); err != nil {
				return "", err
			}
			res, err = HTTPStep(c, "check", call("/lost", "z"), WithCheck(func(ctx context.Context) (Response, bool, error) {
				return Response{Status: 299}, true, nil
			}))
			if err != nil {
				return "", err
			}
			equal(t, "checked", res.Status, 299)
			_, err = HTTPStep(c, "lost", call("/lost", "w"))
			return "", err
		})
	})
	id := w.start("wf", "")
	if err := w.result(id, nil); !errors.Is(err, ErrOutcomeUnknown) {
		t.Errorf("error %v, events %v", err, w.events(id))
	}
	equal(t, "requests", w.log.all(), []string{"/make x 0:0", "/drop y 1:0", "/drop y 1:0", "/lost z ", "/lost w ", "/undo made 0:0:undo"})
}
