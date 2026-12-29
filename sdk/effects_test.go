package ripwinkle

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func (w *world) retry(id string) {
	w.t.Helper()
	must(w.t, w.do(ctx, callTimeout, 1, "POST", "/v1/runs/"+id+"/retry", object{}, nil))
}

// logged returns a step that logs its input and key, and fails while broken
// contains the input.
func (w *world) logged(broken *atomic.Value) func(context.Context, string) (string, error) {
	return func(ctx context.Context, in string) (string, error) {
		w.log.add("%s %s", in, Key(ctx)[strings.Index(Key(ctx), ":")+1:])
		if s, _ := broken.Load().(string); strings.Contains(s, in) {
			return "", Permanent(errors.New("broken"))
		}
		return in, nil
	}
}

func TestRetryAfterFailedChildKeepsLaterSteps(t *testing.T) {
	w := newWorld(t, nil)
	var broken atomic.Value
	broken.Store("kid")
	w.work(w.Client, func(k *Worker) {
		Register(k, "kid", func(*Context, string) (string, error) {
			if broken.Load() == "kid" {
				return "", errors.New("broken")
			}
			return "kid", nil
		})
		Register(k, "wf", func(c *Context, _ string) (string, error) {
			kid, err := StartChild[string](c, "kid", "", ChildOptions{})
			if err != nil {
				return "", err
			}
			a, err := Step(c, "charge", "charge", w.logged(&broken))
			if err != nil {
				return "", err
			}
			b, err := kid.Result()
			return a + b, err
		})
	})
	id := w.start("wf", "")
	if err := w.result(id, nil); err == nil {
		t.Error("the run did not fail")
	}
	broken.Store("")
	w.retry(id)
	var out string
	must(t, w.result(id, &out))
	equal(t, "output", out, "chargekid")
	equal(t, "calls", w.log.all(), []string{"charge 1:0"})
}

func TestKeysStayWithTheirSteps(t *testing.T) {
	for name, test := range map[string]struct {
		broken string
		fixed  func(c *Context, step func(context.Context, string) (string, error)) error
	}{
		"swapped branches": {"a b", func(c *Context, step func(context.Context, string) (string, error)) error {
			var a, b string
			return Parallel(c, Into(&b, "s", "b", step), Into(&a, "s", "a", step))
		}},
		"new step before": {"a", func(c *Context, step func(context.Context, string) (string, error)) error {
			if _, err := Step(c, "new", "new", echo, ReadOnly()); err != nil {
				return err
			}
			var a, b string
			return Parallel(c, Into(&a, "s", "a", step), Into(&b, "s", "b", step))
		}},
		"new input": {"a", func(c *Context, step func(context.Context, string) (string, error)) error {
			var a, b string
			return Parallel(c, Into(&a, "s", "fixed", step), Into(&b, "s", "b", step))
		}},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, nil)
			var broken atomic.Value
			broken.Store(test.broken)
			w.work(w.Client, func(k *Worker) {
				step := w.logged(&broken)
				Register(k, "wf", func(c *Context, _ string) (string, error) {
					if broken.Load() == "" {
						return "", test.fixed(c, step)
					}
					var a, b string
					return "", Parallel(c, Into(&a, "s", "a", step), Into(&b, "s", "b", step))
				})
			})
			id := w.start("wf", "")
			if err := w.result(id, nil); err == nil {
				t.Error("the run did not fail")
			}
			broken.Store("")
			w.retry(id)
			must(t, w.result(id, nil))
			steps := map[string]string{} // by key
			for _, call := range w.log.all() {
				in, key, _ := strings.Cut(call, " ")
				if old, ok := steps[key]; ok && old != in {
					t.Errorf("%s and %s had the key %s", old, in, key)
				}
				steps[key] = in
			}
			want := 2
			if name == "new input" {
				want = 3
			}
			equal(t, "keys", len(steps), want)
		})
	}
}

// Without the intent of x, y would take its key and find its row.
func TestReorderedTxStepAfterCrash(t *testing.T) {
	w := newWorld(t, nil)
	var started atomic.Bool
	w.work(w.Client, func(k *Worker) {
		Register(k, "wf", func(c *Context, _ string) (out string, err error) {
			order := []string{"x", "y"}
			if started.Load() {
				order = []string{"y", "x"}
			}
			for _, in := range order {
				s, err := TxStep(c, w.pool, "t", in, func(_ context.Context, _ pgx.Tx, in string) (string, error) {
					if started.CompareAndSwap(false, true) {
						w.sql("UPDATE runs SET queue = 'dead', epoch = epoch + 1") // as if the worker had lost it
					}
					return in, nil
				})
				if err != nil {
					return "", err
				}
				out += in + s
			}
			return out, nil
		})
	})
	id := w.start("wf", "")
	eventually(t, "the first effect", func() bool {
		var n int
		must(t, w.pool.QueryRow(ctx, "SELECT count(*) FROM ripwinkle_effects").Scan(&n))
		return n == 1
	})
	equal(t, "events", w.events(id), []string{"0 step_intent"})
	w.sql("UPDATE runs SET queue = 'default', lease_until = now() - interval '1 second'")
	var out string
	if err := w.result(id, &out); !errors.Is(err, &Error{Code: "blocked"}) {
		t.Errorf("output %q, error %v", out, err)
	}
}

func TestFullHistoryRefusesBeforeTheEffect(t *testing.T) {
	w := newWorld(t, nil)
	var broken atomic.Value
	w.work(w.Client, func(k *Worker) {
		Register(k, "wf", func(c *Context, _ string) (string, error) {
			if _, err := Step(c, "a", "a", echo); err != nil {
				return "", err
			}
			return Step(c, "b", "b", w.logged(&broken))
		})
	})
	run, err := w.Start(ctx, "wf", "", StartOptions{Queue: "later"})
	must(t, err)
	w.sql("UPDATE runs SET history_len = 9999, queue = 'default'")
	if err := w.result(run.ID, nil); !errors.Is(err, &Error{Code: "history_full"}) {
		t.Errorf("error %v", err)
	}
	equal(t, "calls", len(w.log.all()), 0)
}

func TestHTTPCompensationRefused(t *testing.T) {
	for name, test := range map[string]struct {
		refuse int32
		key    bool
		code   string
		calls  int
	}{
		"once":        {1, true, "broken", 2},
		"always":      {99, true, "compensation_failed", 3},
		"without key": {1, false, "compensation_failed", 1},
	} {
		t.Run(name, func(t *testing.T) {
			var w *world
			var undos atomic.Int32
			w = newWorld(t, func(rw http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				if r.URL.Path == "/undo" {
					w.log.add("undo %s", r.Header.Get("Idempotency-Key"))
					if undos.Add(1) <= test.refuse {
						rw.WriteHeader(http.StatusInternalServerError)
					}
				}
			})
			opts := []Option{WithRetry(Retry{Attempts: 3, First: time.Millisecond})}
			if test.key {
				opts = append(opts, WithKey(""))
			}
			w.work(w.Client, func(k *Worker) {
				Register(k, "wf", func(c *Context, _ string) (string, error) {
					undo := func(*string) Request { return Request{Method: "POST", URL: w.target.URL + "/undo"} }
					if _, err := Step(c, "a", "a", echo, WithHTTPCompensation(undo, opts...)); err != nil {
						return "", err
					}
					return "", &Error{Code: "broken", Message: "broken"}
				})
			})
			id := w.start("wf", "")
			if err := w.result(id, nil); !errors.Is(err, &Error{Code: test.code}) {
				t.Errorf("error %v", err)
			}
			log := w.log.all()
			equal(t, "calls", len(log), test.calls)
			equal(t, "keys", len(slices.Compact(log)), 1)
		})
	}
}

func TestCancelAfterUndoRemoved(t *testing.T) {
	for _, mode := range []string{"local", "http", "force"} {
		t.Run(mode, func(t *testing.T) {
			var effects calls
			w := newWorld(t, func(rw http.ResponseWriter, r *http.Request) {
				effects.add("%s %s", r.URL.Path, r.Header.Get("Idempotency-Key"))
			})
			deploy := func(handler bool) func() {
				return w.work(w.Client, func(k *Worker) {
					Register(k, "book", func(c *Context, _ string) (string, error) {
						if mode == "http" {
							opts := []Option{WithKey("")}
							if handler {
								opts = append(opts, WithHTTPCompensation(func(*Response) Request {
									return Request{Method: "POST", URL: w.target.URL + "/release"}
								}, WithKey("")))
							}
							if _, err := HTTPStep(c, "reserve", Request{Method: "POST", URL: w.target.URL + "/reserve"}, opts...); err != nil {
								return "", err
							}
						} else {
							var opts []Option
							if handler {
								opts = append(opts, WithCompensation(func(ctx context.Context, _ *string) error {
									effects.add("/release %s", Key(ctx))
									return nil
								}))
							}
							if _, err := Step(c, "reserve", "room", func(ctx context.Context, room string) (string, error) {
								effects.add("/reserve %s", Key(ctx))
								return room, nil
							}, opts...); err != nil {
								return "", err
							}
						}
						return WaitSignal[string](c, "confirm", 0)
					})
				})
			}
			stop := deploy(true)
			id := w.start("book", "")
			eventually(t, "reservation completed", func() bool { return slices.Contains(w.events(id), "1 signal_waiting") })
			w.status(id, "waiting")
			stop()
			stop = deploy(false)
			must(t, w.Cancel(ctx, id, false))
			if err := w.result(id, nil); !errors.Is(err, &Error{Code: "blocked"}) || !strings.Contains(err.Error(), "reserve") || !strings.Contains(err.Error(), "undo handler") {
				t.Fatalf("cancel without handler: %v", err)
			}
			stop()
			want := []string{"/reserve " + id + ":0:0"}
			equal(t, "before recovery", effects.all(), want)
			if mode == "force" {
				must(t, w.Cancel(ctx, id, true))
			} else {
				deploy(true)
				w.retry(id)
				want = append(want, "/release "+id+":0:0:undo")
			}
			w.status(id, "cancelled")
			equal(t, "effects", effects.all(), want)
		})
	}
}

func TestReorderedDuringUnwind(t *testing.T) {
	w := newWorld(t, nil)
	w.work(w.Client, func(k *Worker) {
		Register(k, "wf", func(c *Context, _ string) (string, error) {
			for _, in := range []string{"b", "a"} {
				if _, err := Step(c, in, in, echo, WithCompensation(func(_ context.Context, r *string) error {
					w.log.add("undo %s", *r)
					return nil
				})); err != nil {
					return "", err
				}
			}
			return "", errors.New("broken")
		})
	})
	var events []event
	for seq, in := range []string{"a", "b"} {
		events = append(events, record(seq, in, in, "step_intent", object{"undo": true}),
			record(seq, in, in, "step_completed", object{"result": in}))
	}
	events = append(events, event{Type: "unwind_started"})
	if err := w.result(w.history("wf", "", events...), nil); err == nil || !strings.Contains(err.Error(), "broken") {
		t.Errorf("error %v", err)
	}
	equal(t, "undone", w.log.all(), []string{"undo b", "undo a"})
}

func TestCompensationOfUnclearFailure(t *testing.T) {
	w := newWorld(t, nil)
	var late atomic.Bool
	w.work(w.Client, func(k *Worker) {
		undo := WithCompensation(func(_ context.Context, r *float64) error {
			w.log.add("undo %v", r)
			return nil
		})
		hang := func(ctx context.Context, _ string) (float64, error) {
			if late.Swap(true) {
				return 0, Permanent(errors.New("refused"))
			}
			<-ctx.Done()
			return 0, fmt.Errorf("charge: %v", ctx.Err()) // a client that hides the cause
		}
		Register(k, "timeout", func(c *Context, _ string) (float64, error) {
			return Step(c, "s", "", hang, undo, WithTimeout(10*time.Millisecond), WithRetry(Retry{Attempts: 1}))
		})
		Register(k, "timeout, then refused", func(c *Context, _ string) (float64, error) {
			return Step(c, "s", "", hang, undo, WithTimeout(10*time.Millisecond), quick)
		})
		Register(k, "invalid result", func(c *Context, _ string) (float64, error) {
			return Step(c, "s", "", func(context.Context, string) (float64, error) { return math.NaN(), nil }, undo)
		})
		Register(k, "refused", func(c *Context, _ string) (float64, error) {
			return Step(c, "s", "", func(context.Context, string) (float64, error) { return 0, Permanent(errors.New("no")) }, undo)
		})
	})
	for _, test := range []struct {
		name, code string
		undone     int
	}{{"timeout", "outcome_unknown", 1}, {"timeout, then refused", "error", 1}, {"invalid result", "invalid_json", 1}, {"refused", "error", 0}} {
		late.Store(false)
		before := len(w.log.all())
		if err := w.result(w.start(test.name, ""), nil); !errors.Is(err, &Error{Code: test.code}) {
			t.Errorf("%s: error %v", test.name, err)
		}
		equal(t, test.name, len(w.log.all())-before, test.undone)
	}
}

func TestLargeReadOnlyResults(t *testing.T) {
	w := newWorld(t, nil)
	const n = 12
	big := strings.Repeat("x", maxPayload-10)
	w.work(w.Client, func(k *Worker) {
		Register(k, "wf", func(c *Context, _ string) (total int, err error) {
			out := make([]string, n)
			calls := make([]*Call, n)
			for i := range calls {
				calls[i] = Into(&out[i], "read", i, func(context.Context, int) (string, error) {
					w.log.add("read")
					return big, nil
				}, ReadOnly())
			}
			if err := Parallel(c, calls...); err != nil {
				return 0, err
			}
			for _, s := range out {
				total += len(s)
			}
			_, err = Step(c, "effect", "", echo)
			return total, err
		})
	})
	id := w.start("wf", "")
	var total int
	must(t, w.result(id, &total))
	equal(t, "bytes", total, n*len(big))
	equal(t, "reads", len(w.log.all()), n)
	equal(t, "events", len(w.events(id)), n+2)
}

func TestReusedCall(t *testing.T) {
	w := newWorld(t, nil)
	var broken atomic.Value
	w.work(w.Client, func(k *Worker) {
		Register(k, "wf", func(c *Context, _ string) (string, error) {
			var out string
			call := Into(&out, "s", "s", w.logged(&broken))
			for range 2 {
				if err := Parallel(c, call); err != nil {
					return "", err
				}
			}
			return out, Parallel(c, call, call)
		})
	})
	must(t, w.result(w.start("wf", ""), nil))
	log := w.log.all()
	slices.Sort(log)
	equal(t, "calls", log, []string{"s 0:0", "s 1:0", "s 2:0", "s 3:0"})
}
