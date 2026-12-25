package ripwinkle

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"path"
	"strings"
	"sync"
	"time"
	"uuid"
)

// TestingT is the part of *testing.T that Torture needs.
type TestingT interface {
	Helper()
	Logf(format string, args ...any)
	Fatalf(format string, args ...any)
}

// TortureOptions may be empty.
type TortureOptions struct {
	Register func(*Worker)   // adds the workflows of child runs
	Started  func(id string) // called for every run, for example to send it signals
	Ended    func(run *Run)  // called for every run at its end, to check its effects
	Cancel   bool            // also cancel the run at the crash; it may then end cancelled
	Timeout  time.Duration   // of one run, default 1 minute
}

// Torture runs a workflow many times. Each run crashes once: before or after
// one of the calls that its worker makes to the server, until every call has had
// both. Every run must end like the first one, which does not crash.
//
// It needs a running server and takes real time, so the input should make the
// workflow wait for milliseconds. The result must not contain values that
// differ from run to run, such as those of RunID, UUID and Now. A crash is a
// worker that makes no more calls: its context ends, and the goroutines of its
// steps can go on for a while, as in a worker that has lost its lease.
func Torture[I, O any](t TestingT, client *Client, workflow func(*Context, I) (O, error), input I, o TortureOptions) {
	t.Helper()
	if o.Timeout <= 0 {
		o.Timeout = time.Minute
	}
	x := &torturer{t: t, client: client, input: input, o: o, next: http.DefaultTransport}
	doomed := *client
	doomed.HTTP = &http.Client{}
	if client.HTTP != nil {
		*doomed.HTTP = *client.HTTP
	}
	if doomed.HTTP.Transport != nil {
		x.next = doomed.HTTP.Transport
	}
	doomed.HTTP.Transport = x
	x.worker = NewWorker(&doomed, WorkerOptions{Queue: "torture-" + uuid.New().String(), Development: true,
		Logger: slog.New(slog.DiscardHandler)})
	if o.Register != nil {
		o.Register(x.worker)
	}
	Register(x.worker, tortured, workflow)

	want := x.run(0, false)
	if strings.HasPrefix(want, "blocked") {
		t.Fatalf("without a crash the run is %s", want)
	}
	calls := x.calls
	for at := 1; ; at++ {
		for _, after := range []bool{false, true} {
			got := x.run(at, after)
			if x.where == "" {
				if at > calls {
					t.Logf("crashed before and after each of %d calls", at-1)
					return
				}
				continue // this run needed fewer calls
			}
			if got != want && !(o.Cancel && strings.HasPrefix(got, "cancelled")) {
				t.Fatalf("after a crash %s\nthe run is %s\nand without it %s", x.where, got, want)
			}
		}
	}
}

const tortured = "torture"

// torturer is a worker for one run at a time and the transport of its client.
type torturer struct {
	t      TestingT
	client *Client // does not crash
	worker *Worker
	input  any
	o      TortureOptions
	next   http.RoundTripper

	mu    sync.Mutex
	c     *Context // the claim that can crash, nil if there is none
	calls int      // of this run
	at    int      // the call to crash at
	after bool
	where string // it has crashed
	dead  bool   // and has not been started again
}

// run returns how the run ended.
func (x *torturer) run(at int, after bool) (outcome string) {
	x.t.Helper()
	x.calls, x.at, x.after, x.where = 0, at, after, ""
	ctx, cancel := context.WithTimeout(context.Background(), x.o.Timeout)
	defer cancel()
	fail := func(err error) {
		if err != nil {
			x.t.Helper()
			x.t.Fatalf("torture, crash %q: %v", x.where, err)
		}
	}
	run, err := x.client.Start(ctx, tortured, x.input, StartOptions{Queue: x.worker.o.Queue})
	fail(err)
	id := run.ID
	if x.o.Started != nil {
		x.o.Started(id)
	}
	for {
		run, err = x.client.get(ctx, id, "?follow=true")
		fail(err)
		wait := time.Second
		switch run.Status {
		case "succeeded", "dead", "cancelled", "blocked":
			wait = 0 // children may be left
		}
		tasks, err := x.worker.claim(ctx, 1, wait)
		fail(err)
		for _, t := range tasks {
			x.execute(ctx, t, run.ID)
		}
		if wait == 0 && len(tasks) == 0 {
			break
		}
	}
	if x.o.Ended != nil {
		x.o.Ended(run)
	}
	outcome = run.Status + " " + string(run.Output)
	if run.Error != nil {
		outcome += run.Error.Code + ": " + run.Error.Message
	}
	return outcome
}

func (x *torturer) execute(ctx context.Context, t task, root string) {
	c := newContext(x.worker.client, x.worker.o.Logger, t)
	c.development = true
	x.mu.Lock()
	x.c = c
	x.calls++ // the claim; a crash before it changes nothing
	if x.calls == x.at {
		x.crash("claim", nil)
		x.dead = x.after
	}
	dead := x.dead
	x.mu.Unlock()
	if !dead {
		c.execute(x.worker.flows[t.Run.Workflow])
	}
	x.mu.Lock()
	dead, x.dead, x.c = x.dead, false, nil
	x.mu.Unlock()
	if !dead {
		return
	}
	c.lose()
	if x.o.Cancel {
		// refused if the run has ended
		_ = x.client.Cancel(ctx, root, false)
	}
	// refused if the last call before the crash gave the lease up
	_ = x.client.do(ctx, callTimeout, clientTries, "POST", "/v1/worker/runs/"+t.Run.ID+"/release", object{"epoch": t.Epoch}, nil)
}

// crash is called under the lock.
func (x *torturer) crash(call string, body []byte) {
	x.dead = true
	x.where = "before"
	if x.after {
		x.where = "after"
	}
	x.where += fmt.Sprintf(" call %d: %s %.300s", x.calls, call, body)
}

var errCrashed = errors.New("crashed")

// RoundTrip makes the calls of the worker until the crash.
func (x *torturer) RoundTrip(r *http.Request) (*http.Response, error) {
	x.mu.Lock()
	defer x.mu.Unlock() // one call at a time, so that no other one overlaps the crash
	if x.c == nil {     // a claim
		x.mu.Unlock()
		defer x.mu.Lock()
		return x.next.RoundTrip(r)
	}
	if x.dead {
		return nil, errCrashed
	}
	x.calls++
	if x.calls != x.at {
		return x.next.RoundTrip(r)
	}
	body := []byte(nil)
	if r.Body != nil {
		var err error
		if body, err = io.ReadAll(r.Body); err != nil {
			return nil, err
		}
		r = r.Clone(r.Context())
		r.Body = io.NopCloser(bytes.NewReader(body))
	}
	if x.after {
		res, err := x.next.RoundTrip(r)
		if err != nil {
			x.calls-- // it did not happen, and comes again
			return nil, err
		}
		_, _ = io.Copy(io.Discard, res.Body)
		res.Body.Close()
	}
	x.crash(path.Base(r.URL.Path), body)
	x.c.lose()
	return nil, errCrashed
}
