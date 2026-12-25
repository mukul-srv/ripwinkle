package ripwinkle

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
)

func TestShadowReplay(t *testing.T) {
	w := newWorld(t, nil)
	var n atomic.Int64 // what a workflow must not use
	next := func() string { return fmt.Sprint(n.Add(1)) }
	undo := WithCompensation(func(context.Context, *string) error { return nil })
	flows := map[string]struct {
		flow func(*Context, string) (string, error)
		want string
	}{
		"output": {func(c *Context, _ string) (string, error) { return next(), nil }, "output is"},
		"input": {func(c *Context, _ string) (string, error) {
			return Step(c, "s", next(), func(context.Context, string) (string, error) { return "", nil })
		}, "has given it another input"},
		"read-only": {func(c *Context, _ string) (string, error) {
			return Step(c, "r", next(), func(context.Context, string) (string, error) { return "", nil }, ReadOnly())
		}, `issues "r"`},
		"order": {func(c *Context, _ string) (string, error) {
			names := []string{"a", "b"}
			if n.Add(1)%2 == 0 {
				names = []string{"b", "a"}
			}
			for _, name := range names {
				if _, err := Step(c, name, "", echo); err != nil {
					return "", err
				}
			}
			return "", nil
		}, "in the replay"},
		"missing": {func(c *Context, _ string) (string, error) {
			if n.Add(1)%2 == 0 {
				return "", nil
			}
			return Step(c, "s", "", echo)
		}, "returned without it"},
		"undo": {func(c *Context, _ string) (string, error) {
			_, err := Step(c, "s", "", echo, undo)
			if n.Add(1)%2 == 0 {
				err = errors.New("sometimes")
			}
			return "", err
		}, "undoes its steps"},
		"error": {func(c *Context, _ string) (string, error) { return "", errors.New(next()) }, "error is"},
		"next":  {func(c *Context, _ string) (string, error) { return "", ContinueAsNew(next()) }, "input is"},
	}
	w.work(w.Client, func(k *Worker) {
		for name, f := range flows {
			// each run starts at an odd number
			Register(k, name, func(c *Context, in string) (string, error) {
				if c.replay == nil {
					n.Store(0)
				}
				return f.flow(c, in)
			})
		}
	})
	for name, f := range flows {
		err := w.result(w.start(name, ""), nil)
		if !errors.Is(err, &Error{Code: "blocked"}) || !strings.Contains(err.Error(), f.want) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestDifferenceInProduction(t *testing.T) {
	w := newWorld(t, nil)
	var n atomic.Int64
	worker := NewWorker(w.Client, WorkerOptions{Logger: quiet})
	Register(worker, "wf", func(c *Context, _ string) (int64, error) { return n.Add(1), nil })
	running, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- worker.Run(running) }()
	defer func() { cancel(); must(t, <-done) }()
	id := w.start("wf", "")
	var out int
	must(t, w.result(id, &out))
	equal(t, "output", out, 1)
	h, err := w.History(ctx, id)
	must(t, err)
	flag := ""
	for _, e := range h.Events {
		if e.Type == "replay_differed" {
			flag = string(e.Data)
		}
	}
	if !strings.Contains(flag, "output is 1, and 2") {
		t.Errorf("flag %q", flag)
	}
}

func TestReplayOfHistory(t *testing.T) {
	w := newWorld(t, nil)
	flow := func(names ...string) func(*Context, string) (string, error) {
		return func(c *Context, _ string) (string, error) {
			c.UUID()
			for _, name := range names {
				var opts []Option
				if strings.HasPrefix(name, "read") {
					opts = append(opts, ReadOnly())
				} else {
					opts = append(opts, WithCompensation(func(context.Context, *string) error { return nil }))
				}
				if _, err := Step(c, name, name, echo, opts...); err != nil {
					return "", err
				}
			}
			if _, err := WaitSignal[string](c, "go", 0); err != nil {
				return "", err
			}
			return "", errors.New("refused")
		}
	}
	w.work(w.Client, func(k *Worker) { Register(k, "wf", flow("a", "b")) })
	id := w.start("wf", "")
	w.status(id, "waiting")
	check := func(when string) {
		t.Helper()
		h, err := w.History(ctx, id)
		must(t, err)
		raw, err := json.Marshal(h) // as a file would keep it
		must(t, err)
		h = &History{}
		must(t, json.Unmarshal(raw, h))
		for _, c := range []struct {
			names         []string
			waiting, done string
		}{
			{[]string{"a", "b"}, "", ""},
			{[]string{"b", "a"}, "", ""},
			{[]string{"a"}, `from "b" on: the workflow waits for "go" first`, `position 2 of the history is "b"`},
			{[]string{"a", "new", "b"}, `issues step "new"`, `position 2 of the history is "b"`},
			{[]string{"a", "read", "b"}, `from "b" on: the workflow issues "read" first`, `position 2 of the history is "b"`},
		} {
			want := c.waiting
			if when == "undone" { // the unwind closes the function at the first new command
				want = c.done
			}
			err := Replay(h, flow(c.names...))
			if (err == nil) != (want == "") || err != nil && !strings.Contains(err.Error(), want) {
				t.Errorf("%s, %v: %v", when, c.names, err)
			}
		}
	}
	check("waiting")
	must(t, w.Signal(ctx, id, "go", "", ""))
	if err := w.result(id, nil); err == nil {
		t.Error("no error")
	}
	check("undone")
}

func TestReplayAfterRetry(t *testing.T) {
	reset := event{Type: "reset", Data: json.RawMessage(`{"seqs":[0],"from_seq":1}`)}
	h := &History{Run: &Run{ID: "r", Input: json.RawMessage(`""`)}, Events: []event{
		record(0, "a", "", "step_failed", object{"error": &Error{Code: "x"}}),
		record(1, "old", "", "step_completed", object{"result": ""}), reset}}
	must(t, Replay(h, func(c *Context, _ string) (string, error) { return Step(c, "a", "", echo) }))
	h.Events = h.Events[:2]
	if err := Replay(h, func(c *Context, _ string) (string, error) { return Step(c, "a", "", echo) }); err == nil {
		t.Error("the step old is missed without the reset")
	}
}

type fatal struct {
	*testing.T
	message string
}

func (f *fatal) Fatalf(format string, args ...any) {
	f.message = fmt.Sprintf(format, args...)
	panic(f)
}
