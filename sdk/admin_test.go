package ripwinkle

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestClientOperations(t *testing.T) {
	w := newWorld(t, nil)
	var broken atomic.Bool
	broken.Store(true)
	w.work(w.Client, func(worker *Worker) {
		Register(worker, "job", func(c *Context, _ json.RawMessage) (string, error) {
			return Step(c, "s", 0, func(context.Context, int) (string, error) {
				if broken.Load() {
					return "", errors.New("broken")
				}
				return "ok", nil
			}, WithRetry(Retry{Attempts: 1}))
		})
	})

	first, second := w.start("job", 1), w.start("job", 2)
	for _, id := range []string{first, second} {
		if w.result(id, nil) == nil {
			t.Fatal("succeeded")
		}
	}
	list := func(o ListOptions) []string {
		t.Helper()
		runs, _, err := w.List(ctx, o)
		must(t, err)
		ids := []string{}
		for _, r := range runs {
			ids = append(ids, r.ID)
		}
		return ids
	}

	run, err := w.Dismiss(ctx, second)
	must(t, err)
	equal(t, "dismissed", run.DismissedAt != nil, true)
	equal(t, "dismissed list", list(ListOptions{Dismissed: new(true)}), []string{second})
	equal(t, "other list", list(ListOptions{Dismissed: new(false), Status: []string{"dead", "blocked"}}), []string{first})
	equal(t, "all filters", list(ListOptions{Workflow: "job", Queue: "default", Worker: *workerOf(w, first),
		CreatedAfter: run.CreatedAt.Add(-time.Hour), CreatedBefore: run.CreatedAt}), []string{first})
	for name, o := range map[string]ListOptions{"parent": {Parent: first}, "concurrency_key": {ConcurrencyKey: "none"},
		"idempotency_key": {IdempotencyKey: "none"}, "waiting_for": {WaitingFor: "*"}} {
		equal(t, name, list(o), []string{})
	}
	runs, next, err := w.List(ctx, ListOptions{Summary: true, Limit: 1})
	must(t, err)
	equal(t, "summary", []any{runs[0].ID, runs[0].Input == nil, runs[0].Error == nil, runs[0].ErrorPreview != ""}, []any{second, true, true, true})
	equal(t, "next page", list(ListOptions{Cursor: next}), []string{first})

	broken.Store(false)
	_, err = w.Retry(ctx, first, time.Hour)
	must(t, err)
	must(t, w.result(first, nil))

	const big = `{"n":12345678901234567890}`
	fork, err := w.Fork(ctx, first, 0, json.RawMessage(big))
	must(t, err)
	equal(t, "fork input", string(fork.Input), big)
	must(t, w.result(fork.ID, nil))
	same, err := w.Fork(ctx, first, 1, nil)
	must(t, err)
	equal(t, "kept input", string(same.Input), "1")

	schedule := func(paused *bool) (input string, is bool) {
		t.Helper()
		must(t, w.SetSchedule(ctx, "nightly", Schedule{Cron: "@yearly", Workflow: "job", Input: json.RawMessage(big), Overlap: "skip", Paused: paused}))
		var out struct {
			Schedules []struct {
				Input  json.RawMessage
				Paused bool
			}
		}
		must(t, w.do(ctx, callTimeout, 1, "GET", "/v1/schedules", nil, &out))
		return string(out.Schedules[0].Input), out.Schedules[0].Paused
	}
	input, paused := schedule(new(true))
	equal(t, "schedule", []any{input, paused}, []any{big, true})
	_, paused = schedule(nil)
	equal(t, "absent paused keeps", paused, true)
	_, paused = schedule(new(false))
	equal(t, "resumed", paused, false)
	must(t, w.DeleteSchedule(ctx, "nightly"))
	equal(t, "deleted", apiCode(w.DeleteSchedule(ctx, "nightly")), "not_found")

	must(t, w.SetQueue(ctx, "slow", QueueConfig{MaxRunning: new(2), StartsPerSecond: new(1.5), Paused: true}))
	var queues struct{ Queues []json.RawMessage }
	must(t, w.do(ctx, callTimeout, 1, "GET", "/v1/queues", nil, &queues))
	found := false
	for _, raw := range queues.Queues {
		var q struct {
			Name string
			QueueConfig
		}
		var limits QueueConfig
		must(t, json.Unmarshal(raw, &q))
		must(t, json.Unmarshal(raw, &limits))
		if q.Name == "slow" {
			found = true
			equal(t, "queue", []any{*limits.MaxRunning, *limits.StartsPerSecond, limits.MaxDepth == nil, limits.Paused}, []any{2, 1.5, true, true})
		}
	}
	equal(t, "queue found", found, true)
	equal(t, "bad limit", apiCode(w.SetQueue(ctx, "slow", QueueConfig{MaxDepth: new(0)})), "invalid")
}

func workerOf(w *world, id string) (worker *string) {
	w.t.Helper()
	must(w.t, w.pool.QueryRow(ctx, "SELECT worker_id FROM runs WHERE id = $1", id).Scan(&worker))
	return worker
}
