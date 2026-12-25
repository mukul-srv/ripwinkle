package store

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"
)

// together starts the functions at the same moment and waits for all of them.
func together(fns ...func()) {
	start := make(chan struct{})
	var wg sync.WaitGroup
	for _, fn := range fns {
		wg.Go(func() { <-start; fn() })
	}
	close(start)
	wg.Wait()
}

// allow fails the test on any error that a race cannot explain (a deadlock, say).
func allow(t *testing.T, err error, ok ...error) {
	if err == nil {
		return
	}
	for _, e := range ok {
		if errors.Is(err, e) {
			return
		}
	}
	t.Error(err)
}

func TestClaimExactlyOnce(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	const total = 500
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			for range total / 10 {
				if _, _, err := s.CreateRun(ctx, NewRun{Workflow: "wf"}); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()

	var mu sync.Mutex
	seen := map[string]int{}
	for i := range 32 {
		wg.Go(func() {
			for {
				tasks, err := s.Claim(ctx, ClaimParams{WorkerID: fmt.Sprint(i), Workflows: []string{"wf"}, Max: 3})
				if err != nil {
					t.Error(err)
				}
				if len(tasks) == 0 {
					return
				}
				mu.Lock()
				for _, k := range tasks {
					seen[k.Run.ID]++
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	equal(t, len(seen), total)
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("run %s claimed %d times", id, n)
		}
	}
}

// watchLimits samples the running counts until stopped, and returns the highest
// seen for the queue and for one key.
func watchLimits(t *testing.T, s *Store, queue string) (stop func() (total, perKey int)) {
	done := make(chan struct{})
	var wg sync.WaitGroup
	var total, perKey int
	wg.Go(func() {
		for {
			var n, k int
			err := s.pool.QueryRow(ctx, `WITH c AS (SELECT concurrency_key, count(*) AS n FROM runs
				WHERE queue = $1 AND status = 'running' GROUP BY 1)
				SELECT coalesce(sum(n), 0), coalesce(max(n) FILTER (WHERE concurrency_key IS NOT NULL), 0) FROM c`,
				queue).Scan(&n, &k)
			if err != nil {
				t.Error(err)
				return
			}
			total, perKey = max(total, n), max(perKey, k)
			select {
			case <-done:
				return
			case <-time.After(time.Millisecond):
			}
		}
	})
	return func() (int, int) { close(done); wg.Wait(); return total, perKey }
}

func TestConcurrencyLimits(t *testing.T) {
	t.Parallel()
	limit := func(n int) *int { return &n }
	for name, q := range map[string]Queue{
		"max_running": {Name: "default", MaxRunning: limit(3)},
		"per_key":     {Name: "default", MaxRunningPerKey: limit(2)},
		"both":        {Name: "default", MaxRunning: limit(3), MaxRunningPerKey: limit(1)},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newStore(t)
			must(t, s.SetQueue(ctx, q))
			const total = 60
			for i := range total {
				create(t, s, NewRun{ConcurrencyKey: []string{"a", "b", "c"}[i%3]})
			}
			stop := watchLimits(t, s, "default")
			var mu sync.Mutex
			finished := 0
			left := func() int { mu.Lock(); defer mu.Unlock(); return total - finished }
			var wg sync.WaitGroup
			for range 8 {
				wg.Go(func() {
					for left() > 0 && !t.Failed() {
						tasks, err := s.Claim(ctx, ClaimParams{WorkerID: "w", Workflows: []string{"wf"}, Max: 5})
						if err != nil {
							t.Error(err)
							return
						}
						for _, k := range tasks {
							time.Sleep(2 * time.Millisecond)
							allow(t, finish(s, k.Run.ID, k.Epoch, StatusSucceeded, nil, nil))
							mu.Lock()
							finished++
							mu.Unlock()
						}
					}
				})
			}
			wg.Wait()
			n, k := stop()
			t.Logf("most running: %d, per key: %d", n, k)
			if q.MaxRunning != nil && n > *q.MaxRunning {
				t.Errorf("%d running, limit %d", n, *q.MaxRunning)
			}
			if q.MaxRunningPerKey != nil && k > *q.MaxRunningPerKey {
				t.Errorf("%d running for one key, limit %d", k, *q.MaxRunningPerKey)
			}
		})
	}
}

// A saturated key must not hide the runs behind it.
func TestPerKeyLimitSkipsBusyKey(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	one := 1
	must(t, s.SetQueue(ctx, Queue{Name: "default", MaxRunningPerKey: &one}))
	for _, key := range []string{"a", "a", "a", "b", "", ""} {
		create(t, s, NewRun{ConcurrencyKey: key})
	}
	equal(t, len(claim(t, s, "wf", 10)), 4) // a, b and both without a key
	equal(t, len(claim(t, s, "wf", 10)), 0)
}

func TestNoLostWakeupOnSignal(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	for i := range 100 {
		task := running(t, s)
		id := task.Run.ID
		add(t, s, task, 0, "signal_waiting", "go", `{}`)
		together(
			func() { allow(t, s.Suspend(ctx, id, task.Epoch, nil)) },
			func() { allow(t, s.Signal(ctx, id, "go", nil, "")) },
		)
		tasks := claim(t, s, "wf", 1)
		if len(tasks) != 1 {
			t.Fatalf("iteration %d: the wake-up was lost", i)
		}
		equal(t, summary(tasks[0].Events), "[0:signal_waiting 0:signal_received]")
		must(t, finish(s, id, tasks[0].Epoch, StatusSucceeded, nil, nil))
	}
}

func TestNoLostWakeupOnChild(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	for i := range 100 {
		parent := running(t, s)
		id := parent.Run.ID
		_, err := s.StartChild(ctx, id, parent.Epoch, 0, "c", "", NewRun{Workflow: "kid"})
		must(t, err)
		child := claim(t, s, "kid", 1)[0]
		together(
			func() { allow(t, s.Suspend(ctx, id, parent.Epoch, nil)) },
			func() { allow(t, finish(s, child.Run.ID, child.Epoch, StatusSucceeded, nil, nil)) },
		)
		tasks := claim(t, s, "wf", 1)
		if len(tasks) != 1 {
			t.Fatalf("iteration %d: the wake-up was lost", i)
		}
		equal(t, summary(tasks[0].Events), "[0:child_started 0:child_done]")
		must(t, finish(s, id, tasks[0].Epoch, StatusSucceeded, nil, nil))
	}
}

func TestParentAndChildEndingTogether(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	start := func(parent Task, seq int, workflow string) *Run {
		r, err := s.StartChild(ctx, parent.Run.ID, parent.Epoch, seq, "c", "", NewRun{Workflow: workflow})
		must(t, err)
		return r
	}
	for i := range 40 {
		parent := running(t, s)
		id := parent.Run.ID
		a, b := start(parent, 0, "kid"), start(parent, 1, "kid")
		kids := claim(t, s, "kid", 2)
		c := start(parent, 2, "later")
		grandchild := start(kids[0], 0, "later")

		finishing := func(k Task) func() {
			return func() {
				allow(t, finish(s, k.Run.ID, k.Epoch, StatusSucceeded, nil, nil), ErrStaleLease)
			}
		}
		cancelling := func(run string) func() {
			return func() { allow(t, cancel(s, run), ErrInvalidState) }
		}
		parentOps := []func(){
			func() { allow(t, finish(s, id, parent.Epoch, StatusSucceeded, nil, nil), ErrStaleLease) },
			func() { allow(t, s.Suspend(ctx, id, parent.Epoch, nil), ErrStaleLease) },
			func() {
				overdue(t, s, id)
				_, err := s.ReapDeadlines(ctx)
				allow(t, err)
			},
		}
		together(finishing(kids[0]), finishing(kids[1]), cancelling(c.ID), cancelling(grandchild.ID), cancelling(kids[0].Run.ID),
			parentOps[i%len(parentOps)], cancelling(id))

		// whatever won, the parent knows about every child that ended
		allow(t, cancel(s, kids[0].Run.ID), ErrInvalidState)
		done := map[int]bool{}
		evs, err := s.LiveHistory(ctx, id)
		must(t, err)
		for _, e := range evs {
			if e.Type == "child_done" {
				done[*e.Seq] = true
			}
		}
		for seq, child := range []*Run{a, b, c} {
			st := get(t, s, child.ID).Status
			ended := st == StatusSucceeded || st == StatusCancelled || st == StatusDead
			if ended && !done[seq] {
				t.Fatalf("iteration %d: child %d is %s without child_done", i, seq, st)
			}
		}
		// leave nothing claimable for the next iteration
		sql(t, s, `UPDATE runs SET status = 'cancelled' WHERE status IN ('queued','waiting','running')`)
	}
}

// Random valid operations from several goroutines, then the invariants.
func TestRandomOperations(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	seed := uint64(time.Now().UnixNano())
	t.Logf("seed %d", seed)
	maxRunning, perKey, rate := 5, 2, 10000.0
	must(t, s.SetQueue(ctx, Queue{Name: "default", MaxRunning: &maxRunning, MaxRunningPerKey: &perKey,
		StartsPerSecond: &rate}))
	stop := watchLimits(t, s, "default")

	var mu sync.Mutex
	ids := []string{create(t, s, NewRun{}).ID}
	var held []Task // some are stale

	worker := func(n int) {
		rng := rand.New(rand.NewPCG(seed, uint64(n)))
		pick := func(list []string) string { return list[rng.IntN(len(list))] }
		anyID := func() string { mu.Lock(); defer mu.Unlock(); return pick(ids) }
		remember := func(id string) { mu.Lock(); defer mu.Unlock(); ids = append(ids, id) }
		anyTask := func() (Task, bool) {
			mu.Lock()
			defer mu.Unlock()
			if len(held) == 0 {
				return Task{}, false
			}
			return held[len(held)-1-rng.IntN(min(len(held), 8))], true
		}
		races := []error{ErrStaleLease, ErrInvalidState, ErrCompensated, ErrDeadlinePassed, ErrNotFound}
		for range 250 {
			if t.Failed() {
				return
			}
			k, ok := anyTask()
			op := rng.IntN(25)
			if !ok && (op >= 6 && op <= 13 || op == 20 || op == 21) {
				op = 0
			}
			var err error
			switch op {
			case 0, 1, 2:
				var tasks []Task
				tasks, err = s.Claim(ctx, ClaimParams{WorkerID: "w", Workflows: []string{"wf"}, Max: 1 + rng.IntN(3)})
				mu.Lock()
				held = append(held, tasks...)
				mu.Unlock()
			case 3, 4:
				var r *Run
				r, _, err = s.CreateRun(ctx, NewRun{Workflow: "wf", Priority: rng.IntN(3),
					ConcurrencyKey: pick([]string{"", "a", "b"})})
				if err == nil {
					remember(r.ID)
				}
			case 5:
				err = s.Signal(ctx, anyID(), pick([]string{"x", "y"}), nil, "")
			case 6, 7, 8:
				typ := pick([]string{"step_completed", "step_failed", "step_attempt_failed", "step_intent",
					"sleep_started", "signal_waiting", "marker", "unwind_started"})
				name, data := pick([]string{"x", "y"}), fmt.Sprintf(`{"attempt":%d}`, rng.IntN(2))
				switch typ {
				case "sleep_started":
					data = `{"delay_ms":0}`
				case "step_intent":
					data = fmt.Sprintf(`{"attempt":%d,"undo":%t}`, rng.IntN(2), rng.IntN(4) == 0)
				}
				_, err = appendEv(s, k, rng.IntN(6), typ, name, data)
			case 9:
				var child *Run
				child, err = s.StartChild(ctx, k.Run.ID, k.Epoch, rng.IntN(6), "x", "",
					NewRun{Workflow: "wf", ConcurrencyKey: pick([]string{"", "a"}),
						Detached: rng.IntN(4) == 0})
				if err == nil {
					remember(child.ID)
				}
			case 10:
				var wake *time.Time
				if rng.IntN(2) == 0 {
					now := time.Now().Add(-time.Minute)
					wake = &now
				}
				err = s.Suspend(ctx, k.Run.ID, k.Epoch, wake)
			case 11:
				st := pick([]string{StatusSucceeded, StatusDead, StatusBlocked, StatusCancelled})
				res := Result{Status: st, Error: js(fmt.Sprintf(`{"seq":%d}`, rng.IntN(6)))}
				if rng.IntN(2) == 0 {
					res.FailedSeqs, res.NextSeq = []int{rng.IntN(3)}, 3+rng.IntN(3)
				}
				_, err = s.Finish(ctx, k.Run.ID, k.Epoch, res)
			case 12:
				err = s.Release(ctx, k.Run.ID, k.Epoch)
			case 13: // I3: an old epoch is always refused
				old := Task{Run: k.Run, Epoch: k.Epoch - 1}
				_, errAppend := appendEv(s, old, rng.IntN(6), "step_completed", "x", `{}`)
				for _, got := range []error{errAppend, s.Suspend(ctx, k.Run.ID, old.Epoch, nil),
					finish(s, k.Run.ID, old.Epoch, StatusSucceeded, nil, nil), s.Release(ctx, k.Run.ID, old.Epoch)} {
					if !errors.Is(got, ErrStaleLease) && !errors.Is(got, ErrNotFound) { // or pruned
						t.Errorf("old epoch: %v", got)
					}
				}
				_, _, err = s.Heartbeat(ctx, "w", []Lease{{k.Run.ID, k.Epoch}})
			case 14:
				_, err = s.Cancel(ctx, anyID(), rng.IntN(4) == 0)
			case 15:
				err = s.Retry(ctx, anyID(), time.Duration(rng.IntN(2))*time.Hour)
			case 16:
				var fork *Run
				fork, err = s.Fork(ctx, anyID(), rng.IntN(7), nil)
				if err == nil {
					remember(fork.ID)
				}
			case 17, 18:
				_, err = s.pool.Exec(ctx, `UPDATE runs SET lease_until = now() - interval '1 second'
					WHERE id = $1 AND status = 'running'`, anyID())
				if err == nil {
					_, err = s.ReapExpired(ctx)
				}
			case 19:
				_, err = s.pool.Exec(ctx, `UPDATE runs SET deadline_at = now() - interval '1 second'
					WHERE id = $1`, anyID())
				if err == nil {
					_, err = s.ReapDeadlines(ctx)
				}
			case 20: // continue as new
				var next *Run
				next, err = s.Finish(ctx, k.Run.ID, k.Epoch, Result{Status: StatusContinued})
				if next != nil {
					remember(next.ID)
				}
			case 21: // an old chain ID
				err = s.Signal(ctx, k.Run.ID, "x", nil, pick([]string{"", "k"}))
				races := append(races, ErrIdempotencyConflict)
				allow(t, err, races...)
				err = nil
			case 22: // lost claims
				_, err = s.pool.Exec(ctx, `UPDATE runs SET claimed_at = now() - interval '1 minute'
					WHERE id = $1`, anyID())
				if err == nil {
					_, _, err = s.Heartbeat(ctx, "w", nil)
				}
			case 23:
				_, err = s.pool.Exec(ctx, `UPDATE runs SET finished_at = now() - interval '90 days'
					WHERE id = $1 AND finished_at IS NOT NULL`, anyID())
				if err == nil {
					_, err = s.Prune(ctx)
				}
			case 24:
				_, err = s.GetRun(ctx, anyID())
			}
			allow(t, err, races...)
		}
	}
	var wg sync.WaitGroup
	for n := range 6 {
		wg.Go(func() { worker(n) })
	}
	wg.Wait()

	n, k := stop() // I5
	t.Logf("%d runs, most running %d, per key %d", len(ids), n, k)
	if n > maxRunning || k > perKey {
		t.Errorf("I5: %d running (limit %d), %d for one key (limit %d)", n, maxRunning, k, perKey)
	}

	for _, id := range ids {
		evs, err := s.LiveHistory(ctx, id)
		if errors.Is(err, ErrNotFound) {
			continue // pruned
		}
		must(t, err)
		terminals := map[int]int{}
		for _, e := range evs {
			if e.Seq != nil && terminal(e.Type) {
				if terminals[*e.Seq]++; terminals[*e.Seq] > 1 { // I2
					t.Errorf("I2: run %s position %d has two live terminal events: %s", id, *e.Seq, summary(evs))
				}
			}
		}
	}
	count := func(query string) (n int) {
		must(t, s.pool.QueryRow(ctx, query).Scan(&n))
		return n
	}
	// I3: no event was written under an epoch older than one before it
	equal(t, count(`SELECT count(*) FROM (SELECT epoch, lag(epoch) OVER (PARTITION BY run_id ORDER BY id) AS prev
		FROM events) e WHERE epoch < prev`), 0)
	// an ended child has reported to every parent position that still waits for it
	equal(t, count(`SELECT count(*) FROM runs c JOIN events s ON s.run_id = c.parent_id AND s.seq = c.parent_seq
		AND s.type = 'child_started' AND s.data->>'child_run_id' = coalesce(c.first_id, c.id)
		WHERE c.status IN ('succeeded','dead','cancelled')
		AND NOT EXISTS (SELECT 1 FROM events d WHERE d.run_id = s.run_id AND d.seq = s.seq
			AND d.type = 'child_done' AND d.id > s.id)
		AND NOT EXISTS (SELECT 1 FROM events r WHERE r.run_id = s.run_id AND r.type = 'reset' AND r.id > s.id
			AND ((r.data->>'from_seq')::int <= s.seq
				OR s.seq IN (SELECT x::int FROM json_array_elements_text(r.data->'seqs') x)))`), 0)
	// a chain has one newest run
	equal(t, count(`SELECT count(*) FROM (SELECT coalesce(first_id, id) FROM runs WHERE status <> 'continued'
		GROUP BY 1 HAVING count(*) > 1) x`), 0)
	// a pending cancel or deadline is never left asleep
	equal(t, count(`SELECT count(*) FROM runs WHERE status IN ('queued','waiting')
		AND cancel_reason IS NOT NULL AND unwind_at IS NULL AND run_at > clock_timestamp()`), 0)
}

func TestUnknownShardIsNotFound(t *testing.T) {
	s := newStore(t)
	if _, err := s.GetRun(ctx, "s999-x"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetRun: %v, want ErrNotFound", err)
	}
	lost, _, err := s.Heartbeat(ctx, "w", []Lease{{RunID: "s999-x", Epoch: 1}})
	if err != nil || len(lost) != 1 {
		t.Fatalf("Heartbeat: lost %v, err %v", lost, err)
	}
}
