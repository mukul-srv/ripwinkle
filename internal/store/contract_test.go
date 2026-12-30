package store

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

func startChild(t testing.TB, s *Store, parent Task, seq int, n NewRun) *Run {
	t.Helper()
	if n.Workflow == "" {
		n.Workflow = "kid"
	}
	r, err := s.StartChild(ctx, parent.Run.ID, parent.Epoch, seq, "c", "", n)
	must(t, err)
	return r
}

// reclaim suspends the run until now and claims it again.
func reclaim(t testing.TB, s *Store, task Task) Task {
	t.Helper()
	now := time.Now().Add(-time.Minute)
	must(t, s.Suspend(ctx, task.Run.ID, task.Epoch, &now))
	return claimOne(t, s)
}

func reapDeadlines(t testing.TB, s *Store) {
	t.Helper()
	_, err := s.ReapDeadlines(ctx)
	must(t, err)
}

func TestNULPayloadsAndFingerprints(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	const nul = `"a\u0000b"`
	n := NewRun{Workflow: "wf", IdempotencyKey: "k", Input: js(`{"s":` + nul + `,"n":1}`)}
	id := create(t, s, n).ID
	n.Input = js(`{"n":1, "s":` + nul + `}`)
	equal(t, create(t, s, n).ID, id)
	must(t, s.Signal(ctx, id, "go", js(nul), "k"))
	must(t, s.Signal(ctx, id, "go", js(nul), "k"))

	task := claimOne(t, s)
	ev := []NewEvent{{0, "step_completed", "a", js(`{"result":` + nul + `}`), "f0"}}
	first, err := s.AppendEvents(ctx, id, task.Epoch, ev)
	must(t, err)
	equal(t, first[0].FP, "f0")
	again, err := s.AppendEvents(ctx, id, task.Epoch, ev)
	must(t, err)
	equal(t, again[0].ID, first[0].ID)
	ev[0].FP = "other"
	_, err = s.AppendEvents(ctx, id, task.Epoch, ev)
	wantErr(t, err, ErrInvalidState)
	add(t, s, task, 1, "marker", "now", `{"value":`+nul+`}`)
	add(t, s, task, 2, "signal_waiting", "go", `{}`)
	child, err := s.StartChild(ctx, id, task.Epoch, 3, "c", "f3", NewRun{Workflow: "kid", Input: js(nul)})
	must(t, err)
	k := claim(t, s, "kid", 1)[0]
	equal(t, k.Run.ID, child.ID)
	must(t, finish(s, child.ID, k.Epoch, StatusSucceeded, js(nul), nil))

	task = reclaim(t, s, task)
	equal(t, summary(task.Events),
		"[0:step_completed 1:marker 2:signal_waiting 2:signal_received 3:child_started 3:child_done]")
	equal(t, string(task.Events[3].Data), `{"payload":`+nul+`}`)
	equal(t, task.Events[5].FP, "f3")
	if !strings.Contains(string(task.Events[5].Data), `a\u0000b`) {
		t.Fatalf("child_done = %s", task.Events[5].Data)
	}
	must(t, finish(s, id, task.Epoch, StatusDead, js(nul), js(nul)))
	equal(t, string(get(t, s, id).Output), nul)
	fork, err := s.Fork(ctx, id, 9, nil)
	must(t, err)
	evs, err := s.LiveHistory(ctx, fork.ID)
	must(t, err)
	equal(t, evs[0].FP, "f0")
	equal(t, string(evs[0].Data), `{"result":`+nul+`}`)
}

func TestOutageCrashesNoRun(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	s.Lease = 300 * time.Millisecond
	reap := func() int {
		n, err := s.ReapExpired(ctx)
		must(t, err)
		return n
	}
	task := running(t, s)
	id := task.Run.ID
	equal(t, reap(), 0)
	time.Sleep(2 * s.Lease) // longer than the lease
	sql(t, s, `UPDATE reaper SET last_reap_at = now() - interval '11 seconds'`)
	equal(t, reap(), 0)
	equal(t, reap(), 0) // still inside the quiet lease
	lost, _, err := s.Heartbeat(ctx, "w", []Lease{{id, task.Epoch}})
	must(t, err)
	equal(t, len(lost), 0)
	time.Sleep(2 * s.Lease)
	equal(t, reap(), 1) // a worker that stayed away is reaped after it
	equal(t, status(t, s, id, StatusQueued).Crashes, 1)
}

func TestProgressClearsCrashes(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	one := 1
	id := create(t, s, NewRun{MaxCrashes: &one}).ID
	for i := range 4 {
		task := claimOne(t, s)
		add(t, s, task, i, "step_completed", "a", `{}`)
		equal(t, get(t, s, id).Crashes, 0)
		expire(t, s, id)
		_, err := s.ReapExpired(ctx)
		must(t, err)
		equal(t, status(t, s, id, StatusQueued).Crashes, 1)
	}
}

// Lease times are taken after the wait for the row lock.
func TestClockAfterLockWait(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	task := running(t, s)
	id := task.Run.ID
	tx, err := s.pool.Begin(ctx)
	must(t, err)
	_, err = tx.Exec(ctx, `SELECT 1 FROM runs WHERE id = $1 FOR UPDATE`, id)
	must(t, err)
	done := make(chan error)
	go func() {
		_, _, err := s.Heartbeat(ctx, "w", []Lease{{id, task.Epoch}})
		done <- err
	}()
	time.Sleep(300 * time.Millisecond)
	var unlocked time.Time
	must(t, tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&unlocked))
	must(t, tx.Commit(ctx))
	must(t, <-done)
	if until := *get(t, s, id).LeaseUntil; until.Before(unlocked.Add(s.Lease)) {
		t.Fatalf("lease runs from before the lock: %v", unlocked.Add(s.Lease).Sub(until))
	}
}

func TestFullKeyDoesNotHideWork(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	one := 1
	must(t, s.SetQueue(ctx, Queue{Name: "default", MaxRunningPerKey: &one}))
	for range 40 {
		create(t, s, NewRun{ConcurrencyKey: "a"})
	}
	create(t, s, NewRun{ConcurrencyKey: "b"})
	create(t, s, NewRun{})
	equal(t, len(claim(t, s, "wf", 3)), 3)
	equal(t, len(claim(t, s, "wf", 3)), 0)
}

func TestStartRate(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	rate := 5.0
	must(t, s.SetQueue(ctx, Queue{Name: "default", StartsPerSecond: &rate}))
	for range 30 {
		create(t, s, NewRun{})
	}
	begin := time.Now()
	var mu sync.Mutex
	started := 0
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			tasks, err := s.Claim(ctx, ClaimParams{WorkerID: "w", Workflows: []string{"wf"}, Max: 10})
			if err != nil {
				t.Error(err)
			}
			mu.Lock()
			started += len(tasks)
			mu.Unlock()
		})
	}
	wg.Wait()
	if most := 5 + int(time.Since(begin).Seconds()*rate) + 1; started < 5 || started > most {
		t.Fatalf("%d starts, want 5 to %d", started, most)
	}
	time.Sleep(450 * time.Millisecond)
	if n := len(claim(t, s, "wf", 10)); n < 2 || n > 5 {
		t.Fatalf("%d starts after a refill", n)
	}

	slow := 0.001
	must(t, s.SetQueue(ctx, Queue{Name: "slow", StartsPerSecond: &slow}))
	create(t, s, NewRun{Queue: "slow"})
	create(t, s, NewRun{Queue: "slow"})
	for _, want := range []int{1, 0} {
		tasks, err := s.Claim(ctx, ClaimParams{WorkerID: "w", Queue: "slow", Workflows: []string{"wf"}, Max: 10})
		must(t, err)
		equal(t, len(tasks), want)
	}
}

func TestRetryRefusals(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	task := running(t, s)
	id := task.Run.ID
	add(t, s, task, 0, "step_intent", "pay", `{"undo":true}`)
	add(t, s, task, 0, "step_completed", "pay", `{}`)
	add(t, s, task, 1, "step_failed", "ship", `{}`)
	add(t, s, task, 0, "unwind_started", "", `{}`)
	add(t, s, task, 2, "step_completed", "undo pay", `{}`)
	_, err := s.Finish(ctx, id, task.Epoch, Result{Status: StatusDead, FailedSeqs: []int{1}, NextSeq: 2})
	must(t, err)
	wantErr(t, retry(s, id), ErrCompensated)
	// nor can a fork keep the result that was undone
	_, err = s.Fork(ctx, id, 1, nil)
	wantErr(t, err, ErrCompensated)
	fork, err := s.Fork(ctx, id, 0, nil)
	must(t, err)
	equal(t, history(t, s, fork.ID), "[]")
}

func TestForkAndCompensations(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	task := running(t, s)
	id := task.Run.ID
	add(t, s, task, 0, "step_completed", "a", `{}`)
	add(t, s, task, 1, "step_intent", "pay", `{"undo":true}`)
	add(t, s, task, 1, "step_completed", "pay", `{}`)
	add(t, s, task, 2, "step_intent", "once", `{}`)
	add(t, s, task, 2, "step_completed", "once", `{}`)
	add(t, s, task, 3, "step_intent", "ship", `{"undo":true}`)
	startChild(t, s, task, 4, NewRun{})

	// the fork can still undo what it took over
	fork, err := s.Fork(ctx, id, 9, nil)
	must(t, err)
	equal(t, history(t, s, fork.ID), "[0:step_completed 1:step_intent 1:step_completed 2:step_completed]")
	k := claimOne(t, s)
	equal(t, k.Run.ID, fork.ID)
	_, err = s.Finish(ctx, fork.ID, k.Epoch, Result{Status: StatusContinued})
	wantErr(t, err, ErrInvalidState)

	refused := func() {
		t.Helper()
		_, err := s.Fork(ctx, id, 2, nil)
		wantErr(t, err, ErrCompensated)
		fork, err := s.Fork(ctx, id, 1, nil)
		must(t, err)
		equal(t, history(t, s, fork.ID), "[0:step_completed]")
	}
	must(t, cancel(s, id))
	refused() // about to be undone
	add(t, s, task, 0, "unwind_started", "", ``)
	refused()
	must(t, finish(s, id, task.Epoch, StatusCancelled, nil, nil))
	refused()

	// a child that the end of the source cancelled is not copied
	sql(t, s, `UPDATE runs SET status = 'cancelled' WHERE status = 'queued'`)
	task = running(t, s)
	startChild(t, s, task, 0, NewRun{})
	add(t, s, task, 1, "step_completed", "a", `{}`)
	must(t, finish(s, task.Run.ID, task.Epoch, StatusDead, nil, nil))
	equal(t, history(t, s, task.Run.ID), "[0:child_started 0:child_done 1:step_completed]")
	fork, err = s.Fork(ctx, task.Run.ID, 9, nil)
	must(t, err)
	equal(t, history(t, s, fork.ID), "[1:step_completed]")
}

func TestUnwind(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	task := running(t, s)
	id := task.Run.ID
	add(t, s, task, 0, "step_completed", "a", `{}`)
	add(t, s, task, 1, "sleep_started", "nap", `{"delay_ms":100}`)
	must(t, s.Suspend(ctx, id, task.Epoch, ptr(time.Now().Add(time.Hour))))
	must(t, cancel(s, id))
	equal(t, *status(t, s, id, StatusWaiting).CancelReason, "cancel")
	time.Sleep(150 * time.Millisecond) // the sleep is due, but cancelled

	task = claimOne(t, s)
	equal(t, summary(task.Events), "[0:step_completed 1:sleep_started unwind_started]")
	equal(t, string(task.Events[2].Data), `{"at_seq":2,"open":[1],"reason":"cancel"}`)
	equal(t, add(t, s, task, 0, "unwind_started", "", `{}`).ID, task.Events[2].ID) // written once
	_, err := appendEv(s, task, 1, "step_completed", "nap", `{}`)
	wantErr(t, err, ErrInvalidState)
	_, err = s.StartChild(ctx, id, task.Epoch, 2, "c", "", NewRun{Workflow: "kid"})
	wantErr(t, err, ErrInvalidState)
	add(t, s, task, 2, "step_completed", "undo a", `{}`)

	// a blocked unwind resumes with nothing redone
	must(t, finish(s, id, task.Epoch, StatusBlocked, nil, nil))
	wantErr(t, cancel(s, id), ErrInvalidState)
	must(t, retry(s, id))
	task = claimOne(t, s)
	equal(t, summary(task.Events), "[0:step_completed 1:sleep_started 2:step_completed unwind_started]")
	must(t, finish(s, id, task.Epoch, StatusSucceeded, nil, nil)) // too late to succeed
	status(t, s, id, StatusCancelled)

	// force
	task = running(t, s)
	id = task.Run.ID
	add(t, s, task, 0, "step_completed", "a", `{}`)
	_, err = s.Cancel(ctx, id, true)
	wantErr(t, err, ErrInvalidState)
	must(t, finish(s, id, task.Epoch, StatusBlocked, nil, nil))
	forced, err := s.Cancel(ctx, id, true)
	must(t, err)
	equal(t, forced, true)
	status(t, s, id, StatusCancelled)

	// a deadline on a waiting run with history
	task = running(t, s)
	id = task.Run.ID
	add(t, s, task, 0, "step_completed", "a", `{}`)
	must(t, s.Suspend(ctx, id, task.Epoch, nil))
	overdue(t, s, id)
	reapDeadlines(t, s)
	task = claimOne(t, s)
	equal(t, task.Events[1].Type, "unwind_started")
	must(t, finish(s, id, task.Epoch, StatusDead, nil, js(`{"code":"compensation_failed"}`)))
	equal(t, string(status(t, s, id, StatusDead).Error), `{"code":"compensation_failed"}`)
}

// A child result that the unwinding worker never saw stays out of later replays.
func TestUnwindHidesLateChildResult(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	task := running(t, s)
	id := task.Run.ID
	startChild(t, s, task, 0, NewRun{})
	must(t, cancel(s, id)) // the queued child ends here, during the claim
	add(t, s, task, 0, "unwind_started", "", `{}`)
	equal(t, history(t, s, id), "[0:child_started unwind_started]")
	must(t, s.Release(ctx, id, task.Epoch))
	equal(t, summary(claimOne(t, s).Events), "[0:child_started unwind_started]")
}

// A result that arrives during the unwinding claim is live only if the worker
// says that it has it, so that the first unwind and every replay agree.
func TestUnwindAndResultsOfTheClaim(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	task := running(t, s)
	id := task.Run.ID
	request(t, s, task, 0, "")
	settled(t, s, sendCall(t, s), Answered)
	must(t, s.Release(ctx, id, task.Epoch))
	task = claimOne(t, s) // 0 is from before this claim
	for _, seq := range []int{1, 2} {
		request(t, s, task, seq, "")
		settled(t, s, sendCall(t, s), Answered)
	}
	request(t, s, task, 3, `,"mode":"check"`)
	settled(t, s, sendCall(t, s), Unknown)
	add(t, s, task, 3, "http_done", "call", `{"outcome":"checked"}`) // the worker's own
	for _, seq := range []int{4, 5} {
		startChild(t, s, task, seq, NewRun{Workflow: "kid"})
		kid := claim(t, s, "kid", 1)[0]
		must(t, finish(s, kid.Run.ID, kid.Epoch, StatusSucceeded, js(`1`), nil))
	}
	request(t, s, task, 6, "")
	must(t, cancel(s, id))

	for _, bad := range []string{`{"seen":[6]}`, `{"seen":[9]}`, `{"seen":"x"}`} {
		_, err := appendEv(s, task, 0, "unwind_started", "", bad)
		wantErr(t, err, ErrInvalid)
	}
	e := add(t, s, task, 0, "unwind_started", "", `{"seen":[0,1,3,4]}`)
	equal(t, string(e.Data), `{"at_seq":7,"open":[2,5,6],"reason":"cancel"}`)
	equal(t, add(t, s, task, 0, "unwind_started", "", `{"seen":[2]}`).ID, e.ID)
	const want = "[0:http_requested 0:http_sending 0:http_done 1:http_requested 1:http_sending 1:http_done " +
		"2:http_requested 2:http_sending 3:http_requested 3:http_sending 3:http_unknown 3:http_done " +
		"4:child_started 4:child_done 5:child_started 6:http_requested unwind_started]"
	equal(t, history(t, s, id), want)
	must(t, s.Release(ctx, id, task.Epoch))
	equal(t, summary(claimOne(t, s).Events), want)
}

// The first event of a fork can be an http_done without its request.
func TestUnwindOfForkedCall(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	task := running(t, s)
	request(t, s, task, 0, "")
	settled(t, s, sendCall(t, s), Answered)
	must(t, finish(s, task.Run.ID, task.Epoch, StatusSucceeded, js(`1`), nil))
	f, err := s.Fork(ctx, task.Run.ID, 1, nil)
	must(t, err)
	must(t, cancel(s, f.ID))
	equal(t, summary(claimOne(t, s).Events), "[0:http_done unwind_started]")
	equal(t, lastData(t, s, f.ID), `{"at_seq":1,"open":[],"reason":"cancel"}`)
}

func ptr[T any](v T) *T { return &v }

func TestCascade(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	tree := func() (parent Task, child, grandchild, detached *Run) {
		parent = running(t, s)
		child = startChild(t, s, parent, 0, NewRun{})
		detached = startChild(t, s, parent, 1, NewRun{Workflow: "later", Detached: true})
		k := claim(t, s, "kid", 1)[0]
		grandchild = startChild(t, s, k, 0, NewRun{Workflow: "later"})
		must(t, s.Suspend(ctx, k.Run.ID, k.Epoch, nil))
		return parent, child, grandchild, detached
	}
	check := func(child, grandchild, detached *Run) {
		t.Helper()
		status(t, s, grandchild.ID, StatusCancelled)
		status(t, s, detached.ID, StatusQueued)
		// the child has history, so it unwinds
		equal(t, *status(t, s, child.ID, StatusWaiting).CancelReason, "cancel")
		k := claim(t, s, "kid", 1)[0]
		must(t, finish(s, k.Run.ID, k.Epoch, StatusCancelled, nil, nil))
		status(t, s, child.ID, StatusCancelled)
	}

	parent, child, grandchild, detached := tree()
	must(t, cancel(s, parent.Run.ID))
	check(child, grandchild, detached)
	// a child started after the cancel is cancelled at once
	equal(t, startChild(t, s, parent, 2, NewRun{}).Status, StatusCancelled)
	must(t, finish(s, parent.Run.ID, parent.Epoch, StatusCancelled, nil, nil))

	parent, child, grandchild, detached = tree()
	must(t, finish(s, parent.Run.ID, parent.Epoch, StatusDead, nil, nil))
	check(child, grandchild, detached)
}

// Parents, children and grandchildren ending from all sides must not deadlock.
func TestCascadeRaces(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	one := 100
	must(t, s.SetQueue(ctx, Queue{Name: "default", MaxRunning: &one}))
	for i := range 30 {
		root := running(t, s)
		startChild(t, s, root, 0, NewRun{})
		startChild(t, s, root, 1, NewRun{})
		kids := claim(t, s, "kid", 2)
		startChild(t, s, kids[0], 0, NewRun{Workflow: "leaf"})
		startChild(t, s, kids[1], 0, NewRun{Workflow: "leaf"})
		leaves := claim(t, s, "leaf", 2)
		races := []error{ErrStaleLease, ErrInvalidState}
		end := func(k Task, st string) func() {
			return func() { allow(t, finish(s, k.Run.ID, k.Epoch, st, nil, nil), races...) }
		}
		stop := func(id string) func() { return func() { allow(t, cancel(s, id), races...) } }
		fns := []func(){
			stop(root.Run.ID), stop(kids[0].Run.ID), end(kids[1], StatusDead), end(leaves[0], StatusSucceeded),
			end(leaves[1], StatusDead),
			func() {
				_, err := s.StartChild(ctx, kids[0].Run.ID, kids[0].Epoch, 1, "c", "", NewRun{Workflow: "leaf"})
				allow(t, err, races...)
			},
			func() {
				_, err := s.Claim(ctx, ClaimParams{WorkerID: "w", Workflows: []string{"wf"}, Max: 5})
				allow(t, err)
			},
		}
		if i%2 == 0 {
			fns = append(fns, end(root, StatusDead))
		} else {
			fns = append(fns, func() {
				overdue(t, s, root.Run.ID)
				_, err := s.ReapDeadlines(ctx)
				allow(t, err)
			})
		}
		together(fns...)
		sql(t, s, `UPDATE runs SET status = 'cancelled' WHERE status IN ('queued','waiting','running','blocked')`)
	}
}

func TestCancelRaces(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	for i := range 60 {
		task := running(t, s)
		id := task.Run.ID
		startChild(t, s, task, 0, NewRun{})
		k := claim(t, s, "kid", 1)[0]
		add(t, s, task, 1, "signal_waiting", "go", `{}`)
		other := []func(){
			func() { allow(t, s.Suspend(ctx, id, task.Epoch, nil), ErrStaleLease) },
			func() { allow(t, finish(s, id, task.Epoch, StatusSucceeded, nil, nil), ErrStaleLease) },
			func() { allow(t, s.Release(ctx, id, task.Epoch), ErrStaleLease) },
		}
		together(
			func() { allow(t, cancel(s, id), ErrInvalidState) },
			other[i%3],
			func() { allow(t, finish(s, k.Run.ID, k.Epoch, StatusSucceeded, nil, nil), ErrStaleLease) },
		)
		// the run ended, or the cancel is waiting for a claim or the worker
		r := get(t, s, id)
		switch r.Status {
		case StatusSucceeded:
		case StatusRunning:
			equal(t, *r.CancelReason, "cancel")
			must(t, finish(s, id, task.Epoch, StatusCancelled, nil, nil))
		default:
			tasks := claim(t, s, "wf", 1)
			if len(tasks) != 1 {
				t.Fatalf("iteration %d: a %s run cannot be claimed to unwind", i, r.Status)
			}
			equal(t, tasks[0].Events[len(tasks[0].Events)-1].Type, "unwind_started")
			must(t, finish(s, id, tasks[0].Epoch, StatusCancelled, nil, nil))
		}
		sql(t, s, `UPDATE runs SET status = 'cancelled' WHERE status IN ('queued','waiting','running')`)
	}
}

func TestContinueAsNew(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	parent := running(t, s)
	first := startChild(t, s, parent, 0, NewRun{Deadline: time.Hour, ConcurrencyKey: "c"})
	must(t, s.Suspend(ctx, parent.Run.ID, parent.Epoch, nil))

	next := func(input string) *Run {
		k := claim(t, s, "kid", 1)[0]
		r, err := s.Finish(ctx, k.Run.ID, k.Epoch, Result{Status: StatusContinued, Input: js(input)})
		must(t, err)
		status(t, s, k.Run.ID, StatusContinued)
		return r
	}
	second := next(`2`)
	third := next(`3`)
	equal(t, *third.FirstID, first.ID)
	equal(t, *third.ParentID, parent.Run.ID)
	equal(t, *third.ConcurrencyKey, "c")
	equal(t, third.DeadlineAt.Equal(*first.DeadlineAt), true)
	equal(t, len(claim(t, s, "wf", 1)), 0) // the parent still waits

	// a signal to any old ID reaches the newest run
	must(t, s.Signal(ctx, first.ID, "go", js(`1`), "k"))
	must(t, s.Signal(ctx, second.ID, "go", js(`1`), "k"))
	k := claim(t, s, "kid", 1)[0]
	add(t, s, k, 0, "signal_waiting", "go", `{}`)
	k2 := reclaimKid(t, s, k)
	equal(t, summary(k2.Events), "[0:signal_waiting 0:signal_received]")
	must(t, finish(s, k2.Run.ID, k2.Epoch, StatusSucceeded, js(`9`), nil))

	parent = claimOne(t, s)
	var d childData
	must(t, json.Unmarshal(parent.Events[1].Data, &d))
	equal(t, d.ChildRunID, third.ID)
	equal(t, string(d.Result), `9`)
}

func reclaimKid(t testing.TB, s *Store, k Task) Task {
	t.Helper()
	must(t, s.Suspend(ctx, k.Run.ID, k.Epoch, ptr(time.Now().Add(-time.Minute))))
	return claim(t, s, "kid", 1)[0]
}

func TestContinueAsNewKeyAndRefusals(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	n := NewRun{Workflow: "wf", IdempotencyKey: "k", Input: js(`1`)}
	first := create(t, s, n)
	task := claimOne(t, s)
	id := task.Run.ID
	continued := Result{Status: StatusContinued, Input: js(`2`)}
	refused := func() {
		t.Helper()
		_, err := s.Finish(ctx, id, task.Epoch, continued)
		wantErr(t, err, ErrInvalidState)
		status(t, s, id, StatusRunning)
	}
	child := startChild(t, s, task, 0, NewRun{})
	refused()
	must(t, cancel(s, child.ID))
	add(t, s, task, 1, "step_intent", "pay", `{"undo":true}`)
	refused()
	add(t, s, task, 1, "step_failed", "pay", `{}`) // nothing left to undo
	startChild(t, s, task, 2, NewRun{Detached: true})
	next, err := s.Finish(ctx, id, task.Epoch, continued)
	must(t, err)
	equal(t, history(t, s, next.ID), "[]")

	// the key follows the chain and still answers for its first input
	equal(t, create(t, s, n).ID, next.ID)
	equal(t, first.ID, id)

	// a cancel to the old ID reaches the successor
	must(t, cancel(s, id))
	status(t, s, next.ID, StatusCancelled)

	// with a cancel pending there is no successor
	task = running(t, s)
	must(t, cancel(s, task.Run.ID))
	gone, err := s.Finish(ctx, task.Run.ID, task.Epoch, continued)
	must(t, err)
	equal(t, gone == nil, true)
	status(t, s, task.Run.ID, StatusCancelled)
}

func TestUnreceivedClaimIsReleased(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	held, lost := running(t, s), running(t, s)
	beat := func() {
		_, _, err := s.Heartbeat(ctx, "w", []Lease{{held.Run.ID, held.Epoch}})
		must(t, err)
	}
	beat()
	status(t, s, lost.Run.ID, StatusRunning) // claimed a moment ago
	sql(t, s, `UPDATE runs SET claimed_at = now() - interval '11 seconds'`)
	beat()
	status(t, s, held.Run.ID, StatusRunning)
	equal(t, status(t, s, lost.Run.ID, StatusQueued).Crashes, 0)
}

func TestStartKeyExpiresOnlyAfterPruning(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	request := NewRun{Workflow: "wf", IdempotencyKey: "order-42", Input: js(`1`)}
	id := create(t, s, request).ID
	task := claimOne(t, s)
	must(t, finish(s, id, task.Epoch, StatusSucceeded, nil, nil))
	sql(t, s, `UPDATE runs SET finished_at = now() - interval '31 days' WHERE id = $1`, id)
	equal(t, create(t, s, request).ID, id)
	n, err := s.Prune(ctx)
	must(t, err)
	equal(t, n, 1)
	next := create(t, s, request).ID
	if next == id {
		t.Fatal("pruned run retained its start key")
	}
	equal(t, create(t, s, request).ID, next)
}

func TestPrune(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	done := func(st string) string {
		task := running(t, s)
		must(t, finish(s, task.Run.ID, task.Epoch, st, nil, nil))
		return task.Run.ID
	}
	old, dead, recent := done(StatusSucceeded), done(StatusDead), ""
	parent := running(t, s)
	child := startChild(t, s, parent, 0, NewRun{})
	k := claim(t, s, "kid", 1)[0]
	must(t, finish(s, child.ID, k.Epoch, StatusSucceeded, nil, nil))
	sql(t, s, `UPDATE runs SET finished_at = now() - interval '31 days' WHERE finished_at IS NOT NULL`)
	recent = done(StatusSucceeded)
	sql(t, s, fmt.Sprintf(`INSERT INTO runs (workflow, queue, input, max_crashes, status, finished_at)
		SELECT 'x', 'default', 'null', 5, 'cancelled', now() - interval '31 days' FROM generate_series(1, %d)`, pruneBatch))
	total := 0
	for {
		n, err := s.Prune(ctx)
		must(t, err)
		if n == 0 {
			break
		}
		if n > pruneBatch {
			t.Fatalf("batch of %d", n)
		}
		total += n
	}
	equal(t, total, pruneBatch+1)
	_, err := s.GetRun(ctx, old)
	wantErr(t, err, ErrNotFound)
	for _, id := range []string{dead, recent, child.ID, parent.Run.ID} {
		get(t, s, id)
	}
}

func TestNullDurationIsAbsent(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	task := running(t, s)
	equal(t, string(add(t, s, task, 0, "signal_waiting", "go", `{"timeout_ms":null}`).Data), `{}`)
	equal(t, string(add(t, s, task, 1, "step_attempt_failed", "a", `{"attempt":1,"retry_delay_ms":null}`).Data),
		`{"attempt":1}`)
	_, err := appendEv(s, task, 2, "sleep_started", "nap", `{"delay_ms":null}`)
	wantErr(t, err, ErrInvalid)
	at := `{"wake_at":"2100-01-01T00:00:00Z"}`
	equal(t, string(add(t, s, task, 2, "sleep_started", "nap", `{"delay_ms":null,`+at[1:]).Data), at)
	task = reclaim(t, s, task)
	equal(t, summary(task.Events), "[0:signal_waiting 1:step_attempt_failed 2:sleep_started]")
}

// One bad event must not stop the claims of its queue.
func TestMalformedEventDoesNotPoisonClaim(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	task := running(t, s)
	for _, bad := range []NewEvent{
		{0, "sleep_started", "z", js(`{"delay_ms":1,"timeout_at":"x"}`), ""},
		{0, "signal_waiting", "z", js(`{"wake_at":7}`), ""},
		{0, "step_attempt_failed", "z", js(`{"retry_at":"x"}`), ""},
		{0, "step_intent", "z", js(`{"undo":"yes"}`), ""},
	} {
		_, err := s.AppendEvents(ctx, task.Run.ID, task.Epoch, []NewEvent{bad})
		wantErr(t, err, ErrInvalid)
	}
	add(t, s, task, 0, "sleep_started", "z", `{"delay_ms":0,"Wake_At":"x","TIMEOUT_AT":"x"}`)
	add(t, s, task, 1, "signal_waiting", "z", ``)
	must(t, s.Suspend(ctx, task.Run.ID, task.Epoch, ptr(time.Now().Add(-time.Minute))))
	create(t, s, NewRun{})
	tasks := claim(t, s, "wf", 5)
	equal(t, len(tasks), 2)
	equal(t, summary(tasks[0].Events), "[0:sleep_started 0:sleep_done 1:signal_waiting]")
}

func TestFullHistoryStillUnwinds(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	task := running(t, s)
	id := task.Run.ID
	add(t, s, task, 0, "step_intent", "pay", `{"undo":true}`)
	add(t, s, task, 0, "step_completed", "pay", `{}`)
	add(t, s, task, 1, "step_intent", "ship", `{"undo":true}`)
	sql(t, s, `UPDATE runs SET history_len = $2 WHERE id = $1`, id, MaxHistory)
	_, err := appendEv(s, task, 2, "step_intent", "mail", `{"undo":true}`)
	wantErr(t, err, ErrHistoryFull)
	add(t, s, task, 1, "step_attempt_failed", "ship", `{"attempt":1}`)
	add(t, s, task, 1, "step_completed", "ship", `{}`)
	add(t, s, task, 0, "unwind_started", "", ``)
	add(t, s, task, 2, "step_attempt_failed", "undo ship", `{"attempt":1}`)
	add(t, s, task, 2, "step_completed", "undo ship", `{}`)
	add(t, s, task, 3, "step_completed", "undo pay", `{}`)
	must(t, finish(s, id, task.Epoch, StatusDead, nil, nil))
}

// A step in flight leaves no event, so the first compensation takes its position.
func TestUndoKeyIsNeverAStepKey(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	task := running(t, s)
	id := task.Run.ID
	add(t, s, task, 0, "step_intent", "pay", `{"undo":true}`)
	add(t, s, task, 0, "step_completed", "pay", `{}`)
	inFlight := task.StepKey(1) // its effect happens, then the worker dies
	expire(t, s, id)
	_, err := s.ReapExpired(ctx)
	must(t, err)
	must(t, cancel(s, id))
	task = claimOne(t, s)
	equal(t, *task.Run.UnwindAt, 1)
	add(t, s, task, 1, "step_completed", "undo pay", `{}`)
	equal(t, task.StepKey(1), inFlight) // the position alone cannot tell them apart
	equal(t, task.UndoKey(0), id+":0:0:undo")
	for seq := range 3 {
		if task.UndoKey(0) == task.StepKey(seq) {
			t.Fatalf("the undo shares the key of step %d", seq)
		}
	}
}

// An outage between the reaper's tick and a run's transaction.
func TestOutageDuringSweep(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	parent := running(t, s)
	kid := startChild(t, s, parent, 0, NewRun{})
	claim(t, s, "kid", 1)
	for _, stall := range []string{
		`UPDATE reaper SET last_reap_at = clock_timestamp() - interval '11 seconds'`,
		`UPDATE reaper SET quiet_until = clock_timestamp() + interval '1 minute'`, // seen first by another server
	} {
		sql(t, s, `UPDATE reaper SET last_reap_at = NULL, quiet_until = NULL`)
		expire(t, s, kid.ID)
		tx, err := s.pool.Begin(ctx)
		must(t, err)
		_, err = tx.Exec(ctx, `SELECT 1 FROM runs WHERE id = $1 FOR UPDATE`, parent.Run.ID)
		must(t, err)
		reaped := make(chan int)
		go func() {
			n, err := s.ReapExpired(ctx) // ticks, then waits for the parent's lock
			if err != nil {
				t.Error(err)
			}
			reaped <- n
		}()
		for waiting := false; !waiting; time.Sleep(5 * time.Millisecond) {
			must(t, s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
				WHERE $1::int = ANY(pg_blocking_pids(pid)))`, tx.Conn().PgConn().PID()).Scan(&waiting))
		}
		sql(t, s, stall)
		must(t, tx.Commit(ctx))
		equal(t, <-reaped, 0)
		equal(t, status(t, s, kid.ID, StatusRunning).Crashes, 0)
	}
	sql(t, s, `UPDATE reaper SET last_reap_at = NULL, quiet_until = NULL`)
	n, err := s.ReapExpired(ctx)
	must(t, err)
	equal(t, n, 1)
}

func TestPruneKeepsLiveChain(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	task := running(t, s)
	ids := []string{task.Run.ID}
	for range 2 {
		next, err := s.Finish(ctx, task.Run.ID, task.Epoch, Result{Status: StatusContinued})
		must(t, err)
		ids = append(ids, next.ID)
		task = claimOne(t, s)
	}
	prune := func(want int) {
		t.Helper()
		sql(t, s, `UPDATE runs SET finished_at = now() - interval '31 days' WHERE status <> 'running'`)
		n, err := s.Prune(ctx)
		must(t, err)
		equal(t, n, want)
	}
	prune(0)
	for _, id := range ids {
		must(t, s.Signal(ctx, id, "go", nil, ""))
	}
	must(t, finish(s, task.Run.ID, task.Epoch, StatusDead, nil, nil))
	prune(0) // a dead head can be retried
	must(t, retry(s, task.Run.ID))
	task = claimOne(t, s)
	must(t, finish(s, task.Run.ID, task.Epoch, StatusSucceeded, nil, nil))
	prune(3)
}

// Children cancelled by the end of their parent run again when it is retried.
func TestRetryResetsCascadedChildren(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ends := map[string]func(Task){
		"crash": func(k Task) {
			sql(t, s, `UPDATE runs SET max_crashes = 0 WHERE id = $1`, k.Run.ID)
			expire(t, s, k.Run.ID)
			_, err := s.ReapExpired(ctx)
			must(t, err)
		},
		"error": func(k Task) { must(t, finish(s, k.Run.ID, k.Epoch, StatusDead, nil, nil)) },
		"failed step": func(k Task) {
			_, err := s.Finish(ctx, k.Run.ID, k.Epoch, Result{Status: StatusDead, FailedSeqs: []int{5}, NextSeq: 6})
			must(t, err)
		},
		"deadline": func(k Task) {
			overdue(t, s, k.Run.ID)
			reapDeadlines(t, s)
			must(t, finish(s, k.Run.ID, k.Epoch, StatusBlocked, nil, nil))
		},
	}
	for name, endIt := range ends {
		t.Log(name)
		parent := running(t, s)
		id := parent.Run.ID
		kid := func(seq int) Task {
			startChild(t, s, parent, seq, NewRun{})
			return claim(t, s, "kid", 1)[0]
		}
		asked, slow, lucky := kid(0), kid(1), kid(2)
		must(t, cancel(s, asked.Run.ID)) // by its own request, before the parent ends
		startChild(t, s, parent, 3, NewRun{Workflow: "idle"})
		detached := startChild(t, s, parent, 4, NewRun{Workflow: "later", Detached: true})
		add(t, s, parent, 5, "step_failed", "a", `{}`)
		inFlight := parent.StepKey(6)

		endIt(parent)
		must(t, finish(s, asked.Run.ID, asked.Epoch, StatusCancelled, nil, nil))
		must(t, finish(s, lucky.Run.ID, lucky.Epoch, StatusSucceeded, nil, nil))
		must(t, s.Retry(ctx, id, time.Hour))
		must(t, finish(s, slow.Run.ID, slow.Epoch, StatusCancelled, nil, nil)) // ends after the retry
		status(t, s, detached.ID, StatusQueued)

		parent = claimOne(t, s)
		want := "[0:child_started 0:child_done 2:child_started 2:child_done 4:child_started 5:step_failed]"
		if name == "failed step" {
			want = strings.Replace(want, " 5:step_failed", "", 1)
		} else {
			equal(t, parent.StepKey(6), inFlight)
		}
		equal(t, summary(parent.Events), want)
		again := startChild(t, s, parent, 1, NewRun{})
		k := claim(t, s, "kid", 1)[0]
		equal(t, k.Run.ID, again.ID)
		must(t, finish(s, k.Run.ID, k.Epoch, StatusSucceeded, js(`1`), nil))
		must(t, finish(s, id, parent.Epoch, StatusSucceeded, nil, nil))
	}
}

func TestRetryResumesCrashedUnwind(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	crash := func(k Task) {
		t.Helper()
		sql(t, s, `UPDATE runs SET max_crashes = 0 WHERE id = $1`, k.Run.ID)
		expire(t, s, k.Run.ID)
		_, err := s.ReapExpired(ctx)
		must(t, err)
		status(t, s, k.Run.ID, StatusDead)
	}
	for _, reason := range []string{"cancel", "deadline", "error"} {
		t.Log(reason)
		task := running(t, s)
		id := task.Run.ID
		for seq, name := range []string{"pay", "ship"} {
			add(t, s, task, seq, "step_intent", name, `{"undo":true}`)
			add(t, s, task, seq, "step_completed", name, `{}`)
		}
		startChild(t, s, task, 2, NewRun{})
		switch reason {
		case "cancel":
			must(t, cancel(s, id))
		case "deadline":
			overdue(t, s, id)
			reapDeadlines(t, s)
		}
		add(t, s, task, 0, "unwind_started", "", ``)
		add(t, s, task, 3, "step_completed", "undo ship", `{}`)
		want := history(t, s, id)
		crash(task)
		must(t, retry(s, id))
		task = claimOne(t, s)
		equal(t, summary(task.Events), want)
		equal(t, *task.Run.UnwindAt, 3)
		add(t, s, task, 4, "step_completed", "undo pay", `{}`)
		must(t, finish(s, id, task.Epoch, StatusDead, nil, js(`{}`)))
		wantErr(t, retry(s, id), ErrCompensated) // now it came to its end
	}

	// a cancel that was pending at the last crash is not lost
	task := running(t, s)
	add(t, s, task, 0, "step_completed", "a", `{}`)
	must(t, cancel(s, task.Run.ID))
	crash(task)
	must(t, retry(s, task.Run.ID))
	equal(t, summary(claimOne(t, s).Events), "[0:step_completed unwind_started]")
}

// The worker must know which command had a reset position, or another one gets
// its idempotency key.
func TestClaimListsResetPositions(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	task := running(t, s)
	id := task.Run.ID
	step := func(seq int, typ, fp string) {
		t.Helper()
		_, err := s.AppendEvents(ctx, id, task.Epoch, []NewEvent{{seq, typ, "s", js(`{}`), fp}})
		must(t, err)
	}
	step(0, "step_completed", "a")
	step(1, "step_failed", "b")
	step(2, "step_completed", "c")
	step(4, "step_failed", "d")
	equal(t, len(task.ResetPositions), 0)
	fail := func(seqs ...int) {
		t.Helper()
		_, err := s.Finish(ctx, id, task.Epoch, Result{Status: StatusDead, FailedSeqs: seqs, NextSeq: 5})
		must(t, err)
		must(t, retry(s, id))
		task = claimOne(t, s)
	}
	fail(1, 4)
	equal(t, fmt.Sprint(task.ResetPositions), "[{1 b} {4 d}]")
	step(1, "step_failed", "b2") // live again, then reset again
	fail(1)
	equal(t, fmt.Sprint(task.ResetPositions), "[{1 b2} {4 d}]")
}
