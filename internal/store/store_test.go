package store

import (
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestMigrateIsSafeConcurrently(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	sql(t, s, `DROP TABLE runs, events, queues, signals, schedules, workers, schema_version, reaper, http_calls, shard, outbox CASCADE`)
	sql(t, s, `DROP FUNCTION new_run_id`)
	sql(t, s, `DROP FUNCTION runs_sort_at`)
	sql(t, s, `DROP FUNCTION runs_waiting_for`)
	sql(t, s, `DROP FUNCTION runs_dismissed_at`)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if err := Migrate(ctx, s.pool); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	create(t, s, NewRun{})
}

func TestCreateRun(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	n := NewRun{Workflow: "wf", IdempotencyKey: "k", Input: js(`{"a":1,"b":2}`)}
	var mu sync.Mutex
	ids, made := map[string]bool{}, 0
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			r, created, err := s.CreateRun(ctx, n)
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			ids[r.ID] = true
			if created {
				made++
			}
		})
	}
	wg.Wait()
	equal(t, len(ids), 1)
	equal(t, made, 1)

	n.Input = js(` {"b": 2, "a": 1} `) // same value
	_, created, err := s.CreateRun(ctx, n)
	must(t, err)
	equal(t, created, false)
	n.Input = js(`{"a":2}`)
	_, _, err = s.CreateRun(ctx, n)
	wantErr(t, err, ErrIdempotencyConflict)
	n.Workflow = "other" // keys are per queue and workflow
	_, created, err = s.CreateRun(ctx, n)
	must(t, err)
	equal(t, created, true)
	elsewhere := n
	elsewhere.Queue = "q2"
	_, created, err = s.CreateRun(ctx, elsewhere)
	must(t, err)
	equal(t, created, true)

	one := 2
	must(t, s.SetQueue(ctx, Queue{Name: "default", MaxDepth: &one}))
	_, _, err = s.CreateRun(ctx, NewRun{Workflow: "wf"})
	wantErr(t, err, ErrQueueFull)
	_, _, err = s.CreateRun(ctx, n) // a repeated key still works
	must(t, err)

	_, _, err = s.CreateRun(ctx, NewRun{Workflow: "wf", Input: js(`"` + strings.Repeat("x", MaxPayload) + `"`)})
	wantErr(t, err, ErrTooLarge)
	_, _, err = s.CreateRun(ctx, NewRun{})
	wantErr(t, err, ErrInvalid)
	_, err = s.GetRun(ctx, "nope")
	wantErr(t, err, ErrNotFound)

	first, next, err := s.ListRuns(ctx, RunFilter{Queue: "default", Limit: 1})
	must(t, err)
	second, next, err := s.ListRuns(ctx, RunFilter{Queue: "default", Limit: 1, Cursor: next})
	must(t, err)
	equal(t, next, "")
	equal(t, first[0].Workflow+second[0].Workflow, "otherwf")

	qs, err := s.ListQueues(ctx)
	must(t, err)
	equal(t, len(qs), 2)
}

func TestPriorityAndPause(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	low := create(t, s, NewRun{})
	high := create(t, s, NewRun{Priority: 5}) // worth 5 minutes of waiting
	old := create(t, s, NewRun{})
	sql(t, s, `UPDATE runs SET run_at = now() - interval '10 minutes' WHERE id = $1`, old.ID)
	create(t, s, NewRun{Delay: time.Hour, Priority: 1000}) // not due

	must(t, s.SetQueue(ctx, Queue{Name: "default", Paused: true}))
	equal(t, len(claim(t, s, "wf", 10)), 0)
	must(t, s.SetQueue(ctx, Queue{Name: "default"}))
	equal(t, len(claim(t, s, "unknown", 10)), 0)
	for _, want := range []string{old.ID, high.ID, low.ID} {
		equal(t, claimOne(t, s).Run.ID, want)
	}
	equal(t, len(claim(t, s, "wf", 10)), 0)
}

func TestStaleLeaseChangesNothing(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	first := running(t, s)
	id := first.Run.ID
	add(t, s, first, 0, "step_completed", "a", `{"result":1}`)
	expire(t, s, id)
	_, err := s.ReapExpired(ctx)
	must(t, err)
	second := claimOne(t, s)
	equal(t, second.Epoch, first.Epoch+1)

	snapshot := func() string {
		var out string
		must(t, s.pool.QueryRow(ctx, `SELECT jsonb_build_array(
			(SELECT jsonb_agg(to_jsonb(r) - 'input' ORDER BY num) FROM runs r),
			(SELECT count(*) FROM events), (SELECT count(*) FROM signals))::text`).Scan(&out))
		return out
	}
	before := snapshot()

	_, err = appendEv(s, first, 1, "step_completed", "b", `{}`)
	wantErr(t, err, ErrStaleLease)
	_, err = appendEv(s, first, 0, "step_completed", "a", `{"result":1}`) // even a repeat
	wantErr(t, err, ErrStaleLease)
	_, err = s.StartChild(ctx, id, first.Epoch, 1, "c", "", NewRun{Workflow: "wf"})
	wantErr(t, err, ErrStaleLease)
	wantErr(t, s.Suspend(ctx, id, first.Epoch, nil), ErrStaleLease)
	for _, st := range []string{StatusSucceeded, StatusDead, StatusBlocked, StatusCancelled} {
		wantErr(t, finish(s, id, first.Epoch, st, nil, nil), ErrStaleLease)
	}
	wantErr(t, s.Release(ctx, id, first.Epoch), ErrStaleLease)
	lost, _, err := s.Heartbeat(ctx, "w", []Lease{{id, first.Epoch}})
	must(t, err)
	equal(t, len(lost), 1)
	equal(t, snapshot(), before)

	lost, _, err = s.Heartbeat(ctx, "w", []Lease{{id, second.Epoch}})
	must(t, err)
	equal(t, len(lost), 0)
}

func TestCrashesLeadToDead(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	two := 2
	id := create(t, s, NewRun{MaxCrashes: &two}).ID

	task := claimOne(t, s)
	must(t, s.Release(ctx, id, task.Epoch))
	equal(t, status(t, s, id, StatusQueued).Crashes, 0)

	for crash := 1; crash <= 3; crash++ {
		claimOne(t, s)
		expire(t, s, id)
		n, err := s.ReapExpired(ctx)
		must(t, err)
		equal(t, n, 1)
		equal(t, get(t, s, id).Crashes, crash)
	}
	equal(t, string(status(t, s, id, StatusDead).Error), `{"code":"max_crashes"}`)
}

func TestCancel(t *testing.T) {
	t.Parallel()
	s := newStore(t)

	queued := create(t, s, NewRun{}).ID
	must(t, cancel(s, queued))
	status(t, s, queued, StatusCancelled)
	must(t, cancel(s, queued))
	wantErr(t, s.Signal(ctx, queued, "x", nil, ""), ErrInvalidState)

	// no history: a waiting run ends at once
	waiting := running(t, s)
	must(t, s.Suspend(ctx, waiting.Run.ID, waiting.Epoch, nil))
	must(t, cancel(s, waiting.Run.ID))
	status(t, s, waiting.Run.ID, StatusCancelled)

	ends := map[string]func(Task){
		"finish": func(k Task) {
			lost, unwind, err := s.Heartbeat(ctx, "w", []Lease{{k.Run.ID, k.Epoch}})
			must(t, err)
			equal(t, len(lost), 0)
			equal(t, len(unwind), 1)
			equal(t, unwind[0], Unwind{k.Run.ID, "cancel"})
			must(t, finish(s, k.Run.ID, k.Epoch, StatusCancelled, nil, nil))
		},
		"blocked": func(k Task) { must(t, finish(s, k.Run.ID, k.Epoch, StatusBlocked, nil, nil)) },
		"suspend": func(k Task) { must(t, s.Suspend(ctx, k.Run.ID, k.Epoch, nil)) },
		"release": func(k Task) { must(t, s.Release(ctx, k.Run.ID, k.Epoch)) },
		"expiry": func(k Task) {
			expire(t, s, k.Run.ID)
			_, err := s.ReapExpired(ctx)
			must(t, err)
		},
	}
	for name, endIt := range ends {
		t.Log(name)
		task := running(t, s)
		wantErr(t, finish(s, task.Run.ID, task.Epoch, StatusCancelled, nil, nil), ErrInvalidState)
		must(t, cancel(s, task.Run.ID))
		status(t, s, task.Run.ID, StatusRunning)
		endIt(task)
		status(t, s, task.Run.ID, StatusCancelled)
	}

	task := running(t, s)
	must(t, finish(s, task.Run.ID, task.Epoch, StatusSucceeded, js(`1`), nil))
	wantErr(t, cancel(s, task.Run.ID), ErrInvalidState)
	wantErr(t, retry(s, task.Run.ID), ErrInvalidState)
}

func TestDeadline(t *testing.T) {
	t.Parallel()
	s := newStore(t)

	runningTask := running(t, s)
	add(t, s, runningTask, 0, "step_completed", "a", `{}`)
	waiting := running(t, s)
	must(t, s.Suspend(ctx, waiting.Run.ID, waiting.Epoch, nil))
	blocked := running(t, s)
	add(t, s, blocked, 0, "step_completed", "a", `{}`)
	must(t, finish(s, blocked.Run.ID, blocked.Epoch, StatusBlocked, nil, nil))
	queued := create(t, s, NewRun{Deadline: time.Hour})
	for _, id := range []string{runningTask.Run.ID, waiting.Run.ID, blocked.Run.ID, queued.ID} {
		overdue(t, s, id)
	}
	equal(t, len(claim(t, s, "wf", 10)), 0)
	n, err := s.ReapDeadlines(ctx)
	must(t, err)
	equal(t, n, 3)
	for _, id := range []string{waiting.Run.ID, queued.ID} {
		equal(t, string(status(t, s, id, StatusDead).Error), `{"code":"deadline"}`)
	}
	status(t, s, blocked.Run.ID, StatusBlocked)

	// a run with history unwinds before it ends
	status(t, s, runningTask.Run.ID, StatusRunning)
	_, unwind, err := s.Heartbeat(ctx, "w", []Lease{{runningTask.Run.ID, runningTask.Epoch}})
	must(t, err)
	equal(t, unwind[0].Reason, "deadline")
	must(t, finish(s, runningTask.Run.ID, runningTask.Epoch, StatusCancelled, nil, nil))
	equal(t, string(status(t, s, runningTask.Run.ID, StatusDead).Error), `{"code":"deadline"}`)

	wantErr(t, retry(s, queued.ID), ErrDeadlinePassed)
	wantErr(t, retry(s, blocked.Run.ID), ErrDeadlinePassed)
	must(t, s.Retry(ctx, queued.ID, time.Hour))
	equal(t, claimOne(t, s).Run.ID, queued.ID)
}

func TestAppendEvents(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	task := running(t, s)
	id := task.Run.ID

	done := add(t, s, task, 0, "step_completed", "a", `{"result":1,"attempt":1}`)
	equal(t, add(t, s, task, 0, "step_completed", "a", `{"attempt":1, "result":1}`).ID, done.ID)
	for _, bad := range []NewEvent{
		{0, "step_completed", "a", js(`{"result":2,"attempt":1}`), ""},
		{0, "step_failed", "a", nil, ""},
		{0, "step_intent", "a", nil, ""},
		{0, "step_completed", "b", nil, ""},
		{0, "sleep_started", "a", js(`{"delay_ms":1}`), ""},
	} {
		_, err := s.AppendEvents(ctx, id, task.Epoch, []NewEvent{bad})
		wantErr(t, err, ErrInvalidState)
	}
	for _, bad := range []NewEvent{
		{1, "child_done", "a", nil, ""},
		{1, "sleep_done", "a", nil, ""},
		{1, "sleep_started", "a", nil, ""},
		{1, "sleep_started", "a", js(`{"wake_at":"soon"}`), ""},
		{1, "step_completed", "a", js(`[1]`), ""},
		{-1, "step_completed", "a", nil, ""},
	} {
		_, err := s.AppendEvents(ctx, id, task.Epoch, []NewEvent{bad})
		wantErr(t, err, ErrInvalid)
	}

	// atomic: the good event is not kept when the next one fails
	_, err := s.AppendEvents(ctx, id, task.Epoch,
		[]NewEvent{{1, "step_completed", "b", nil, ""}, {0, "step_failed", "a", nil, ""}})
	wantErr(t, err, ErrInvalidState)
	equal(t, history(t, s, id), "[0:step_completed]")

	// one intent per attempt; a resend is not a new one
	intent := add(t, s, task, 1, "step_intent", "c", `{"attempt":1}`)
	equal(t, add(t, s, task, 1, "step_intent", "c", `{"attempt":1}`).ID, intent.ID)
	failed := add(t, s, task, 1, "step_attempt_failed", "c", `{"attempt":1,"retry_delay_ms":60000}`)
	equal(t, add(t, s, task, 1, "step_attempt_failed", "c", `{"attempt":1,"retry_delay_ms":60000}`).ID, failed.ID)
	var d struct {
		RetryAt time.Time `json:"retry_at"`
	}
	must(t, json.Unmarshal(failed.Data, &d))
	// the clock read comes after the transaction start that created_at holds
	if left := d.RetryAt.Sub(failed.CreatedAt); left < time.Minute || left > time.Minute+time.Second {
		t.Fatalf("retry_at is %v after the event", left)
	}
	add(t, s, task, 1, "step_intent", "c", `{"attempt":2}`)
	equal(t, history(t, s, id),
		"[0:step_completed 1:step_intent 1:step_attempt_failed 1:step_intent]")

	big := `{"result":"` + strings.Repeat("x", MaxPayload) + `"}`
	_, err = appendEv(s, task, 2, "step_completed", "d", big)
	wantErr(t, err, ErrTooLarge)
	wantErr(t, finish(s, id, task.Epoch, StatusSucceeded, js(big), nil), ErrTooLarge)

	sql(t, s, `UPDATE runs SET history_len = $2 WHERE id = $1`, id, MaxHistory-1)
	_, err = s.AppendEvents(ctx, id, task.Epoch,
		[]NewEvent{{2, "step_completed", "d", nil, ""}, {3, "step_completed", "e", nil, ""}})
	wantErr(t, err, ErrHistoryFull)
	add(t, s, task, 2, "step_completed", "d", `{}`)
	_, err = s.StartChild(ctx, id, task.Epoch, 3, "e", "", NewRun{Workflow: "wf"})
	wantErr(t, err, ErrHistoryFull)
	add(t, s, task, 0, "step_completed", "a", `{"result":1,"attempt":1}`) // repeats still answer
}

func TestSleepAndSignals(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	id := create(t, s, NewRun{}).ID
	// sent before the wait: kept, consumed oldest first
	must(t, s.Signal(ctx, id, "go", js(`1`), "k1"))
	must(t, s.Signal(ctx, id, "go", js(`1`), "k1"))
	wantErr(t, s.Signal(ctx, id, "go", js(`9`), "k1"), ErrIdempotencyConflict)
	must(t, s.Signal(ctx, id, "go", js(`2`), ""))

	task := claimOne(t, s)
	add(t, s, task, 0, "signal_waiting", "go", `{}`)
	add(t, s, task, 1, "signal_waiting", "go", `{}`)
	add(t, s, task, 2, "signal_waiting", "go", `{"timeout_ms":0}`)
	add(t, s, task, 3, "sleep_started", "nap", `{"delay_ms":0}`)
	later := add(t, s, task, 4, "sleep_started", "long", `{"delay_ms":3600000}`)
	equal(t, add(t, s, task, 4, "sleep_started", "long", `{"delay_ms":1}`).ID, later.ID)
	must(t, s.Suspend(ctx, id, task.Epoch, nil))

	task = claimOne(t, s)
	equal(t, summary(task.Events), "[0:signal_waiting 0:signal_received 1:signal_waiting 1:signal_received"+
		" 2:signal_waiting 2:signal_timeout 3:sleep_started 3:sleep_done 4:sleep_started]")
	equal(t, string(task.Events[1].Data), `{"payload":1}`)
	equal(t, string(task.Events[3].Data), `{"payload":2}`)

	// a signal of another name does not wake a waiting run
	add(t, s, task, 5, "signal_waiting", "stop", `{}`)
	must(t, s.Suspend(ctx, id, task.Epoch, nil))
	must(t, s.Signal(ctx, id, "go", nil, ""))
	equal(t, len(claim(t, s, "wf", 1)), 0)
	must(t, s.Signal(ctx, id, "stop", nil, ""))
	claimOne(t, s)
}

func TestChildResultReachesParent(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ends := map[string]func(child string){
		StatusSucceeded: func(string) {
			k := claim(t, s, "kid", 1)[0]
			must(t, finish(s, k.Run.ID, k.Epoch, StatusSucceeded, js(`7`), nil))
		},
		StatusCancelled: func(id string) { must(t, cancel(s, id)) },
		StatusDead: func(id string) {
			overdue(t, s, id)
			_, err := s.ReapDeadlines(ctx)
			must(t, err)
		},
		"dead " /* by crashes */ : func(id string) {
			k := claim(t, s, "kid", 1)[0]
			sql(t, s, `UPDATE runs SET max_crashes = 0 WHERE id = $1`, k.Run.ID)
			expire(t, s, id)
			_, err := s.ReapExpired(ctx)
			must(t, err)
		},
	}
	for want, endChild := range ends {
		parent := running(t, s)
		id := parent.Run.ID
		child, err := s.StartChild(ctx, id, parent.Epoch, 0, "c", "", NewRun{Workflow: "kid"})
		must(t, err)
		again, err := s.StartChild(ctx, id, parent.Epoch, 0, "c", "", NewRun{Workflow: "kid"})
		must(t, err)
		equal(t, again.ID, child.ID)
		_, err = s.StartChild(ctx, id, parent.Epoch, 0, "other", "", NewRun{Workflow: "kid"})
		wantErr(t, err, ErrInvalidState)
		must(t, s.Suspend(ctx, id, parent.Epoch, nil))
		equal(t, len(claim(t, s, "wf", 1)), 0)

		endChild(child.ID)
		parent = claimOne(t, s)
		equal(t, summary(parent.Events), "[0:child_started 0:child_done]")
		var d childData
		must(t, json.Unmarshal(parent.Events[1].Data, &d))
		equal(t, d.ChildRunID, child.ID)
		equal(t, d.Status, strings.TrimSpace(want))
		must(t, finish(s, id, parent.Epoch, StatusSucceeded, nil, nil))
	}
}

func TestRetryAndFork(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	task := running(t, s)
	id := task.Run.ID
	must(t, s.Signal(ctx, id, "go", js(`1`), ""))
	add(t, s, task, 0, "step_completed", "a", `{}`)
	add(t, s, task, 1, "step_failed", "b", `{}`)
	add(t, s, task, 2, "step_completed", "c", `{}`) // a parallel sibling
	add(t, s, task, 3, "signal_waiting", "go", `{}`)
	must(t, s.Suspend(ctx, id, task.Epoch, nil))
	task = claimOne(t, s)
	equal(t, task.Events[len(task.Events)-1].Type, "signal_received")
	_, err := s.Finish(ctx, id, task.Epoch, Result{Status: StatusDead, Error: js(`{"message":"no"}`),
		FailedSeqs: []int{1}, NextSeq: 3})
	must(t, err)

	must(t, retry(s, id))
	r := status(t, s, id, StatusQueued)
	equal(t, string(r.Error), "")
	equal(t, history(t, s, id), "[0:step_completed 2:step_completed]")

	task = claimOne(t, s)
	equal(t, task.Generation(1), 0) // a failed step keeps its key
	equal(t, task.Generation(3), 1)
	add(t, s, task, 1, "step_completed", "b", `{}`)
	add(t, s, task, 3, "signal_waiting", "go", `{}`) // the signal was freed
	must(t, s.Suspend(ctx, id, task.Epoch, nil))
	task = claimOne(t, s)
	equal(t, string(task.Events[len(task.Events)-1].Data), `{"payload":1}`)

	// no failed step caused it: nothing is reset
	want := history(t, s, id)
	must(t, finish(s, id, task.Epoch, StatusDead, nil, nil))
	must(t, retry(s, id))
	equal(t, history(t, s, id), want)

	task = claimOne(t, s)
	must(t, finish(s, id, task.Epoch, StatusBlocked, nil, js(`{"seq":1}`)))
	must(t, retry(s, id))
	equal(t, history(t, s, id), want)

	// dead by crashes: no reset, and a fresh count
	sql(t, s, `UPDATE runs SET max_crashes = 0 WHERE id = $1`, id)
	claimOne(t, s)
	expire(t, s, id)
	_, err = s.ReapExpired(ctx)
	must(t, err)
	status(t, s, id, StatusDead)
	must(t, retry(s, id))
	equal(t, status(t, s, id, StatusQueued).Crashes, 0)
	equal(t, history(t, s, id), want)

	all, err := s.Events(ctx, id, 0, 0)
	must(t, err)
	rest, err := s.Events(ctx, id, all[0].ID, 0)
	must(t, err)
	equal(t, len(rest), len(all)-1)

	task = claimOne(t, s)
	add(t, s, task, 4, "sleep_started", "nap", `{"delay_ms":3600000}`)
	add(t, s, task, 5, "step_intent", "pay", `{}`)
	add(t, s, task, 6, "step_completed", "d", `{}`)
	add(t, s, task, 7, "step_completed", "e", `{}`)

	// only terminal events below from_seq are copied
	fork, err := s.Fork(ctx, id, 7, js(`"new"`))
	must(t, err)
	equal(t, string(fork.Input), `"new"`)
	equal(t, history(t, s, fork.ID),
		"[0:step_completed 1:step_completed 2:step_completed 3:signal_received 6:step_completed]")
	status(t, s, fork.ID, StatusQueued)
	same, err := s.Fork(ctx, id, 0, nil)
	must(t, err)
	equal(t, string(same.Input), `null`)
	equal(t, history(t, s, same.ID), "[]")
	_, err = s.Fork(ctx, "nope", 0, nil)
	wantErr(t, err, ErrNotFound)
}

// A retried parent starts a new child; the old one, retried, cannot report into it.
func TestRetriedChildAfterReset(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	parent := running(t, s)
	id := parent.Run.ID
	old, err := s.StartChild(ctx, id, parent.Epoch, 0, "c", "", NewRun{Workflow: "kid"})
	must(t, err)
	must(t, cancel(s, old.ID))
	_, err = s.Finish(ctx, id, parent.Epoch, Result{Status: StatusDead, FailedSeqs: []int{0}, NextSeq: 1})
	must(t, err)
	sql(t, s, `UPDATE runs SET status = 'dead' WHERE id = $1`, old.ID) // as a retryable child
	must(t, retry(s, id))
	parent = claimOne(t, s)
	equal(t, len(parent.Events), 0)
	_, err = s.StartChild(ctx, id, parent.Epoch, 0, "c", "", NewRun{Workflow: "kid2"})
	must(t, err)

	must(t, retry(s, old.ID))
	k := claim(t, s, "kid", 1)[0]
	must(t, finish(s, k.Run.ID, k.Epoch, StatusSucceeded, nil, nil))
	equal(t, history(t, s, id), "[0:child_started]")
}

func TestCountsUsesIndex(t *testing.T) {
	s := newStore(t)
	tx, err := s.pool.Begin(ctx)
	must(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = tx.Exec(ctx, `SET LOCAL enable_seqscan = off`)
	must(t, err)
	rows, err := tx.Query(ctx, `EXPLAIN `+countsQuery)
	must(t, err)
	plan, err := pgx.CollectRows(rows, pgx.RowTo[string])
	must(t, err)
	if !strings.Contains(strings.Join(plan, "\n"), "runs_counted") {
		t.Fatalf("plan: %s", plan)
	}
}
