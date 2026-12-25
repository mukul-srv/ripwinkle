package store

import (
	"testing"
	"time"
)

// dead creates a run and lets it end dead.
func dead(t *testing.T, s *Store) string {
	t.Helper()
	task := running(t, s)
	must(t, finish(s, task.Run.ID, task.Epoch, StatusDead, nil, nil))
	return task.Run.ID
}

func dismiss(t *testing.T, s *Store, id string) {
	t.Helper()
	must(t, s.Dismiss(ctx, id))
}

// age moves the end and the dismissal of every finished run into the past.
func age(t *testing.T, s *Store, by time.Duration) {
	t.Helper()
	sql(t, s, `UPDATE runs SET finished_at = finished_at - $1::bigint * interval '1 millisecond',
		dismissed_at = dismissed_at - $1::bigint * interval '1 millisecond'`, by.Milliseconds())
}

const month = 31 * 24 * time.Hour

func prune(t *testing.T, s *Store, want int) {
	t.Helper()
	n, err := s.Prune(ctx)
	must(t, err)
	equal(t, n, want)
}

func gone(t *testing.T, s *Store, ids ...string) {
	t.Helper()
	for _, id := range ids {
		_, err := s.GetRun(ctx, id)
		wantErr(t, err, ErrNotFound)
	}
}

func TestDismiss(t *testing.T) {
	t.Parallel()
	s := newStore(t)

	wantErr(t, s.Dismiss(ctx, "00000000-0000-0000-0000-000000000000"), ErrNotFound)
	queued := create(t, s, NewRun{})
	wantErr(t, s.Dismiss(ctx, queued.ID), ErrInvalidState)
	task := claimOne(t, s)
	wantErr(t, s.Dismiss(ctx, queued.ID), ErrInvalidState) // running
	must(t, finish(s, queued.ID, task.Epoch, StatusBlocked, nil, nil))
	wantErr(t, s.Dismiss(ctx, queued.ID), ErrInvalidState)
	must(t, retry(s, queued.ID))
	task = claimOne(t, s)
	must(t, finish(s, queued.ID, task.Epoch, StatusSucceeded, nil, nil))
	wantErr(t, s.Dismiss(ctx, queued.ID), ErrInvalidState)

	id := dead(t, s)
	dismiss(t, s, id)
	first := get(t, s, id)
	dismiss(t, s, id) // again: the time does not start again
	equal(t, *get(t, s, id).DismissedAt, *first.DismissedAt)
	equal(t, history(t, s, id), "[]")
	evs, err := s.Events(ctx, id, 0, 0)
	must(t, err)
	equal(t, summary(evs), "[run_created run_claimed run_finished run_dismissed]")
	counts, err := s.Counts(ctx)
	must(t, err)
	equal(t, len(counts), 0)

	must(t, retry(s, id))
	if status(t, s, id, StatusQueued).DismissedAt != nil {
		t.Fatal("a retried run is still dismissed")
	}
	// it is dead again: a new death needs a new dismissal
	task = claimOne(t, s)
	must(t, finish(s, id, task.Epoch, StatusDead, nil, nil))
	age(t, s, month)
	s.Retention = time.Hour
	prune(t, s, 1) // the succeeded run
	get(t, s, id)

	// a server from before dismissals only changes the status
	dismiss(t, s, id)
	sql(t, s, `UPDATE runs SET status = 'queued' WHERE id = $1`, id)
	if get(t, s, id).DismissedAt != nil {
		t.Fatal("still dismissed")
	}
}

// The time of a dismissed run counts from its dismissal, not from its end.
func TestPruneDismissed(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	s.Retention = time.Hour
	old, kept, fresh := dead(t, s), dead(t, s), dead(t, s)
	must(t, s.Signal(ctx, old, "go", nil, ""))
	dismiss(t, s, old)
	age(t, s, 2*time.Hour)
	dismiss(t, s, fresh) // ended long ago, dismissed now
	prune(t, s, 1)
	gone(t, s, old)
	get(t, s, kept) // nobody dismissed it
	get(t, s, fresh)
	var left int
	must(t, s.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM events WHERE run_id = $1) +
		(SELECT count(*) FROM signals WHERE run_id = $1)`, old).Scan(&left))
	equal(t, left, 0)
	age(t, s, 30*time.Minute)
	prune(t, s, 0)
	age(t, s, time.Hour)
	prune(t, s, 1)
	gone(t, s, fresh)
}

func TestPruneDismissedChildAndParent(t *testing.T) {
	t.Parallel()
	s := newStore(t)

	// a child stays while its parent is unfinished
	parent := running(t, s)
	child := startChild(t, s, parent, 0, NewRun{})
	k := claim(t, s, "kid", 1)[0]
	must(t, finish(s, child.ID, k.Epoch, StatusDead, nil, nil))
	dismiss(t, s, child.ID)
	age(t, s, month)
	prune(t, s, 0)
	// a dead parent is not unfinished: the child goes, the parent stays
	must(t, finish(s, parent.Run.ID, parent.Epoch, StatusDead, nil, nil))
	prune(t, s, 1)
	gone(t, s, child.ID)
	get(t, s, parent.Run.ID)

	// a parent stays while a child is unfinished
	parent = running(t, s)
	child = startChild(t, s, parent, 0, NewRun{Detached: true})
	must(t, finish(s, parent.Run.ID, parent.Epoch, StatusDead, nil, nil))
	dismiss(t, s, parent.Run.ID)
	age(t, s, month)
	prune(t, s, 0)
	k = claim(t, s, "kid", 1)[0]
	must(t, finish(s, child.ID, k.Epoch, StatusSucceeded, nil, nil))
	prune(t, s, 1) // the child has only just ended
	gone(t, s, parent.Run.ID)
	get(t, s, child.ID)
}

func TestPruneDismissedChain(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	// chain continues a claimed run twice and lets the last one end dead
	chain := func(task Task, workflow string) (ids []string) {
		t.Helper()
		ids = []string{task.Run.ID}
		for range 2 {
			next, err := s.Finish(ctx, task.Run.ID, task.Epoch, Result{Status: StatusContinued})
			must(t, err)
			ids = append(ids, next.ID)
			task = claim(t, s, workflow, 1)[0]
		}
		must(t, finish(s, task.Run.ID, task.Epoch, StatusDead, nil, nil))
		return ids
	}

	ids := chain(running(t, s), "wf")
	age(t, s, month)
	prune(t, s, 0) // a dead head can be retried
	dismiss(t, s, ids[2])
	prune(t, s, 0) // and a dismissed one until Retention has passed
	for _, id := range ids {
		must(t, s.Signal(ctx, id, "go", nil, ""))
	}
	age(t, s, month)
	prune(t, s, 3)
	gone(t, s, ids...)

	// the whole chain of a child stays while the parent is unfinished
	parent := running(t, s)
	startChild(t, s, parent, 0, NewRun{})
	ids = chain(claim(t, s, "kid", 1)[0], "kid")
	dismiss(t, s, ids[2])
	age(t, s, month)
	prune(t, s, 0)
	must(t, finish(s, parent.Run.ID, parent.Epoch, StatusSucceeded, nil, nil))
	prune(t, s, 3)
	gone(t, s, ids...)
	get(t, s, parent.Run.ID)
}

func TestDismissOnAnotherShard(t *testing.T) {
	t.Parallel()
	s := newShards(t)
	create(t, s, NewRun{})
	parent := claimOne(t, s)
	child := startFar(t, s, parent, 0, false)
	deliver(t, s)
	k := claimFar(t, s)
	must(t, finish(s, child.ID, k.Epoch, StatusDead, nil, nil))
	dismiss(t, s, child.ID)
	if get(t, s, child.ID).DismissedAt == nil {
		t.Fatal("not dismissed")
	}
}
