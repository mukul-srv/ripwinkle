package store

import (
	"slices"
	"testing"
)

func waitingFor(t testing.TB, s *Store, id string, want ...string) {
	t.Helper()
	if got := get(t, s, id).WaitingFor; !slices.Equal(got, want) {
		t.Fatalf("waiting_for = %q, want %q", got, want)
	}
}

// suspended starts a run that waits for the signals.
func suspended(t testing.TB, s *Store, names ...string) Task {
	t.Helper()
	task := running(t, s)
	for seq, name := range names {
		add(t, s, task, seq, "signal_waiting", name, `{}`)
	}
	must(t, s.Suspend(ctx, task.Run.ID, task.Epoch, nil))
	return task
}

func TestWaitingFor(t *testing.T) {
	t.Parallel()
	s := newStore(t)

	// a signal ends its own wait only, and the claim ends the rest
	id := suspended(t, s, "a", "b").Run.ID
	waitingFor(t, s, id, "a", "b")
	must(t, s.Signal(ctx, id, "other", nil, ""))
	waitingFor(t, s, id, "a", "b")
	must(t, s.Signal(ctx, id, "a", nil, ""))
	waitingFor(t, s, id, "b")
	task := claimOne(t, s)
	waitingFor(t, s, id)
	// suspending again lists what is still open
	must(t, s.Suspend(ctx, id, task.Epoch, nil))
	waitingFor(t, s, id, "b")
	_, err := s.Cancel(ctx, id, true)
	must(t, err)
	waitingFor(t, s, id)

	// a signal that came before the suspend is not waited for
	task = running(t, s)
	add(t, s, task, 0, "signal_waiting", "a", `{}`)
	must(t, s.Signal(ctx, task.Run.ID, "a", nil, ""))
	must(t, s.Suspend(ctx, task.Run.ID, task.Epoch, nil))
	waitingFor(t, s, task.Run.ID)
	task = claimOne(t, s)
	must(t, finish(s, task.Run.ID, task.Epoch, StatusSucceeded, js(`1`), nil))

	// a cancel wakes the run to unwind; a wait of the unwind is listed again
	id = suspended(t, s, "a").Run.ID
	must(t, cancel(s, id))
	status(t, s, id, StatusWaiting)
	waitingFor(t, s, id)
	task = claimOne(t, s)
	add(t, s, task, 1, "signal_waiting", "undo", `{}`)
	must(t, s.Suspend(ctx, id, task.Epoch, nil))
	waitingFor(t, s, id, "undo")
}

func TestMigrateWaitingFor(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	two := suspended(t, s, "a", "b").Run.ID
	// one answered by a claim, one with its signal not consumed yet
	one := suspended(t, s, "a", "b").Run.ID
	must(t, s.Signal(ctx, one, "a", nil, ""))
	task := claimOne(t, s)
	must(t, s.Suspend(ctx, one, task.Epoch, nil))
	woken := suspended(t, s, "a").Run.ID
	must(t, s.Signal(ctx, woken, "a", nil, ""))

	sql(t, s, `DROP FUNCTION runs_waiting_for CASCADE`)
	sql(t, s, `DROP FUNCTION runs_dismissed_at CASCADE`)
	sql(t, s, `ALTER TABLE runs DROP COLUMN waiting_for, DROP COLUMN dismissed_at`)
	sql(t, s, `ALTER TABLE schedules DROP COLUMN paused`)
	sql(t, s, `DROP INDEX runs_finished, runs_created, runs_by_worker, signals_run`)
	// as 003 made it; dropping dismissed_at dropped it
	sql(t, s, `CREATE INDEX runs_counted ON runs (queue, status)
		WHERE status IN ('queued','running','waiting','blocked','dead')`)
	sql(t, s, `DELETE FROM schema_version WHERE version = 4`)
	must(t, Migrate(ctx, s.pool))

	waitingFor(t, s, two, "a", "b")
	waitingFor(t, s, one, "b")
	waitingFor(t, s, woken)
}
