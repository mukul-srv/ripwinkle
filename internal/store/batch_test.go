package store

import (
	"fmt"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestBatchDropsOnlyTheWritesThatFail(t *testing.T) {
	s := newStore(t)
	for range 6 {
		create(t, s, NewRun{})
	}
	tasks := claim(t, s, "wf", 6)
	equal(t, len(tasks), 6)
	good, stale, clash, locked, bad, repeat := tasks[0], tasks[1], tasks[2], tasks[3], tasks[4], tasks[5]
	add(t, s, clash, 0, "step_completed", "other", `{}`)
	first := add(t, s, repeat, 0, "step_intent", "s", `{"attempt":1}`)

	batch := map[string]*write{}
	put := func(task Task, epoch int64, events ...NewEvent) *write {
		w := &write{runID: task.Run.ID, epoch: epoch, events: events, done: make(chan struct{})}
		batch[w.runID] = w
		return w
	}
	step := []NewEvent{{0, "step_intent", "s", js(`{"attempt":1}`), "f"}, {0, "step_completed", "s", js(`{"result":1}`), "f"}}
	same := NewEvent{0, "step_intent", "s", js(`{"attempt":1}`), ""}
	ok := put(good, good.Epoch, step...)
	again := put(repeat, repeat.Epoch, same, NewEvent{0, "step_completed", "s", js(`{"result":2}`), ""})
	refused := []*write{
		put(stale, stale.Epoch-1, step...),
		put(clash, clash.Epoch, step...),
		put(locked, locked.Epoch, step...),
		put(bad, bad.Epoch, step[0], NewEvent{1, "sleep_started", "z", js(`{}`), ""}),
	}
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := lockRun(ctx, tx, locked.Run.ID); err != nil {
			return err
		}
		s.writes.commit(batch) // must not wait for the lock held here
		return nil
	})
	must(t, err)

	must(t, ok.err)
	equal(t, summary(ok.stored), "[0:step_intent 0:step_completed]")
	equal(t, ok.stored[0].ID < ok.stored[1].ID && ok.stored[0].ID > 0, true)
	equal(t, history(t, s, good.Run.ID), "[0:step_intent 0:step_completed]")
	r := get(t, s, good.Run.ID)
	equal(t, r.HistoryLen, 2)
	equal(t, r.HistoryBytes, len(`{"attempt":1}`)+len(`{"result":1}`)+4)
	must(t, again.err)
	equal(t, again.stored[0].ID, first.ID)
	equal(t, get(t, s, repeat.Run.ID).HistoryLen, 2)
	var commits int
	must(t, s.pool.QueryRow(ctx, `SELECT count(DISTINCT xmin::text) FROM events WHERE id = ANY($1)`,
		[]int64{ok.stored[0].ID, again.stored[1].ID}).Scan(&commits))
	equal(t, commits, 1)
	for _, w := range refused {
		wantErr(t, w.err, errAlone)
	}
	equal(t, history(t, s, stale.Run.ID), "[]")
	equal(t, history(t, s, locked.Run.ID), "[]")
	equal(t, history(t, s, bad.Run.ID), "[]")
}

func TestConcurrentAppendsShareCommits(t *testing.T) {
	s := newStore(t)
	const n = 150 // more than one batch
	for range n {
		create(t, s, NewRun{})
	}
	tasks := claim(t, s, "wf", n)
	equal(t, len(tasks), n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i, task := range tasks {
		if i%10 == 0 {
			task.Epoch--
		}
		wg.Go(func() {
			for seq := range 3 {
				if _, err := appendEv(s, task, seq, "step_completed", "s", fmt.Sprintf(`{"result":%d}`, seq)); err != nil {
					errs[i] = err
				}
			}
		})
	}
	wg.Wait()
	for i, task := range tasks {
		if i%10 == 0 {
			wantErr(t, errs[i], ErrStaleLease)
			equal(t, history(t, s, task.Run.ID), "[]")
			continue
		}
		must(t, errs[i])
		equal(t, history(t, s, task.Run.ID), "[0:step_completed 1:step_completed 2:step_completed]")
	}
}
