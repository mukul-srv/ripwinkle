package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	batchWindow = 2 * time.Millisecond
	batchMax    = 100 // writes
)

// errAlone sends a write back to its caller, which then makes it in a
// transaction of its own and gets the exact error there.
var errAlone = errors.New("not written with the batch")

// batcher commits the plain appends of many runs together. Postgres syncs its
// log once per commit, so one commit for many runs is what raises throughput.
type batcher struct {
	pool    *pgxpool.Pool
	mu      sync.Mutex
	pending map[string]*write // by run
}

type write struct {
	runID  string
	epoch  int64
	events []NewEvent
	stored []*Event
	err    error
	done   chan struct{}
}

// batchable is false for events that touch more than their own run and events.
func batchable(events []NewEvent) bool {
	for _, e := range events {
		switch e.Type {
		case "step_completed", "step_failed", "step_attempt_failed", "step_intent", "sleep_started",
			"signal_waiting", "marker":
		default:
			return false
		}
		if e.Seq < 0 || e.Seq >= math.MaxInt32 {
			return false
		}
	}
	return len(events) > 0
}

// append returns errAlone if the caller has to make the write itself.
func (b *batcher) append(ctx context.Context, runID string, epoch int64, events []NewEvent) ([]*Event, error) {
	w := &write{runID: runID, epoch: epoch, events: events, done: make(chan struct{})}
	b.mu.Lock()
	if b.pending[runID] != nil {
		b.mu.Unlock()
		return nil, errAlone
	}
	if b.pending == nil {
		b.pending = map[string]*write{}
		time.AfterFunc(batchWindow, b.flush)
	}
	b.pending[runID] = w
	full := len(b.pending) >= batchMax
	b.mu.Unlock()
	if full {
		go b.flush()
	}
	select {
	case <-w.done:
		return w.stored, w.err
	case <-ctx.Done(): // it may still be written, as after a lost response
		return nil, ctx.Err()
	}
}

func (b *batcher) flush() {
	b.mu.Lock()
	batch := b.pending
	b.pending = nil
	b.mu.Unlock()
	if len(batch) > 0 {
		b.commit(batch)
	}
}

// commit makes the writes in one transaction. It never waits for a row lock, so
// it can hold unrelated runs without a deadlock (see the lock order). A write
// that fails its own checks is left out; if the commit fails or its outcome is
// unknown, every write goes back to its caller, where a repeat is safe.
func (b *batcher) commit(batch map[string]*write) {
	// not a caller's context: one that gives up must not take the others along
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := pgx.BeginFunc(ctx, b.pool, func(tx pgx.Tx) error { return writeBatch(ctx, tx, batch) })
	for _, w := range batch {
		if err != nil {
			w.stored, w.err = nil, errAlone
		}
		close(w.done)
	}
}

func writeBatch(ctx context.Context, tx pgx.Tx, batch map[string]*write) error {
	ids, runIDs, seqs := []string{}, []string{}, []int{}
	for id, w := range batch {
		w.err = errAlone
		ids = append(ids, id)
		for _, e := range w.events {
			runIDs, seqs = append(runIDs, id), append(seqs, e.Seq)
		}
	}
	runs, err := collect[Run](ctx, tx, `SELECT `+runCols+` FROM runs WHERE id = ANY($1) FOR UPDATE SKIP LOCKED`, ids)
	if err != nil {
		return err
	}
	evs, err := collect[Event](ctx, tx, `SELECT `+eventCols+` FROM events e
		WHERE (run_id, seq) IN (SELECT * FROM unnest($1::text[], $2::int[])) AND `+live+` ORDER BY seq, id`, runIDs, seqs)
	if err != nil {
		return err
	}
	type position struct {
		run string
		seq int
	}
	old := map[position][]*Event{}
	for _, e := range evs {
		p := position{e.RunID, *e.Seq}
		old[p] = append(old[p], e)
	}

	var added []*Event
	var changed []string
	var counts, sizes []int
	var progress []bool
	for _, r := range runs {
		w := batch[r.ID]
		if r.Status != StatusRunning || r.Epoch != w.epoch {
			continue
		}
		var stored, fresh []*Event
		size, done := 0, false
		plan := func() error {
			for _, e := range w.events {
				data, err := eventData(ctx, tx, e)
				if err != nil {
					return err
				}
				raw, err := json.Marshal(data)
				if err != nil {
					return err
				}
				p := position{r.ID, e.Seq}
				ev, err := admit(r, old[p], e, raw)
				if err != nil {
					return err
				}
				if ev == nil {
					ev = &Event{RunID: r.ID, Epoch: r.Epoch, Seq: &e.Seq, Type: e.Type, Name: e.Name, Data: raw, FP: e.FP}
					old[p] = append(old[p], ev)
					fresh = append(fresh, ev)
					n := len(raw) + len(e.Name) + len(e.FP)
					r.HistoryLen++
					r.HistoryBytes += n
					size += n
					done = done || terminal(e.Type)
				}
				stored = append(stored, ev)
			}
			return nil
		}
		if plan() != nil {
			continue
		}
		w.stored, w.err = stored, nil
		if len(fresh) > 0 {
			added = append(added, fresh...)
			changed, counts = append(changed, r.ID), append(counts, len(fresh))
			sizes, progress = append(sizes, size), append(progress, done)
		}
	}
	if len(added) == 0 {
		return nil
	}

	var addRuns, types, names, datas, fps []string
	var epochs []int64
	var addSeqs []int
	for _, e := range added {
		addRuns, epochs, addSeqs = append(addRuns, e.RunID), append(epochs, e.Epoch), append(addSeqs, *e.Seq)
		types, names = append(types, e.Type), append(names, e.Name)
		datas, fps = append(datas, string(e.Data)), append(fps, e.FP)
	}
	// ordered, because the IDs give the order of the events of a position
	out, err := collect[Event](ctx, tx, `INSERT INTO events (run_id, epoch, seq, type, name, data, fp)
		SELECT run_id, epoch, seq, type, name, data::json, nullif(fp, '')
		FROM unnest($1::text[], $2::bigint[], $3::int[], $4::text[], $5::text[], $6::text[], $7::text[])
			WITH ORDINALITY AS e(run_id, epoch, seq, type, name, data, fp, n)
		ORDER BY n RETURNING `+eventCols, addRuns, epochs, addSeqs, types, names, datas, fps)
	if err != nil {
		return err
	}
	if len(out) != len(added) {
		return fmt.Errorf("wrote %d of %d events", len(out), len(added))
	}
	for i, e := range out {
		*added[i] = *e
	}
	_, err = tx.Exec(ctx, `UPDATE runs SET history_len = history_len + d.count, history_bytes = history_bytes + d.size,
		crashes = CASE WHEN d.progress THEN 0 ELSE crashes END
		FROM unnest($1::text[], $2::int[], $3::bigint[], $4::bool[]) AS d(id, count, size, progress)
		WHERE runs.id = d.id`, changed, counts, sizes, progress)
	return err
}
