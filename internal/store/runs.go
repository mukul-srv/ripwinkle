package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
)

type NewRun struct {
	Workflow       string
	Input          json.RawMessage
	Queue          string
	Priority       int
	IdempotencyKey string
	ConcurrencyKey string
	Delay          time.Duration
	Deadline       time.Duration // from now; 0 means none
	MaxCrashes     *int          // nil means 5
}

func (n *NewRun) normalize() (err error) {
	if n.Queue == "" {
		n.Queue = defaultQueue
	}
	if n.MaxCrashes == nil {
		d := defaultMaxCrashes
		n.MaxCrashes = &d
	}
	if n.Workflow == "" || n.Priority < -1000 || n.Priority > 1000 || *n.MaxCrashes < 0 || n.Delay < 0 || n.Deadline < 0 {
		return fmt.Errorf("%w: run", ErrInvalid)
	}
	n.Input, err = payload(n.Input, "null")
	return err
}

// ensureQueue creates the queue row on first use. It runs outside any
// transaction, so that it never waits while a run row is locked.
func (s *Store) ensureQueue(ctx context.Context, name string) error {
	_, err := s.pool.Exec(ctx, `INSERT INTO queues (name) VALUES ($1) ON CONFLICT DO NOTHING`, name)
	return err
}

// CreateRun returns the new run, or with created = false the run that already
// has this workflow and idempotency key.
func (s *Store) CreateRun(ctx context.Context, n NewRun) (run *Run, created bool, err error) {
	if err := n.normalize(); err != nil {
		return nil, false, err
	}
	if err := s.ensureQueue(ctx, n.Queue); err != nil {
		return nil, false, err
	}
	err = s.tx(ctx, func(tx pgx.Tx) error {
		run, created, err = insertRun(ctx, tx, n, nil, nil)
		return err
	})
	if err != nil {
		return nil, false, err
	}
	return run, created, nil
}

func insertRun(ctx context.Context, tx pgx.Tx, n NewRun, parentID *string, parentSeq *int) (*Run, bool, error) {
	existing := func() (*Run, error) {
		runs, err := collect[Run](ctx, tx, `SELECT `+runCols+` FROM runs WHERE workflow = $1 AND idempotency_key = $2`,
			n.Workflow, n.IdempotencyKey)
		if err != nil || len(runs) == 0 {
			return nil, err
		}
		if !sameJSON(runs[0].Input, n.Input) {
			return nil, ErrIdempotencyConflict
		}
		return runs[0], nil
	}
	if n.IdempotencyKey != "" { // before max_depth: a repeat must succeed on a full queue
		if r, err := existing(); r != nil || err != nil {
			return r, false, err
		}
	}
	// max_depth is backpressure, not a hard cap: concurrent creates do not lock
	// the queue, so they can overshoot it by a few runs.
	var full bool
	if err := tx.QueryRow(ctx, `SELECT coalesce((SELECT count(*) FROM runs WHERE queue = q.name AND status = 'queued')
		>= q.max_depth, false) FROM queues q WHERE name = $1`, n.Queue).Scan(&full); err != nil {
		return nil, false, err
	}
	if full {
		return nil, false, ErrQueueFull
	}
	runs, err := collect[Run](ctx, tx, `INSERT INTO runs
		(workflow, queue, input, priority, idempotency_key, concurrency_key, max_crashes, parent_id, parent_seq,
		 run_at, deadline_at)
		VALUES ($1, $2, $3, $4, nullif($5, ''), nullif($6, ''), $7, $8, $9,
		 now() + $10::bigint * interval '1 millisecond',
		 CASE WHEN $11::bigint > 0 THEN now() + $11::bigint * interval '1 millisecond' END)
		ON CONFLICT (workflow, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
		RETURNING `+runCols,
		n.Workflow, n.Queue, n.Input, n.Priority, n.IdempotencyKey, n.ConcurrencyKey, *n.MaxCrashes,
		parentID, parentSeq, n.Delay.Milliseconds(), n.Deadline.Milliseconds())
	if err != nil {
		return nil, false, err
	}
	if len(runs) == 0 { // lost the race for the key; the winner has committed
		r, err := existing()
		if r == nil && err == nil {
			err = ErrNotFound
		}
		return r, false, err
	}
	if _, err := addEvent(ctx, tx, runs[0], nil, "run_created", "", nil); err != nil {
		return nil, false, err
	}
	return runs[0], true, nil
}

func (s *Store) GetRun(ctx context.Context, id string) (*Run, error) {
	return getRun(ctx, s.pool, id, "")
}

type RunFilter struct {
	Status, Workflow, Queue string
	Cursor                  string // from the previous page
	Limit                   int    // default 50, at most 500
}

// ListRuns returns runs newest first. next is empty on the last page.
func (s *Store) ListRuns(ctx context.Context, f RunFilter) (runs []*Run, next string, err error) {
	var before int64
	if f.Cursor != "" {
		if before, err = strconv.ParseInt(f.Cursor, 10, 64); err != nil || before <= 0 {
			return nil, "", fmt.Errorf("%w: cursor", ErrInvalid)
		}
	}
	if f.Limit <= 0 {
		f.Limit = 50
	}
	f.Limit = min(f.Limit, 500)
	runs, err = collect[Run](ctx, s.pool, `SELECT `+runCols+` FROM runs
		WHERE ($1 = '' OR status = $1) AND ($2 = '' OR workflow = $2) AND ($3 = '' OR queue = $3)
		AND ($4::bigint = 0 OR num < $4) ORDER BY num DESC LIMIT $5`,
		f.Status, f.Workflow, f.Queue, before, f.Limit+1)
	if err != nil {
		return nil, "", err
	}
	if len(runs) > f.Limit {
		runs = runs[:f.Limit]
		next = strconv.FormatInt(runs[f.Limit-1].Num, 10)
	}
	return runs, next, nil
}

// end moves a locked run to succeeded, dead, cancelled or blocked. Every such
// change goes through here, so a parent never misses the end of a child.
func end(ctx context.Context, tx pgx.Tx, r *Run, status string, output, errData json.RawMessage) error {
	if _, err := tx.Exec(ctx, `UPDATE runs SET status = $2, output = $3, error = $4, lease_until = NULL,
		finished_at = CASE WHEN $2 <> 'blocked' THEN now() END WHERE id = $1`, r.ID, status, output, errData); err != nil {
		return err
	}
	r.Status, r.Output, r.Error = status, output, errData
	if _, err := addEvent(ctx, tx, r, nil, "run_finished", "", map[string]string{"status": status}); err != nil {
		return err
	}
	if r.ParentID == nil || status == StatusBlocked {
		return nil
	}
	return childDone(ctx, tx, r)
}

type childData struct {
	ChildRunID string          `json:"child_run_id"`
	Status     string          `json:"status,omitempty"`
	Result     json.RawMessage `json:"result,omitempty"`
	Error      json.RawMessage `json:"error,omitempty"`
}

// childDone records the result on the parent and wakes it. It does nothing if
// the parent's live history no longer waits for this child (reset, or a retried
// child that already reported).
func childDone(ctx context.Context, tx pgx.Tx, child *Run) error {
	parent, err := lockRun(ctx, tx, *child.ParentID)
	if errors.Is(err, ErrNotFound) {
		return nil // pruned
	}
	if err != nil {
		return err
	}
	evs, err := liveEvents(ctx, tx, parent.ID, []int{*child.ParentSeq})
	if err != nil {
		return err
	}
	var name string
	waiting := false
	for _, e := range evs {
		if terminal(e.Type) {
			return nil
		}
		var d childData
		if e.Type == "child_started" && json.Unmarshal(e.Data, &d) == nil && d.ChildRunID == child.ID {
			name, waiting = e.Name, true
		}
	}
	if !waiting {
		return nil
	}
	if _, err := addEvent(ctx, tx, parent, child.ParentSeq, "child_done", name,
		childData{child.ID, child.Status, child.Output, child.Error}); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE runs SET
		run_at = CASE WHEN status = 'waiting' THEN least(run_at, now()) ELSE run_at END,
		wake_pending = wake_pending OR status = 'running'
		WHERE id = $1`, parent.ID)
	return err
}

// Cancel ends a queued, waiting or blocked run at once. A running run is only
// marked; its worker sees the mark at the next heartbeat.
func (s *Store) Cancel(ctx context.Context, id string) error {
	return s.tx(ctx, func(tx pgx.Tx) error {
		r, err := lockRun(ctx, tx, id)
		if err != nil {
			return err
		}
		switch r.Status {
		case StatusCancelled:
			return nil
		case StatusSucceeded, StatusDead:
			return fmt.Errorf("%w: cancel a %s run", ErrInvalidState, r.Status)
		}
		if r.CancelRequested {
			return nil
		}
		if _, err := tx.Exec(ctx, `UPDATE runs SET cancel_requested = true WHERE id = $1`, id); err != nil {
			return err
		}
		if _, err := addEvent(ctx, tx, r, nil, "cancel_requested", "", nil); err != nil {
			return err
		}
		if r.Status == StatusRunning {
			return nil
		}
		return end(ctx, tx, r, StatusCancelled, nil, nil)
	})
}

// Retry queues a dead or blocked run again, after a reset at the mismatched
// position (blocked) or the first failed one (dead). A passed deadline is dropped.
func (s *Store) Retry(ctx context.Context, id string) error {
	return s.tx(ctx, func(tx pgx.Tx) error {
		r, err := lockRun(ctx, tx, id)
		if err != nil {
			return err
		}
		from, err := resetFrom(ctx, tx, r)
		if err != nil {
			return err
		}
		if from != nil {
			if _, err := addEvent(ctx, tx, r, nil, "reset", "", map[string]int{"from_seq": *from}); err != nil {
				return err
			}
		}
		_, err = tx.Exec(ctx, `UPDATE runs SET status = 'queued', run_at = now(), crashes = 0,
			cancel_requested = false, output = NULL, error = NULL, finished_at = NULL,
			deadline_at = CASE WHEN deadline_at > now() THEN deadline_at END WHERE id = $1`, id)
		return err
	})
}

func resetFrom(ctx context.Context, tx pgx.Tx, r *Run) (*int, error) {
	switch r.Status {
	case StatusBlocked:
		var d struct {
			Seq *int `json:"seq"`
		}
		_ = json.Unmarshal(r.Error, &d) // no seq: nothing to reset
		return d.Seq, nil
	case StatusDead:
		evs, err := liveEvents(ctx, tx, r.ID, nil) // ordered by seq
		if err != nil {
			return nil, err
		}
		for _, e := range evs {
			var d childData
			if e.Type == "step_failed" || (e.Type == "child_done" &&
				json.Unmarshal(e.Data, &d) == nil && d.Status != StatusSucceeded) {
				return e.Seq, nil
			}
		}
		return nil, nil
	}
	return nil, fmt.Errorf("%w: retry a %s run", ErrInvalidState, r.Status)
}

// Fork starts a new run that keeps the results of the source before fromSeq.
// A nil input keeps the source input. Unfinished positions are not copied,
// except step_intent, so that an AtMostOnce step is still never run twice.
func (s *Store) Fork(ctx context.Context, id string, fromSeq int, input json.RawMessage) (fork *Run, err error) {
	if fromSeq < 0 {
		return nil, fmt.Errorf("%w: from_seq", ErrInvalid)
	}
	src, err := s.GetRun(ctx, id)
	if err != nil {
		return nil, err
	}
	n := NewRun{Workflow: src.Workflow, Queue: src.Queue, Priority: src.Priority,
		MaxCrashes: &src.MaxCrashes, Input: input}
	if src.ConcurrencyKey != nil {
		n.ConcurrencyKey = *src.ConcurrencyKey
	}
	if len(n.Input) == 0 {
		n.Input = src.Input
	}
	if err := n.normalize(); err != nil {
		return nil, err
	}
	err = s.tx(ctx, func(tx pgx.Tx) error {
		if _, err := lockRun(ctx, tx, id); err != nil { // a stable history
			return err
		}
		evs, err := liveEvents(ctx, tx, id, nil)
		if err != nil {
			return err
		}
		done := map[int]bool{}
		for _, e := range evs {
			if terminal(e.Type) {
				done[*e.Seq] = true
			}
		}
		if fork, _, err = insertRun(ctx, tx, n, nil, nil); err != nil {
			return err
		}
		if _, err := addEvent(ctx, tx, fork, nil, "run_forked", "",
			map[string]any{"from_run_id": id, "from_seq": fromSeq}); err != nil {
			return err
		}
		for _, e := range evs {
			if *e.Seq >= fromSeq || (!done[*e.Seq] && e.Type != "step_intent") {
				continue
			}
			var data any
			if e.Data != nil {
				data = e.Data
			}
			if _, err := addEvent(ctx, tx, fork, e.Seq, e.Type, e.Name, data); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return fork, nil
}

// Signal stores a signal for the run and wakes it if it waits for that name.
// A repeat with the same idempotency key does nothing.
func (s *Store) Signal(ctx context.Context, id, name string, data json.RawMessage, key string) error {
	if name == "" {
		return fmt.Errorf("%w: signal name", ErrInvalid)
	}
	data, err := payload(data, "null")
	if err != nil {
		return err
	}
	return s.tx(ctx, func(tx pgx.Tx) error {
		r, err := lockRun(ctx, tx, id)
		if err != nil {
			return err
		}
		if key != "" {
			var oldName string
			var old json.RawMessage
			err := tx.QueryRow(ctx, `SELECT name, payload FROM signals WHERE run_id = $1 AND idempotency_key = $2`,
				id, key).Scan(&oldName, &old)
			if err == nil {
				if oldName != name || !sameJSON(old, data) {
					return ErrIdempotencyConflict
				}
				return nil
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
		}
		if r.Status == StatusSucceeded || r.Status == StatusCancelled {
			return fmt.Errorf("%w: signal a %s run", ErrInvalidState, r.Status)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO signals (run_id, name, payload, idempotency_key)
			VALUES ($1, $2, $3, nullif($4, ''))`, id, name, data, key); err != nil {
			return err
		}
		if r.Status != StatusWaiting {
			return nil // running: Suspend looks for it; queued: Claim does
		}
		waits, err := openWaits(ctx, tx, id)
		if err != nil {
			return err
		}
		for _, w := range waits {
			if w.kind == "signal" && w.name == name {
				_, err = tx.Exec(ctx, `UPDATE runs SET run_at = least(run_at, now()) WHERE id = $1`, id)
				return err
			}
		}
		return nil
	})
}
