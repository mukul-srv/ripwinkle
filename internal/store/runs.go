package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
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
	Detached       bool          // a child that is not cancelled with its parent

	id string // set for a child from another shard, whose ID its parent knows
}

// maxName bounds every string that is indexed: a btree entry holds about 2700
// bytes, and the widest index has three of them.
const maxName = 512

func tooLong(names ...string) bool {
	return slices.ContainsFunc(names, func(s string) bool { return len(s) > maxName })
}

func (n *NewRun) normalize() (err error) {
	if n.Queue == "" {
		n.Queue = defaultQueue
	}
	if n.MaxCrashes == nil {
		d := defaultMaxCrashes
		n.MaxCrashes = &d
	}
	if n.Workflow == "" || n.Priority < -1000 || n.Priority > 1000 || *n.MaxCrashes < 0 || *n.MaxCrashes > math.MaxInt32 ||
		n.Delay < 0 || n.Deadline < 0 || tooLong(n.Workflow, n.Queue, n.IdempotencyKey, n.ConcurrencyKey) {
		return fmt.Errorf("%w: run", ErrInvalid)
	}
	n.Input, err = payload(n.Input, "null")
	return err
}

// CreateRun returns the new run, or with created = false the run that already
// has this queue, workflow and idempotency key (the newest of its chain).
func (s *Store) CreateRun(ctx context.Context, n NewRun) (run *Run, created bool, err error) {
	if err := n.normalize(); err != nil {
		return nil, false, err
	}
	if s, err = s.place(ctx, n.Queue); err != nil {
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

// isFull reports whether a queue has reached its max_depth. That is backpressure,
// not a hard cap: concurrent creates do not lock the queue, so they can overshoot
// it by a few runs.
func isFull(ctx context.Context, q querier, queue string) (full bool, err error) {
	err = q.QueryRow(ctx, `SELECT coalesce((SELECT count(*) FROM runs WHERE queue = q.name AND status = 'queued')
		>= q.max_depth, false) FROM queues q WHERE name = $1`, queue).Scan(&full)
	return full, err
}

func insertRun(ctx context.Context, tx pgx.Tx, n NewRun, parentID *string, parentSeq *int) (*Run, bool, error) {
	existing := func() (*Run, error) {
		runs, err := collect[Run](ctx, tx, `SELECT `+runCols+` FROM runs
			WHERE queue = $1 AND workflow = $2 AND idempotency_key = $3`, n.Queue, n.Workflow, n.IdempotencyKey)
		if err != nil || len(runs) == 0 {
			return nil, err
		}
		input := runs[0].KeyInput
		if input == nil {
			input = runs[0].Input
		}
		if !sameJSON(input, n.Input) {
			return nil, ErrIdempotencyConflict
		}
		return runs[0], nil
	}
	if n.IdempotencyKey != "" { // before max_depth: a repeat must succeed on a full queue
		if r, err := existing(); r != nil || err != nil {
			return r, false, err
		}
	}
	if n.id == "" { // StartChild has checked for the others
		if full, err := isFull(ctx, tx, n.Queue); err != nil {
			return nil, false, err
		} else if full {
			return nil, false, ErrQueueFull
		}
	}
	runs, err := collect[Run](ctx, tx, `INSERT INTO runs
		(workflow, queue, input, priority, idempotency_key, concurrency_key, max_crashes, parent_id, parent_seq,
		 run_at, deadline_at, detached, id)
		VALUES ($1, $2, $3, $4, nullif($5, ''), nullif($6, ''), $7, $8, $9,
		 clock_timestamp() + $10::bigint * interval '1 millisecond',
		 CASE WHEN $11::bigint > 0 THEN clock_timestamp() + $11::bigint * interval '1 millisecond' END, $12,
		 coalesce(nullif($13, ''), new_run_id()))
		ON CONFLICT (queue, workflow, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
		RETURNING `+runCols,
		n.Workflow, n.Queue, n.Input, n.Priority, n.IdempotencyKey, n.ConcurrencyKey, *n.MaxCrashes,
		parentID, parentSeq, n.Delay.Milliseconds(), n.Deadline.Milliseconds(), n.Detached, n.id)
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
	if _, err := addEvent(ctx, tx, runs[0], nil, "run_created", "", "", nil); err != nil {
		return nil, false, err
	}
	return runs[0], true, nil
}

func (s *Store) GetRun(ctx context.Context, id string) (*Run, error) {
	s, err := s.home(id)
	if err != nil {
		return nil, err
	}
	return getRun(ctx, s.pool, id, "")
}

// RunFilter selects runs; an empty field selects all.
type RunFilter struct {
	Status                         string // a comma list
	Workflow, Queue                string
	Worker, Parent                 string
	ConcurrencyKey, IdempotencyKey string
	WaitingFor                     string // a signal name, or * for any
	CreatedAfter, CreatedBefore    time.Time
	Dismissed                      *bool
	Summary                        bool   // no input or output, and error_preview for error
	Cursor                         string // from the previous page
	Limit                          int    // default 50, at most 500
}

// where returns the conditions of f and their arguments. Only the filters that
// are set appear, so that Postgres can plan for them.
func (f RunFilter) where() (string, []any) {
	cond, args := "true", []any{}
	add := func(c string, v any) {
		args = append(args, v)
		cond += " AND " + strings.ReplaceAll(c, "?", "$"+strconv.Itoa(len(args)))
	}
	if f.Status != "" {
		add("status = ANY(?)", strings.Split(f.Status, ","))
	}
	for _, c := range [...]struct{ column, value string }{
		{"workflow", f.Workflow}, {"queue", f.Queue}, {"worker_id", f.Worker}, {"parent_id", f.Parent},
		{"concurrency_key", f.ConcurrencyKey}, {"idempotency_key", f.IdempotencyKey},
	} {
		if c.value != "" {
			add(c.column+" = ?", c.value)
		}
	}
	if f.WaitingFor == "*" {
		cond += " AND waiting_for IS NOT NULL"
	} else if f.WaitingFor != "" {
		add("waiting_for @> ARRAY[?::text]", f.WaitingFor)
	}
	if !f.CreatedAfter.IsZero() {
		add("created_at > ?", f.CreatedAfter)
	}
	if !f.CreatedBefore.IsZero() {
		add("created_at < ?", f.CreatedBefore)
	}
	if f.Dismissed != nil {
		add("(dismissed_at IS NOT NULL) = ?", *f.Dismissed)
	}
	return cond, args
}

// query takes two more arguments than it returns: the num to list below, 0 for
// none, and the limit.
func (f RunFilter) query() (string, []any) {
	cols := runCols
	if f.Summary {
		cols = summaryCols
	}
	cond, args := f.where()
	return fmt.Sprintf(`SELECT %s FROM runs WHERE %s AND ($%d::bigint = 0 OR num < $%[3]d) ORDER BY num DESC LIMIT $%d`,
		cols, cond, len(args)+1, len(args)+2), args
}

// ListRuns returns runs newest first. next is empty on the last page. The cursor
// has the lowest num seen so far on each shard, 0 for none.
func (s *Store) ListRuns(ctx context.Context, f RunFilter) (runs []*Run, next string, err error) {
	before := make([]int64, len(s.shards))
	if f.Cursor != "" {
		parts := strings.Split(f.Cursor, ",")
		if len(parts) != len(before) {
			return nil, "", fmt.Errorf("%w: cursor", ErrInvalid)
		}
		for i, part := range parts {
			if before[i], err = strconv.ParseInt(part, 10, 64); err != nil || before[i] < 0 || part == "0" && len(parts) == 1 {
				return nil, "", fmt.Errorf("%w: cursor", ErrInvalid)
			}
		}
	}
	if f.Limit <= 0 {
		f.Limit = 50
	}
	f.Limit = min(f.Limit, 500)
	query, args := f.query()
	only, known := s.placed.Load(f.Queue) // the other shards have none, and may be down
	pages, err := each(s, func(s *Store) ([][]*Run, error) {
		if known && only != s.num {
			return [][]*Run{nil}, nil
		}
		page, err := collect[Run](ctx, s.pool, query, append(slices.Clone(args), before[s.num], f.Limit+1)...)
		return [][]*Run{page}, err
	})
	if err != nil {
		return nil, "", err
	}
	runs = []*Run{}
	for {
		newest := -1
		for i, page := range pages {
			if len(page) > 0 && (newest < 0 || page[0].CreatedAt.After(pages[newest][0].CreatedAt)) {
				newest = i
			}
		}
		if newest < 0 {
			return runs, "", nil
		}
		if len(runs) == f.Limit {
			break
		}
		r := pages[newest][0]
		runs, pages[newest], before[newest] = append(runs, r), pages[newest][1:], r.Num
	}
	parts := make([]string, len(before))
	for i, num := range before {
		parts[i] = strconv.FormatInt(num, 10)
	}
	return runs, strings.Join(parts, ","), nil
}

// end moves a locked run to succeeded, dead, cancelled or blocked. Every such
// change goes through here, so a parent never misses the end of a child and no
// child outlives a failed parent. The caller holds the parent's lock too.
func end(ctx context.Context, tx pgx.Tx, r *Run, status string, output, errData json.RawMessage) error {
	if _, err := tx.Exec(ctx, `UPDATE runs SET status = $2, output = $3, error = $4, lease_until = NULL,
		finished_at = CASE WHEN $2 <> 'blocked' THEN clock_timestamp() END WHERE id = $1`,
		r.ID, status, output, errData); err != nil {
		return err
	}
	r.Status, r.Output, r.Error = status, output, errData
	if _, err := addEvent(ctx, tx, r, nil, "run_finished", "", "", map[string]string{"status": status}); err != nil {
		return err
	}
	if status == StatusCancelled { // a dead run keeps its calls for a retry
		if _, err := tx.Exec(ctx, `DELETE FROM http_calls WHERE run_id = $1 AND state <> 'sending'`, r.ID); err != nil {
			return err
		}
	}
	if status == StatusDead || status == StatusCancelled {
		if err := cascade(ctx, tx, r.ID); err != nil {
			return err
		}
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
	ByParent   bool            `json:"by_parent,omitempty"`
	Detached   bool            `json:"detached,omitempty"` // of child_started
}

// childDone reports the end of a child to its parent, which may be on another
// shard.
func childDone(ctx context.Context, tx pgx.Tx, child *Run) (err error) {
	d := childData{ChildRunID: child.ID, Status: child.Status, Result: child.Output, Error: child.Error}
	if child.CancelReason != nil {
		if d.ByParent, err = cancelledByParent(ctx, tx, child.chainID()); err != nil {
			return err
		}
	}
	if to := shardOf(*child.ParentID); to != shardOf(child.ID) {
		return send(ctx, tx, to, child.ID, msgDone,
			message{Child: child.chainID(), Parent: *child.ParentID, Seq: *child.ParentSeq, Done: &d})
	}
	return recordDone(ctx, tx, *child.ParentID, *child.ParentSeq, child.chainID(), d)
}

// recordDone writes child_done on the parent and wakes it. It does nothing if
// the parent's live history no longer waits for this child (reset, or a retried
// child that already reported).
func recordDone(ctx context.Context, tx pgx.Tx, parentID string, seq int, chainID string, done childData) error {
	parent, err := lockRun(ctx, tx, parentID)
	if errors.Is(err, ErrNotFound) {
		return nil // pruned
	}
	if err != nil {
		return err
	}
	evs, err := liveEvents(ctx, tx, parent.ID, []int{seq})
	if err != nil {
		return err
	}
	var started *Event
	for _, e := range evs {
		if terminal(e.Type) {
			return nil
		}
		var d childData
		// child_started names the first run of the chain
		if e.Type == "child_started" && json.Unmarshal(e.Data, &d) == nil && d.ChildRunID == chainID {
			started = e
		}
	}
	if started == nil {
		return nil
	}
	if _, err := addEvent(ctx, tx, parent, &seq, "child_done", started.Name, started.FP, done); err != nil {
		return err
	}
	return wakeRun(ctx, tx, parent.ID)
}

// wakeRun makes a waiting run claimable, and keeps a running one from
// suspending before it has seen what is new.
func wakeRun(ctx context.Context, tx pgx.Tx, id string) error {
	_, err := tx.Exec(ctx, `UPDATE runs SET
		run_at = CASE WHEN status = 'waiting' THEN least(run_at, clock_timestamp()) ELSE run_at END,
		wake_pending = wake_pending OR status = 'running'
		WHERE id = $1`, id)
	return err
}

// Cancel cancels the newest run of the chain that id belongs to. A run with
// history unwinds first; its worker hears of it at the next heartbeat. force
// ends a queued, waiting or blocked run at once, without compensations, and
// forced reports that it did.
func (s *Store) Cancel(ctx context.Context, id string, force bool) (forced bool, err error) {
	err = s.onHead(ctx, id, true, func(tx pgx.Tx, r *Run) error {
		switch {
		case r.Status == StatusCancelled:
			return nil
		case r.Status == StatusSucceeded || r.Status == StatusDead:
			return fmt.Errorf("%w: cancel a %s run", ErrInvalidState, r.Status)
		case force && r.Status == StatusRunning:
			return fmt.Errorf("%w: force a running run", ErrInvalidState)
		case force:
			forced = true
			if _, err := addEvent(ctx, tx, r, nil, "cancel_requested", "", "",
				map[string]any{"reason": reasonCancel, "force": true}); err != nil {
				return err
			}
			return end(ctx, tx, r, StatusCancelled, nil, nil)
		case r.Status == StatusBlocked:
			return fmt.Errorf("%w: a blocked run cannot unwind; use force or retry", ErrInvalidState)
		}
		return requestCancel(ctx, tx, r, reasonCancel, false)
	})
	return forced && err == nil, err
}

// Retry queues a dead or blocked run again. A dead run whose error came from
// failed steps resets those positions and everything from next_seq on. Children
// that the run itself cancelled are reset as well; nothing else is. A positive
// deadline replaces the run's deadline.
func (s *Store) Retry(ctx context.Context, id string, deadline time.Duration) error {
	if deadline < 0 {
		return fmt.Errorf("%w: deadline", ErrInvalid)
	}
	s, err := s.home(id)
	if err != nil {
		return err
	}
	return s.tx(ctx, func(tx pgx.Tx) error {
		if err := lockParent(ctx, tx, id); err != nil {
			return err
		}
		r, err := lockRun(ctx, tx, id)
		if err != nil {
			return err
		}
		if r.Status != StatusDead && r.Status != StatusBlocked {
			return fmt.Errorf("%w: retry a %s run", ErrInvalidState, r.Status)
		}
		// A run that did not come to its own end keeps its unwind or pending
		// cancel: nothing is redone, and the unwind has to finish.
		stopped := r.Status == StatusBlocked
		if !stopped { // only the last crash leaves run_crashed under the epoch of a dead run
			if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM events WHERE run_id = $1 AND epoch = $2
				AND type = 'run_crashed')`, id, r.Epoch).Scan(&stopped); err != nil {
				return err
			}
		}
		if !stopped && r.UnwindAt != nil {
			return ErrCompensated
		}
		keep := stopped && (r.UnwindAt != nil || (r.CancelReason != nil && *r.CancelReason == reasonCancel))
		if deadline == 0 && !keep {
			var passed bool
			if err := tx.QueryRow(ctx, `SELECT coalesce(deadline_at <= clock_timestamp(), false) FROM runs
				WHERE id = $1`, id).Scan(&passed); err != nil {
				return err
			}
			if passed {
				return ErrDeadlinePassed
			}
		}
		if !keep {
			if r.Status == StatusDead || r.CancelReason != nil { // they are cancelled, but how they ended decides what to reset
				if far, err := farChildren(ctx, tx, id, true); err != nil {
					return err
				} else if len(far) > 0 {
					return fmt.Errorf("%w: child %s on another shard has not ended yet", ErrInvalidState, far[0])
				}
			}
			evs, err := liveEvents(ctx, tx, id, nil)
			if err != nil {
				return err
			}
			seqs, err := cascaded(ctx, tx, evs)
			if err != nil {
				return err
			}
			var from *int
			if r.Status == StatusDead && len(r.FailedSeqs) > 0 {
				seqs, from = append(seqs, r.FailedSeqs...), r.NextSeq
			}
			if len(seqs) > 0 {
				if err := reset(ctx, tx, r, seqs, from); err != nil {
					return err
				}
			}
		}
		if _, err := tx.Exec(ctx, `UPDATE runs SET status = 'queued', run_at = clock_timestamp(), crashes = 0,
			cancel_reason = CASE WHEN $2 THEN cancel_reason END, failed_seqs = NULL, next_seq = NULL,
			output = NULL, error = NULL, finished_at = NULL,
			deadline_at = CASE WHEN $3::bigint > 0 THEN clock_timestamp() + $3::bigint * interval '1 millisecond'
				ELSE deadline_at END
			WHERE id = $1`, id, keep, deadline.Milliseconds()); err != nil {
			return err
		}
		if keep && r.UnwindAt == nil {
			if empty, err := noHistory(ctx, tx, r); err != nil || empty {
				if err != nil {
					return err
				}
				return endRequested(ctx, tx, r)
			}
		}
		return nil
	})
}

// Dismiss takes a dead run out of the counts of what needs action and lets Prune
// delete it Retention later. Retry still works until then. A second call changes
// nothing, so it does not start the time again.
func (s *Store) Dismiss(ctx context.Context, id string) error {
	s, err := s.home(id)
	if err != nil {
		return err
	}
	return s.tx(ctx, func(tx pgx.Tx) error {
		r, err := lockRun(ctx, tx, id)
		if err != nil {
			return err
		}
		if r.Status != StatusDead {
			return fmt.Errorf("%w: dismiss a %s run", ErrInvalidState, r.Status)
		}
		if r.DismissedAt != nil {
			return nil
		}
		if _, err := tx.Exec(ctx, `UPDATE runs SET dismissed_at = clock_timestamp() WHERE id = $1`, id); err != nil {
			return err
		}
		_, err = addEvent(ctx, tx, r, nil, "run_dismissed", "", "", struct{}{})
		return err
	})
}

// reset covers the positions in seqs and, unless from is nil, those at or after
// it, and frees the signals consumed there. Without from no generation changes:
// a step in flight that left no event must keep its key.
func reset(ctx context.Context, tx pgx.Tx, r *Run, seqs []int, from *int) error {
	data := map[string]any{"seqs": seqs}
	if from != nil {
		data["from_seq"] = *from
	}
	if _, err := addEvent(ctx, tx, r, nil, "reset", "", "", data); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE signals SET consumed_at = NULL, consumed_seq = NULL
		WHERE run_id = $1 AND (consumed_seq >= $2 OR consumed_seq = ANY($3))`, r.ID, from, seqs); err != nil {
		return err
	}
	var busy bool
	if err := tx.QueryRow(ctx, `WITH gone AS (DELETE FROM http_calls
		WHERE run_id = $1 AND (seq >= $2 OR seq = ANY($3)) RETURNING state)
		SELECT coalesce(bool_or(state = 'sending'), false) FROM gone`, r.ID, from, seqs).Scan(&busy); err != nil {
		return err
	}
	if busy {
		return fmt.Errorf("%w: an HTTP call is still in flight", ErrInvalidState)
	}
	evs, err := liveEvents(ctx, tx, r.ID, nil)
	if err != nil {
		return err
	}
	r.HistoryLen, r.HistoryBytes = len(evs), 0
	for _, e := range evs {
		r.HistoryBytes += len(e.Data) + len(e.Name) + len(e.FP)
	}
	_, err = tx.Exec(ctx, `UPDATE runs SET history_len = $2, history_bytes = $3 WHERE id = $1`,
		r.ID, r.HistoryLen, r.HistoryBytes)
	return err
}

// Fork starts a new run that keeps the terminal events of the source before
// fromSeq, and the intents that register their compensations. A nil input keeps
// the source input. Compensations are never copied, and neither are the results
// that they undid or are about to: that is ErrCompensated. An HTTP call before
// fromSeq without a result is ErrInvalidState, because it may have happened.
func (s *Store) Fork(ctx context.Context, id string, fromSeq int, input json.RawMessage) (fork *Run, err error) {
	if fromSeq < 0 {
		return nil, fmt.Errorf("%w: from_seq", ErrInvalid)
	}
	if s, err = s.home(id); err != nil {
		return nil, err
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
		r, err := lockRun(ctx, tx, id) // a stable history
		if err != nil {
			return err
		}
		if r.EventsPruned && fromSeq > 0 { // it would repeat effects the caller means to keep
			return fmt.Errorf("%w: the history of this run was pruned", ErrInvalidState)
		}
		evs, err := liveEvents(ctx, tx, id, nil)
		if err != nil {
			return err
		}
		below := fromSeq
		if r.UnwindAt != nil {
			below = min(below, *r.UnwindAt)
		}
		copied := map[int]bool{}
		for _, e := range evs {
			if terminal(e.Type) && *e.Seq < below {
				copied[*e.Seq] = true
			}
		}
		cancelled, err := cascaded(ctx, tx, evs)
		if err != nil {
			return err
		}
		for _, seq := range cancelled {
			delete(copied, seq)
		}
		undo := compensated(evs)
		// a finished run can hold a cancel that came too late to undo anything
		if r.UnwindAt != nil || r.CancelReason != nil && r.FinishedAt == nil {
			for seq := range undo {
				if copied[seq] {
					return fmt.Errorf("%w: position %d", ErrCompensated, seq)
				}
			}
		}
		for _, e := range evs {
			if e.Type == "http_requested" && *e.Seq < below && !copied[*e.Seq] {
				return fmt.Errorf("%w: the HTTP call at position %d has no result", ErrInvalidState, *e.Seq)
			}
		}
		if fork, _, err = insertRun(ctx, tx, n, nil, nil); err != nil {
			return err
		}
		if _, err := addEvent(ctx, tx, fork, nil, "run_forked", "", "",
			map[string]any{"from_run_id": id, "from_seq": fromSeq}); err != nil {
			return err
		}
		for _, e := range evs {
			if !copied[*e.Seq] || !terminal(e.Type) && !((e.Type == "step_intent" || e.Type == "http_requested") && undo[*e.Seq]) {
				continue
			}
			var data any
			if e.Data != nil {
				data = e.Data
			}
			if _, err := addEvent(ctx, tx, fork, e.Seq, e.Type, e.Name, e.FP, data); err != nil {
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

// SentSignal is a stored signal; ConsumedAt is nil while no run has read it.
type SentSignal struct {
	ID          int64           `db:"id" json:"id"` // the after of the next page
	Name        string          `db:"name" json:"name"`
	Payload     json.RawMessage `db:"payload" json:"payload"`
	CreatedAt   time.Time       `db:"created_at" json:"created_at"`
	ConsumedAt  *time.Time      `db:"consumed_at" json:"consumed_at,omitempty"`
	ConsumedSeq *int            `db:"consumed_seq" json:"consumed_seq,omitempty"`
}

const signalsQuery = `SELECT id, name, payload, created_at, consumed_at, consumed_seq
	FROM signals WHERE run_id = $1 AND id > $2 ORDER BY id LIMIT $3`

// Signals returns one page of the signals of one run, oldest first, after the one
// with ID after; limit is 20 if 0 and at most 100, as a payload can be 1 MiB.
// Those not consumed when a run continues as new move to its successor.
func (s *Store) Signals(ctx context.Context, runID string, after int64, limit int) ([]*SentSignal, error) {
	if limit < 0 {
		return nil, fmt.Errorf("%w: limit", ErrInvalid)
	}
	if limit == 0 {
		limit = 20
	}
	s, err := s.home(runID)
	if err != nil {
		return nil, err
	}
	if _, err := s.GetRun(ctx, runID); err != nil {
		return nil, err
	}
	return collect[SentSignal](ctx, s.pool, signalsQuery, runID, after, min(limit, 100))
}

// Signal stores a signal for the newest run of the chain and wakes it if it
// waits for that name. A repeat with the same idempotency key does nothing.
func (s *Store) Signal(ctx context.Context, id, name string, data json.RawMessage, key string) error {
	if name == "" || tooLong(name, key) {
		return fmt.Errorf("%w: signal name or key", ErrInvalid)
	}
	data, err := payload(data, "null")
	if err != nil {
		return err
	}
	return s.onHead(ctx, id, false, func(tx pgx.Tx, r *Run) error {
		if key != "" {
			var oldName string
			var old json.RawMessage
			// consumed signals stay on the run that consumed them
			err := tx.QueryRow(ctx, `SELECT name, payload FROM signals WHERE idempotency_key = $2
				AND run_id IN (SELECT id FROM runs WHERE id = $1 OR first_id = $1) LIMIT 1`,
				r.chainID(), key).Scan(&oldName, &old)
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
		if _, err := tx.Exec(ctx, `INSERT INTO signals (run_id, name, payload, idempotency_key, created_at)
			VALUES ($1, $2, $3, nullif($4, ''), clock_timestamp())`, r.ID, name, data, key); err != nil {
			return err
		}
		if r.Status != StatusWaiting {
			return nil // running: Suspend looks for it; queued: Claim does
		}
		waits, err := openWaits(ctx, tx, r)
		if err != nil {
			return err
		}
		for _, w := range waits {
			if w.kind == "signal" && w.name == name {
				_, err = tx.Exec(ctx, `UPDATE runs SET run_at = least(run_at, clock_timestamp()),
					waiting_for = nullif(array_remove(waiting_for, $2), '{}') WHERE id = $1`, r.ID, name)
				return err
			}
		}
		return nil
	})
}
