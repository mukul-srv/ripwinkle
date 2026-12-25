package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
)

type ClaimParams struct {
	WorkerID  string
	Queue     string
	Workflows []string
	Max       int
}

type Task struct {
	Run    *Run
	Epoch  int64
	Lease  time.Duration
	Events []*Event // live history
}

const claimable = `queue = $1 AND status IN ('queued','waiting') AND workflow = ANY($2)
	AND run_at <= now() AND (deadline_at IS NULL OR deadline_at > now())`

// Claim leases up to p.Max runs to a worker, raising each run's epoch.
func (s *Store) Claim(ctx context.Context, p ClaimParams) (tasks []Task, err error) {
	if p.Queue == "" {
		p.Queue = defaultQueue
	}
	if p.WorkerID == "" || p.Max <= 0 || len(p.Workflows) == 0 {
		return nil, fmt.Errorf("%w: claim", ErrInvalid)
	}
	if err := s.ensureQueue(ctx, p.Queue); err != nil {
		return nil, err
	}
	if _, err := s.pool.Exec(ctx, `INSERT INTO workers (id, queue, workflows) VALUES ($1, $2, $3)
		ON CONFLICT (id) DO UPDATE SET queue = $2, workflows = $3, last_seen_at = now()`,
		p.WorkerID, p.Queue, p.Workflows); err != nil {
		return nil, err
	}
	err = s.tx(ctx, func(tx pgx.Tx) error {
		runs, err := pick(ctx, tx, p)
		if err != nil {
			return err
		}
		for _, r := range runs {
			task, err := s.start(ctx, tx, r, p.WorkerID)
			if err != nil {
				return err
			}
			tasks = append(tasks, task)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return tasks, nil
}

// pick locks the runs to claim, within the queue's limits.
func pick(ctx context.Context, tx pgx.Tx, p ClaimParams) ([]*Run, error) {
	queue := func(suffix string) (*Queue, error) {
		rows, err := tx.Query(ctx, `SELECT `+queueCols+` FROM queues WHERE name = $1 `+suffix, p.Queue)
		if err != nil {
			return nil, err
		}
		return pgx.CollectExactlyOneRow(rows, pgx.RowToAddrOfStructByName[Queue])
	}
	q, err := queue("")
	if err != nil {
		return nil, err
	}
	// A queue with limits is locked so that the running count is exact. Claims
	// that started before the first limit was set do not see it.
	if q.MaxRunning != nil || q.MaxRunningPerKey != nil {
		if q, err = queue("FOR NO KEY UPDATE"); err != nil {
			return nil, err
		}
	}
	if q.Paused {
		return nil, nil
	}
	n := p.Max
	if q.MaxRunning != nil {
		var running int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM runs WHERE queue = $1 AND status = 'running'`,
			p.Queue).Scan(&running); err != nil {
			return nil, err
		}
		if n = min(n, *q.MaxRunning-running); n <= 0 {
			return nil, nil
		}
	}
	if q.MaxRunningPerKey == nil {
		return collect[Run](ctx, tx, `SELECT `+runCols+` FROM runs WHERE `+claimable+`
			ORDER BY sort_at, num LIMIT $3 FOR UPDATE SKIP LOCKED`, p.Queue, p.Workflows, n)
	}
	// shortcut: ranks every claimable run of the queue by key; keep a per-key
	// cursor if queues with per-key limits grow to many thousands of runs.
	rows, err := tx.Query(ctx, `WITH busy AS (
			SELECT concurrency_key, count(*) AS n FROM runs
			WHERE queue = $1 AND status = 'running' AND concurrency_key IS NOT NULL GROUP BY 1),
		ranked AS (
			SELECT id, num, sort_at, concurrency_key,
				row_number() OVER (PARTITION BY concurrency_key ORDER BY sort_at, num) AS rank
			FROM runs WHERE `+claimable+`)
		SELECT id FROM ranked LEFT JOIN busy USING (concurrency_key)
		WHERE concurrency_key IS NULL OR rank + coalesce(busy.n, 0) <= $3
		ORDER BY sort_at, num LIMIT $4`, p.Queue, p.Workflows, *q.MaxRunningPerKey, n)
	if err != nil {
		return nil, err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	return collect[Run](ctx, tx, `SELECT `+runCols+` FROM runs WHERE `+claimable+` AND id = ANY($3)
		ORDER BY sort_at, num FOR UPDATE SKIP LOCKED`, p.Queue, p.Workflows, ids)
}

// start leases one locked run and completes the waits that are over.
func (s *Store) start(ctx context.Context, tx pgx.Tx, r *Run, workerID string) (Task, error) {
	runs, err := collect[Run](ctx, tx, `UPDATE runs SET status = 'running', epoch = epoch + 1, worker_id = $2,
		lease_until = now() + $3::bigint * interval '1 millisecond', wake_pending = false
		WHERE id = $1 RETURNING `+runCols, r.ID, workerID, s.Lease.Milliseconds())
	if err != nil {
		return Task{}, err
	}
	r = runs[0]
	if _, err := addEvent(ctx, tx, r, nil, "run_claimed", "", map[string]string{"worker_id": workerID}); err != nil {
		return Task{}, err
	}
	if err := resolveWaits(ctx, tx, r); err != nil {
		return Task{}, err
	}
	evs, err := liveEvents(ctx, tx, r.ID, nil)
	return Task{Run: r, Epoch: r.Epoch, Lease: s.Lease, Events: evs}, err
}

// resolveWaits writes sleep_done, signal_received and signal_timeout. Signals
// are consumed here only: once, oldest first, by name, in position order.
func resolveWaits(ctx context.Context, tx pgx.Tx, r *Run) error {
	waits, err := openWaits(ctx, tx, r.ID)
	if err != nil || len(waits) == 0 {
		return err
	}
	var now time.Time
	if err := tx.QueryRow(ctx, `SELECT now()`).Scan(&now); err != nil {
		return err
	}
	for _, w := range waits {
		due := w.until != nil && !w.until.After(now)
		if w.kind == "sleep" {
			if due {
				if _, err := addEvent(ctx, tx, r, &w.seq, "sleep_done", w.name, nil); err != nil {
					return err
				}
			}
			continue
		}
		var data json.RawMessage
		err := tx.QueryRow(ctx, `UPDATE signals SET consumed_at = now() WHERE id = (
				SELECT id FROM signals WHERE run_id = $1 AND name = $2 AND consumed_at IS NULL
				AND ($3::timestamptz IS NULL OR created_at <= $3) ORDER BY id LIMIT 1)
			RETURNING payload`, r.ID, w.name, w.until).Scan(&data)
		switch {
		case err == nil:
			_, err = addEvent(ctx, tx, r, &w.seq, "signal_received", w.name, map[string]json.RawMessage{"payload": data})
		case errors.Is(err, pgx.ErrNoRows):
			err = nil
			if due {
				_, err = addEvent(ctx, tx, r, &w.seq, "signal_timeout", w.name, nil)
			}
		}
		if err != nil {
			return err
		}
	}
	return nil
}

type Lease struct {
	RunID string
	Epoch int64
}

// Heartbeat extends the leases the worker still holds. lost lists the others;
// cancelled lists held runs with a pending cancel request.
func (s *Store) Heartbeat(ctx context.Context, workerID string, leases []Lease) (lost, cancelled []string, err error) {
	if _, err := s.pool.Exec(ctx, `UPDATE workers SET last_seen_at = now() WHERE id = $1`, workerID); err != nil {
		return nil, nil, err
	}
	for _, l := range leases { // one transaction each: see the lock order
		var cancel bool
		err := s.leased(ctx, l.RunID, l.Epoch, func(tx pgx.Tx, r *Run) error {
			cancel = r.CancelRequested
			_, err := tx.Exec(ctx, `UPDATE runs SET lease_until = now() + $2::bigint * interval '1 millisecond'
				WHERE id = $1`, r.ID, s.Lease.Milliseconds())
			return err
		})
		switch {
		case errors.Is(err, ErrStaleLease) || errors.Is(err, ErrNotFound):
			lost = append(lost, l.RunID)
		case err != nil:
			return nil, nil, err
		case cancel:
			cancelled = append(cancelled, l.RunID)
		}
	}
	return lost, cancelled, nil
}

type NewEvent struct {
	Seq  int
	Type string
	Name string
	Data json.RawMessage // a JSON object or empty
}

// relative maps a worker's duration field to the absolute time the store sets
// from the Postgres clock.
var relative = map[string][2]string{
	"sleep_started":       {"delay_ms", "wake_at"},
	"signal_waiting":      {"timeout_ms", "timeout_at"},
	"step_attempt_failed": {"retry_delay_ms", "retry_at"},
}

func eventData(ctx context.Context, tx pgx.Tx, e NewEvent) (map[string]json.RawMessage, error) {
	if len(e.Data) > MaxPayload+64<<10 {
		return nil, ErrTooLarge
	}
	data := map[string]json.RawMessage{}
	if len(e.Data) > 0 {
		if err := json.Unmarshal(e.Data, &data); err != nil || data == nil {
			return nil, fmt.Errorf("%w: event data must be a JSON object", ErrInvalid)
		}
	}
	if len(data["result"]) > MaxPayload || len(data["error"]) > MaxPayload {
		return nil, ErrTooLarge
	}
	f, ok := relative[e.Type]
	if !ok {
		return data, nil
	}
	if raw, ok := data[f[0]]; ok {
		var ms int64
		if err := json.Unmarshal(raw, &ms); err != nil || ms < 0 || ms > math.MaxInt64/int64(time.Millisecond) {
			return nil, fmt.Errorf("%w: %s", ErrInvalid, f[0])
		}
		var now time.Time
		if err := tx.QueryRow(ctx, `SELECT now()`).Scan(&now); err != nil {
			return nil, err
		}
		at, err := json.Marshal(now.Add(time.Duration(ms) * time.Millisecond))
		if err != nil {
			return nil, err
		}
		delete(data, f[0])
		data[f[1]] = at
	}
	var at *time.Time
	if raw, ok := data[f[1]]; ok {
		if err := json.Unmarshal(raw, &at); err != nil {
			return nil, fmt.Errorf("%w: %s", ErrInvalid, f[1])
		}
	}
	if at == nil && e.Type == "sleep_started" {
		return nil, fmt.Errorf("%w: sleep_started needs wake_at or delay_ms", ErrInvalid)
	}
	return data, nil
}

// repeated returns the stored event that e repeats, so that a worker may send a
// write again after a lost response. old holds the live events of one position.
func repeated(old []*Event, e NewEvent, data json.RawMessage, epoch int64) (*Event, error) {
	var done *Event
	for _, o := range old {
		if kind(o.Type) != kind(e.Type) || o.Name != e.Name {
			return nil, fmt.Errorf("%w: position %d is %s %q", ErrInvalidState, e.Seq, kind(o.Type), o.Name)
		}
		if terminal(o.Type) {
			done = o
		}
	}
	for i, o := range old {
		if o.Type != e.Type {
			continue
		}
		switch {
		case terminal(e.Type):
			if sameJSON(o.Data, data) {
				return o, nil
			}
		case e.Type == "step_attempt_failed":
			var a, b struct {
				Attempt int `json:"attempt"`
			}
			if json.Unmarshal(o.Data, &a) == nil && json.Unmarshal(data, &b) == nil && a == b {
				return o, nil
			}
		case e.Type == "step_intent":
			// a position holds one intent per attempt; only a resend is a repeat
			if i == len(old)-1 && o.Epoch == epoch && sameJSON(o.Data, data) {
				return o, nil
			}
		default:
			return o, nil
		}
	}
	if done != nil {
		return nil, fmt.Errorf("%w: position %d already has %s", ErrInvalidState, e.Seq, done.Type)
	}
	return nil, nil
}

// AppendEvents writes all the events or none, and returns the stored ones.
func (s *Store) AppendEvents(ctx context.Context, runID string, epoch int64, events []NewEvent) (stored []*Event, err error) {
	err = s.leased(ctx, runID, epoch, func(tx pgx.Tx, r *Run) error {
		for _, e := range events {
			switch e.Type {
			case "step_completed", "step_failed", "step_attempt_failed", "step_intent", "sleep_started", "signal_waiting":
			default: // the rest are written by the store
				return fmt.Errorf("%w: a worker cannot append %q", ErrInvalid, e.Type)
			}
			if e.Seq < 0 || e.Seq > math.MaxInt32 {
				return fmt.Errorf("%w: seq", ErrInvalid)
			}
			data, err := eventData(ctx, tx, e)
			if err != nil {
				return err
			}
			raw, err := json.Marshal(data)
			if err != nil {
				return err
			}
			old, err := liveEvents(ctx, tx, r.ID, []int{e.Seq})
			if err != nil {
				return err
			}
			ev, err := repeated(old, e, raw, r.Epoch)
			if err != nil {
				return err
			}
			if ev == nil {
				if r.HistoryLen >= MaxHistory {
					return ErrHistoryFull
				}
				if ev, err = addEvent(ctx, tx, r, &e.Seq, e.Type, e.Name, data); err != nil {
					return err
				}
			}
			stored = append(stored, ev)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return stored, nil
}

// StartChild creates the child run and child_started in one transaction. A
// repeat for the same position returns the child that already exists. An empty
// queue means the parent's queue.
func (s *Store) StartChild(ctx context.Context, runID string, epoch int64, seq int, name string, n NewRun) (child *Run, err error) {
	if seq < 0 || seq > math.MaxInt32 || n.IdempotencyKey != "" {
		// with a key the child could be someone else's run, and never report back
		return nil, fmt.Errorf("%w: child", ErrInvalid)
	}
	if n.Queue == "" {
		parent, err := s.GetRun(ctx, runID)
		if err != nil {
			return nil, err
		}
		n.Queue = parent.Queue
	}
	if err := n.normalize(); err != nil {
		return nil, err
	}
	if err := s.ensureQueue(ctx, n.Queue); err != nil {
		return nil, err
	}
	err = s.leased(ctx, runID, epoch, func(tx pgx.Tx, r *Run) error {
		old, err := liveEvents(ctx, tx, r.ID, []int{seq})
		if err != nil {
			return err
		}
		if len(old) > 0 {
			var d childData
			if old[0].Type != "child_started" || old[0].Name != name || json.Unmarshal(old[0].Data, &d) != nil {
				return fmt.Errorf("%w: position %d is %s %q", ErrInvalidState, seq, kind(old[0].Type), old[0].Name)
			}
			child, err = getRun(ctx, tx, d.ChildRunID, "")
			return err
		}
		if r.HistoryLen >= MaxHistory {
			return ErrHistoryFull
		}
		if child, _, err = insertRun(ctx, tx, n, &r.ID, &seq); err != nil {
			return err
		}
		_, err = addEvent(ctx, tx, r, &seq, "child_started", name, childData{ChildRunID: child.ID})
		return err
	})
	if err != nil {
		return nil, err
	}
	return child, nil
}

// Suspend puts the run to sleep until wakeAt (nil: until something wakes it).
// Under the row lock it looks again for what may have arrived since the
// worker's last read: a cancel request, a child result or a signal.
func (s *Store) Suspend(ctx context.Context, runID string, epoch int64, wakeAt *time.Time) error {
	return s.leased(ctx, runID, epoch, func(tx pgx.Tx, r *Run) error {
		if r.CancelRequested {
			return end(ctx, tx, r, StatusCancelled, nil, nil)
		}
		ready := r.WakePending
		if !ready {
			waits, err := openWaits(ctx, tx, r.ID)
			if err != nil {
				return err
			}
			for _, w := range waits {
				if w.kind != "signal" {
					continue
				}
				if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM signals
					WHERE run_id = $1 AND name = $2 AND consumed_at IS NULL)`, r.ID, w.name).Scan(&ready); err != nil {
					return err
				}
				if ready {
					break
				}
			}
		}
		_, err := tx.Exec(ctx, `UPDATE runs SET status = 'waiting', lease_until = NULL, wake_pending = false,
			run_at = CASE WHEN $2 THEN now() ELSE coalesce($3, 'infinity'::timestamptz) END
			WHERE id = $1`, r.ID, ready, wakeAt)
		return err
	})
}

// Finish ends the run with succeeded, dead, blocked or cancelled. For blocked,
// errData.seq is the mismatched position that Retry resets.
func (s *Store) Finish(ctx context.Context, runID string, epoch int64, status string, output, errData json.RawMessage) error {
	output, err := payload(output, "")
	if err != nil {
		return err
	}
	if errData, err = payload(errData, ""); err != nil {
		return err
	}
	return s.leased(ctx, runID, epoch, func(tx pgx.Tx, r *Run) error {
		switch status {
		case StatusSucceeded, StatusDead:
		case StatusBlocked:
			if r.CancelRequested {
				status = StatusCancelled
			}
		case StatusCancelled:
			if !r.CancelRequested {
				return fmt.Errorf("%w: no cancel request", ErrInvalidState)
			}
		default:
			return fmt.Errorf("%w: finish status %q", ErrInvalid, status)
		}
		return end(ctx, tx, r, status, output, errData)
	})
}

// Release gives the run back at worker shutdown, without counting a crash.
func (s *Store) Release(ctx context.Context, runID string, epoch int64) error {
	return s.leased(ctx, runID, epoch, func(tx pgx.Tx, r *Run) error {
		if r.CancelRequested {
			return end(ctx, tx, r, StatusCancelled, nil, nil)
		}
		if _, err := tx.Exec(ctx, `UPDATE runs SET status = 'queued', lease_until = NULL WHERE id = $1`, r.ID); err != nil {
			return err
		}
		_, err := addEvent(ctx, tx, r, nil, "run_released", "", nil)
		return err
	})
}
