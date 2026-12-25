package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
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
	Events []*Event // live history, or its first page
	Next   string   // cursor for History if Events is not all of it
	Resets []int    // from_seq of every reset that has one; see Generation
	// positions that had events and have no live one
	ResetPositions []ResetPosition
}

// ResetPosition says which command had a position that a retry reset. No other
// command may get it, or it would inherit the idempotency key.
type ResetPosition struct {
	Seq int    `db:"seq" json:"seq"`
	FP  string `db:"fp" json:"fp"`
}

// Generation is the generation of a position, part of its idempotency key.
func (t Task) Generation(seq int) (n int) {
	for _, from := range t.Resets {
		if from <= seq {
			n++
		}
	}
	return n
}

// StepKey is the idempotency key of the step at a position.
func (t Task) StepKey(seq int) string {
	return fmt.Sprintf("%s:%d:%d", t.Run.ID, seq, t.Generation(seq))
}

// UndoKey is the idempotency key of the compensation of the step at seq. It is
// not made from the compensation's own position, which a step that was in
// flight, and so left no event, may have had before.
func (t Task) UndoKey(seq int) string { return t.StepKey(seq) + ":undo" }

const claimable = `queue = $1 AND status IN ('queued','waiting') AND workflow = ANY($2)
	AND run_at <= clock_timestamp() AND (deadline_at IS NULL OR deadline_at > clock_timestamp()
		OR cancel_reason IS NOT NULL OR unwind_at IS NOT NULL)
	AND NOT (cancel_reason IS NOT NULL AND unwind_at IS NULL -- the unwind waits for calls on the wire
		AND EXISTS (SELECT 1 FROM http_calls c WHERE c.run_id = runs.id AND c.state = 'sending'))`

// SeeWorker records that a worker asks for work. One that waits in a long poll
// behind others of its kind gets no Claim of its own.
func (s *Store) SeeWorker(ctx context.Context, p ClaimParams) error {
	if p.Queue == "" {
		p.Queue = defaultQueue
	}
	if tooLong(p.WorkerID, p.Queue) {
		return fmt.Errorf("%w: claim", ErrInvalid)
	}
	s, err := s.place(ctx, p.Queue)
	if err != nil {
		return err
	}
	return s.seeWorker(ctx, p)
}

func (s *Store) seeWorker(ctx context.Context, p ClaimParams) error {
	_, err := s.pool.Exec(ctx, `INSERT INTO workers (id, queue, workflows) VALUES ($1, $2, $3)
		ON CONFLICT (id) DO UPDATE SET queue = $2, workflows = $3, last_seen_at = now()`,
		p.WorkerID, p.Queue, p.Workflows)
	return err
}

// Claim leases up to p.Max runs to a worker, raising each run's epoch.
func (s *Store) Claim(ctx context.Context, p ClaimParams) (tasks []Task, err error) {
	if p.Queue == "" {
		p.Queue = defaultQueue
	}
	if p.WorkerID == "" || p.Max <= 0 || len(p.Workflows) == 0 || tooLong(p.WorkerID, p.Queue) {
		return nil, fmt.Errorf("%w: claim", ErrInvalid)
	}
	if s, err = s.place(ctx, p.Queue); err != nil {
		return nil, err
	}
	if err := s.seeWorker(ctx, p); err != nil {
		return nil, err
	}
	err = s.tx(ctx, func(tx pgx.Tx) (err error) {
		tasks, err = s.claim(ctx, tx, p)
		return err
	})
	if err != nil {
		return nil, err
	}
	return tasks, nil
}

// claim locks and leases runs within the queue's limits.
func (s *Store) claim(ctx context.Context, tx pgx.Tx, p ClaimParams) (tasks []Task, err error) {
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
	// A queue with limits is locked so that the counts are exact. Claims that
	// started before the first limit was set do not see it.
	if q.MaxRunning != nil || q.MaxRunningPerKey != nil || q.StartsPerSecond != nil {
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
		n = min(n, *q.MaxRunning-running)
	}
	if q.StartsPerSecond != nil && n > 0 {
		// the bucket holds one second of starts, and at least one
		var tokens float64
		if err := tx.QueryRow(ctx, `UPDATE queues SET tokens_at = clock_timestamp(),
			tokens = least(greatest(1, starts_per_second), coalesce(tokens +
				extract(epoch FROM clock_timestamp() - tokens_at)::float8 * starts_per_second,
				greatest(1, starts_per_second)))
			WHERE name = $1 RETURNING tokens`, p.Queue).Scan(&tokens); err != nil {
			return nil, err
		}
		if n = min(n, int(tokens)); n > 0 {
			defer func() {
				if err == nil {
					_, err = tx.Exec(ctx, `UPDATE queues SET tokens = tokens - $2 WHERE name = $1`, p.Queue, len(tasks))
				}
			}()
		}
	}
	if n <= 0 {
		return nil, nil
	}
	budget := ClaimPage
	take := func(runs []*Run) error {
		for _, r := range runs {
			task, err := s.start(ctx, tx, r, p.WorkerID, &budget)
			if err != nil {
				return err
			}
			tasks = append(tasks, task)
		}
		return nil
	}
	if q.MaxRunningPerKey == nil {
		runs, err := collect[Run](ctx, tx, `SELECT `+runCols+` FROM runs WHERE `+claimable+`
			ORDER BY sort_at, num LIMIT $3 FOR UPDATE SKIP LOCKED`, p.Queue, p.Workflows, n)
		if err != nil {
			return nil, err
		}
		return tasks, take(runs)
	}
	running := map[string]int{}
	full := []string{}
	var key string
	var count int
	rows, err := tx.Query(ctx, `SELECT concurrency_key, count(*) FROM runs
		WHERE queue = $1 AND status = 'running' AND concurrency_key IS NOT NULL GROUP BY 1`, p.Queue)
	if err != nil {
		return nil, err
	}
	if _, err := pgx.ForEachRow(rows, []any{&key, &count}, func() error {
		running[key] = count
		if count >= *q.MaxRunningPerKey {
			full = append(full, key)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	// One run at a time, walking the claim index past the full keys.
	// shortcut: that walk reads every waiting run of a full key; index by key
	// if one key can have many thousands queued.
	for len(tasks) < n {
		runs, err := collect[Run](ctx, tx, `SELECT `+runCols+` FROM runs WHERE `+claimable+`
			AND (concurrency_key IS NULL OR concurrency_key <> ALL($3))
			ORDER BY sort_at, num LIMIT 1 FOR UPDATE SKIP LOCKED`, p.Queue, p.Workflows, full)
		if err != nil {
			return nil, err
		}
		if len(runs) == 0 {
			break
		}
		if k := runs[0].ConcurrencyKey; k != nil {
			if running[*k]++; running[*k] >= *q.MaxRunningPerKey {
				full = append(full, *k)
			}
		}
		if err := take(runs); err != nil {
			return nil, err
		}
	}
	return tasks, nil
}

// start leases one locked run, begins a pending unwind and completes the waits
// that are over.
func (s *Store) start(ctx context.Context, tx pgx.Tx, r *Run, workerID string, budget *int) (Task, error) {
	runs, err := collect[Run](ctx, tx, `UPDATE runs SET status = 'running', epoch = epoch + 1, worker_id = $2,
		lease_until = clock_timestamp() + $3::bigint * interval '1 millisecond', claimed_at = clock_timestamp(),
		wake_pending = false WHERE id = $1 RETURNING `+runCols, r.ID, workerID, s.Lease.Milliseconds())
	if err != nil {
		return Task{}, err
	}
	r = runs[0]
	if _, err := addEvent(ctx, tx, r, nil, "run_claimed", "", "", map[string]string{"worker_id": workerID}); err != nil {
		return Task{}, err
	}
	if r.CancelReason != nil && r.UnwindAt == nil {
		// a call sent since claimable was read: the worker suspends again
		busy, err := inFlight(ctx, tx, r.ID)
		if err != nil {
			return Task{}, err
		}
		if !busy {
			if _, err := startUnwind(ctx, tx, r, nil); err != nil {
				return Task{}, err
			}
		}
	}
	if err := resolveWaits(ctx, tx, r); err != nil {
		return Task{}, err
	}
	task := Task{Run: r, Epoch: r.Epoch, Lease: s.Lease}
	if *budget <= 0 {
		task.Events, task.Next = []*Event{}, historyStart
	} else if task.Events, task.Next, err = historyPage(ctx, tx, r.ID, historyStart, *budget); err != nil {
		return Task{}, err
	}
	for _, e := range task.Events {
		*budget -= len(e.Name) + len(e.FP) + len(e.Data)
	}
	rows, err := tx.Query(ctx, `SELECT (data->>'from_seq')::int FROM events
		WHERE run_id = $1 AND type = 'reset' ORDER BY id`, r.ID)
	if err != nil {
		return Task{}, err
	}
	resets, err := pgx.CollectRows(rows, pgx.RowTo[*int])
	if err != nil || len(resets) == 0 {
		return task, err
	}
	for _, from := range resets {
		if from != nil {
			task.Resets = append(task.Resets, *from)
		}
	}
	found, err := collect[ResetPosition](ctx, tx, `WITH kept AS (SELECT DISTINCT seq FROM events e
			WHERE run_id = $1 AND seq IS NOT NULL AND `+live+`)
		SELECT DISTINCT ON (seq) seq, coalesce(fp, '') AS fp FROM events
		WHERE run_id = $1 AND seq IS NOT NULL AND seq NOT IN (SELECT seq FROM kept) ORDER BY seq, id DESC`, r.ID)
	for _, p := range found {
		task.ResetPositions = append(task.ResetPositions, *p)
	}
	return task, err
}

// resolveWaits writes sleep_done, signal_received and signal_timeout. Signals
// are consumed here only: once, oldest first, by name, in position order.
func resolveWaits(ctx context.Context, tx pgx.Tx, r *Run) error {
	waits, err := openWaits(ctx, tx, r)
	if err != nil || len(waits) == 0 {
		return err
	}
	var now time.Time
	if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
		return err
	}
	for _, w := range waits {
		due := w.until != nil && !w.until.After(now)
		if w.kind == "sleep" {
			if due {
				if _, err := addEvent(ctx, tx, r, &w.seq, "sleep_done", w.name, w.fp, nil); err != nil {
					return err
				}
			}
			continue
		}
		var data json.RawMessage
		err := tx.QueryRow(ctx, `UPDATE signals SET consumed_at = clock_timestamp(), consumed_seq = $4 WHERE id = (
				SELECT id FROM signals WHERE run_id = $1 AND name = $2 AND consumed_at IS NULL
				AND ($3::timestamptz IS NULL OR created_at <= $3) ORDER BY id LIMIT 1)
			RETURNING payload`, r.ID, w.name, w.until, w.seq).Scan(&data)
		switch {
		case err == nil:
			_, err = addEvent(ctx, tx, r, &w.seq, "signal_received", w.name, w.fp,
				map[string]json.RawMessage{"payload": data})
		case errors.Is(err, pgx.ErrNoRows):
			err = nil
			if due {
				_, err = addEvent(ctx, tx, r, &w.seq, "signal_timeout", w.name, w.fp, nil)
			}
		}
		if err != nil {
			return err
		}
	}
	return nil
}

type Lease struct {
	RunID string `json:"run_id"`
	Epoch int64  `json:"epoch"`
}

type Unwind struct {
	RunID  string `json:"run_id"`
	Reason string `json:"reason"`
}

// Heartbeat extends the leases the worker still holds; leases must list every
// run it holds. lost lists the others, unwind the held runs that must start an
// unwind. A claim the worker does not list, so never received, is released.
func (s *Store) Heartbeat(ctx context.Context, workerID string, leases []Lease) (lost []string, unwind []Unwind, err error) {
	// All runs of a worker come from one queue, so from one shard. Without a run
	// the shard is unknown.
	held := map[int][]Lease{}
	for _, l := range leases {
		held[shardOf(l.RunID)] = append(held[shardOf(l.RunID)], l)
	}
	if len(leases) == 0 {
		_, err := each(s, func(s *Store) ([]string, error) {
			_, _, err := s.heartbeat(ctx, workerID, nil)
			return nil, err
		})
		return nil, nil, err
	}
	for n, leases := range held {
		s, err := s.on(n)
		if err != nil {
			// no such shard here: give up those runs, keep renewing the rest
			for _, lease := range leases {
				lost = append(lost, lease.RunID)
			}
			continue
		}
		l, u, err := s.heartbeat(ctx, workerID, leases)
		if err != nil {
			return nil, nil, err
		}
		lost, unwind = append(lost, l...), append(unwind, u...)
	}
	return lost, unwind, nil
}

func (s *Store) heartbeat(ctx context.Context, workerID string, leases []Lease) (lost []string, unwind []Unwind, err error) {
	if _, err := s.pool.Exec(ctx, `UPDATE workers SET last_seen_at = now() WHERE id = $1`, workerID); err != nil {
		return nil, nil, err
	}
	ids, epochs := []string{}, []int64{}
	for _, l := range leases { // one transaction each: see the lock order
		ids, epochs = append(ids, l.RunID), append(epochs, l.Epoch)
		var reason *string
		err := s.leased(ctx, l.RunID, l.Epoch, false, func(tx pgx.Tx, r *Run) error {
			if r.UnwindAt == nil {
				reason = r.CancelReason
			}
			_, err := tx.Exec(ctx, `UPDATE runs SET lease_until = clock_timestamp() + $2::bigint * interval '1 millisecond'
				WHERE id = $1`, r.ID, s.Lease.Milliseconds())
			return err
		})
		switch {
		case errors.Is(err, ErrStaleLease) || errors.Is(err, ErrNotFound):
			lost = append(lost, l.RunID)
		case err != nil:
			return nil, nil, err
		case reason != nil:
			unwind = append(unwind, Unwind{l.RunID, *reason})
		}
	}
	_, err = s.sweep(ctx, `status = 'running' AND worker_id = $1
		AND claimed_at < clock_timestamp() - $2::bigint * interval '1 millisecond'
		AND NOT EXISTS (SELECT 1 FROM unnest($3::text[], $4::bigint[]) AS l(id, epoch)
			WHERE l.id = runs.id AND l.epoch = runs.epoch)`,
		func(tx pgx.Tx, r *Run) error { return release(ctx, tx, r) },
		workerID, unclaimedAge.Milliseconds(), ids, epochs)
	return lost, unwind, err
}

type NewEvent struct {
	Seq  int
	Type string
	Name string
	Data json.RawMessage // a JSON object or empty
	FP   string          // command fingerprint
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
	if len(data["result"]) > MaxPayload || len(data["error"]) > MaxPayload || len(data["value"]) > MaxPayload {
		return nil, ErrTooLarge
	}
	if raw, ok := data["undo"]; ok && e.Type == "step_intent" {
		var undo *bool
		if err := json.Unmarshal(raw, &undo); err != nil {
			return nil, fmt.Errorf("%w: undo", ErrInvalid)
		}
	}
	f, ok := relative[e.Type]
	if !ok {
		return data, nil
	}
	var ms *int64 // null means absent
	if raw, ok := data[f[0]]; ok {
		if err := json.Unmarshal(raw, &ms); err != nil ||
			ms != nil && (*ms < 0 || *ms > math.MaxInt64/int64(time.Millisecond)) {
			return nil, fmt.Errorf("%w: %s", ErrInvalid, f[0])
		}
		delete(data, f[0])
	}
	if ms != nil {
		var now time.Time
		if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
			return nil, err
		}
		at, err := json.Marshal(now.Add(time.Duration(*ms) * time.Millisecond))
		if err != nil {
			return nil, err
		}
		data[f[1]] = at
	}
	for _, other := range relative { // also the times that belong to another type
		if _, err := eventTime(data, other[1]); err != nil {
			return nil, err
		}
	}
	if at, _ := eventTime(data, f[1]); at == nil && e.Type == "sleep_started" {
		return nil, fmt.Errorf("%w: sleep_started needs wake_at or delay_ms", ErrInvalid)
	}
	return data, nil
}

// eventTime reads an absolute time of an event; absent and null are nil.
func eventTime(data map[string]json.RawMessage, field string) (at *time.Time, err error) {
	if raw, ok := data[field]; ok {
		if err := json.Unmarshal(raw, &at); err != nil {
			return nil, fmt.Errorf("%w: %s", ErrInvalid, field)
		}
	}
	return at, nil
}

// repeated returns the stored event that e repeats, so that a worker may send a
// write again after a lost response. old holds the live events of one position.
func repeated(old []*Event, e NewEvent, data json.RawMessage, epoch int64) (*Event, error) {
	var done *Event
	for _, o := range old {
		if kind(o.Type) != kind(e.Type) || o.Name != e.Name || o.FP != e.FP {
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
		case e.Type == "http_requested": // a check may ask for the call again
			var a, b struct {
				After int64 `json:"after"`
			}
			if json.Unmarshal(o.Data, &a) == nil && json.Unmarshal(data, &b) == nil && a == b {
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

// admit returns the stored event that e repeats, or nil if e may be added to r.
// old holds the live events of its position.
func admit(r *Run, old []*Event, e NewEvent, data json.RawMessage) (*Event, error) {
	ev, err := repeated(old, e, data, r.Epoch)
	if ev != nil || err != nil {
		return ev, err
	}
	if r.UnwindAt != nil && e.Seq < *r.UnwindAt {
		return nil, fmt.Errorf("%w: position %d is closed by the unwind", ErrInvalidState, e.Seq)
	}
	// results of open positions and compensations always fit, or an effect could
	// be neither recorded nor undone
	full := r.HistoryLen >= MaxHistory || r.HistoryBytes+len(data)+len(e.Name)+len(e.FP) > MaxHistoryBytes
	if full && len(old) == 0 && r.UnwindAt == nil {
		return nil, ErrHistoryFull
	}
	return nil, nil
}

// AppendEvents writes all the events or none, and returns the stored ones.
// For unwind_started the worker's data is {seen}, the store fills in the rest and
// Seq is ignored.
func (s *Store) AppendEvents(ctx context.Context, runID string, epoch int64, events []NewEvent) (stored []*Event, err error) {
	if s, err = s.home(runID); err != nil {
		return nil, err
	}
	if batchable(events) {
		if stored, err = s.writes.append(ctx, runID, epoch, events); !errors.Is(err, errAlone) {
			return stored, err
		}
	}
	err = s.leased(ctx, runID, epoch, false, func(tx pgx.Tx, r *Run) error {
		for _, e := range events {
			switch e.Type {
			case "step_completed", "step_failed", "step_attempt_failed", "step_intent", "sleep_started",
				"signal_waiting", "marker", "http_requested", "http_done":
			case "unwind_started":
				var d struct {
					Seen []int `json:"seen"`
				}
				if len(e.Data) > 0 {
					if err := json.Unmarshal(e.Data, &d); err != nil {
						return fmt.Errorf("%w: unwind_started: seen", ErrInvalid)
					}
				}
				ev, err := startUnwind(ctx, tx, r, d.Seen)
				if err != nil {
					return err
				}
				if err := cascade(ctx, tx, r.ID); err != nil {
					return err
				}
				stored = append(stored, ev)
				continue
			default: // the rest are written by the store
				return fmt.Errorf("%w: a worker cannot append %q", ErrInvalid, e.Type)
			}
			if e.Seq < 0 || e.Seq >= math.MaxInt32 {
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
			ev, err := admit(r, old, e, raw)
			if err != nil {
				return err
			}
			if ev == nil {
				if kind(e.Type) == "http" {
					if err := checkHTTP(e, raw, old); err != nil {
						return err
					}
				}
				if ev, err = addEvent(ctx, tx, r, &e.Seq, e.Type, e.Name, e.FP, data); err != nil {
					return err
				}
				if kind(e.Type) == "http" {
					if err := recordHTTP(ctx, tx, r, ev); err != nil {
						return err
					}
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
// queue means the parent's queue. The child of a run with a pending cancel is
// cancelled at once, unless detached. If the queue is on another shard, the child
// itself is created there a moment later, by Deliver.
func (s *Store) StartChild(ctx context.Context, runID string, epoch int64, seq int, name, fp string, n NewRun) (child *Run, err error) {
	if seq < 0 || seq >= math.MaxInt32 || n.IdempotencyKey != "" {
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
	if s, err = s.home(runID); err != nil {
		return nil, err
	}
	to, err := s.place(ctx, n.Queue)
	if err != nil {
		return nil, err
	}
	far, full := to.num != s.num, false
	if far { // no answer is no reason to wait: the outbox will
		c, cancel := context.WithTimeout(ctx, time.Second)
		full, _ = isFull(c, to.pool, n.Queue)
		cancel()
	}
	started := func(id string) *Run { // a child that may not have arrived yet
		return &Run{ID: id, Workflow: n.Workflow, Queue: n.Queue, Status: StatusQueued, Input: n.Input,
			Priority: n.Priority, MaxCrashes: *n.MaxCrashes, ParentID: &runID, ParentSeq: &seq, Detached: n.Detached}
	}
	// the parent lock is for a child that ends at once
	err = s.leased(ctx, runID, epoch, true, func(tx pgx.Tx, r *Run) error {
		old, err := liveEvents(ctx, tx, r.ID, []int{seq})
		if err != nil {
			return err
		}
		if len(old) > 0 {
			var d childData
			if old[0].Type != "child_started" || old[0].Name != name || old[0].FP != fp ||
				json.Unmarshal(old[0].Data, &d) != nil {
				return fmt.Errorf("%w: position %d is %s %q", ErrInvalidState, seq, kind(old[0].Type), old[0].Name)
			}
			if shardOf(d.ChildRunID) != s.num {
				child = started(d.ChildRunID)
				return nil
			}
			child, err = getRun(ctx, tx, d.ChildRunID, "")
			return err
		}
		if r.UnwindAt != nil {
			return fmt.Errorf("%w: the run is unwinding", ErrInvalidState)
		}
		if r.HistoryLen >= MaxHistory || r.HistoryBytes >= MaxHistoryBytes {
			return ErrHistoryFull
		}
		if full {
			return ErrQueueFull
		}
		if far {
			id, err := to.newID(ctx, tx)
			if err != nil {
				return err
			}
			child = started(id)
			if err := send(ctx, tx, to.num, r.ID, msgCreate, message{Child: id, Parent: r.ID, Seq: seq, Run: &n}); err != nil {
				return err
			}
		} else if child, _, err = insertRun(ctx, tx, n, &r.ID, &seq); err != nil {
			return err
		}
		if _, err = addEvent(ctx, tx, r, &seq, "child_started", name, fp,
			childData{ChildRunID: child.ID, Detached: n.Detached}); err != nil {
			return err
		}
		if r.CancelReason == nil || n.Detached {
			return nil
		}
		if far {
			return send(ctx, tx, to.num, r.ID, msgCancel, message{Child: child.ID, Parent: r.ID})
		}
		if err := requestCancel(ctx, tx, child, reasonCancel, true); err != nil {
			return err
		}
		child, err = getRun(ctx, tx, child.ID, "")
		return err
	})
	if err != nil {
		return nil, err
	}
	return child, nil
}

// Suspend puts the run to sleep until wakeAt (nil: until something wakes it).
// Under the row lock it looks again for what may have arrived since the
// worker's last read: a cancel or deadline, a child result or a signal.
func (s *Store) Suspend(ctx context.Context, runID string, epoch int64, wakeAt *time.Time) error {
	return s.leased(ctx, runID, epoch, true, func(tx pgx.Tx, r *Run) error {
		ready := r.WakePending
		var waitingFor []string // signal names not sent yet; nil is NULL
		if r.CancelReason != nil && r.UnwindAt == nil {
			if empty, err := noHistory(ctx, tx, r); err != nil || empty {
				if err != nil {
					return err
				}
				return endRequested(ctx, tx, r)
			}
			ready = true // to unwind: no wait will complete
		} else {
			waits, err := openWaits(ctx, tx, r)
			if err != nil {
				return err
			}
			for _, w := range waits {
				if w.kind != "signal" {
					continue
				}
				var sent bool
				if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM signals
					WHERE run_id = $1 AND name = $2 AND consumed_at IS NULL)`, r.ID, w.name).Scan(&sent); err != nil {
					return err
				}
				if sent {
					ready = true
				} else if !slices.Contains(waitingFor, w.name) {
					waitingFor = append(waitingFor, w.name)
				}
			}
		}
		_, err := tx.Exec(ctx, `UPDATE runs SET status = 'waiting', lease_until = NULL, wake_pending = false,
			run_at = CASE WHEN $2 THEN clock_timestamp() ELSE coalesce($3, 'infinity'::timestamptz) END,
			waiting_for = $4 WHERE id = $1`, r.ID, ready, wakeAt, waitingFor)
		return err
	})
}

// Result is how a worker ends its claim.
type Result struct {
	Status string // succeeded, dead, blocked, cancelled or continued
	Output json.RawMessage
	Error  json.RawMessage
	// For dead: the failed positions that caused the error, and the first
	// position after them. Retry resets these.
	FailedSeqs []int
	NextSeq    int
	Input      json.RawMessage // of the successor, for continued
	// how a replay by the worker differed from the run, if it did
	ReplayDifference string
}

// Finish ends the run. For continued it returns the successor. A cancel or
// deadline overrides what no longer can happen: success or continuing after an
// unwind, or continuing after the request.
func (s *Store) Finish(ctx context.Context, runID string, epoch int64, res Result) (next *Run, err error) {
	output, err := payload(res.Output, "")
	if err != nil {
		return nil, err
	}
	errData, err := payload(res.Error, "")
	if err != nil {
		return nil, err
	}
	input, err := payload(res.Input, "null")
	if err != nil {
		return nil, err
	}
	for _, seq := range res.FailedSeqs {
		if seq < 0 || seq >= res.NextSeq || res.NextSeq >= math.MaxInt32 {
			return nil, fmt.Errorf("%w: failed_seqs", ErrInvalid)
		}
	}
	err = s.leased(ctx, runID, epoch, true, func(tx pgx.Tx, r *Run) error {
		if res.ReplayDifference != "" {
			if _, err := addEvent(ctx, tx, r, nil, "replay_differed", "", "",
				map[string]string{"difference": res.ReplayDifference}); err != nil {
				return err
			}
		}
		status := res.Status
		switch status {
		case StatusSucceeded, StatusContinued:
			if r.UnwindAt != nil {
				if r.CancelReason != nil {
					return endRequested(ctx, tx, r)
				}
				return end(ctx, tx, r, StatusDead, nil, errData)
			}
			if status == StatusContinued {
				if err := mayContinue(ctx, tx, r); err != nil {
					return err
				}
				if r.CancelReason != nil {
					return endRequested(ctx, tx, r)
				}
				next, err = continueAsNew(ctx, tx, r, input)
				return err
			}
		case StatusCancelled:
			if r.CancelReason == nil {
				return fmt.Errorf("%w: no cancel request", ErrInvalidState)
			}
			if *r.CancelReason == reasonDeadline {
				return endRequested(ctx, tx, r)
			}
		case StatusDead:
			if errData == nil && r.CancelReason != nil && *r.CancelReason == reasonDeadline {
				errData = json.RawMessage(`{"code":"deadline"}`)
			}
			if len(res.FailedSeqs) > 0 {
				if _, err := tx.Exec(ctx, `UPDATE runs SET failed_seqs = $2, next_seq = $3 WHERE id = $1`,
					r.ID, res.FailedSeqs, res.NextSeq); err != nil {
					return err
				}
			}
		case StatusBlocked:
			// a blocked run cannot unwind, but one without history needs none
			if r.CancelReason != nil && r.UnwindAt == nil {
				if empty, err := noHistory(ctx, tx, r); err != nil || empty {
					if err != nil {
						return err
					}
					return endRequested(ctx, tx, r)
				}
			}
		default:
			return fmt.Errorf("%w: finish status %q", ErrInvalid, status)
		}
		return end(ctx, tx, r, status, output, errData)
	})
	if err != nil {
		return nil, err
	}
	return next, nil
}

// mayContinue refuses ContinueAsNew while there is something the successor could
// not take over.
func mayContinue(ctx context.Context, tx pgx.Tx, r *Run) error {
	var children bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM runs WHERE parent_id = $1 AND NOT detached
		AND `+unfinished+`)`, r.ID).Scan(&children); err != nil {
		return err
	}
	far, err := farChildren(ctx, tx, r.ID, true)
	if err != nil {
		return err
	}
	if children || len(far) > 0 {
		return fmt.Errorf("%w: continue with unfinished children", ErrInvalidState)
	}
	var calls bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM http_calls WHERE run_id = $1)`, r.ID).Scan(&calls); err != nil {
		return err
	}
	if calls {
		return fmt.Errorf("%w: continue with an open HTTP call", ErrInvalidState)
	}
	evs, err := liveEvents(ctx, tx, r.ID, nil)
	if err != nil {
		return err
	}
	if len(compensated(evs)) > 0 {
		return fmt.Errorf("%w: continue with registered compensations", ErrInvalidState)
	}
	return nil
}

// compensated returns the positions of evs with a registered compensation.
func compensated(evs []*Event) map[int]bool {
	undo := map[int]bool{}
	for _, e := range evs { // by position, then in write order
		var d map[string]json.RawMessage
		switch {
		case (e.Type == "step_intent" || e.Type == "http_requested") && json.Unmarshal(e.Data, &d) == nil && string(d["undo"]) == "true":
			undo[*e.Seq] = true
		case e.Type == "step_failed",
			e.Type == "http_done" && json.Unmarshal(e.Data, &d) == nil && string(d["outcome"]) == `"`+NotSent+`"`:
			delete(undo, *e.Seq)
		}
	}
	return undo
}

// continueAsNew ends a locked run and creates its successor. max_depth does not
// apply: the successor replaces a running run.
func continueAsNew(ctx context.Context, tx pgx.Tx, r *Run, input json.RawMessage) (*Run, error) {
	// the idempotency key moves down the chain
	if _, err := tx.Exec(ctx, `UPDATE runs SET status = 'continued', idempotency_key = NULL, lease_until = NULL,
		finished_at = clock_timestamp() WHERE id = $1`, r.ID); err != nil {
		return nil, err
	}
	if _, err := addEvent(ctx, tx, r, nil, "run_finished", "", "",
		map[string]string{"status": StatusContinued}); err != nil {
		return nil, err
	}
	runs, err := collect[Run](ctx, tx, `INSERT INTO runs (workflow, queue, input, priority, idempotency_key, key_input,
			concurrency_key, max_crashes, parent_id, parent_seq, detached, deadline_at, first_id)
		SELECT workflow, queue, $2::json, priority, $3::text, CASE WHEN $3::text IS NOT NULL THEN coalesce(key_input, input) END,
			concurrency_key, max_crashes, parent_id, parent_seq, detached, deadline_at, coalesce(first_id, id)
		FROM runs WHERE id = $1 RETURNING `+runCols, r.ID, input, r.IdempotencyKey)
	if err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `UPDATE signals SET run_id = $2 WHERE run_id = $1 AND consumed_at IS NULL`,
		r.ID, runs[0].ID); err != nil {
		return nil, err
	}
	_, err = addEvent(ctx, tx, runs[0], nil, "run_created", "", "", map[string]string{"continued_from": r.ID})
	return runs[0], err
}

// Release gives the run back at worker shutdown, without counting a crash.
func (s *Store) Release(ctx context.Context, runID string, epoch int64) error {
	return s.leased(ctx, runID, epoch, true, func(tx pgx.Tx, r *Run) error { return release(ctx, tx, r) })
}

func release(ctx context.Context, tx pgx.Tx, r *Run) error {
	if _, err := addEvent(ctx, tx, r, nil, "run_released", "", "", nil); err != nil {
		return err
	}
	return requeue(ctx, tx, r)
}
