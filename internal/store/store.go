// Package store holds the SQL and the run state machine.
//
// Lock order. Every transaction takes row locks in this order and no other:
//
//	queue row -> run rows (claim only, always SKIP LOCKED)
//	ancestor run row -> descendant run row (everything else)
//	run row -> its http_calls rows
//
// ClaimCalls locks http_calls rows only, with SKIP LOCKED, and never waits for a
// run lock.
//
// Claim is the only holder of a queue lock and never waits for a run lock. A
// transaction that may end a run, and so write to its parent, locks the parent
// before the run (lockParent). A cascade then goes down, oldest child first. The
// successor of ContinueAsNew shares the parent of the run it replaces. A
// transaction never holds two unrelated run trees that it had to wait for (the
// reapers and Heartbeat use one transaction per run); writeBatch holds many and
// waits for none. The reaper row is locked alone. Deliver holds outbox rows of
// one shard while it writes to another; nothing else locks those.
package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrStaleLease          = errors.New("stale lease")
	ErrNotFound            = errors.New("not found")
	ErrQueueFull           = errors.New("queue full")
	ErrIdempotencyConflict = errors.New("idempotency conflict")
	ErrInvalidState        = errors.New("invalid state")
	ErrInvalid             = errors.New("invalid argument")
	ErrTooLarge            = errors.New("payload too large")
	ErrHistoryFull         = errors.New("run has too many events")
	ErrCompensated         = errors.New("compensated")
	ErrDeadlinePassed      = errors.New("deadline passed")
)

const (
	StatusQueued    = "queued"
	StatusRunning   = "running"
	StatusWaiting   = "waiting"
	StatusSucceeded = "succeeded"
	StatusDead      = "dead"
	StatusCancelled = "cancelled"
	StatusBlocked   = "blocked"
	StatusContinued = "continued"
)

const (
	MaxPayload = 1 << 20 // one input, result, output, error or signal payload
	MaxHistory = 10000   // events with a position, per run
	// MaxHistoryBytes is the size of the live history (names, fingerprints and
	// data of events with a position), per run.
	MaxHistoryBytes = 64 << 20
	// ClaimPage is how much history one claim or history page returns.
	ClaimPage = 4 << 20

	defaultQueue      = "default"
	defaultMaxCrashes = 5

	outageGap    = 10 * time.Second // between reaper ticks
	unclaimedAge = 10 * time.Second // a claim the worker does not list by then is lost
	pruneBatch   = 100

	reasonCancel   = "cancel"
	reasonDeadline = "deadline"

	unfinished = `status IN ('queued','running','waiting','blocked')`
)

// Store is safe for concurrent use.
type Store struct {
	*shard           // the one that this value works on
	shards []*shard  // all, by number
	placed *sync.Map // queue name to shard number; a queue never moves
	// Lease is how long a claim or heartbeat holds a run.
	Lease time.Duration
	// Retention is how long Prune keeps a finished run.
	Retention time.Duration
}

// New returns a store on one database. See Open for several.
func New(pool *pgxpool.Pool) *Store {
	only := &shard{pool: pool, writes: &batcher{pool: pool}}
	return &Store{shard: only, shards: []*shard{only}, placed: &sync.Map{}, Lease: 30 * time.Second, Retention: 30 * 24 * time.Hour}
}

type querier interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

func (s *Store) tx(ctx context.Context, fn func(pgx.Tx) error) error {
	return pgx.BeginFunc(ctx, s.pool, fn)
}

func collect[T any](ctx context.Context, q querier, sql string, args ...any) ([]*T, error) {
	rows, err := q.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToAddrOfStructByName[T])
}

type Run struct {
	ID             string          `db:"id" json:"id"`
	Num            int64           `db:"num" json:"-"`
	Workflow       string          `db:"workflow" json:"workflow"`
	Queue          string          `db:"queue" json:"queue"`
	Status         string          `db:"status" json:"status"`
	Input          json.RawMessage `db:"input" json:"input,omitempty"` // never empty, except in a summary
	Output         json.RawMessage `db:"output" json:"output,omitempty"`
	Error          json.RawMessage `db:"error" json:"error,omitempty"`
	Priority       int             `db:"priority" json:"priority"`
	RunAt          *time.Time      `db:"run_at" json:"run_at,omitempty"` // nil: waiting with no wake time
	Epoch          int64           `db:"epoch" json:"epoch"`
	LeaseUntil     *time.Time      `db:"lease_until" json:"lease_until,omitempty"`
	WorkerID       *string         `db:"worker_id" json:"worker_id,omitempty"`
	Crashes        int             `db:"crashes" json:"crashes"`
	MaxCrashes     int             `db:"max_crashes" json:"max_crashes"`
	DeadlineAt     *time.Time      `db:"deadline_at" json:"deadline_at,omitempty"`
	CancelReason   *string         `db:"cancel_reason" json:"cancel_reason,omitempty"`
	UnwindAt       *int            `db:"unwind_at" json:"unwind_at,omitempty"`
	FailedSeqs     []int           `db:"failed_seqs" json:"-"`
	NextSeq        *int            `db:"next_seq" json:"-"`
	WakePending    bool            `db:"wake_pending" json:"-"`
	HistoryLen     int             `db:"history_len" json:"history_len"`
	HistoryBytes   int             `db:"history_bytes" json:"history_bytes"`
	NearLimit      bool            `db:"near_limit" json:"near_history_limit,omitempty"`
	EventsPruned   bool            `db:"events_pruned" json:"history_pruned,omitempty"`
	IdempotencyKey *string         `db:"idempotency_key" json:"idempotency_key,omitempty"`
	ConcurrencyKey *string         `db:"concurrency_key" json:"concurrency_key,omitempty"`
	ParentID       *string         `db:"parent_id" json:"parent_id,omitempty"`
	ParentSeq      *int            `db:"parent_seq" json:"parent_seq,omitempty"`
	Detached       bool            `db:"detached" json:"detached,omitempty"`
	FirstID        *string         `db:"first_id" json:"first_id,omitempty"`
	KeyInput       json.RawMessage `db:"key_input" json:"-"`
	ClaimedAt      *time.Time      `db:"claimed_at" json:"-"`
	CreatedAt      time.Time       `db:"created_at" json:"created_at"`
	FinishedAt     *time.Time      `db:"finished_at" json:"finished_at,omitempty"`
	WaitingFor     []string        `db:"waiting_for" json:"waiting_for,omitempty"` // signal names
	DismissedAt    *time.Time      `db:"dismissed_at" json:"dismissed_at,omitempty"`
	ErrorPreview   *string         `db:"error_preview" json:"error_preview,omitempty"` // summaries only
}

const (
	runCols = `input, output, error, key_input, NULL::text AS error_preview, ` + restCols
	// summaryCols leaves the payloads out. error_preview cuts the stored text:
	// ->> fails on \u0000.
	summaryCols = `NULL::json AS input, NULL::json AS output, NULL::json AS error, NULL::json AS key_input,
		left(error::text, 300) AS error_preview, ` + restCols
)

const restCols = `id, num, workflow, queue, status, priority,
	CASE WHEN isfinite(run_at) THEN run_at END AS run_at,
	epoch, lease_until, worker_id, crashes, max_crashes, deadline_at, cancel_reason, unwind_at, failed_seqs, next_seq,
	wake_pending, history_len, history_bytes, events_pruned,
	(history_len >= 8000 OR history_bytes >= 53687091) AS near_limit, -- 80% of the limits
	idempotency_key, concurrency_key, parent_id, parent_seq,
	detached, first_id, claimed_at, created_at, finished_at, waiting_for, dismissed_at`

func getRun(ctx context.Context, q querier, id, suffix string) (*Run, error) {
	runs, err := collect[Run](ctx, q, `SELECT `+runCols+` FROM runs WHERE id = $1 `+suffix, id)
	if err != nil {
		return nil, err
	}
	if len(runs) == 0 {
		return nil, ErrNotFound
	}
	return runs[0], nil
}

func lockRun(ctx context.Context, tx pgx.Tx, id string) (*Run, error) {
	return getRun(ctx, tx, id, "FOR UPDATE")
}

// lockParent locks the parent of a run, if it still has one. See the lock order.
func lockParent(ctx context.Context, tx pgx.Tx, id string) error {
	_, err := tx.Exec(ctx, `SELECT 1 FROM runs WHERE id = (SELECT parent_id FROM runs WHERE id = $1) FOR UPDATE`, id)
	return err
}

// chainID is the ID of the first run of the ContinueAsNew chain of r.
func (r *Run) chainID() string {
	if r.FirstID != nil {
		return *r.FirstID
	}
	return r.ID
}

// onHead runs fn on the locked, newest run of the chain that id belongs to.
// withParent is for calls that may end the run.
func (s *Store) onHead(ctx context.Context, id string, withParent bool, fn func(pgx.Tx, *Run) error) error {
	s, err := s.home(id)
	if err != nil {
		return err
	}
	moved := errors.New("continued")
	for {
		chain := id // the first ID finds its chain even after that run was pruned
		r, err := s.GetRun(ctx, id)
		if err == nil {
			chain = r.chainID()
		} else if !errors.Is(err, ErrNotFound) {
			return err
		}
		var head string
		err = s.pool.QueryRow(ctx, `SELECT id FROM runs WHERE (id = $1 OR first_id = $1) AND status <> 'continued'`,
			chain).Scan(&head)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		err = s.tx(ctx, func(tx pgx.Tx) error {
			if withParent {
				if err := lockParent(ctx, tx, head); err != nil {
					return err
				}
			}
			r, err := lockRun(ctx, tx, head)
			if err != nil {
				return err
			}
			if r.Status == StatusContinued {
				return moved
			}
			return fn(tx, r)
		})
		if !errors.Is(err, moved) {
			return err
		}
	}
}

// leased is the only door for worker writes, apart from writeBatch, which makes
// the same check: it locks the run row and requires
// status = running and the caller's epoch. withParent is for calls that may end
// the run.
func (s *Store) leased(ctx context.Context, id string, epoch int64, withParent bool, fn func(pgx.Tx, *Run) error) error {
	s, err := s.home(id)
	if err != nil {
		return err
	}
	return s.tx(ctx, func(tx pgx.Tx) error {
		if withParent {
			if err := lockParent(ctx, tx, id); err != nil {
				return err
			}
		}
		r, err := lockRun(ctx, tx, id)
		if err != nil {
			return err
		}
		if r.Status != StatusRunning || r.Epoch != epoch {
			return ErrStaleLease
		}
		return fn(tx, r)
	})
}

// payload checks a JSON value from outside. Empty becomes def.
func payload(v json.RawMessage, def string) (json.RawMessage, error) {
	if len(v) == 0 {
		if def == "" {
			return nil, nil
		}
		return json.RawMessage(def), nil
	}
	if len(v) > MaxPayload {
		return nil, ErrTooLarge
	}
	if !json.Valid(v) {
		return nil, fmt.Errorf("%w: not JSON", ErrInvalid)
	}
	return v, nil
}

// sameJSON compares two JSON values, ignoring key order and white space.
func sameJSON(a, b json.RawMessage) bool {
	decode := func(raw []byte) (v any) {
		d := json.NewDecoder(bytes.NewReader(raw))
		d.UseNumber()
		_ = d.Decode(&v) // stored and checked values are valid; empty reads as null
		return v
	}
	return reflect.DeepEqual(decode(a), decode(b))
}
