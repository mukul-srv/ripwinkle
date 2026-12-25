// Package store holds the SQL and the run state machine.
//
// Lock order. Every transaction takes row locks in this order and no other:
//
//	queue row -> run rows (claim only, always SKIP LOCKED)
//	child run row -> parent run row
//
// Claim is the only holder of a queue lock and never waits for a run lock. A
// child that ends locks its parent; nothing locks an existing child while it
// holds the parent. A transaction never holds two unrelated run locks that it
// had to wait for (the reapers and Heartbeat use one transaction per run).
package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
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
)

const (
	StatusQueued    = "queued"
	StatusRunning   = "running"
	StatusWaiting   = "waiting"
	StatusSucceeded = "succeeded"
	StatusDead      = "dead"
	StatusCancelled = "cancelled"
	StatusBlocked   = "blocked"
)

const (
	MaxPayload = 1 << 20 // one input, result, output, error or signal payload
	MaxHistory = 10000   // events with a position, per run

	defaultQueue      = "default"
	defaultMaxCrashes = 5
)

// Store is safe for concurrent use.
type Store struct {
	pool *pgxpool.Pool
	// Lease is how long a claim or heartbeat holds a run.
	Lease time.Duration
}

func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool, Lease: 30 * time.Second}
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
	ID              string          `db:"id" json:"id"`
	Num             int64           `db:"num" json:"-"`
	Workflow        string          `db:"workflow" json:"workflow"`
	Queue           string          `db:"queue" json:"queue"`
	Status          string          `db:"status" json:"status"`
	Input           json.RawMessage `db:"input" json:"input"`
	Output          json.RawMessage `db:"output" json:"output,omitempty"`
	Error           json.RawMessage `db:"error" json:"error,omitempty"`
	Priority        int             `db:"priority" json:"priority"`
	RunAt           *time.Time      `db:"run_at" json:"run_at,omitempty"` // nil: waiting with no wake time
	Epoch           int64           `db:"epoch" json:"epoch"`
	LeaseUntil      *time.Time      `db:"lease_until" json:"lease_until,omitempty"`
	WorkerID        *string         `db:"worker_id" json:"worker_id,omitempty"`
	Crashes         int             `db:"crashes" json:"crashes"`
	MaxCrashes      int             `db:"max_crashes" json:"max_crashes"`
	DeadlineAt      *time.Time      `db:"deadline_at" json:"deadline_at,omitempty"`
	CancelRequested bool            `db:"cancel_requested" json:"cancel_requested"`
	WakePending     bool            `db:"wake_pending" json:"-"`
	HistoryLen      int             `db:"history_len" json:"-"`
	IdempotencyKey  *string         `db:"idempotency_key" json:"idempotency_key,omitempty"`
	ConcurrencyKey  *string         `db:"concurrency_key" json:"concurrency_key,omitempty"`
	ParentID        *string         `db:"parent_id" json:"parent_id,omitempty"`
	ParentSeq       *int            `db:"parent_seq" json:"parent_seq,omitempty"`
	CreatedAt       time.Time       `db:"created_at" json:"created_at"`
	FinishedAt      *time.Time      `db:"finished_at" json:"finished_at,omitempty"`
}

const runCols = `id, num, workflow, queue, status, input, output, error, priority,
	CASE WHEN isfinite(run_at) THEN run_at END AS run_at,
	epoch, lease_until, worker_id, crashes, max_crashes, deadline_at, cancel_requested,
	wake_pending, history_len, idempotency_key, concurrency_key, parent_id, parent_seq,
	created_at, finished_at`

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

// leased is the only door for worker writes: it locks the run row and requires
// status = running and the caller's epoch.
func (s *Store) leased(ctx context.Context, id string, epoch int64, fn func(pgx.Tx, *Run) error) error {
	return s.tx(ctx, func(tx pgx.Tx) error {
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
