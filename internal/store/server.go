package store

// Schedules, workers and the other reads and writes only the server needs.

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
)

// Schedule creates a run of a workflow at the times of a cron expression.
type Schedule struct {
	Name      string          `db:"name" json:"name"`
	Cron      string          `db:"cron" json:"cron"`
	Workflow  string          `db:"workflow" json:"workflow"`
	Input     json.RawMessage `db:"input" json:"input"`
	Queue     string          `db:"queue" json:"queue"`
	Overlap   string          `db:"overlap" json:"overlap"` // skip or allow
	NextAt    time.Time       `db:"next_at" json:"next_at"`
	LastRunID *string         `db:"last_run_id" json:"last_run_id,omitempty"`
	Paused    *bool           `db:"paused" json:"paused"` // nil in SetSchedule: the current value stays
}

const scheduleCols = `name, cron, workflow, input, queue, overlap, next_at, last_run_id, paused`

// NextTime gives the first time of a cron expression after a moment.
type NextTime func(cron string, after time.Time) (time.Time, error)

func (s *Store) now(ctx context.Context, q querier) (now time.Time, err error) {
	err = q.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now)
	return now, err
}

// SetSchedule creates or replaces a schedule. The next time is kept while the
// expression stays the same; a resume takes it from now, so that the times
// missed while paused give no run.
func (s *Store) SetSchedule(ctx context.Context, sc Schedule, next NextTime) error {
	if sc.Queue == "" {
		sc.Queue = defaultQueue
	}
	if sc.Name == "" || sc.Workflow == "" || tooLong(sc.Name, sc.Workflow, sc.Queue) || (sc.Overlap != "skip" && sc.Overlap != "allow") {
		return fmt.Errorf("%w: schedule", ErrInvalid)
	}
	input, err := payload(sc.Input, "null")
	if err != nil {
		return err
	}
	now, err := s.now(ctx, s.pool)
	if err != nil {
		return err
	}
	at, err := next(sc.Cron, now)
	if err != nil {
		return fmt.Errorf("%w: cron: %v", ErrInvalid, err)
	}
	to, err := s.place(ctx, sc.Queue)
	if err != nil {
		return err
	}
	// A schedule lives with its queue, so a new queue can move it.
	// shortcut: two changes of one schedule to different queues at the same time
	// can leave both; the next change removes one. A shard that fails between
	// the delete and the insert loses the schedule, its pause included
	was, err := each(s, func(s *Store) ([]bool, error) {
		if s.num == to.num {
			return nil, nil
		}
		rows, err := s.pool.Query(ctx, `DELETE FROM schedules WHERE name = $1 RETURNING paused`, sc.Name)
		if err != nil {
			return nil, err
		}
		return pgx.CollectRows(rows, pgx.RowTo[bool])
	})
	if err != nil {
		return err
	}
	if sc.Paused == nil && slices.Contains(was, true) {
		sc.Paused = new(true)
	}
	_, err = to.pool.Exec(ctx, `INSERT INTO schedules (name, cron, workflow, input, queue, overlap, next_at, paused)
		VALUES ($1, $2, $3, $4, $5, $6, $7, coalesce($8::boolean, false)) ON CONFLICT (name) DO UPDATE SET
		next_at = CASE WHEN schedules.cron = $2 AND NOT (schedules.paused AND $8::boolean IS FALSE)
			THEN schedules.next_at ELSE $7 END,
		cron = $2, workflow = $3, input = $4, queue = $5, overlap = $6, paused = coalesce($8::boolean, schedules.paused)`,
		sc.Name, sc.Cron, sc.Workflow, input, sc.Queue, sc.Overlap, at, sc.Paused)
	return err
}

func (s *Store) ListSchedules(ctx context.Context) ([]*Schedule, error) {
	list, err := each(s, func(s *Store) ([]*Schedule, error) {
		return collect[Schedule](ctx, s.pool, `SELECT `+scheduleCols+` FROM schedules`)
	})
	slices.SortFunc(list, func(a, b *Schedule) int { return cmp.Compare(a.Name, b.Name) })
	return list, err
}

func (s *Store) DeleteSchedule(ctx context.Context, name string) error {
	gone, err := each(s, func(s *Store) ([]string, error) {
		rows, err := s.pool.Query(ctx, `DELETE FROM schedules WHERE name = $1 RETURNING name`, name)
		if err != nil {
			return nil, err
		}
		return pgx.CollectRows(rows, pgx.RowTo[string])
	})
	if err == nil && len(gone) == 0 {
		return ErrNotFound
	}
	return err
}

// FireSchedules creates the runs of the due schedules and returns them. Times
// missed while no server ran give one run, not one each. With overlap "skip"
// nothing is created while the last run of the schedule is unfinished; a full
// queue also skips the time.
func (s *Store) FireSchedules(ctx context.Context, next NextTime) (runs []*Run, err error) {
	for range 100 {
		due := false
		var run *Run
		err := s.tx(ctx, func(tx pgx.Tx) error {
			list, err := collect[Schedule](ctx, tx, `SELECT `+scheduleCols+` FROM schedules
				WHERE next_at <= clock_timestamp() AND NOT paused ORDER BY next_at LIMIT 1 FOR UPDATE SKIP LOCKED`)
			if err != nil || len(list) == 0 {
				return err
			}
			sc := list[0]
			due = true
			now, err := s.now(ctx, tx)
			if err != nil {
				return err
			}
			at, err := next(sc.Cron, now)
			if err != nil {
				return err
			}
			busy := false
			if sc.Overlap == "skip" && sc.LastRunID != nil {
				if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM runs
					WHERE (id = $1 OR first_id = $1) AND `+unfinished+`)`, *sc.LastRunID).Scan(&busy); err != nil {
					return err
				}
			}
			if !busy {
				n := NewRun{Workflow: sc.Workflow, Queue: sc.Queue, Input: sc.Input}
				if err := n.normalize(); err != nil {
					return err
				}
				run, _, err = insertRun(ctx, tx, n, nil, nil)
				if errors.Is(err, ErrQueueFull) {
					err = nil
				}
				if err != nil {
					return err
				}
			}
			var last *string
			if run != nil {
				last = &run.ID
			}
			_, err = tx.Exec(ctx, `UPDATE schedules SET next_at = $2, last_run_id = coalesce($3, last_run_id)
				WHERE name = $1`, sc.Name, at, last)
			return err
		})
		if err != nil || !due {
			return runs, err
		}
		if run != nil {
			runs = append(runs, run)
		}
	}
	return runs, nil
}

type Worker struct {
	ID         string    `db:"id" json:"id"`
	Queue      string    `db:"queue" json:"queue"`
	Workflows  []string  `db:"workflows" json:"workflows"`
	LastSeenAt time.Time `db:"last_seen_at" json:"last_seen_at"`
	SeenMSAgo  int64     `db:"seen_ms_ago" json:"seen_ms_ago"` // by the Postgres clock
	Running    int       `db:"running" json:"running"`         // leases it holds
}

const workersQuery = `SELECT id, queue, workflows, last_seen_at,
	greatest(0, extract(epoch FROM now() - last_seen_at) * 1000)::bigint AS seen_ms_ago,
	(SELECT count(*) FROM runs r WHERE r.worker_id = w.id AND r.status = 'running') AS running
	FROM workers w`

func (s *Store) ListWorkers(ctx context.Context) ([]*Worker, error) {
	workers, err := each(s, func(s *Store) ([]*Worker, error) {
		return collect[Worker](ctx, s.pool, workersQuery)
	})
	slices.SortFunc(workers, func(a, b *Worker) int { return cmp.Compare(a.ID, b.ID) })
	return workers, err
}

// NextWake is how long until the next run of a queue becomes due; ok is false
// if none is waiting for a time.
func (s *Store) NextWake(ctx context.Context, queue string) (d time.Duration, ok bool, err error) {
	if s, err = s.place(ctx, queue); err != nil {
		return 0, false, err
	}
	var ms float64
	err = s.pool.QueryRow(ctx, `SELECT extract(epoch FROM run_at - clock_timestamp())::float8 * 1000 FROM runs
		WHERE queue = $1 AND status IN ('queued','waiting') AND run_at > clock_timestamp() AND run_at < 'infinity'
		ORDER BY run_at LIMIT 1`, queue).Scan(&ms)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	return time.Duration(ms * float64(time.Millisecond)), err == nil, err
}

// Ping checks that Postgres answers and has the schema. One shard is enough: a
// server that some shards cannot reach is still needed for the others.
func (s *Store) Ping(ctx context.Context) (err error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	answers := make(chan error, len(s.shards))
	for _, one := range s.shards {
		go func() {
			_, err := one.pool.Exec(ctx, `SELECT 1 FROM schema_version`)
			answers <- err
		}()
	}
	for range s.shards {
		if err = <-answers; err == nil {
			return nil
		}
	}
	return err
}

// SynchronousCommit is the setting that decides whether a commit is durable.
func (s *Store) SynchronousCommit(ctx context.Context) (v string, err error) {
	err = s.pool.QueryRow(ctx, `SHOW synchronous_commit`).Scan(&v)
	return v, err
}

// HeadRun returns the newest run of the chain that id belongs to.
func (s *Store) HeadRun(ctx context.Context, id string) (*Run, error) {
	s, err := s.home(id)
	if err != nil {
		return nil, err
	}
	runs, err := collect[Run](ctx, s.pool, `WITH chain AS (SELECT coalesce(
			(SELECT first_id FROM runs WHERE id = $1), $1) AS first)
		SELECT `+runCols+` FROM runs, chain WHERE status <> 'continued' AND (id = first OR first_id = first)`, id)
	if err != nil {
		return nil, err
	}
	if len(runs) == 0 {
		return nil, ErrNotFound
	}
	return runs[0], nil
}
