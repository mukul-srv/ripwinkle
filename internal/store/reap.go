package store

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
)

// reap applies fn to each run matching cond, one transaction per run (see the
// lock order). Runs locked by someone else are left for the next call.
func (s *Store) reap(ctx context.Context, cond string, fn func(pgx.Tx, *Run) error) (n int, err error) {
	rows, err := s.pool.Query(ctx, `SELECT id FROM runs WHERE `+cond+` LIMIT 1000`)
	if err != nil {
		return 0, err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return 0, err
	}
	for _, id := range ids {
		hit := false
		err := s.tx(ctx, func(tx pgx.Tx) error {
			r, err := getRun(ctx, tx, id, "AND "+cond+" FOR UPDATE SKIP LOCKED")
			if errors.Is(err, ErrNotFound) {
				return nil
			}
			if err != nil {
				return err
			}
			hit = true
			return fn(tx, r)
		})
		if err != nil {
			return n, err
		}
		if hit {
			n++
		}
	}
	return n, nil
}

// ReapExpired takes runs back from workers whose lease ran out.
func (s *Store) ReapExpired(ctx context.Context) (int, error) {
	return s.reap(ctx, `status = 'running' AND lease_until < now()`, func(tx pgx.Tx, r *Run) error {
		if r.CancelRequested {
			return end(ctx, tx, r, StatusCancelled, nil, nil)
		}
		if _, err := tx.Exec(ctx, `UPDATE runs SET status = 'queued', crashes = crashes + 1, lease_until = NULL
			WHERE id = $1`, r.ID); err != nil {
			return err
		}
		if _, err := addEvent(ctx, tx, r, nil, "run_crashed", "", map[string]int{"crashes": r.Crashes + 1}); err != nil {
			return err
		}
		if r.Crashes+1 > r.MaxCrashes {
			return end(ctx, tx, r, StatusDead, nil, json.RawMessage(`{"code":"max_crashes"}`))
		}
		return nil
	})
}

// ReapDeadlines ends queued, waiting and running runs past their deadline.
func (s *Store) ReapDeadlines(ctx context.Context) (int, error) {
	return s.reap(ctx, `status IN ('queued','waiting','running') AND deadline_at <= now()`,
		func(tx pgx.Tx, r *Run) error {
			return end(ctx, tx, r, StatusDead, nil, json.RawMessage(`{"code":"deadline"}`))
		})
}
