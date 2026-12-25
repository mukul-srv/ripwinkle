package store

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// sweep applies fn to each run matching cond, one transaction per run (see the
// lock order). Runs locked by someone else are left for the next call.
func (s *Store) sweep(ctx context.Context, cond string, fn func(pgx.Tx, *Run) error, args ...any) (n int, err error) {
	rows, err := s.pool.Query(ctx, `SELECT id FROM runs WHERE `+cond+` LIMIT 1000`, args...)
	if err != nil {
		return 0, err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return 0, err
	}
	one := fmt.Sprintf(`SELECT %s FROM runs WHERE %s AND id = $%d FOR UPDATE SKIP LOCKED`, runCols, cond, len(args)+1)
	for _, id := range ids {
		hit := false
		err := s.tx(ctx, func(tx pgx.Tx) error {
			if err := lockParent(ctx, tx, id); err != nil {
				return err
			}
			runs, err := collect[Run](ctx, tx, one, append(args[:len(args):len(args)], id)...)
			if err != nil || len(runs) == 0 {
				return err
			}
			hit = true
			return fn(tx, runs[0])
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

// notQuiet is false after a gap in the passes of a reaper, or while it waits
// because of one. $1 is outageGap in milliseconds, $2 the reaper.
const notQuiet = `EXISTS (SELECT 1 FROM reaper WHERE name = $2
	AND last_reap_at >= clock_timestamp() - $1::bigint * interval '1 millisecond'
	AND coalesce(quiet_until <= clock_timestamp(), true))`

// tick records a reaper pass and reports whether to reap nothing: after a gap
// in the passes (an outage) workers get one lease to renew theirs.
func (s *Store) tick(ctx context.Context, reaper string) (quiet bool, err error) {
	err = s.pool.QueryRow(ctx, `UPDATE reaper SET last_reap_at = clock_timestamp(),
		quiet_until = CASE WHEN last_reap_at < clock_timestamp() - $1::bigint * interval '1 millisecond'
			THEN clock_timestamp() + $2::bigint * interval '1 millisecond' ELSE quiet_until END
		WHERE name = $3 RETURNING coalesce(quiet_until > clock_timestamp(), false)`,
		outageGap.Milliseconds(), s.Lease.Milliseconds(), reaper).Scan(&quiet)
	return quiet, err
}

// ReapExpired takes runs back from workers whose lease ran out. Call it more
// often than every 10 s, or it takes the pause for an outage.
func (s *Store) ReapExpired(ctx context.Context) (int, error) {
	if quiet, err := s.tick(ctx, "runs"); err != nil || quiet {
		return 0, err
	}
	// The reaper row is read again in each run's transaction: an outage can fall
	// between the tick and there.
	return s.sweep(ctx, `status = 'running' AND lease_until < clock_timestamp() AND `+notQuiet, func(tx pgx.Tx, r *Run) error {
		if _, err := tx.Exec(ctx, `UPDATE runs SET crashes = crashes + 1 WHERE id = $1`, r.ID); err != nil {
			return err
		}
		if _, err := addEvent(ctx, tx, r, nil, "run_crashed", "", "", map[string]int{"crashes": r.Crashes + 1}); err != nil {
			return err
		}
		if r.Crashes+1 > r.MaxCrashes {
			return end(ctx, tx, r, StatusDead, nil, json.RawMessage(`{"code":"max_crashes"}`))
		}
		return requeue(ctx, tx, r)
	}, outageGap.Milliseconds(), "runs")
}

// ReapDeadlines starts the deadline of queued, waiting and running runs that
// are past it: those without history end dead, the others unwind.
func (s *Store) ReapDeadlines(ctx context.Context) (int, error) {
	return s.sweep(ctx, `status IN ('queued','waiting','running') AND deadline_at <= clock_timestamp()
		AND cancel_reason IS NULL AND unwind_at IS NULL`,
		func(tx pgx.Tx, r *Run) error { return requestCancel(ctx, tx, r, reasonDeadline, false) })
}

// Prune deletes one small batch of succeeded, cancelled and continued runs that
// ended more than Retention ago, and of dead runs dismissed that long ago. Never
// next to an unfinished parent or child, nor behind a chain head that can still
// run (a dead one can until its dismissal is that old), so that old IDs keep
// working. Call it until it returns 0.
func (s *Store) Prune(ctx context.Context) (int, error) {
	tag, err := s.pool.Exec(ctx, pruneQuery, s.Retention.Milliseconds(), pruneBatch)
	return int(tag.RowsAffected()), err
}

// now() and not clock_timestamp(): only a stable time can use an index. A run is
// dismissed after it ended, so finished_at limits the dead ones too.
const pruneQuery = `DELETE FROM runs WHERE id IN (
	SELECT id FROM runs r WHERE finished_at < now() - $1::bigint * interval '1 millisecond'
	AND (status IN ('succeeded','cancelled','continued')
		OR status = 'dead' AND dismissed_at < now() - $1::bigint * interval '1 millisecond')
	AND NOT EXISTS (SELECT 1 FROM runs p WHERE p.id = r.parent_id AND p.` + unfinished + `)
	AND NOT EXISTS (SELECT 1 FROM runs c WHERE c.parent_id = r.id AND c.` + unfinished + `)
	AND coalesce(first_id, id) NOT IN (SELECT first_id FROM runs WHERE first_id IS NOT NULL
		AND (` + unfinished + ` OR status = 'dead'
			AND (dismissed_at IS NULL OR dismissed_at >= now() - $1::bigint * interval '1 millisecond')))
	LIMIT $2 FOR UPDATE SKIP LOCKED)`

// PruneContinued removes the events of one small batch of continued runs older
// than Retention and keeps their rows, so that a chain that never ends does not
// grow without bound and its old IDs keep working. It also forgets workers not
// seen for that long. Call it until it returns 0.
func (s *Store) PruneContinued(ctx context.Context) (n int, err error) {
	ms := s.Retention.Milliseconds()
	if _, err := s.pool.Exec(ctx, `DELETE FROM workers
		WHERE last_seen_at < clock_timestamp() - $1::bigint * interval '1 millisecond'`, ms); err != nil {
		return 0, err
	}
	err = s.pool.QueryRow(ctx, `WITH old AS (
			SELECT id FROM runs WHERE status = 'continued' AND NOT events_pruned
			AND finished_at < clock_timestamp() - $1::bigint * interval '1 millisecond'
			LIMIT $2 FOR UPDATE SKIP LOCKED),
		gone AS (DELETE FROM events WHERE run_id IN (SELECT id FROM old)),
		marked AS (UPDATE runs SET events_pruned = true WHERE id IN (SELECT id FROM old) RETURNING 1)
		SELECT count(*) FROM marked`, ms, pruneBatch).Scan(&n)
	return n, err
}
