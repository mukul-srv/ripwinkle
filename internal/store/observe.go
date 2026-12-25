package store

import "context"

// Count is how many runs of a queue have a status.
type Count struct {
	Queue  string `db:"queue"`
	Status string `db:"status"`
	Runs   int    `db:"runs"`
}

// Counts counts the runs of one shard that someone may still have to act on.
func (s *Store) Counts(ctx context.Context) ([]*Count, error) {
	// shortcut: counts at each scrape; keep running totals if the backlog
	// reaches millions
	return collect[Count](ctx, s.pool, `SELECT queue, status, count(*) AS runs FROM runs
		WHERE `+unfinished+` OR status = 'dead' GROUP BY 1, 2`)
}

// LastEvent is the newest event ID of one shard, where Ended starts.
func (s *Store) LastEvent(ctx context.Context) (id int64, err error) {
	err = s.pool.QueryRow(ctx, `SELECT coalesce(max(id), 0) FROM events`).Scan(&id)
	return id, err
}

// Ended lists the runs of one shard that ended after the event with ID after,
// and the ID to continue from. It waits 2 s, so that a transaction that got a
// lower ID and commits later is not passed over.
func (s *Store) Ended(ctx context.Context, after int64) (runs []string, next int64, err error) {
	rows, err := s.pool.Query(ctx, `SELECT id, run_id FROM events WHERE id > $1 AND type = 'run_finished'
		AND created_at < clock_timestamp() - interval '2 seconds' ORDER BY id LIMIT 100`, after)
	if err != nil {
		return nil, after, err
	}
	defer rows.Close()
	next = after
	for rows.Next() {
		var run string
		if err := rows.Scan(&next, &run); err != nil {
			return nil, after, err
		}
		runs = append(runs, run)
	}
	return runs, next, rows.Err()
}
