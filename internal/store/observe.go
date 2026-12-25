package store

import "context"

// Count is how many runs of a queue have a status.
type Count struct {
	Queue  string `db:"queue"`
	Status string `db:"status"`
	Runs   int    `db:"runs"`
}

// the statuses are those of the index runs_counted
const countsQuery = `SELECT queue, status, count(*) AS runs FROM runs
	WHERE status IN ('queued','running','waiting','blocked','dead') AND dismissed_at IS NULL GROUP BY 1, 2`

// Counts counts the runs of one shard that someone may still have to act on.
func (s *Store) Counts(ctx context.Context) ([]*Count, error) {
	// shortcut: counts at each scrape; keep running totals if the backlog
	// reaches millions
	return collect[Count](ctx, s.pool, countsQuery)
}

// LastEvent is the newest event ID of one shard, where Ended starts.
func (s *Store) LastEvent(ctx context.Context) (id int64, err error) {
	err = s.pool.QueryRow(ctx, `SELECT coalesce(max(id), 0) FROM events`).Scan(&id)
	return id, err
}

// EndedBatch is the most runs that one call of Ended returns.
const EndedBatch = 20

// Ending is a run that ended, and the event that says so.
type Ending struct {
	Event int64  `db:"id"`
	Run   string `db:"run_id"`
}

// Ended lists the oldest runs of one shard that ended after the event with ID
// after. It waits 2 s, so that a transaction that got a lower ID and commits
// later is not passed over.
func (s *Store) Ended(ctx context.Context, after int64) ([]*Ending, error) {
	return collect[Ending](ctx, s.pool, `SELECT id, run_id FROM events WHERE id > $1 AND type = 'run_finished'
		AND created_at < clock_timestamp() - interval '2 seconds' ORDER BY id LIMIT $2`, after, EndedBatch)
}

// TraceEvents is the history of a run as its trace needs it: without payloads,
// except the worker named by a claim.
func (s *Store) TraceEvents(ctx context.Context, runID string) ([]*Event, error) {
	s, err := s.home(runID)
	if err != nil {
		return nil, err
	}
	return collect[Event](ctx, s.pool, `SELECT id, run_id, epoch, seq, type, name,
		CASE WHEN type = 'run_claimed' THEN data END AS data, '' AS fp, created_at
		FROM events WHERE run_id = $1 AND type <> 'run_dismissed' ORDER BY id`, runID) // it would stretch the last claim
}
