package store

import (
	"context"
	"fmt"
	"math"
)

// Queue limits; nil means no limit.
type Queue struct {
	Name             string   `db:"name" json:"name"`
	MaxRunning       *int     `db:"max_running" json:"max_running,omitempty"`
	MaxRunningPerKey *int     `db:"max_running_per_key" json:"max_running_per_key,omitempty"`
	MaxDepth         *int     `db:"max_depth" json:"max_depth,omitempty"`
	StartsPerSecond  *float64 `db:"starts_per_second" json:"starts_per_second,omitempty"`
	Paused           bool     `db:"paused" json:"paused"`
}

const queueCols = `name, max_running, max_running_per_key, max_depth, starts_per_second, paused`

// SetQueue replaces the whole configuration of a queue.
func (s *Store) SetQueue(ctx context.Context, q Queue) error {
	bad := func(p *int) bool { return p != nil && (*p <= 0 || *p > math.MaxInt32) }
	if q.Name == "" || tooLong(q.Name) || bad(q.MaxRunning) || bad(q.MaxRunningPerKey) || bad(q.MaxDepth) ||
		(q.StartsPerSecond != nil && !(*q.StartsPerSecond > 0 && *q.StartsPerSecond <= 1e9)) {
		return fmt.Errorf("%w: queue", ErrInvalid)
	}
	_, err := s.pool.Exec(ctx, `INSERT INTO queues (`+queueCols+`) VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (name) DO UPDATE SET max_running = $2, max_running_per_key = $3, max_depth = $4,
		starts_per_second = $5, paused = $6`,
		q.Name, q.MaxRunning, q.MaxRunningPerKey, q.MaxDepth, q.StartsPerSecond, q.Paused)
	return err
}

func (s *Store) ListQueues(ctx context.Context) ([]*Queue, error) {
	return collect[Queue](ctx, s.pool, `SELECT `+queueCols+` FROM queues ORDER BY name`)
}
