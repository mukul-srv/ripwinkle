package store

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// shard is one Postgres database. A run lives on one shard for good, and so does
// a queue with all its runs, which keeps limits and idempotency keys exact.
type shard struct {
	num    int
	pool   *pgxpool.Pool
	writes *batcher
}

// Open joins migrated databases into one store. The order is part of their
// identity: each database records its number, and one that has another number,
// or data from elsewhere, is refused. New databases go at the end.
func Open(ctx context.Context, pools ...*pgxpool.Pool) (*Store, error) {
	s := New(pools[0])
	var num, used int
	var cluster string
	if err := s.pool.QueryRow(ctx, `SELECT num, cluster, (SELECT coalesce(max(shard), 0) FROM queues) FROM shard`).
		Scan(&num, &cluster, &used); err != nil {
		return nil, err
	}
	if num != 0 {
		return nil, fmt.Errorf("the first database is shard %d, not shard 0", num)
	}
	if used >= len(pools) {
		return nil, fmt.Errorf("there are queues on shard %d, but only %d databases are listed", used, len(pools))
	}
	for i, pool := range pools[1:] {
		n := i + 1
		s.shards = append(s.shards, &shard{num: n, pool: pool, writes: &batcher{pool: pool}})
		err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			var num int
			var of string
			if err := tx.QueryRow(ctx, `SELECT num, cluster FROM shard FOR UPDATE`).Scan(&num, &of); err != nil {
				return err
			}
			if num == n && of == cluster {
				return nil
			}
			var data bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM runs) OR EXISTS (SELECT 1 FROM queues)`).
				Scan(&data); err != nil {
				return err
			}
			if num != 0 || of == cluster || data {
				return fmt.Errorf("database %d of the list is not shard %d of this cluster, and not new: "+
					"it is shard %d of cluster %s", n+1, n, num, of)
			}
			_, err := tx.Exec(ctx, `UPDATE shard SET num = $1, cluster = $2`, n, cluster)
			return err
		})
		if err != nil {
			return nil, err
		}
	}
	// known queues keep working while shard 0 is down
	for _, one := range s.Shards() {
		rows, err := one.pool.Query(ctx, `SELECT name FROM queues WHERE shard = $1`, one.num)
		if err != nil {
			return nil, err
		}
		names, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return nil, err
		}
		for _, name := range names {
			s.placed.Store(name, one.num)
		}
	}
	return s, nil
}

// on returns the store that works on shard n.
func (s *Store) on(n int) (*Store, error) {
	if n == s.num {
		return s, nil
	}
	if n >= len(s.shards) {
		return nil, fmt.Errorf("shard %d is not in the list of databases", n)
	}
	other := *s
	other.shard = s.shards[n]
	return &other, nil
}

// Shards returns a store for each shard. The reapers, Prune, PruneContinued,
// FireSchedules, ClaimCalls and Deliver work on one shard only: call them on each,
// in loops of their own, so that a shard that is down does not hold up the others.
func (s *Store) Shards() []*Store {
	out := make([]*Store, len(s.shards))
	for n := range s.shards {
		out[n], _ = s.on(n)
	}
	return out
}

// Num is the number of the shard that s works on.
func (s *Store) Num() int { return s.num }

// shardOf reads the shard from a run ID.
func shardOf(runID string) int {
	if rest, ok := strings.CutPrefix(runID, "s"); ok {
		num, _, _ := strings.Cut(rest, "-")
		if n, err := strconv.ParseUint(num, 10, 31); err == nil {
			return int(n)
		}
	}
	return 0
}

// newID makes the ID of a run on this shard, using a connection to any.
func (s *Store) newID(ctx context.Context, q querier) (id string, err error) {
	err = q.QueryRow(ctx, `SELECT gen_random_uuid()::text`).Scan(&id)
	if s.num > 0 {
		id = fmt.Sprintf("s%d-%s", s.num, id)
	}
	return id, err
}

// home returns the store of the shard that holds a run.
func (s *Store) home(runID string) (*Store, error) {
	to, err := s.on(shardOf(runID))
	if err != nil {
		// only here: a queue on an unknown shard is a server to retry, not a 404
		err = fmt.Errorf("%w: %w", err, ErrNotFound)
	}
	return to, err
}

// place returns the store of the shard that holds a queue. A new queue goes to
// the shard with the fewest, for good. It runs outside any transaction, so that
// it never waits while a run row is locked.
func (s *Store) place(ctx context.Context, queue string) (*Store, error) {
	if n, ok := s.placed.Load(queue); ok {
		return s.on(n.(int))
	}
	first, err := s.on(0)
	if err != nil {
		return nil, err
	}
	if _, err := first.pool.Exec(ctx, `INSERT INTO queues (name, shard)
		SELECT $1, n FROM generate_series(0, $2::int - 1) n LEFT JOIN queues q ON q.shard = n
		GROUP BY n ORDER BY count(q.name), n LIMIT 1 ON CONFLICT DO NOTHING`, queue, len(s.shards)); err != nil {
		return nil, err
	}
	var n int
	if err := first.pool.QueryRow(ctx, `SELECT shard FROM queues WHERE name = $1`, queue).Scan(&n); err != nil {
		return nil, err
	}
	to, err := s.on(n)
	if err != nil {
		return nil, err
	}
	if n != 0 {
		if _, err := to.pool.Exec(ctx, `INSERT INTO queues (name, shard) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
			queue, n); err != nil {
			return nil, err
		}
	}
	s.placed.Store(queue, n)
	return to, nil
}

// each collects from all shards at once. It fails if one of them does: a list
// with a silent hole would mislead.
func each[T any](s *Store, fn func(*Store) ([]T, error)) ([]T, error) {
	parts, errs := make([][]T, len(s.shards)), make([]error, len(s.shards))
	var wg sync.WaitGroup
	for i, one := range s.Shards() {
		wg.Go(func() { parts[i], errs[i] = fn(one) })
	}
	wg.Wait()
	out := []T{}
	for _, part := range parts {
		out = append(out, part...)
	}
	return out, errors.Join(errs...)
}
