package store

import (
	"cmp"
	"context"
	"slices"
	"time"
)

// Overview is what an operator looks at first.
type Overview struct {
	Queues   []*QueueHealth `json:"queues"`
	Ended    []*EndedCount  `json:"ended"`    // the last hour
	Unserved []*Unserved    `json:"unserved"` // due runs that no worker asks for
	Outbox   int            `json:"outbox"`   // messages waiting for other shards
}

// QueueHealth is the state of one queue with runs that are not over, or dead.
type QueueHealth struct {
	Queue            string         `json:"queue"`
	Runs             map[string]int `json:"runs"`                    // by status, without dismissed runs
	WaitingForSignal int            `json:"waiting_for_signal"`      // of the waiting runs
	OldestDueMS      *int64         `json:"oldest_due_ms,omitempty"` // how long the oldest due run has waited
}

// EndedCount is how many runs ended with a status in one minute.
type EndedCount struct {
	Minute time.Time `db:"minute" json:"minute"`
	Status string    `db:"status" json:"status"`
	Runs   int       `db:"runs" json:"runs"`
}

// Unserved is a queue and workflow with due runs and no live worker.
type Unserved struct {
	Queue       string `db:"queue" json:"queue"`
	Workflow    string `db:"workflow" json:"workflow"`
	Runs        int    `db:"runs" json:"runs"`
	OldestDueMS int64  `db:"oldest_due_ms" json:"oldest_due_ms"`
}

type queueNumber struct {
	Queue  string `db:"queue"`
	Number int64  `db:"number"`
}

// due is a run that a worker could claim now, apart from the limits of its queue.
// now() and not clock_timestamp(): only a stable time can use an index.
const due = `status IN ('queued','waiting') AND run_at <= now()`

const (
	signalWaitsQuery = `SELECT queue, count(*) AS number FROM runs WHERE waiting_for IS NOT NULL GROUP BY 1`
	oldestDueQuery   = `SELECT q AS queue, (extract(epoch FROM now() - r.run_at) * 1000)::bigint AS number
		FROM unnest($1::text[]) q CROSS JOIN LATERAL (SELECT run_at FROM runs
			WHERE queue = q AND ` + due + ` ORDER BY run_at LIMIT 1) r`
	// 60 s: an idle worker asks again at least every 30 s
	unservedQuery = `SELECT queue, workflow, count(*) AS runs,
		(extract(epoch FROM now() - min(run_at)) * 1000)::bigint AS oldest_due_ms
		FROM runs r WHERE ` + due + ` AND NOT EXISTS (SELECT 1 FROM workers w WHERE w.queue = r.queue
			AND r.workflow = ANY(w.workflows) AND w.last_seen_at > now() - interval '60 seconds')
		GROUP BY 1, 2`
	endedQuery = `SELECT date_trunc('minute', finished_at) AS minute, status, count(*) AS runs FROM runs
		WHERE finished_at >= date_trunc('minute', now()) - interval '59 minutes' GROUP BY 1, 2`
	outboxQuery = `SELECT count(*) FROM outbox`
)

// Overview reads all shards; a shard that is down fails it, as it does the lists.
func (s *Store) Overview(ctx context.Context) (*Overview, error) {
	parts, err := each(s, func(s *Store) ([]*Overview, error) {
		o, err := s.overview(ctx)
		return []*Overview{o}, err
	})
	if err != nil {
		return nil, err
	}
	all := &Overview{Queues: []*QueueHealth{}, Ended: []*EndedCount{}, Unserved: []*Unserved{}}
	type ending struct {
		minute int64
		status string
	}
	ended := map[ending]*EndedCount{}
	for _, o := range parts {
		all.Queues = append(all.Queues, o.Queues...) // a queue is on one shard
		all.Unserved = append(all.Unserved, o.Unserved...)
		all.Outbox += o.Outbox
		for _, e := range o.Ended {
			k := ending{e.Minute.Unix(), e.Status}
			if have := ended[k]; have != nil {
				have.Runs += e.Runs
				continue
			}
			ended[k] = e
			all.Ended = append(all.Ended, e)
		}
	}
	slices.SortFunc(all.Queues, func(a, b *QueueHealth) int { return cmp.Compare(a.Queue, b.Queue) })
	slices.SortFunc(all.Unserved, func(a, b *Unserved) int {
		return cmp.Or(cmp.Compare(a.Queue, b.Queue), cmp.Compare(a.Workflow, b.Workflow))
	})
	slices.SortFunc(all.Ended, func(a, b *EndedCount) int {
		return cmp.Or(a.Minute.Compare(b.Minute), cmp.Compare(a.Status, b.Status))
	})
	return all, nil
}

// overview reads one shard.
func (s *Store) overview(ctx context.Context) (*Overview, error) {
	o := &Overview{}
	counts, err := s.Counts(ctx)
	if err != nil {
		return nil, err
	}
	queues := map[string]*QueueHealth{}
	backlog := []string{}
	for _, c := range counts {
		q := queues[c.Queue]
		if q == nil {
			q = &QueueHealth{Queue: c.Queue, Runs: map[string]int{}}
			queues[c.Queue] = q
			o.Queues = append(o.Queues, q)
		}
		q.Runs[c.Status] = c.Runs
		if c.Status == StatusQueued || c.Status == StatusWaiting {
			backlog = append(backlog, c.Queue)
		}
	}
	waits, err := collect[queueNumber](ctx, s.pool, signalWaitsQuery)
	if err != nil {
		return nil, err
	}
	for _, w := range waits {
		if q := queues[w.Queue]; q != nil { // else its counts are older than the wait
			q.WaitingForSignal = int(w.Number)
		}
	}
	slices.Sort(backlog)
	oldest, err := collect[queueNumber](ctx, s.pool, oldestDueQuery, slices.Compact(backlog))
	if err != nil {
		return nil, err
	}
	for _, d := range oldest {
		queues[d.Queue].OldestDueMS = &d.Number
	}
	if o.Unserved, err = collect[Unserved](ctx, s.pool, unservedQuery); err != nil {
		return nil, err
	}
	if o.Ended, err = collect[EndedCount](ctx, s.pool, endedQuery); err != nil {
		return nil, err
	}
	return o, s.pool.QueryRow(ctx, outboxQuery).Scan(&o.Outbox)
}

// QueueLoad gives how many milliseconds the oldest due run of each of the queues
// has waited, and the workers of each queue seen in the last minute. A queue
// with no due run or no such worker has no entry.
func (s *Store) QueueLoad(ctx context.Context, queues []string) (oldestDueMS, workers map[string]int64, err error) {
	byQueue := func(query string, args ...any) map[string]int64 {
		out := map[string]int64{}
		var rows []*queueNumber
		if err == nil {
			rows, err = collect[queueNumber](ctx, s.pool, query, args...)
		}
		for _, r := range rows {
			out[r.Queue] = r.Number
		}
		return out
	}
	oldestDueMS = byQueue(oldestDueQuery, queues)
	workers = byQueue(`SELECT queue, count(*) AS number FROM workers
		WHERE last_seen_at > now() - interval '60 seconds' GROUP BY 1`)
	return oldestDueMS, workers, err
}
