package store

import (
	"testing"
	"time"
)

func TestOverview(t *testing.T) {
	for name, open := range map[string]func(*testing.T) *Store{"one shard": newStore, "two shards": newShards} {
		t.Run(name, func(t *testing.T) {
			s := open(t)
			far := "far"
			// a run that ends on each queue, in the same minute
			for _, queue := range []string{"default", far} {
				create(t, s, NewRun{Queue: queue})
				tasks, err := s.Claim(ctx, ClaimParams{WorkerID: "w-" + queue, Queue: queue, Workflows: []string{"wf"}, Max: 1})
				must(t, err)
				_, err = s.Finish(ctx, tasks[0].Run.ID, tasks[0].Epoch, Result{Status: StatusSucceeded, Output: js(`1`)})
				must(t, err)
			}
			create(t, s, NewRun{Workflow: "other", Queue: far}) // no worker has it
			create(t, s, NewRun{Queue: far})                    // the worker has it
			create(t, s, NewRun{Queue: far, Delay: time.Hour})  // not due

			o, err := s.Overview(ctx)
			must(t, err)
			if len(o.Queues) != 1 || o.Queues[0].Queue != far || o.Queues[0].Runs[StatusQueued] != 3 ||
				o.Queues[0].OldestDueMS == nil || *o.Queues[0].OldestDueMS < 0 {
				t.Fatalf("queues %+v", o.Queues)
			}
			if len(o.Unserved) != 1 || o.Unserved[0].Workflow != "other" || o.Unserved[0].Runs != 1 {
				t.Fatalf("unserved %+v", o.Unserved)
			}
			ended := 0
			for _, e := range o.Ended {
				if e.Status != StatusSucceeded {
					t.Fatalf("ended %+v", e)
				}
				ended += e.Runs
			}
			if ended != 2 || len(o.Ended) == 2 && o.Ended[0].Minute.Equal(o.Ended[1].Minute) {
				t.Fatalf("ended %d in %d rows", ended, len(o.Ended))
			}

			workers, err := s.ListWorkers(ctx)
			must(t, err)
			if len(workers) != 2 || workers[0].Running != 0 || workers[0].SeenMSAgo < 0 {
				t.Fatalf("workers %+v", workers[0])
			}
		})
	}
}

func TestOverviewNeedsAttention(t *testing.T) {
	s := newStore(t)
	task := running(t, s)
	workers, err := s.ListWorkers(ctx)
	must(t, err)
	if workers[0].Running != 1 {
		t.Fatalf("running %d", workers[0].Running)
	}
	_, err = s.pool.Exec(ctx, `UPDATE runs SET status = 'dead', dismissed_at = now() WHERE id = $1`, task.Run.ID)
	must(t, err)
	create(t, s, NewRun{})
	_, err = s.pool.Exec(ctx, `UPDATE runs SET status = 'waiting', waiting_for = '{go}', run_at = 'infinity'
		WHERE status = 'queued'`)
	must(t, err)
	_, err = s.pool.Exec(ctx, `INSERT INTO outbox (shard, run_id, kind, data) VALUES (1, 'x', 'done', '{}')`)
	must(t, err)
	o, err := s.Overview(ctx)
	must(t, err)
	q := o.Queues[0]
	if q.Runs[StatusDead] != 0 || q.Runs[StatusWaiting] != 1 || q.WaitingForSignal != 1 || q.OldestDueMS != nil || o.Outbox != 1 {
		t.Fatalf("queue %+v, outbox %d", q, o.Outbox)
	}
}
