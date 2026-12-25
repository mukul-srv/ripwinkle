package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// newShards returns a store on two shards: the queue "default" is on shard 0 and
// "far" on shard 1.
func newShards(t *testing.T) *Store {
	t.Helper()
	slots <- struct{}{}
	t.Cleanup(func() { <-slots })
	s, err := Open(ctx, newDatabase(t, 8), newDatabase(t, 8))
	must(t, err)
	for i, queue := range []string{"default", "far"} {
		on, err := s.place(ctx, queue)
		must(t, err)
		if on.num != i {
			t.Fatalf("queue %s is on shard %d, want %d", queue, on.num, i)
		}
	}
	return s
}

func deliver(t testing.TB, s *Store) {
	t.Helper()
	for from := range s.shards {
		for to := range s.shards {
			if from == to {
				continue
			}
			one, err := s.on(from)
			must(t, err)
			_, _, err = one.Deliver(ctx, to)
			must(t, err)
		}
	}
}

func claimFar(t testing.TB, s *Store) Task {
	t.Helper()
	tasks, err := s.Claim(ctx, ClaimParams{WorkerID: "f", Queue: "far", Workflows: []string{"wf"}, Max: 1})
	must(t, err)
	if len(tasks) != 1 {
		t.Fatalf("claimed %d far runs, want 1", len(tasks))
	}
	return tasks[0]
}

func startFar(t testing.TB, s *Store, parent Task, seq int, detached bool) *Run {
	t.Helper()
	child, err := s.StartChild(ctx, parent.Run.ID, parent.Epoch, seq, "child", "fp",
		NewRun{Workflow: "wf", Queue: "far", Input: js(`{"n":1}`), Detached: detached})
	must(t, err)
	if shardOf(child.ID) != 1 {
		t.Fatalf("child %s is not on shard 1", child.ID)
	}
	return child
}

func dones(t testing.TB, s *Store, id string) (out []childData) {
	t.Helper()
	evs, err := s.Events(ctx, id, 0, 0)
	must(t, err)
	for _, e := range evs {
		if e.Type == "child_done" {
			var d childData
			must(t, json.Unmarshal(e.Data, &d))
			out = append(out, d)
		}
	}
	return out
}

func TestShardLimitsStayExact(t *testing.T) {
	t.Parallel()
	s := newShards(t)
	three := 3
	must(t, s.SetQueue(ctx, Queue{Name: "far", MaxRunning: &three}))
	for range 12 {
		create(t, s, NewRun{Queue: "far"})
		create(t, s, NewRun{})
	}
	var mu sync.Mutex
	got := map[string]int{}
	var wg sync.WaitGroup
	for i := range 12 {
		queue := []string{"default", "far"}[i%2]
		wg.Go(func() {
			tasks, err := s.Claim(ctx, ClaimParams{WorkerID: fmt.Sprint(i), Queue: queue, Workflows: []string{"wf"}, Max: 2})
			if err != nil {
				t.Error(err)
			}
			mu.Lock()
			defer mu.Unlock()
			got[queue] += len(tasks)
		})
	}
	wg.Wait()
	if got["far"] != 3 || got["default"] != 12 {
		t.Fatalf("claimed %v, want 3 far and 12 default", got)
	}
	again := create(t, s, NewRun{Queue: "far", IdempotencyKey: "k"})
	if same := create(t, s, NewRun{Queue: "far", IdempotencyKey: "k"}); same.ID != again.ID {
		t.Fatal("the idempotency key made a second run")
	}
	queues, err := s.ListQueues(ctx)
	must(t, err)
	if len(queues) != 2 || queues[0].Name != "default" || queues[1].MaxRunning == nil {
		t.Fatalf("queues = %+v", queues)
	}
}

func TestConcurrentPlacement(t *testing.T) {
	t.Parallel()
	s := newShards(t)
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			other, err := Open(ctx, s.shards[0].pool, s.shards[1].pool) // a server with nothing cached
			if err == nil {
				_, _, err = other.CreateRun(ctx, NewRun{Workflow: "wf", Queue: fmt.Sprint("q", i%2), IdempotencyKey: "k"})
			}
			if err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	runs, _, err := s.ListRuns(ctx, RunFilter{Limit: 100})
	must(t, err)
	if len(runs) != 2 {
		t.Fatalf("%d runs, want one for each queue", len(runs))
	}
}

func TestListRunsAcrossShards(t *testing.T) {
	t.Parallel()
	s := newShards(t)
	var want, got []string
	for i := range 9 {
		queue := "default"
		if i%3 > 0 {
			queue = "far"
		}
		want = append(want, create(t, s, NewRun{Queue: queue}).ID)
	}
	slices.Reverse(want)
	cursor := ""
	for {
		runs, next, err := s.ListRuns(ctx, RunFilter{Limit: 2, Cursor: cursor})
		must(t, err)
		for _, r := range runs {
			got = append(got, r.ID)
		}
		if cursor = next; next == "" {
			break
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("listed %v, want %v", got, want)
	}
	for _, bad := range []string{"5", "1,2,3", "1,x", "1,-1"} {
		_, _, err := s.ListRuns(ctx, RunFilter{Limit: 2, Cursor: bad})
		wantErr(t, err, ErrInvalid)
	}
}

func TestChildOnAnotherShard(t *testing.T) {
	t.Parallel()
	s := newShards(t)
	parent := running(t, s)
	child := startFar(t, s, parent, 0, false)
	if again := startFar(t, s, parent, 0, false); again.ID != child.ID {
		t.Fatal("a repeated start made another child")
	}
	suspend(t, s, parent)

	// the message arrives twice, as after a crash between the two commits
	repeat := func(from int) {
		t.Helper()
		_, err := s.shards[from].pool.Exec(ctx, `INSERT INTO outbox (shard, run_id, kind, data)
			SELECT shard, run_id, kind, data FROM outbox ORDER BY id`)
		must(t, err)
	}
	repeat(0)
	deliver(t, s)
	got := claimFar(t, s)
	if got.Run.ID != child.ID || *got.Run.ParentID != parent.Run.ID || string(got.Run.Input) != `{"n":1}` {
		t.Fatalf("child = %+v", got.Run)
	}
	must(t, finish(s, child.ID, got.Epoch, StatusSucceeded, js(`7`), nil))
	repeat(1)
	status(t, s, parent.Run.ID, StatusWaiting)
	deliver(t, s)
	if again := claimOne(t, s); again.Run.ID != parent.Run.ID {
		t.Fatalf("claimed %s, want the parent", again.Run.ID)
	}
	if d := dones(t, s, parent.Run.ID); len(d) != 1 || string(d[0].Result) != "7" || d[0].ChildRunID != child.ID {
		t.Fatalf("child_done = %+v", d)
	}
	for _, one := range s.shards {
		var left int
		must(t, one.pool.QueryRow(ctx, `SELECT count(*) FROM outbox`).Scan(&left))
		if left != 0 {
			t.Fatalf("%d messages left on shard %d", left, one.num)
		}
	}
}

func TestCancelReachesOtherShard(t *testing.T) {
	t.Parallel()
	s := newShards(t)
	parent := running(t, s)
	child, free := startFar(t, s, parent, 0, false), startFar(t, s, parent, 1, true)
	// before the children exist: the cancel must not overtake the create
	must(t, finish(s, parent.Run.ID, parent.Epoch, StatusDead, nil, js(`{"code":"x"}`)))
	wantErr(t, retry(s, parent.Run.ID), ErrInvalidState)
	deliver(t, s)
	status(t, s, free.ID, StatusQueued)
	if r := status(t, s, child.ID, StatusCancelled); r.CancelReason == nil {
		t.Fatal("the child has no cancel reason")
	}
	deliver(t, s)
	if d := dones(t, s, parent.Run.ID); len(d) != 1 || !d[0].ByParent {
		t.Fatalf("child_done = %+v", d)
	}
	must(t, retry(s, parent.Run.ID))
	// the retry starts the cancelled child again
	if again := startFar(t, s, claimOne(t, s), 0, false); again.ID == child.ID {
		t.Fatal("the retry got the cancelled child back")
	}
}

func TestOneShardDown(t *testing.T) {
	t.Parallel()
	s := newShards(t)
	gone, err := pgxpool.NewWithConfig(ctx, s.shards[1].pool.Config())
	must(t, err)
	half, err := Open(ctx, s.shards[0].pool, gone)
	must(t, err)
	parent := running(t, half)
	gone.Close()

	child := startFar(t, half, parent, 0, false) // waits in the outbox
	one, err := half.on(0)
	must(t, err)
	if _, _, err := one.Deliver(ctx, 1); err == nil {
		t.Fatal("delivered to a shard that is down")
	}
	must(t, half.Ping(ctx))
	if _, _, err := half.Heartbeat(ctx, "w", []Lease{{RunID: parent.Run.ID, Epoch: parent.Epoch}}); err != nil {
		t.Fatal(err)
	}
	must(t, finish(half, parent.Run.ID, parent.Epoch, StatusSucceeded, js(`1`), nil))
	if _, _, err := half.CreateRun(ctx, NewRun{Workflow: "wf", Queue: "far"}); err == nil {
		t.Fatal("created a run on a shard that is down")
	}
	deliver(t, s) // it is back
	if _, err := s.GetRun(ctx, child.ID); err != nil {
		t.Fatal(err)
	}
}

func TestOpenRefusesOtherDatabases(t *testing.T) {
	t.Parallel()
	s := newShards(t)
	a, b, fresh, used := s.shards[0].pool, s.shards[1].pool, newDatabase(t, 2), newDatabase(t, 2)
	create(t, New(used), NewRun{})
	for want, pools := range map[string][]*pgxpool.Pool{
		"the first database is shard 1":  {b, a},
		"only 1 databases":               {a},
		"database 2 of the list":         {a, a},
		"database 2 of the list is not":  {a, used},
		"database 3 of the list":         {a, b, b},
		"database 2 of the list is not ": {fresh, b},
	} {
		if _, err := Open(ctx, pools...); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("Open = %v, want %q", err, want)
		}
	}
	more, err := Open(ctx, a, b, fresh)
	must(t, err)
	if on, err := more.place(ctx, "new"); err != nil || on.num != 2 {
		t.Fatalf("a new queue went to shard %d (%v), want the empty one", on.num, err)
	}
}

func TestScheduleMovesWithItsQueue(t *testing.T) {
	t.Parallel()
	s := newShards(t)
	sc := Schedule{Name: "n", Cron: "* * * * *", Workflow: "wf", Queue: "default", Overlap: "skip"}
	next := func(_ string, after time.Time) (time.Time, error) { return after.Add(time.Hour), nil }
	must(t, s.SetSchedule(ctx, sc, next))
	sc.Queue = "far"
	must(t, s.SetSchedule(ctx, sc, next))
	list, err := s.ListSchedules(ctx)
	must(t, err)
	if len(list) != 1 || list[0].Queue != "far" {
		t.Fatalf("schedules = %+v", list)
	}
	// its pause moves with it
	sc.Paused = new(true)
	must(t, s.SetSchedule(ctx, sc, next))
	sc.Queue, sc.Paused = "default", nil
	must(t, s.SetSchedule(ctx, sc, next))
	list, err = s.ListSchedules(ctx)
	must(t, err)
	if len(list) != 1 || list[0].Queue != "default" || !*list[0].Paused {
		t.Fatalf("schedules = %+v", list)
	}
	must(t, s.DeleteSchedule(ctx, "n"))
	wantErr(t, s.DeleteSchedule(ctx, "n"), ErrNotFound)
}

// A server that does not know a shard yet must not tell workers "not found".
func TestUnknownShard(t *testing.T) {
	s := newShards(t)
	old := *s
	old.shards, old.placed = s.shards[:1], &sync.Map{}
	_, err := old.Claim(ctx, ClaimParams{WorkerID: "w", Queue: "far", Workflows: []string{"wf"}, Max: 1})
	if err == nil || errors.Is(err, ErrNotFound) {
		t.Fatalf("claim: %v, want an error that is not ErrNotFound", err)
	}
	_, err = old.GetRun(ctx, "s1-00000000-0000-0000-0000-000000000000")
	wantErr(t, err, ErrNotFound)
}
