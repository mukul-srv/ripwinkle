package store

import (
	"crypto/rand"
	"math"
	"strings"
	"testing"
)

// Random text, so that the index cannot compress it.
func longName() string {
	var b strings.Builder
	for b.Len() <= maxName {
		b.WriteString(rand.Text())
	}
	return b.String()
}

func TestInputLimits(t *testing.T) {
	s := newStore(t)
	long, huge := longName(), math.MaxInt32+1
	for _, n := range []NewRun{{Workflow: long}, {Workflow: "w", Queue: long}, {Workflow: "w", IdempotencyKey: long},
		{Workflow: "w", ConcurrencyKey: long}, {Workflow: "w", MaxCrashes: &huge}} {
		_, _, err := s.CreateRun(ctx, n)
		wantErr(t, err, ErrInvalid)
	}
	full := long[:maxName]
	create(t, s, NewRun{Workflow: full, Queue: full, IdempotencyKey: full, ConcurrencyKey: full})

	task := running(t, s)
	_, err := s.StartChild(ctx, task.Run.ID, task.Epoch, 0, "c", "f", NewRun{Workflow: "w", ConcurrencyKey: long})
	wantErr(t, err, ErrInvalid)
	wantErr(t, s.Signal(ctx, task.Run.ID, long, nil, ""), ErrInvalid)
	wantErr(t, s.Signal(ctx, task.Run.ID, "go", nil, long), ErrInvalid)
	_, err = s.Claim(ctx, ClaimParams{WorkerID: long, Workflows: []string{"w"}, Max: 1})
	wantErr(t, err, ErrInvalid)
	_, _, err = s.History(ctx, task.Run.ID, task.Epoch, "2147483648.0")
	wantErr(t, err, ErrInvalid)
	for _, q := range []Queue{{Name: long}, {Name: "q", MaxRunning: &huge}, {Name: "q", MaxRunningPerKey: &huge},
		{Name: "q", MaxDepth: &huge}} {
		wantErr(t, s.SetQueue(ctx, q), ErrInvalid)
	}
	for _, sc := range []Schedule{{Name: long, Workflow: "w"}, {Name: "n", Workflow: long},
		{Name: "n", Workflow: "w", Queue: long}} {
		sc.Overlap, sc.Cron = "allow", "@daily"
		wantErr(t, s.SetSchedule(ctx, sc, nil), ErrInvalid)
	}
}
