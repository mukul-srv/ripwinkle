package store

import (
	"strings"
	"testing"
)

func TestOpenPositionsCanFinishBeyondByteThreshold(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	task := running(t, s)
	for seq := range 8 {
		add(t, s, task, seq, "step_intent", "job", `{}`)
	}
	sql(t, s, `UPDATE runs SET history_bytes = $2 WHERE id = $1`, task.Run.ID, MaxHistoryBytes-32)
	for seq := range 8 {
		add(t, s, task, seq, "step_completed", "job", `{"result":"`+strings.Repeat("x", 4096)+`"}`)
	}
	r := get(t, s, task.Run.ID)
	if !r.NearLimit || r.HistoryBytes <= MaxHistoryBytes {
		t.Fatal(r.HistoryBytes)
	}
	_, err := appendEv(s, task, 8, "step_intent", "next", `{}`)
	wantErr(t, err, ErrHistoryFull)
}

func TestHistoryBytesLimitAndPaging(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	task := running(t, s)
	id := task.Run.ID
	big := `{"result":"` + strings.Repeat("x", MaxPayload-100) + `"}`
	for seq := range 5 {
		add(t, s, task, seq, "step_completed", "a", big)
	}
	equal(t, get(t, s, id).NearLimit, false)
	sql(t, s, `UPDATE runs SET history_bytes = $2 WHERE id = $1`, id, MaxHistoryBytes-1000)
	equal(t, get(t, s, id).NearLimit, true)
	_, err := appendEv(s, task, 5, "step_completed", "a", big)
	wantErr(t, err, ErrHistoryFull)

	task = reclaim(t, s, task)
	got := task.Events
	if task.Next == "" || len(got) != 4 {
		t.Fatalf("first page: %d events, next %q", len(got), task.Next)
	}
	rest, next, err := s.History(ctx, id, task.Epoch, task.Next)
	must(t, err)
	equal(t, next, "")
	equal(t, summary(append(got, rest...)), history(t, s, id))
	_, _, err = s.History(ctx, id, task.Epoch-1, "")
	wantErr(t, err, ErrStaleLease)
}

func TestPruneContinuedKeepsRows(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	task := running(t, s)
	first := task.Run.ID
	add(t, s, task, 0, "step_completed", "a", `{"result":1}`)
	_, err := s.Finish(ctx, first, task.Epoch, Result{Status: StatusContinued})
	must(t, err)
	n, err := s.PruneContinued(ctx)
	must(t, err)
	equal(t, n, 0) // too recent
	sql(t, s, `UPDATE runs SET finished_at = now() - interval '31 days' WHERE id = $1`, first)
	for _, want := range []int{1, 0} {
		n, err = s.PruneContinued(ctx)
		must(t, err)
		equal(t, n, want)
	}
	equal(t, get(t, s, first).EventsPruned, true)
	evs, err := s.Events(ctx, first, 0, 0)
	must(t, err)
	equal(t, len(evs), 0)
	_, err = s.Fork(ctx, first, 1, nil)
	wantErr(t, err, ErrInvalidState)
	must(t, s.Signal(ctx, first, "go", nil, "")) // still follows the chain
}
