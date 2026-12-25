package store

import (
	"slices"
	"strings"
	"testing"
	"time"
)

func TestListRunsFilters(t *testing.T) {
	t.Parallel()
	for name, open := range map[string]func(*testing.T) *Store{"one_shard": newStore, "two_shards": newShards} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := open(t)
			near := create(t, s, NewRun{ConcurrencyKey: "c", IdempotencyKey: "i"})
			far := create(t, s, NewRun{Queue: "far", ConcurrencyKey: "c"})
			dead := create(t, s, NewRun{Workflow: "bad", Input: js(`"in"`)})
			task := claim(t, s, "bad", 1)[0]
			failure := js(`{"message":"\u0000` + strings.Repeat("é", 400) + `"}`)
			must(t, finish(s, dead.ID, task.Epoch, StatusDead, nil, failure))
			task = claimOne(t, s)
			add(t, s, task, 0, "signal_waiting", "approve", `{}`)
			child, err := s.StartChild(ctx, near.ID, task.Epoch, 1, "kid", "fp", NewRun{Workflow: "kid"})
			must(t, err)
			must(t, s.Suspend(ctx, near.ID, task.Epoch, nil))
			dismissed, live := true, false
			on, err := s.home(dead.ID)
			must(t, err)
			sql(t, on, `UPDATE runs SET dismissed_at = now() WHERE id = $1`, dead.ID)

			list := func(f RunFilter, want ...*Run) []*Run {
				t.Helper()
				runs, _, err := s.ListRuns(ctx, f)
				must(t, err)
				ids := func(runs []*Run) (out []string) {
					for _, r := range runs {
						out = append(out, r.ID)
					}
					slices.Sort(out)
					return out
				}
				if !slices.Equal(ids(runs), ids(want)) {
					t.Fatalf("%+v: listed %v, want %v", f, ids(runs), ids(want))
				}
				return runs
			}
			list(RunFilter{}, near, far, dead, child)
			list(RunFilter{Status: "dead,waiting"}, near, dead)
			list(RunFilter{Status: "queued"}, far, child)
			list(RunFilter{Worker: "w"}, near, dead)
			list(RunFilter{Parent: near.ID}, child)
			list(RunFilter{ConcurrencyKey: "c"}, near, far)
			list(RunFilter{ConcurrencyKey: "c", Queue: "far"}, far)
			list(RunFilter{IdempotencyKey: "i"}, near)
			list(RunFilter{WaitingFor: "approve"}, near)
			list(RunFilter{WaitingFor: "*"}, near)
			list(RunFilter{WaitingFor: "other"})
			list(RunFilter{Dismissed: &dismissed}, dead)
			list(RunFilter{Dismissed: &live}, near, far, child)
			list(RunFilter{CreatedAfter: far.CreatedAt, CreatedBefore: child.CreatedAt}, dead)
			list(RunFilter{CreatedBefore: near.CreatedAt.Add(-time.Hour)})

			r := list(RunFilter{Workflow: "bad", Summary: true}, dead)[0]
			if r.Input != nil || r.Output != nil || r.Error != nil || r.ErrorPreview == nil {
				t.Fatalf("summary = %+v", r)
			}
			if got := []rune(*r.ErrorPreview); len(got) != 300 || !strings.HasPrefix(*r.ErrorPreview, `{"message":"\u0000é`) {
				t.Fatalf("preview of %d characters: %s", len(got), *r.ErrorPreview)
			}
			r = list(RunFilter{Workflow: "bad"}, dead)[0]
			if r.Input == nil || r.Error == nil || r.ErrorPreview != nil {
				t.Fatalf("full = %+v", r)
			}
		})
	}
}
