package store

import (
	"testing"
	"time"
)

func TestSchedulePause(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	next := func(_ string, after time.Time) (time.Time, error) { return after.Add(time.Hour), nil }
	set := func(cron string, paused *bool) Schedule {
		t.Helper()
		must(t, s.SetSchedule(ctx, Schedule{Name: "n", Cron: cron, Workflow: "wf", Overlap: "allow", Paused: paused}, next))
		list, err := s.ListSchedules(ctx)
		must(t, err)
		return *list[0]
	}
	due := func() { sql(t, s, `UPDATE schedules SET next_at = now() - interval '1 day'`) }
	fire := func(want int) {
		t.Helper()
		runs, err := s.FireSchedules(ctx, next)
		must(t, err)
		equal(t, len(runs), want)
	}

	equal(t, *set("a", nil).Paused, false)
	equal(t, *set("a", new(true)).Paused, true)
	due()
	fire(0)
	before := set("a", nil) // a deploy script writes its schedule again
	equal(t, *before.Paused, true)
	fire(0)

	// a resume starts from now: the missed times give no run
	resumed := set("a", new(false))
	equal(t, *resumed.Paused, false)
	if !resumed.NextAt.After(before.NextAt.Add(23 * time.Hour)) {
		t.Fatalf("next_at = %v, was %v", resumed.NextAt, before.NextAt)
	}
	fire(0)

	// without a pause before it, paused false keeps the next time
	due()
	set("a", new(false))
	fire(1)

	// a new expression does not resume
	set("a", new(true))
	equal(t, *set("b", nil).Paused, true)
	due()
	fire(0)
}
