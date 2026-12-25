package main

import (
	"context"
	"errors"
	"testing"

	"github.com/mukul-srv/ripwinkle/internal/enginetest"
	ripwinkle "github.com/mukul-srv/ripwinkle/sdk"
)

// Whatever call the worker dies at, an order is either complete, with every
// effect once, or without a trace.
func TestOrder(t *testing.T) {
	for _, test := range []struct {
		name, address string
		cancel        bool
		want          string // status without a cancel
	}{
		{"shipped", "1 Main St", false, "succeeded"},
		{"cannot ship", "", false, "dead"},
		{"cancelled", "1 Main St", true, "succeeded"},
		{"cannot ship, cancelled", "", true, "dead"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			e := enginetest.New(t)
			if _, err := e.Pool.Exec(t.Context(), Schema); err != nil {
				t.Fatal(err)
			}
			stock := 100
			ended := map[string]int{}
			check := func(run *ripwinkle.Run) {
				ended[run.Status]++
				var left, charges, refunded, shipments, recalled int
				if err := e.Pool.QueryRow(t.Context(), `SELECT (SELECT quantity FROM stock WHERE item = 'lamp'),
					(SELECT count(*) FROM charges WHERE order_id = $1), (SELECT count(*) FROM charges WHERE order_id = $1 AND refunded),
					(SELECT count(*) FROM shipments WHERE order_id = $1), (SELECT count(*) FROM shipments WHERE order_id = $1 AND recalled)`,
					run.ID).Scan(&left, &charges, &refunded, &shipments, &recalled); err != nil {
					t.Fatal(err)
				}
				complete := left == stock-2 && charges == 1 && refunded == 0 && shipments == 1 && recalled == 0
				undone := left == stock && charges <= 1 && refunded == charges && shipments <= 1 && recalled == shipments
				if run.Status == "succeeded" && !complete || run.Status != "succeeded" && !undone {
					t.Errorf("%s with stock %d of %d, %d charges, %d refunded, %d shipments, %d recalled",
						run.Status, left, stock, charges, refunded, shipments, recalled)
				}
				stock = left
				if left < 10 { // enough for the next run
					if _, err := e.Pool.Exec(t.Context(), `UPDATE stock SET quantity = 100`); err != nil {
						t.Fatal(err)
					}
					stock = 100
				}
			}
			ripwinkle.Torture(t, ripwinkle.NewClient(e.URL, ""), shop{e.Pool}.order, Order{"lamp", 2, test.address},
				ripwinkle.TortureOptions{Cancel: test.cancel, Ended: check})
			if ended[test.want] == 0 || (ended["cancelled"] > 0) != test.cancel {
				t.Errorf("runs ended %v", ended)
			}
			t.Log(ended)
		})
	}
}

// A charge or parcel that was on its way when the worker died can arrive after
// the order was undone.
func TestLateEffects(t *testing.T) {
	e := enginetest.New(t)
	if _, err := e.Pool.Exec(t.Context(), Schema); err != nil {
		t.Fatal(err)
	}
	s := shop{e.Pool}
	var charge, ship context.Context
	client := ripwinkle.NewClient(e.URL, "")
	w := ripwinkle.NewWorker(client, ripwinkle.WorkerOptions{})
	ripwinkle.Register(w, "late", func(c *ripwinkle.Context, _ string) (none, error) {
		lost := func(late *context.Context) func(context.Context, string) (none, error) {
			return func(ctx context.Context, _ string) (none, error) {
				*late = context.WithoutCancel(ctx)
				return none{}, ripwinkle.Permanent(ripwinkle.ErrOutcomeUnknown)
			}
		}
		_, _ = ripwinkle.Step(c, "charge", "", lost(&charge), ripwinkle.WithCompensation(s.refund(c.RunID())))
		return ripwinkle.Step(c, "ship", "", lost(&ship), ripwinkle.WithCompensation(s.recall(c.RunID())))
	})
	running, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- w.Run(running) }()
	run, err := client.Start(t.Context(), "late", "", ripwinkle.StartOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Result(t.Context(), run.ID, nil); !errors.Is(err, ripwinkle.ErrOutcomeUnknown) {
		t.Errorf("error %v", err)
	}
	stop()
	if err := <-done; err != nil {
		t.Error(err)
	}
	if _, err := s.charge(charge, payment{run.ID, 100}); err != nil {
		t.Error(err)
	}
	if _, err := s.ship(ship, parcel{run.ID, "1 Main St"}); err != nil {
		t.Error(err)
	}
	var left int
	if err := e.Pool.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM charges WHERE NOT refunded)
		+ (SELECT count(*) FROM shipments WHERE NOT recalled)`).Scan(&left); err != nil || left != 0 {
		t.Errorf("%d late effects stay, %v", left, err)
	}
}
