package main

import (
	"testing"

	"github.com/mukul-srv/stepwell/internal/enginetest"
	stepwell "github.com/mukul-srv/stepwell/sdk"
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
			check := func(run *stepwell.Run) {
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
			stepwell.Torture(t, stepwell.NewClient(e.URL, ""), shop{e.Pool}.order, Order{"lamp", 2, test.address},
				stepwell.TortureOptions{Cancel: test.cancel, Ended: check})
			if ended[test.want] == 0 || (ended["cancelled"] > 0) != test.cancel {
				t.Errorf("runs ended %v", ended)
			}
			t.Log(ended)
		})
	}
}
