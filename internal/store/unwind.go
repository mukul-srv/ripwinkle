package store

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5"
)

// The functions here expect the caller to hold the run's lock and, where the
// run may end, its parent's.

func noHistory(ctx context.Context, tx pgx.Tx, r *Run) (bool, error) {
	evs, err := liveEvents(ctx, tx, r.ID, nil)
	return len(evs) == 0, err
}

// endRequested ends a run the way its cancel reason says.
func endRequested(ctx context.Context, tx pgx.Tx, r *Run) error {
	if *r.CancelReason == reasonDeadline {
		return end(ctx, tx, r, StatusDead, nil, json.RawMessage(`{"code":"deadline"}`))
	}
	return end(ctx, tx, r, StatusCancelled, nil, nil)
}

// requestCancel marks an unfinished run for a cancel or deadline, and its
// children with it. A queued or waiting run without history ends at once; with
// history it is woken to unwind. A blocked run keeps the mark until a retry.
func requestCancel(ctx context.Context, tx pgx.Tx, r *Run, reason string) error {
	if r.CancelReason != nil || r.UnwindAt != nil {
		return nil // already on its way
	}
	if _, err := tx.Exec(ctx, `UPDATE runs SET cancel_reason = $2,
		run_at = CASE WHEN status IN ('queued','waiting') THEN least(run_at, clock_timestamp()) ELSE run_at END
		WHERE id = $1`, r.ID, reason); err != nil {
		return err
	}
	r.CancelReason = &reason
	if _, err := addEvent(ctx, tx, r, nil, "cancel_requested", "", "", map[string]string{"reason": reason}); err != nil {
		return err
	}
	if r.Status == StatusQueued || r.Status == StatusWaiting {
		if empty, err := noHistory(ctx, tx, r); err != nil || empty {
			if err != nil {
				return err
			}
			return endRequested(ctx, tx, r)
		}
	}
	return cascade(ctx, tx, r.ID)
}

// cascade cancels the unfinished children that are not detached.
func cascade(ctx context.Context, tx pgx.Tx, parentID string) error {
	rows, err := tx.Query(ctx, `SELECT id FROM runs WHERE parent_id = $1 AND NOT detached AND `+unfinished+`
		ORDER BY num`, parentID)
	if err != nil {
		return err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, id := range ids {
		child, err := lockRun(ctx, tx, id)
		if err != nil {
			return err
		}
		switch child.Status {
		case StatusQueued, StatusRunning, StatusWaiting, StatusBlocked:
			if err := requestCancel(ctx, tx, child, reasonCancel); err != nil {
				return err
			}
		}
	}
	return nil
}

// startUnwind writes unwind_started once and returns it. open lists the
// positions below at_seq that the unwinding worker has no result for: a child
// result written during its claim does not count, so that every later replay
// raises Cancelled where the first one did.
func startUnwind(ctx context.Context, tx pgx.Tx, r *Run) (*Event, error) {
	if r.UnwindAt != nil {
		evs, err := collect[Event](ctx, tx, `SELECT `+eventCols+` FROM events
			WHERE run_id = $1 AND type = 'unwind_started'`, r.ID)
		if err != nil {
			return nil, err
		}
		return evs[0], nil
	}
	evs, err := liveEvents(ctx, tx, r.ID, nil)
	if err != nil {
		return nil, err
	}
	var claimed int64
	if err := tx.QueryRow(ctx, `SELECT id FROM events WHERE run_id = $1 AND epoch = $2 AND type = 'run_claimed'`,
		r.ID, r.Epoch).Scan(&claimed); err != nil {
		return nil, err
	}
	atSeq := 0
	done := map[int]bool{}
	for _, e := range evs {
		atSeq = max(atSeq, *e.Seq+1)
		if terminal(e.Type) && !(e.Type == "child_done" && e.ID > claimed) {
			done[*e.Seq] = true
		}
	}
	open := []int{}
	for _, e := range evs { // ordered by position
		if !done[*e.Seq] && (len(open) == 0 || open[len(open)-1] != *e.Seq) {
			open = append(open, *e.Seq)
		}
	}
	reason := "error"
	if r.CancelReason != nil {
		reason = *r.CancelReason
	}
	if _, err := tx.Exec(ctx, `UPDATE runs SET unwind_at = $2 WHERE id = $1`, r.ID, atSeq); err != nil {
		return nil, err
	}
	r.UnwindAt = &atSeq
	return addEvent(ctx, tx, r, nil, "unwind_started", "", "",
		map[string]any{"reason": reason, "at_seq": atSeq, "open": open})
}

// requeue puts a locked running run back in its queue.
func requeue(ctx context.Context, tx pgx.Tx, r *Run) error {
	pending := r.CancelReason != nil && r.UnwindAt == nil
	if pending {
		if empty, err := noHistory(ctx, tx, r); err != nil || empty {
			if err != nil {
				return err
			}
			return endRequested(ctx, tx, r)
		}
	}
	_, err := tx.Exec(ctx, `UPDATE runs SET status = 'queued', lease_until = NULL,
		run_at = CASE WHEN $2 THEN least(run_at, clock_timestamp()) ELSE run_at END WHERE id = $1`, r.ID, pending)
	return err
}
