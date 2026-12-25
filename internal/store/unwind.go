package store

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"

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
// byParent says that the parent caused it; see cascaded.
func requestCancel(ctx context.Context, tx pgx.Tx, r *Run, reason string, byParent bool) error {
	if r.CancelReason != nil || r.UnwindAt != nil {
		return nil // already on its way
	}
	// a waiting run is woken to unwind, so no signal wait of it will complete
	if _, err := tx.Exec(ctx, `UPDATE runs SET cancel_reason = $2, waiting_for = NULL,
		run_at = CASE WHEN status IN ('queued','waiting') THEN least(run_at, clock_timestamp()) ELSE run_at END
		WHERE id = $1`, r.ID, reason); err != nil {
		return err
	}
	r.CancelReason = &reason
	data := map[string]any{"reason": reason}
	if byParent {
		data["by_parent"] = true
	}
	if _, err := addEvent(ctx, tx, r, nil, "cancel_requested", "", "", data); err != nil {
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
			if err := requestCancel(ctx, tx, child, reasonCancel, true); err != nil {
				return err
			}
		}
	}
	far, err := farChildren(ctx, tx, parentID, false)
	if err != nil {
		return err
	}
	for _, id := range far {
		if err := send(ctx, tx, shardOf(id), parentID, msgCancel, message{Child: id, Parent: parentID}); err != nil {
			return err
		}
	}
	return nil
}

// cancelledByParent reports whether the newest run of a chain was cancelled
// because of its parent and not by a request of its own.
func cancelledByParent(ctx context.Context, tx pgx.Tx, chainID string) (yes bool, err error) {
	err = tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM runs r JOIN events e ON e.run_id = r.id
		WHERE (r.id = $1 OR r.first_id = $1) AND r.status <> 'continued'
		AND e.type = 'cancel_requested' AND e.data->>'by_parent' = 'true')`, chainID).Scan(&yes)
	return yes, err
}

// cascaded returns the positions whose child the run itself cancelled, whether
// it has ended yet or not. A child that succeeded all the same is left out.
func cascaded(ctx context.Context, tx pgx.Tx, evs []*Event) (seqs []int, err error) {
	open := map[int]string{}
	for _, e := range evs { // by position, then in write order
		var d childData
		if kind(e.Type) != "child" {
			continue
		}
		if err := json.Unmarshal(e.Data, &d); err != nil {
			return nil, err
		}
		if e.Type == "child_started" {
			open[*e.Seq] = d.ChildRunID
			continue
		}
		delete(open, *e.Seq)
		if d.ByParent && d.Status != StatusSucceeded {
			seqs = append(seqs, *e.Seq)
		}
	}
	for seq, id := range open {
		yes, err := cancelledByParent(ctx, tx, id)
		if err != nil {
			return nil, err
		}
		if yes {
			seqs = append(seqs, seq)
		}
	}
	return seqs, nil
}

// startUnwind writes unwind_started once and returns it. open lists the
// positions below at_seq that the unwinding worker has no result for. A child or
// gateway result written during its claim counts only if the worker names the
// position in seen, so that every later replay raises Cancelled where the first
// one did.
func startUnwind(ctx context.Context, tx pgx.Tx, r *Run, seen []int) (*Event, error) {
	if r.UnwindAt != nil {
		evs, err := collect[Event](ctx, tx, `SELECT `+eventCols+` FROM events
			WHERE run_id = $1 AND type = 'unwind_started'`, r.ID)
		if err != nil {
			return nil, err
		}
		return evs[0], nil
	}
	busy, err := inFlight(ctx, tx, r.ID)
	if err != nil {
		return nil, err
	}
	if busy {
		return nil, fmt.Errorf("%w: an HTTP call is in flight; suspend until it ends", ErrInvalidState)
	}
	// the others are never sent
	if _, err := tx.Exec(ctx, `DELETE FROM http_calls WHERE run_id = $1`, r.ID); err != nil {
		return nil, err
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
	done, finished := map[int]bool{}, map[int]bool{}
	for i, e := range evs { // by position, then in write order
		atSeq = max(atSeq, *e.Seq+1)
		if !terminal(e.Type) {
			continue
		}
		finished[*e.Seq] = true
		// the http_done right after an http_unknown is the worker's own answer
		answer := i > 0 && *evs[i-1].Seq == *e.Seq && evs[i-1].Type == "http_unknown"
		late := e.ID > claimed && (e.Type == "child_done" || e.Type == "http_done" && !answer)
		if !late || slices.Contains(seen, *e.Seq) {
			done[*e.Seq] = true
		}
	}
	for _, seq := range seen {
		if !finished[seq] {
			return nil, fmt.Errorf("%w: seen: position %d has no result", ErrInvalid, seq)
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
