package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// A parent and a child on different shards share no transaction. What one tells
// the other goes into the outbox of its own shard, in the transaction that
// decided it, and Deliver carries it over. A message can arrive twice, so every
// receiver ignores what it has already done.

const (
	msgCreate = "create" // to the shard of the child: insert it
	msgCancel = "cancel" // to the shard of the child: its parent cancels it
	msgDone   = "done"   // to the shard of the parent: the child ended

	deliverBatch = 100
	deliverTime  = 5 * time.Second
)

type message struct {
	Child  string     `json:"child"` // the first run of its chain
	Parent string     `json:"parent"`
	Seq    int        `json:"seq,omitempty"`
	Run    *NewRun    `json:"run,omitempty"`
	Done   *childData `json:"done,omitempty"`
}

// send queues a message from a run whose lock the caller holds.
func send(ctx context.Context, tx pgx.Tx, to int, from, kind string, m message) error {
	data, err := json.Marshal(m)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO outbox (shard, run_id, kind, data) VALUES ($1, $2, $3, $4)`,
		to, from, kind, data)
	return err
}

// farChildren returns the children on other shards that have not reported their
// end, except detached ones. live leaves out those that a reset covers.
func farChildren(ctx context.Context, tx pgx.Tx, parentID string, onlyLive bool) (ids []string, err error) {
	cond := ""
	if onlyLive {
		cond = " AND " + live
	}
	rows, err := tx.Query(ctx, `SELECT e.data->>'child_run_id' FROM events e
		WHERE run_id = $1 AND type = 'child_started' AND e.data->>'detached' IS DISTINCT FROM 'true'
		AND NOT EXISTS (SELECT 1 FROM events d WHERE d.run_id = e.run_id AND d.seq = e.seq
			AND d.type = 'child_done' AND d.id > e.id)`+cond+` ORDER BY id`, parentID)
	if err != nil {
		return nil, err
	}
	all, err := pgx.CollectRows(rows, pgx.RowTo[string])
	for _, id := range all {
		if shardOf(id) != shardOf(parentID) {
			ids = append(ids, id)
		}
	}
	return ids, err
}

type outboxRow struct {
	ID    int64           `db:"id"`
	RunID string          `db:"run_id"`
	Kind  string          `db:"kind"`
	Data  json.RawMessage `db:"data"`
}

// Deliver carries one batch of messages from this shard to another and returns
// the runs that they reached, and whether more may be waiting. The messages of
// one run arrive in the order it sent them. err can come with deliveries that
// did succeed.
func (s *Store) Deliver(ctx context.Context, to int) (reached []string, more bool, err error) {
	target, err := s.on(to)
	if err != nil {
		return nil, false, err
	}
	var failed error
	err = s.tx(ctx, func(tx pgx.Tx) error {
		// Another server's batch makes this wait, and its messages are gone after
		// that. Senders only insert, so no run waits for these locks.
		rows, err := collect[outboxRow](ctx, tx, `SELECT id, run_id, kind, data FROM outbox
			WHERE shard = $1 ORDER BY id LIMIT $2 FOR UPDATE`, to, deliverBatch)
		if err != nil || len(rows) == 0 {
			return err
		}
		c, cancel := context.WithTimeout(ctx, deliverTime) // leaves time to delete what arrived
		defer cancel()
		sent, stuck := []int64{}, map[string]bool{}
		for _, row := range rows {
			if stuck[row.RunID] {
				continue
			}
			id, err := target.receive(c, row)
			if err != nil {
				stuck[row.RunID] = true
				failed = fmt.Errorf("deliver %s from run %s to shard %d: %w", row.Kind, row.RunID, to, err)
				if c.Err() != nil {
					break
				}
				continue
			}
			sent, reached = append(sent, row.ID), append(reached, id)
		}
		more = len(rows) == deliverBatch && failed == nil
		_, err = tx.Exec(ctx, `DELETE FROM outbox WHERE id = ANY($1)`, sent)
		return err
	})
	return reached, more, errors.Join(failed, err)
}

// receive applies a message on this shard and returns the run it is for.
func (s *Store) receive(ctx context.Context, row *outboxRow) (string, error) {
	var m message
	if err := json.Unmarshal(row.Data, &m); err != nil {
		return "", err
	}
	switch row.Kind {
	case msgCreate:
		// shortcut: a message that arrives again after Retention would start a
		// pruned child again, which needs the sender's shard to be unreachable
		// that long (at least 1 h); keep received IDs if that happens
		return m.Child, s.tx(ctx, func(tx pgx.Tx) error {
			if _, err := getRun(ctx, tx, m.Child, ""); !errors.Is(err, ErrNotFound) {
				return err
			}
			m.Run.id = m.Child
			_, _, err := insertRun(ctx, tx, *m.Run, &m.Parent, &m.Seq)
			return err
		})
	case msgCancel:
		err := s.onHead(ctx, m.Child, true, func(tx pgx.Tx, r *Run) error {
			switch r.Status {
			case StatusQueued, StatusRunning, StatusWaiting, StatusBlocked:
				return requestCancel(ctx, tx, r, reasonCancel, true)
			}
			return nil
		})
		if errors.Is(err, ErrNotFound) { // ended and pruned
			err = nil
		}
		return m.Child, err
	case msgDone:
		return m.Parent, s.tx(ctx, func(tx pgx.Tx) error {
			return recordDone(ctx, tx, m.Parent, m.Seq, m.Child, *m.Done)
		})
	}
	return "", fmt.Errorf("unknown message %q", row.Kind)
}
