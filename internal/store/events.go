package store

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

type Event struct {
	ID        int64           `db:"id" json:"id"`
	RunID     string          `db:"run_id" json:"run_id"`
	Epoch     int64           `db:"epoch" json:"epoch"`
	Seq       *int            `db:"seq" json:"seq"`
	Type      string          `db:"type" json:"type"`
	Name      string          `db:"name" json:"name,omitempty"`
	Data      json.RawMessage `db:"data" json:"data,omitempty"`
	FP        string          `db:"fp" json:"fp,omitempty"`
	CreatedAt time.Time       `db:"created_at" json:"created_at"`
}

const eventCols = `id, run_id, epoch, seq, type, name, data, coalesce(fp, '') AS fp, created_at`

func terminal(typ string) bool {
	switch typ {
	case "step_completed", "step_failed", "sleep_done", "signal_received", "signal_timeout", "child_done", "marker":
		return true
	}
	return false
}

// kind is step, sleep, signal, child or marker.
func kind(typ string) string {
	k, _, _ := strings.Cut(typ, "_")
	return k
}

// addEvent appends one event under the run's current epoch. The caller holds
// the run row lock (or has just inserted the run). A new terminal event is
// progress, so it clears the crash count.
func addEvent(ctx context.Context, tx pgx.Tx, r *Run, seq *int, typ, name, fp string, data any) (*Event, error) {
	var raw json.RawMessage
	if data != nil {
		b, err := json.Marshal(data)
		if err != nil {
			return nil, err
		}
		raw = b
	}
	evs, err := collect[Event](ctx, tx, `INSERT INTO events (run_id, epoch, seq, type, name, data, fp)
		VALUES ($1, $2, $3, $4, $5, $6, nullif($7, '')) RETURNING `+eventCols, r.ID, r.Epoch, seq, typ, name, raw, fp)
	if err != nil {
		return nil, err
	}
	if seq != nil {
		r.HistoryLen++
		if terminal(typ) {
			r.Crashes = 0
		}
		if _, err := tx.Exec(ctx, `UPDATE runs SET history_len = history_len + 1,
			crashes = CASE WHEN $2 THEN 0 ELSE crashes END WHERE id = $1`, r.ID, terminal(typ)); err != nil {
			return nil, err
		}
	}
	return evs[0], nil
}

// liveEvents returns the events with a position that no later reset covers,
// ordered by position. A terminal event at a position that unwind_started lists
// as open (a child result the unwinding worker never saw) is left out. A nil
// seqs means all positions.
func liveEvents(ctx context.Context, q querier, runID string, seqs []int) ([]*Event, error) {
	return collect[Event](ctx, q, `SELECT `+eventCols+` FROM events e
		WHERE run_id = $1 AND seq IS NOT NULL AND ($2::int[] IS NULL OR seq = ANY($2))
		AND NOT EXISTS (SELECT 1 FROM events r WHERE r.run_id = e.run_id AND r.type = 'reset' AND r.id > e.id
			AND ((r.data->>'from_seq')::int <= e.seq
				OR e.seq IN (SELECT x::int FROM json_array_elements_text(r.data->'seqs') x)))
		AND NOT (e.type = 'child_done' AND EXISTS (SELECT 1 FROM events u
			WHERE u.run_id = e.run_id AND u.type = 'unwind_started'
			AND e.seq IN (SELECT x::int FROM json_array_elements_text(u.data->'open') x)))
		ORDER BY seq, id`, runID, seqs)
}

// liveHistory is liveEvents plus unwind_started, last.
func liveHistory(ctx context.Context, q querier, runID string) ([]*Event, error) {
	evs, err := liveEvents(ctx, q, runID, nil)
	if err != nil {
		return nil, err
	}
	unwind, err := collect[Event](ctx, q, `SELECT `+eventCols+` FROM events
		WHERE run_id = $1 AND type = 'unwind_started'`, runID)
	return append(evs, unwind...), err
}

// Events returns every event of a run with id > after, oldest first.
func (s *Store) Events(ctx context.Context, runID string, after int64) ([]*Event, error) {
	if _, err := s.GetRun(ctx, runID); err != nil {
		return nil, err
	}
	return collect[Event](ctx, s.pool,
		`SELECT `+eventCols+` FROM events WHERE run_id = $1 AND id > $2 ORDER BY id`, runID, after)
}

func (s *Store) LiveHistory(ctx context.Context, runID string) ([]*Event, error) {
	if _, err := s.GetRun(ctx, runID); err != nil {
		return nil, err
	}
	return liveHistory(ctx, s.pool, runID)
}

// wait is an open sleep or signal position: started, with no terminal event.
type wait struct {
	seq   int
	kind  string
	name  string
	fp    string
	until *time.Time // wake_at or timeout_at
}

// openWaits leaves out the positions below an unwind: they are never completed.
func openWaits(ctx context.Context, tx pgx.Tx, r *Run) ([]wait, error) {
	evs, err := liveEvents(ctx, tx, r.ID, nil)
	if err != nil {
		return nil, err
	}
	done := map[int]bool{}
	for _, e := range evs {
		if terminal(e.Type) {
			done[*e.Seq] = true
		}
	}
	var out []wait
	for _, e := range evs {
		if done[*e.Seq] || (e.Type != "sleep_started" && e.Type != "signal_waiting") ||
			(r.UnwindAt != nil && *e.Seq < *r.UnwindAt) {
			continue
		}
		// a map, not a struct, whose fields would also match "WAKE_AT", which
		// AppendEvents does not check: an error here fails the whole claim
		var data map[string]json.RawMessage
		if err := json.Unmarshal(e.Data, &data); err != nil {
			return nil, err
		}
		until, err := eventTime(data, relative[e.Type][1])
		if err != nil {
			return nil, err
		}
		out = append(out, wait{seq: *e.Seq, kind: kind(e.Type), name: e.Name, fp: e.FP, until: until})
	}
	return out, nil
}
