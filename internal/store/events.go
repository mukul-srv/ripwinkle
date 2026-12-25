package store

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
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
	Omitted   []string        `db:"-" json:"omitted,omitempty"` // by Summarize
}

// summaryValue is the largest value of the data that a summary keeps.
const summaryValue = 1 << 10

// Summarize drops every top-level value of the data over 1 KiB and names it in
// Omitted.
func (e *Event) Summarize() error {
	if len(e.Data) <= summaryValue {
		return nil
	}
	var data map[string]json.RawMessage
	if err := json.Unmarshal(e.Data, &data); err != nil {
		return err
	}
	for k, v := range data {
		if len(v) > summaryValue {
			e.Omitted = append(e.Omitted, k)
			delete(data, k)
		}
	}
	if e.Omitted == nil {
		return nil
	}
	slices.Sort(e.Omitted)
	var err error
	e.Data, err = json.Marshal(data)
	return err
}

const eventCols = `id, run_id, epoch, seq, type, name, data, coalesce(fp, '') AS fp, created_at`

func terminal(typ string) bool {
	switch typ {
	case "step_completed", "step_failed", "sleep_done", "signal_received", "signal_timeout", "child_done", "marker", "http_done":
		return true
	}
	return false
}

// kind is step, sleep, signal, child, marker or http.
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
		size := len(raw) + len(name) + len(fp)
		r.HistoryLen++
		r.HistoryBytes += size
		if terminal(typ) {
			r.Crashes = 0
		}
		if _, err := tx.Exec(ctx, `UPDATE runs SET history_len = history_len + 1,
			history_bytes = history_bytes + $3, crashes = CASE WHEN $2 THEN 0 ELSE crashes END WHERE id = $1`,
			r.ID, terminal(typ), size); err != nil {
			return nil, err
		}
	}
	return evs[0], nil
}

// liveEvents returns the events with a position that no later reset covers,
// ordered by position. A terminal event at a position that unwind_started lists
// as open (a result the unwinding worker never saw) is left out. A nil
// seqs means all positions.
func liveEvents(ctx context.Context, q querier, runID string, seqs []int) ([]*Event, error) {
	return collect[Event](ctx, q, `SELECT `+eventCols+` FROM events e
		WHERE run_id = $1 AND seq IS NOT NULL AND ($2::int[] IS NULL OR seq = ANY($2))
		AND `+live+` ORDER BY seq, id`, runID, seqs)
}

// live is true for an event e with a position that is part of the live history.
const live = `NOT EXISTS (SELECT 1 FROM events r WHERE r.run_id = e.run_id AND r.type = 'reset' AND r.id > e.id
			AND ((r.data->>'from_seq')::int <= e.seq
				OR e.seq IN (SELECT x::int FROM json_array_elements_text(r.data->'seqs') x)))
		AND NOT (e.type IN ('child_done','http_done') AND EXISTS (SELECT 1 FROM events u
			WHERE u.run_id = e.run_id AND u.type = 'unwind_started'
			AND e.seq IN (SELECT x::int FROM json_array_elements_text(u.data->'open') x)))`

// historyStart is the cursor of the first page.
const historyStart = "-1.0"

// historyPage returns live events after a cursor, by position, up to budget
// bytes but at least one, and the cursor of the rest ("" if there is none).
// unwind_started comes with the first page.
func historyPage(ctx context.Context, q querier, runID, cursor string, budget int) ([]*Event, string, error) {
	var id int64
	a, b, _ := strings.Cut(cursor, ".")
	seq, err1 := strconv.ParseInt(a, 10, 32)
	id, err2 := strconv.ParseInt(b, 10, 64)
	if err1 != nil || err2 != nil {
		return nil, "", fmt.Errorf("%w: cursor", ErrInvalid)
	}
	type row struct {
		Event
		Remaining int `db:"remaining"`
	}
	rows, err := collect[row](ctx, q, `SELECT `+eventCols+`, remaining FROM (
			SELECT e.*, count(*) OVER () AS remaining, row_number() OVER w AS n,
				sum(octet_length(name) + coalesce(octet_length(fp), 0) + coalesce(octet_length(data::text), 0)) OVER w AS total
			FROM events e WHERE run_id = $1 AND seq IS NOT NULL AND (seq, id) > ($2::int, $3::bigint) AND `+live+`
			WINDOW w AS (ORDER BY seq, id)) page
		WHERE n = 1 OR total <= $4 ORDER BY seq, id`, runID, seq, id, budget)
	if err != nil {
		return nil, "", err
	}
	evs, next := []*Event{}, ""
	for _, r := range rows {
		evs = append(evs, &r.Event)
	}
	if n := len(rows); n > 0 && n < rows[0].Remaining {
		next = fmt.Sprintf("%d.%d", *rows[n-1].Seq, rows[n-1].ID)
	}
	if cursor == historyStart {
		unwind, err := unwindEvents(ctx, q, runID)
		if err != nil {
			return nil, "", err
		}
		evs = append(evs, unwind...)
	}
	return evs, next, nil
}

func unwindEvents(ctx context.Context, q querier, runID string) ([]*Event, error) {
	return collect[Event](ctx, q, `SELECT `+eventCols+` FROM events
		WHERE run_id = $1 AND type = 'unwind_started'`, runID)
}

// History returns one more page of the live history of a claimed run.
func (s *Store) History(ctx context.Context, runID string, epoch int64, cursor string) (evs []*Event, next string, err error) {
	if cursor == "" {
		cursor = historyStart
	}
	err = s.leased(ctx, runID, epoch, false, func(tx pgx.Tx, r *Run) error {
		evs, next, err = historyPage(ctx, tx, runID, cursor, ClaimPage)
		return err
	})
	return evs, next, err
}

// liveHistory is liveEvents plus unwind_started, last.
func liveHistory(ctx context.Context, q querier, runID string) ([]*Event, error) {
	evs, err := liveEvents(ctx, q, runID, nil)
	if err != nil {
		return nil, err
	}
	unwind, err := unwindEvents(ctx, q, runID)
	return append(evs, unwind...), err
}

// Events returns the events of a run with id > after, oldest first: at most
// limit of them, or all if it is 0.
func (s *Store) Events(ctx context.Context, runID string, after int64, limit int) ([]*Event, error) {
	if limit < 0 {
		return nil, fmt.Errorf("%w: limit", ErrInvalid)
	}
	s, err := s.home(runID)
	if err != nil {
		return nil, err
	}
	if _, err := s.GetRun(ctx, runID); err != nil {
		return nil, err
	}
	return collect[Event](ctx, s.pool,
		`SELECT `+eventCols+` FROM events WHERE run_id = $1 AND id > $2 ORDER BY id LIMIT nullif($3::bigint, 0)`,
		runID, after, limit)
}

func (s *Store) LiveHistory(ctx context.Context, runID string) ([]*Event, error) {
	s, err := s.home(runID)
	if err != nil {
		return nil, err
	}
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
