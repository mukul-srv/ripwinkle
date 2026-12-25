package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// Modes say what happens to a call whose outcome is unknown.
const (
	ModeAtMostOnce = "at_most_once" // it fails, and a person decides
	ModeKey        = "key"          // it is sent again with the same idempotency key
	ModeCheck      = "check"        // the worker finds out whether it happened
)

// Outcomes of a call.
const (
	Answered = "answered"
	NotSent  = "not_sent" // it provably did not happen
	Unknown  = "unknown"
	checked  = "checked" // the worker's Check found that it happened

	codeUnknown = "outcome_unknown"
)

// States of a row of http_calls, which exists while the call has no result.
const (
	callPending = "pending"
	callClaimed = "claimed" // no byte was sent
	callSending = "sending" // http_sending is committed: bytes may have been sent
	callUnknown = "unknown" // the worker has to check
)

const (
	defaultCallTimeout  = 30 * time.Second
	maxCallTimeout      = time.Hour
	defaultCallAttempts = 5
	maxCallAttempts     = 100
)

// HTTPRequest is the data of http_requested.
type HTTPRequest struct {
	Method           string            `json:"method"`
	URL              string            `json:"url"`
	Headers          map[string]string `json:"headers"`
	Body             string            `json:"body"`
	BodyBase64       []byte            `json:"body_base64"`
	Mode             string            `json:"mode"`
	Key              string            `json:"key"`
	KeyHeader        string            `json:"key_header"`
	TimeoutMS        int64             `json:"timeout_ms"`
	MaxAttempts      int               `json:"max_attempts"`
	MaxResponseBytes int               `json:"max_response_bytes"`
	Undo             bool              `json:"undo"`
	// After is the ID of the http_unknown event whose check said that the call
	// did not happen.
	After int64 `json:"after"`
}

var (
	methodRE = regexp.MustCompile(`^[A-Z]{1,20}$`)
	headerRE = regexp.MustCompile("^[A-Za-z0-9!#$%&'*+.^_`|~-]+$")
	// headers that belong to the connection, which the gateway controls
	connectionHeaders = map[string]bool{"host": true, "connection": true, "content-length": true, "expect": true,
		"keep-alive": true, "proxy-authorization": true, "proxy-connection": true, "te": true, "trailer": true,
		"transfer-encoding": true, "upgrade": true}
)

// ValidHeaderValue reports whether the HTTP client will send v. It refuses the
// rest only after the call is on record as begun.
func ValidHeaderValue(v string) bool {
	return !strings.ContainsFunc(v, func(r rune) bool { return r < ' ' && r != '\t' || r == 0x7f })
}

// ParseHTTPRequest checks the data of http_requested and fills in the defaults.
func ParseHTTPRequest(data json.RawMessage) (q HTTPRequest, err error) {
	invalid := func(what string) (HTTPRequest, error) {
		return HTTPRequest{}, fmt.Errorf("%w: http_requested: %s", ErrInvalid, what)
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields() // a misspelt mode must not become the default one
	if err := d.Decode(&q); err != nil {
		return invalid(err.Error())
	}
	if !methodRE.MatchString(q.Method) || q.Method == "CONNECT" {
		return invalid("method")
	}
	u, err := url.Parse(q.URL)
	if err != nil || u.Scheme != "http" && u.Scheme != "https" || u.Hostname() == "" || u.User != nil ||
		strings.ContainsAny(u.Host, "{}") {
		return invalid("url") // not the error, which quotes it
	}
	if q.Body != "" && q.BodyBase64 != nil {
		return invalid("both body and body_base64")
	}
	if q.Mode == "" {
		q.Mode = ModeAtMostOnce
	}
	switch q.Mode {
	case ModeKey:
		if q.KeyHeader == "" {
			q.KeyHeader = "Idempotency-Key"
		}
		if q.Key == "" {
			return invalid("mode key needs a key")
		}
	case ModeCheck, ModeAtMostOnce:
		if q.Key != "" || q.KeyHeader != "" {
			return invalid("a key needs mode key")
		}
	default:
		return invalid("mode")
	}
	if !ValidHeaderValue(q.Key) {
		return invalid("key")
	}
	names := []string{q.KeyHeader}
	for name, value := range q.Headers {
		names = append(names, name)
		if !ValidHeaderValue(value) {
			return invalid("header " + name)
		}
	}
	for _, name := range names {
		if name != "" && (!headerRE.MatchString(name) || connectionHeaders[strings.ToLower(name)]) {
			return invalid("header " + name)
		}
	}
	if q.TimeoutMS == 0 {
		q.TimeoutMS = defaultCallTimeout.Milliseconds()
	}
	if q.MaxAttempts == 0 {
		q.MaxAttempts = defaultCallAttempts
	}
	if q.MaxResponseBytes == 0 {
		q.MaxResponseBytes = MaxPayload
	}
	if q.TimeoutMS < 0 || q.TimeoutMS > maxCallTimeout.Milliseconds() || q.MaxAttempts < 0 ||
		q.MaxAttempts > maxCallAttempts || q.MaxResponseBytes < 0 || q.MaxResponseBytes > MaxPayload {
		return invalid("limits")
	}
	return q, nil
}

// checkHTTP checks a worker's new http event against old, the live events of
// its position.
func checkHTTP(e NewEvent, data json.RawMessage, old []*Event) error {
	// a check answers one http_unknown, and only while that is the last word
	asked := len(old) > 0 && old[len(old)-1].Type == "http_unknown"
	if e.Type == "http_requested" {
		q, err := ParseHTTPRequest(data)
		if err != nil {
			return err
		}
		if (q.After != 0 || len(old) > 0) && !(asked && old[len(old)-1].ID == q.After) {
			return fmt.Errorf("%w: position %d has no open check %d", ErrInvalidState, e.Seq, q.After)
		}
		return nil
	}
	var d map[string]json.RawMessage
	if err := json.Unmarshal(data, &d); err != nil {
		return err
	}
	if o := string(d["outcome"]); o != `"`+checked+`"` && o != `"`+Unknown+`"` {
		return fmt.Errorf("%w: a worker's http_done is checked or unknown", ErrInvalid)
	}
	if !asked {
		return fmt.Errorf("%w: position %d has no open check", ErrInvalidState, e.Seq)
	}
	return nil
}

// recordHTTP keeps http_calls in step with a worker's http event.
func recordHTTP(ctx context.Context, tx pgx.Tx, r *Run, ev *Event) error {
	if _, err := tx.Exec(ctx, `DELETE FROM http_calls WHERE run_id = $1 AND seq = $2`, r.ID, *ev.Seq); err != nil {
		return err
	}
	if ev.Type != "http_requested" {
		return nil
	}
	q, err := ParseHTTPRequest(ev.Data)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO http_calls (run_id, seq, event_id, mode, max_attempts, timeout_ms, run_at)
		VALUES ($1, $2, $3, $4, $5, $6, clock_timestamp())`, r.ID, *ev.Seq, ev.ID, q.Mode, q.MaxAttempts, q.TimeoutMS)
	return err
}

// inFlight reports whether a call of the run may be on the wire. An unwind has
// to wait for it, or an undo could run before the effect it undoes.
func inFlight(ctx context.Context, tx pgx.Tx, runID string) (yes bool, err error) {
	err = tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM http_calls WHERE run_id = $1 AND state = 'sending')`,
		runID).Scan(&yes)
	return yes, err
}

// Call is one claim of an HTTP call by a gateway.
type Call struct {
	ID      string          `db:"id"`
	RunID   string          `db:"run_id"`
	Seq     int             `db:"seq"`
	Epoch   int64           `db:"epoch"`
	Request json.RawMessage `db:"request"`       // see ParseHTTPRequest
	Host    string          `db:"host" json:"-"` // set by ClaimCalls
}

// callRow is a locked row of http_calls.
type callRow struct {
	ID          string `db:"id"`
	Seq         int    `db:"seq"`
	State       string `db:"state"`
	Epoch       int64  `db:"epoch"`
	Mode        string `db:"mode"`
	Attempt     int    `db:"attempt"`
	MaxAttempts int    `db:"max_attempts"`
	Unsure      bool   `db:"unsure"`
}

const callRowCols = `id, seq, state, epoch, mode, attempt, max_attempts, unsure`

// sendable is true for a run r whose calls may be sent. The calls of a dead or
// blocked run stay, for a retry. An unwind has removed those from before it.
const sendable = `r.status IN ('queued','running','waiting') AND (r.unwind_at IS NOT NULL OR
	r.cancel_reason IS NULL AND (r.deadline_at IS NULL OR r.deadline_at > clock_timestamp()))`

// callHost is the host of a call's URL, without a default port.
const callHost = `regexp_replace(lower(coalesce(substring(e.data->>'url' from '://(?:[^/?#@]*@)?([^/?#]*)'), '')),
	'\.?(:(80|443)?)?$', '')`

// ClaimCalls leases up to max due calls to a gateway, raising each call's epoch.
// busy counts the gateway's calls under way by host; no host gets past perHost.
func (s *Store) ClaimCalls(ctx context.Context, gatewayID string, max, perHost int, busy map[string]int) ([]*Call, error) {
	// shortcut: every claim ranks all due calls, index the host if backlogs get large
	return collect[Call](ctx, s.pool, `WITH ranked AS (SELECT c.id, c.run_at, `+callHost+` AS host,
				row_number() OVER (PARTITION BY `+callHost+` ORDER BY c.run_at) AS n
			FROM http_calls c JOIN runs r ON r.id = c.run_id JOIN events e ON e.id = c.event_id
			WHERE c.state = 'pending' AND c.run_at <= clock_timestamp() AND `+sendable+`),
		picked AS (SELECT id, host FROM ranked WHERE n + coalesce(($4::jsonb->>host)::int, 0) <= $5
			ORDER BY run_at LIMIT $2),
		due AS (SELECT c.id, p.host FROM http_calls c JOIN picked p ON p.id = c.id
			WHERE c.state = 'pending' AND c.run_at <= clock_timestamp() FOR UPDATE OF c SKIP LOCKED)
		UPDATE http_calls c SET state = 'claimed', epoch = c.epoch + 1, gateway_id = $1,
			lease_until = clock_timestamp() + $3::bigint * interval '1 millisecond'
		FROM due, events e WHERE c.id = due.id AND e.id = c.event_id
		RETURNING c.id, c.run_id, c.seq, c.epoch, e.data AS request, due.host`,
		gatewayID, max, s.Lease.Milliseconds(), busy, perHost)
}

// called runs fn under the lock of the run and then of the call, if the caller's
// epoch is still the call's. It is the only door for gateway writes.
func (s *Store) called(ctx context.Context, c *Call, fn func(pgx.Tx, *Run, *callRow) error) error {
	s, err := s.home(c.RunID)
	if err != nil {
		return err
	}
	return s.tx(ctx, func(tx pgx.Tx) error {
		r, err := lockRun(ctx, tx, c.RunID)
		if err != nil {
			return err
		}
		rows, err := collect[callRow](ctx, tx, `SELECT `+callRowCols+` FROM http_calls
			WHERE id = $1 AND epoch = $2 FOR UPDATE`, c.ID, c.Epoch)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			return ErrStaleLease
		}
		return fn(tx, r, rows[0])
	})
}

// BeginCall commits http_sending. Only after it returned nil may the gateway
// write the first byte. ErrStaleLease means that this call is not to be sent.
// After any other error the gateway settles the call as NotSent and Free,
// because the commit may have happened.
func (s *Store) BeginCall(ctx context.Context, gatewayID string, c *Call) error {
	send := false
	err := s.called(ctx, c, func(tx pgx.Tx, r *Run, row *callRow) error {
		if row.State != callClaimed {
			return ErrStaleLease
		}
		// it may have been cancelled since the claim
		if err := tx.QueryRow(ctx, `SELECT `+sendable+` FROM runs r WHERE id = $1`, r.ID).Scan(&send); err != nil {
			return err
		}
		if !send {
			_, err := tx.Exec(ctx, `UPDATE http_calls SET state = 'pending', lease_until = NULL WHERE id = $1`, c.ID)
			return err
		}
		// losing this commit in a Postgres crash would send the call twice
		if _, err := tx.Exec(ctx, `SELECT set_config('synchronous_commit', 'on', true)
			WHERE current_setting('synchronous_commit') = 'off'`); err != nil {
			return err
		}
		// shortcut: no heartbeat, so the death of a gateway shows only after the
		// call's timeout and a lease; add one if long timeouts make that too slow
		if _, err := tx.Exec(ctx, `UPDATE http_calls SET state = 'sending', attempt = attempt + 1,
			lease_until = clock_timestamp() + (timeout_ms + $2::bigint) * interval '1 millisecond'
			WHERE id = $1`, c.ID, s.Lease.Milliseconds()); err != nil {
			return err
		}
		_, err := addCallEvent(ctx, tx, r, row, "http_sending",
			map[string]any{"attempt": row.Attempt + 1, "gateway_id": gatewayID})
		return err
	})
	if err == nil && !send {
		return ErrStaleLease
	}
	return err
}

type CallError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// Outcome is how one attempt ended, and the data of http_done.
type Outcome struct {
	Outcome string            `json:"outcome"`
	Status  int               `json:"status,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
	// Body is the response as text, or BodyBase64 if it is not UTF-8.
	Body       string     `json:"body,omitempty"`
	BodyBase64 []byte     `json:"body_base64,omitempty"`
	Truncated  bool       `json:"truncated,omitempty"`
	Error      *CallError `json:"error,omitempty"`
	// For NotSent. Final: trying again cannot help. Free: the attempt does not
	// count, because the reason is on our side.
	Final bool `json:"-"`
	Free  bool `json:"-"`
}

// SettleCall records how an attempt ended and returns its run. ErrStaleLease
// and ErrNotFound mean that the outcome is no longer wanted, or that it was
// recorded before.
func (s *Store) SettleCall(ctx context.Context, c *Call, o Outcome) (run *Run, err error) {
	err = s.called(ctx, c, func(tx pgx.Tx, r *Run, row *callRow) error {
		// An answer from the spool also counts while a call that was given up
		// as unknown waits to be sent again.
		late := row.State == callPending && row.Unsure && o.Outcome == Answered
		if row.State != callSending && !(row.State == callClaimed && o.Outcome == NotSent) && !late {
			return ErrStaleLease
		}
		run = r
		return settle(ctx, tx, r, row, o)
	})
	if err != nil {
		return nil, err
	}
	return run, nil
}

// ReapCalls settles the calls of gateways whose lease ran out, and returns their
// runs. After a gap in its passes it waits one lease, so that gateways can
// deliver their spool first. Call it more often than every 10 s.
func (s *Store) ReapCalls(ctx context.Context) (runs []*Run, err error) {
	if quiet, err := s.tick(ctx, "calls"); err != nil || quiet {
		return nil, err
	}
	const lapsed = `state IN ('claimed','sending') AND lease_until < clock_timestamp() AND ` + notQuiet
	late, err := collect[Call](ctx, s.pool, `SELECT id, run_id, seq, epoch, NULL::json AS request, '' AS host FROM http_calls
		WHERE `+lapsed+` LIMIT 1000`, outageGap.Milliseconds(), "calls")
	if err != nil {
		return nil, err
	}
	for _, c := range late {
		err := s.called(ctx, c, func(tx pgx.Tx, r *Run, row *callRow) error {
			var still bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM http_calls WHERE id = $3 AND `+lapsed+`)`,
				outageGap.Milliseconds(), "calls", c.ID).Scan(&still); err != nil || !still {
				return err
			}
			o := Outcome{Outcome: Unknown, Error: &CallError{codeUnknown, "the gateway stopped during the call"}}
			if row.State == callClaimed {
				o = Outcome{Outcome: NotSent, Free: true, Error: &CallError{NotSent, "the gateway stopped before the call"}}
			}
			runs = append(runs, r)
			return settle(ctx, tx, r, row, o)
		})
		if err != nil && !errors.Is(err, ErrStaleLease) && !errors.Is(err, ErrNotFound) {
			return runs, err
		}
	}
	return runs, nil
}

// settle writes the outcome of an attempt: the call waits to be sent again, for
// a check, or is done.
func settle(ctx context.Context, tx pgx.Tx, r *Run, c *callRow, o Outcome) error {
	attempt := c.Attempt // BeginCall has counted it
	if c.State == callClaimed && !o.Free {
		attempt++
	}
	if c.State == callSending && o.Free {
		attempt--
	}
	unsure := c.Unsure || o.Outcome == Unknown
	again := o.Outcome == NotSent && !o.Final && (o.Free || attempt < c.MaxAttempts) ||
		o.Outcome == Unknown && c.Mode == ModeKey && attempt < c.MaxAttempts
	if again {
		most := min(5*time.Minute, time.Second<<min(max(attempt-1, 0), 20))
		var at time.Time
		if err := tx.QueryRow(ctx, `UPDATE http_calls SET state = 'pending', lease_until = NULL, attempt = $2,
			unsure = $3, run_at = clock_timestamp() + $4::bigint * interval '1 millisecond'
			WHERE id = $1 RETURNING run_at`, c.ID, attempt, unsure, rand.Int64N(most.Milliseconds()+1)).Scan(&at); err != nil {
			return err
		}
		if o.Free && c.State == callClaimed {
			return nil // nothing happened that history knows of
		}
		_, err := addCallEvent(ctx, tx, r, c, "http_retry",
			map[string]any{"attempt": attempt, "outcome": o.Outcome, "error": o.Error, "retry_at": at})
		return err
	}
	if o.Outcome == Unknown && c.Mode == ModeCheck {
		if _, err := tx.Exec(ctx, `UPDATE http_calls SET state = 'unknown', lease_until = NULL, attempt = $2,
			unsure = true WHERE id = $1`, c.ID, attempt); err != nil {
			return err
		}
		if _, err := addCallEvent(ctx, tx, r, c, "http_unknown",
			map[string]any{"attempt": attempt, "error": o.Error}); err != nil {
			return err
		}
		return wakeRun(ctx, tx, r.ID)
	}
	if o.Outcome == NotSent && unsure { // this attempt was not, an earlier one may have been
		o.Outcome, o.Error = Unknown, &CallError{codeUnknown, o.Error.Message}
	}
	if _, err := addCallEvent(ctx, tx, r, c, "http_done", struct {
		Outcome
		Attempt int `json:"attempt"`
	}{o, attempt}); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM http_calls WHERE id = $1`, c.ID); err != nil {
		return err
	}
	return wakeRun(ctx, tx, r.ID)
}

// addCallEvent appends an event at the call's position, with its name.
func addCallEvent(ctx context.Context, tx pgx.Tx, r *Run, c *callRow, typ string, data any) (*Event, error) {
	var name, fp string
	if err := tx.QueryRow(ctx, `SELECT name, coalesce(fp, '') FROM events
		WHERE id = (SELECT event_id FROM http_calls WHERE id = $1)`, c.ID).Scan(&name, &fp); err != nil {
		return nil, err
	}
	return addEvent(ctx, tx, r, &c.Seq, typ, name, fp, data)
}
