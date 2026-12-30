package ripwinkle

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
)

// Retry says how a step is tried again. A zero field has its default: 5
// attempts, 1 s before the second one, doubled each time up to 5 min. The real
// delay is random between 0 and that value.
type Retry struct {
	Attempts int
	First    time.Duration
	Factor   float64
	Max      time.Duration
}

func (r Retry) attempts() int {
	if r.Attempts <= 0 {
		return 5
	}
	return r.Attempts
}

func (r Retry) delay(attempt int) time.Duration {
	if r.First <= 0 {
		r.First = time.Second
	}
	if r.Factor < 1 {
		r.Factor = 2
	}
	if r.Max <= 0 {
		r.Max = 5 * time.Minute
	}
	d := min(float64(r.First)*math.Pow(r.Factor, float64(attempt-1)), float64(r.Max))
	return rand.N(time.Duration(d) + 1)
}

type options struct {
	readOnly, atMostOnce bool
	check                func(context.Context) (any, bool, error)
	undo                 func(context.Context, json.RawMessage) error
	undoHTTP             func(json.RawMessage) (Request, []Option, error)
	retry                Retry
	timeout              time.Duration
	keyHeader            string // HTTP only
}

func (o options) compensated() bool { return o.undo != nil || o.undoHTTP != nil }

// Option of a step. Without one of ReadOnly, AtMostOnce and WithCheck a step
// may run again after a crash, and must pass Key to whatever it calls.
type Option func(*options)

func build(opts []Option) (o options, err error) {
	for _, opt := range opts {
		opt(&o)
	}
	if o.readOnly && (o.atMostOnce || o.check != nil || o.compensated()) || o.atMostOnce && o.check != nil {
		err = &Error{Code: "invalid", Message: "the options of the step contradict each other"}
	}
	return o, err
}

// ReadOnly marks a step without side effects. It may be repeated, and added to
// or removed from a workflow that has unfinished runs.
func ReadOnly() Option { return func(o *options) { o.readOnly = true } }

// AtMostOnce never runs a step twice. After a crash in the middle it fails with
// ErrOutcomeUnknown. It is the default of HTTPStep.
func AtMostOnce() Option { return func(o *options) { o.atMostOnce = true } }

// WithCheck looks up whether an earlier attempt had its effect. It returns the
// result and true if so, and false if the step must run.
func WithCheck[O any](check func(context.Context) (O, bool, error)) Option {
	return func(o *options) {
		o.check = func(ctx context.Context) (any, bool, error) { return check(ctx) }
	}
}

// WithCompensation undoes the step if the run later fails or is cancelled. The
// result is nil if the outcome is not known, so undo must accept that there is
// nothing to undo. In undo, Key returns a key of its own, and StepKey that of
// the step.
func WithCompensation[O any](undo func(ctx context.Context, result *O) error) Option {
	return func(o *options) {
		o.undo = func(ctx context.Context, raw json.RawMessage) error {
			result, err := optional[O](raw)
			if err != nil {
				return err
			}
			return undo(ctx, result)
		}
	}
}

// WithHTTPCompensation is WithCompensation by a call of the engine, with the
// options of an HTTPStep. An answer other than 2xx is a failure. With WithKey
// the call is then made again, as WithRetry says.
func WithHTTPCompensation[O any](undo func(result *O) Request, opts ...Option) Option {
	return func(o *options) {
		o.undoHTTP = func(raw json.RawMessage) (Request, []Option, error) {
			result, err := optional[O](raw)
			if err != nil {
				return Request{}, nil, err
			}
			return undo(result), opts, nil
		}
	}
}

func optional[O any](raw json.RawMessage) (*O, error) {
	if raw == nil {
		return nil, nil
	}
	out, err := decode[O](raw, nil)
	return &out, err
}

// WithRetry replaces the default retries, also those of the compensation.
func WithRetry(r Retry) Option { return func(o *options) { o.retry = r } }

// WithTimeout limits one attempt. The default is 5 minutes, and 30 seconds for
// an HTTPStep. The step must return when its context ends.
func WithTimeout(d time.Duration) Option { return func(o *options) { o.timeout = d } }

type keyOf struct{}

// Key returns the idempotency key of the running step or compensation. It is
// the same in every attempt.
func Key(ctx context.Context) string {
	key, _ := ctx.Value(keyOf{}).(string)
	return key
}

// StepKey returns the key of the step, also in its compensation. The step may
// still be on its way to another system when its compensation runs, so undo what
// has this key there, or keep it out.
func StepKey(ctx context.Context) string { return strings.TrimSuffix(Key(ctx), ":undo") }

// Call is a step for Parallel.
type Call struct {
	kind, name string
	input      any
	run        func(context.Context) (any, error)
	set        func(json.RawMessage) error
	opts       options
	err        error  // the step cannot be recorded
	key        string // of a compensation: the undo key

	pos      *position
	repeated bool // an earlier claim or attempt may have had the effect
}

// Into makes a step that puts its result in out.
func Into[I, O any](out *O, name string, input I, fn func(context.Context, I) (O, error), opts ...Option) *Call {
	o, err := build(opts)
	return &Call{kind: "step", name: name, input: input, opts: o, err: err,
		run: func(ctx context.Context) (any, error) { return fn(ctx, input) },
		set: func(raw json.RawMessage) (err error) {
			*out, err = decode[O](raw, nil)
			return err
		}}
}

// Step runs fn once and records its result. A replay returns the recorded one.
// The input identifies the step: it must be the same in every replay.
func Step[I, O any](c *Context, name string, input I, fn func(context.Context, I) (O, error), opts ...Option) (out O, err error) {
	err = Parallel(c, Into(&out, name, input, fn, opts...))
	var one interface{ Unwrap() []error }
	if errors.As(err, &one) {
		err = one.Unwrap()[0]
	}
	return out, err
}

// Parallel runs steps at the same time and waits for all of them. The error
// joins those of all steps that failed.
//
// shortcut: a failed step is tried again only when its siblings have returned;
// retry in the process if long siblings make that too late
func Parallel(c *Context, calls ...*Call) error {
	calls = slices.Clone(calls)
	for i, s := range calls { // each use of a Call is a step of its own
		use := *s
		calls[i] = &use
	}
	c.runSteps(calls, false)
	errs := make([]error, len(calls))
	for i, s := range calls {
		raw, err := json.RawMessage(nil), s.err
		if err == nil {
			raw, err = c.value(s.pos)
		}
		if err == nil {
			err = s.set(raw)
		}
		errs[i] = err
	}
	return errors.Join(errs...)
}

// runSteps gives every call a position with a result, or an error, or ends the
// claim. After an unwind began, a call can also have neither.
func (c *Context) runSteps(calls []*Call, undoing bool) {
	c.enter()
	var todo []*Call
	for _, s := range calls {
		if s.err != nil {
			continue
		}
		raw, err := encode(s.input)
		if err != nil {
			s.err = err
			continue
		}
		s.pos = c.take(s.kind, s.name, raw, s.opts.readOnly, undoing)
		if s.pos == nil {
			continue
		}
		if s.key == "" {
			s.key = c.key(s.pos.seq)
		}
		if !undoing {
			c.registerUndo(s.pos, s.key, s.opts)
		}
		if c.result(s.pos) == nil {
			todo = append(todo, s)
		}
	}
	for _, s := range todo {
		if w := s.pos.pairedWrite; w != nil && !w.used {
			c.block(fmt.Sprintf("position %d (%q) has a different read-only setting", w.seq, w.name))
		}
	}
	if len(todo) == 0 || c.unwind != nil && !undoing || c.checkpoint() && !undoing {
		return
	}

	var intents []event
	effects := false
	for _, s := range todo {
		s.repeated = s.pos.intent
		if s.opts.readOnly {
			continue
		}
		effects = true
		// Without it a crash could give the position, and so the key, to
		// another step, and a full history would refuse the result.
		if !undoing && (!s.pos.intent || s.opts.compensated() && !s.pos.undo) {
			data := object{}
			if s.opts.compensated() {
				data["undo"] = true
			}
			intents = append(intents, newEvent(s.pos, "step_intent", data))
		}
	}
	if effects {
		if err := c.check(c.append(intents...)); err != nil {
			for _, s := range todo {
				s.err = err
			}
			return
		}
	}

	c.mu.Lock()
	ctx := c.stepCtx
	c.mu.Unlock()
	refused := make([]error, len(todo))
	c.inStep = true
	var wg sync.WaitGroup
	for i, s := range todo {
		if s.pos.wait == nil || !s.pos.wait.After(c.now()) {
			wg.Go(func() { refused[i] = c.attempt(ctx, s) })
		}
	}
	wg.Wait()
	c.inStep = false
	for i, s := range todo {
		s.err = c.check(refused[i])
	}
	c.mu.Lock()
	cancelled := c.cancelled && c.unwind == nil
	c.mu.Unlock()
	if cancelled {
		c.startUnwind()
		return
	}
	var wake *time.Time
	for _, s := range todo {
		if s.err != nil || c.result(s.pos) != nil {
			continue
		}
		if s.pos.wait == nil { // interrupted: the worker stops, or the lease is lost
			_ = c.check(c.append())
			c.end("release", object{})
		}
		if wake == nil || s.pos.wait.Before(*wake) {
			wake = s.pos.wait
		}
	}
	if wake != nil {
		c.suspend(wake)
	}
}

// attempt runs a step once and records what happened. The error is one of the
// server, not of the step.
func (c *Context) attempt(ctx context.Context, s *Call) error {
	attempt := s.pos.attempt + 1
	started := c.now()
	if s.repeated && s.opts.atMostOnce {
		return c.record(newEvent(s.pos, "step_failed", object{"error": ErrOutcomeUnknown, "attempt": attempt}))
	}
	timeout := s.opts.timeout
	if timeout <= 0 {
		timeout = 5 * time.Minute
	}
	limited, cancel := context.WithTimeout(context.WithValue(ctx, keyOf{}, s.key), timeout)
	defer cancel()

	var raw json.RawMessage
	v, err := protect(c.log, func() (any, error) {
		if s.opts.check != nil && s.repeated {
			if v, happened, err := s.opts.check(limited); err != nil || happened {
				return v, err
			}
		}
		return s.run(limited)
	})
	if err == nil {
		raw, err = encode(v)
	}
	if err == nil {
		data := object{"result": raw, "attempt": attempt, "started_at": started}
		if s.opts.readOnly {
			data["read_only"] = true
			return c.later(newEvent(s.pos, "step_completed", data))
		}
		return c.record(newEvent(s.pos, "step_completed", data))
	}
	if ctx.Err() != nil && !errors.As(err, new(permanent)) {
		return nil // interrupted, so the outcome is open
	}
	failed, final := failure(err), errors.As(err, new(permanent))
	if (s.opts.atMostOnce || s.opts.compensated()) &&
		(errors.Is(err, context.DeadlineExceeded) || limited.Err() != nil && !final) {
		failed.Code = ErrOutcomeUnknown.Code
	}
	data := object{"error": failed, "attempt": attempt}
	if s.opts.readOnly {
		data["read_only"] = true
	}
	if s.opts.atMostOnce || final || attempt >= s.opts.retry.attempts() {
		return c.record(newEvent(s.pos, "step_failed", data))
	}
	data["retry_delay_ms"] = millis(s.opts.retry.delay(attempt))
	return c.record(newEvent(s.pos, "step_attempt_failed", data))
}

// undo is a registered compensation.
type undo struct {
	name string
	pos  *position
	key  string
	opts options
}

// A deployment cannot discard an obligation recorded by an earlier worker.
func (c *Context) registerUndo(p *position, key string, o options) {
	u := undo{p.name, p, key + ":undo", o}
	if o.compensated() {
		c.undos = append(c.undos, u)
	} else if p.undo && c.needed(u) {
		c.block(fmt.Sprintf("position %d (%q) requires a local or HTTP undo handler", p.seq, p.name))
	}
}

// needed reports whether the effect of the step may have happened.
func (c *Context) needed(u undo) bool {
	e := c.result(u.pos)
	if e == nil {
		return u.pos.intent
	}
	switch e.Type {
	case "step_failed":
		// Registration can precede later parallel branches. Reading the error
		// with value here would freeze the retry boundary too early.
		var d struct {
			Error Error `json:"error"`
		}
		return u.pos.unsure || json.Unmarshal(e.Data, &d) != nil || d.Error.Code == ErrOutcomeUnknown.Code ||
			d.Error.Code == "too_large" || d.Error.Code == "invalid_json"
	case "http_done":
		var d struct {
			Outcome string `json:"outcome"`
		}
		return json.Unmarshal(e.Data, &d) != nil || d.Outcome != "not_sent"
	}
	return true
}

// compensate undoes the steps, newest first, and returns what failed.
func (c *Context) compensate() (failed []string) {
	// a replay may issue the steps in another order
	slices.SortStableFunc(c.undos, func(a, b undo) int {
		return cmp.Or(cmp.Compare(a.pos.id, b.pos.id), cmp.Compare(a.pos.seq, b.pos.seq))
	})
	for _, u := range slices.Backward(c.undos) {
		if !c.needed(u) {
			continue
		}
		result, err := c.value(u.pos)
		if err != nil {
			result = nil // the undo has to find out
		} else if result == nil {
			result = json.RawMessage("null")
		}
		if u.opts.undoHTTP != nil {
			var request Request
			var opts []Option
			var o options
			_, err = protect(c.log, func() (_ any, err error) {
				request, opts, err = u.opts.undoHTTP(result)
				return nil, err
			})
			if err == nil {
				o, err = build(opts)
			}
			if err == nil {
				err = c.undoByHTTP(u, request, o)
			}
		} else {
			s := &Call{kind: "undo", name: u.name, input: u.key, key: u.key, opts: options{retry: u.opts.retry, timeout: u.opts.timeout},
				run: func(ctx context.Context) (any, error) { return nil, u.opts.undo(ctx, result) }}
			c.runSteps([]*Call{s}, true)
			if err = s.err; err == nil {
				_, err = c.value(s.pos)
			}
		}
		if err != nil {
			failed = append(failed, u.name+": "+failure(err).Message)
		}
	}
	return failed
}

// EffectsSchema creates the table that Tx and TxStep need in your database.
// It renames the table of the project's old name, so no step runs twice.
const EffectsSchema = `DO $$ BEGIN
	IF to_regclass('ripwinkle_effects') IS NULL THEN
		ALTER TABLE IF EXISTS stepwell_effects RENAME TO ripwinkle_effects;
	END IF;
END $$;
CREATE TABLE IF NOT EXISTS ripwinkle_effects (
	key text PRIMARY KEY,
	result json,
	created_at timestamptz NOT NULL DEFAULT now()
)`

// DB is a pgx pool or connection.
type DB interface {
	Begin(context.Context) (pgx.Tx, error)
}

// Tx, used inside a step or a compensation, runs fn in a transaction that also
// stores the result under the key of the step. Its effect happens exactly once:
// a later attempt returns the stored result. It needs EffectsSchema.
func Tx[O any](ctx context.Context, db DB, fn func(pgx.Tx) (O, error)) (out O, err error) {
	key := Key(ctx)
	if key == "" {
		return out, Permanent(errors.New("ripwinkle: Tx outside a step"))
	}
	err = pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		// waits for another attempt that is still in its transaction
		tag, err := tx.Exec(ctx, `INSERT INTO ripwinkle_effects (key) VALUES ($1) ON CONFLICT DO NOTHING`, key)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			var raw []byte
			if err := tx.QueryRow(ctx, `SELECT result FROM ripwinkle_effects WHERE key = $1`, key).Scan(&raw); err != nil {
				return err
			}
			out, err = decode[O](raw, nil)
			return err
		}
		if out, err = fn(tx); err != nil {
			return err
		}
		raw, err := encode(out)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE ripwinkle_effects SET result = $2 WHERE key = $1`, key, raw)
		return err
	})
	return out, err
}

// TxStep is a step whose effects are all in db. They happen exactly once.
func TxStep[I, O any](c *Context, db DB, name string, input I, fn func(context.Context, pgx.Tx, I) (O, error), opts ...Option) (O, error) {
	return Step(c, name, input, func(ctx context.Context, in I) (O, error) {
		return Tx(ctx, db, func(tx pgx.Tx) (O, error) { return fn(ctx, tx, in) })
	}, opts...)
}
