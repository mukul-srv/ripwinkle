package ripwinkle

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"time"
	"uuid"
)

var (
	errLeaseLost = errors.New("ripwinkle: the lease is lost")
	errStopping  = errors.New("ripwinkle: the worker is stopping")
	errExited    = errors.New("the function ended its goroutine")
)

type event struct {
	ID   int64           `json:"id,omitempty"`
	Seq  *int            `json:"seq"`
	Type string          `json:"type"`
	Name string          `json:"name,omitempty"`
	Data json.RawMessage `json:"data,omitempty"`
	FP   string          `json:"fp,omitempty"`
}

// task is one claimed run.
type task struct {
	Run struct {
		ID           string          `json:"id"`
		Workflow     string          `json:"workflow"`
		Input        json.RawMessage `json:"input"`
		LeaseUntil   time.Time       `json:"lease_until"`
		CancelReason string          `json:"cancel_reason"`
	} `json:"run"`
	Epoch   int64   `json:"epoch"`
	LeaseMS int64   `json:"lease_ms"`
	Events  []event `json:"events"`
	Resets  []int   `json:"resets"`
	Next    string  `json:"next"`

	ResetPositions []resetPosition `json:"reset_positions"`
}

type resetPosition struct {
	Seq int    `json:"seq"`
	FP  string `json:"fp"`
}

// position is one command of the live history or of this replay. One that is
// neither used nor started was reset by a retry and waits for its command.
type position struct {
	pairedWrite *position // a gap read must not orphan an identical effect in this batch
	seq         int
	id          int64 // of its first event
	next        int   // where a retry begins again if it failed; 0 until the function knows
	name, fp    string
	used        bool // by a command of this replay
	started     bool // has events
	readOnly    bool
	intent      bool // its effect may have happened
	undo        bool // the intent registers a compensation
	unsure      bool // a failed attempt may have had its effect
	attempt     int  // the last failed one
	wait        *time.Time
	child       string
	unknown     int64 // the http_unknown event that asks for a check
	done        *event
}

// unwind is the stored unwind_started event.
type unwind struct {
	Reason string `json:"reason"`
	AtSeq  int    `json:"at_seq"`
	Open   []int  `json:"open"`
}

// Context is the run that a workflow function belongs to. Use it only from the
// goroutine of the function, and never inside a step.
type Context struct {
	client *Client
	log    *slog.Logger
	task   task
	begun  time.Time // when the claim arrived

	development bool
	flow        workflow
	replay      *replay // set if this only repeats a history

	ctx    context.Context // ends when the lease is lost
	cancel context.CancelCauseFunc
	lease  *time.Timer

	// of the workflow goroutine
	low    int // no unused position is below
	undos  []undo
	healed bool
	ended  bool // the server has been told how this claim ends, or the lease is lost
	inStep bool
	issued []*position // by the commands, in the order of the calls
	// new commands that took the place of a reset one
	replaced int
	// refused: the function has seen an error that is not in the history
	refused bool

	writing sync.Mutex // orders appends

	mu         sync.Mutex // guards the rest
	pos        []*position
	history    []event // all that has been applied
	unwind     *unwind
	buffer     []event // results that are safe to lose, see append
	buffered   int     // bytes
	stepCtx    context.Context
	stepCancel context.CancelCauseFunc
	cancelled  bool // the server asked for an unwind
	stopping   bool // give the run back at the next step
}

func newContext(client *Client, log *slog.Logger, t task) *Context {
	c := &Context{client: client, log: log.With("run", t.Run.ID, "workflow", t.Run.Workflow), task: t, begun: time.Now(),
		cancelled: t.Run.CancelReason != ""}
	c.ctx, c.cancel = context.WithCancelCause(context.Background())
	c.stepCtx, c.stepCancel = context.WithCancelCause(c.ctx)
	// the claim can have waited this long for its way back
	c.lease = time.AfterFunc(c.leaseTime()-claimSlack, c.lose)
	return c
}

// RunID returns the ID of the run.
func (c *Context) RunID() string { return c.task.Run.ID }

func (c *Context) leaseTime() time.Duration { return time.Duration(c.task.LeaseMS) * time.Millisecond }

// now is the Postgres clock: the time of the claim plus the time since then.
func (c *Context) now() time.Time {
	return c.task.Run.LeaseUntil.Add(time.Since(c.begun) - c.leaseTime()).UTC()
}

// Called by the worker, from other goroutines.

func (c *Context) lose() { c.cancel(errLeaseLost) }

// extend renews the lease after a heartbeat that was sent at this time.
func (c *Context) extend(sent time.Time) { c.lease.Reset(c.leaseTime() - time.Since(sent)) }

func (c *Context) requestUnwind() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.unwind == nil && !c.cancelled {
		c.cancelled = true
		c.stepCancel(ErrCancelled)
	}
}

func (c *Context) stop(now bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.stopping = true
	if now {
		c.stepCancel(errStopping)
	}
}

// execute runs the workflow function and ends the claim.
func (c *Context) execute(flow workflow) {
	defer c.cancel(nil)
	defer c.lease.Stop()
	c.flow = flow
	out, err := protect(c.log, func() (any, error) {
		c.load()
		return flow(c, c.task.Run.Input)
	})
	if c.ended {
		return
	}
	_, err = protect(c.log, func() (any, error) { c.settle(out, err); return nil, nil })
	if !c.ended {
		c.log.Error("run abandoned", "error", err)
	}
}

// protect calls f on its own goroutine, so that neither a panic nor
// runtime.Goexit gets further.
func protect(log *slog.Logger, f func() (any, error)) (v any, err error) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() {
			if p := recover(); p != nil {
				log.Error("panic", "value", p, "stack", string(debug.Stack()))
				err = &Error{Code: "panic", Message: fmt.Sprint("panic: ", p)}
			}
		}()
		err = errExited
		v, err = f()
	}()
	<-done
	return v, err
}

// load applies the history and starts the unwind of a cancelled run.
func (c *Context) load() {
	events := c.task.Events
	c.task.Events = nil
	for _, r := range c.task.ResetPositions {
		for len(c.pos) <= r.Seq {
			c.pos = append(c.pos, nil)
		}
		c.pos[r.Seq] = &position{seq: r.Seq, fp: r.FP}
	}
	for next := c.task.Next; ; {
		for _, e := range events {
			c.apply(e)
		}
		if next == "" {
			break
		}
		var page struct {
			Events []event `json:"events"`
			Next   string  `json:"next"`
		}
		if err := c.check(c.client.do(c.ctx, callTimeout, forever, "GET", fmt.Sprintf("/v1/worker/runs/%s/history?epoch=%d&cursor=%s",
			c.task.Run.ID, c.task.Epoch, next), nil, &page)); err != nil {
			c.log.Error("run abandoned", "error", err)
			c.exit()
		}
		events, next = page.Events, page.Next
	}
	for _, p := range c.pos {
		if p != nil && p.intent && p.readOnly {
			c.block(fmt.Sprintf("position %d (%q) has both an intent and a read-only event", p.seq, p.name))
		}
	}
	if c.cancelled && c.unwind == nil {
		c.startUnwind()
	}
}

// apply adds a stored event to the state of the run.
func (c *Context) apply(e event) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.history = append(c.history, e)
	if e.Seq == nil {
		if e.Type == "unwind_started" {
			c.unwind = &unwind{}
			_ = json.Unmarshal(e.Data, c.unwind)
			for i, p := range c.pos {
				if p != nil && !p.used && !p.started { // nothing runs there again
					c.pos[i] = nil
				}
			}
			for len(c.pos) < c.unwind.AtSeq {
				c.pos = append(c.pos, nil)
			}
		}
		return
	}
	seq := *e.Seq
	for len(c.pos) <= seq {
		c.pos = append(c.pos, nil)
	}
	p := c.pos[seq]
	if p == nil {
		p = &position{seq: seq}
		c.pos[seq] = p
	}
	if !p.started {
		p.started, p.id, p.name, p.fp = true, e.ID, e.Name, e.FP
	}
	var d struct {
		Attempt   int        `json:"attempt"`
		ReadOnly  bool       `json:"read_only"`
		RetryAt   *time.Time `json:"retry_at"`
		WakeAt    *time.Time `json:"wake_at"`
		TimeoutAt *time.Time `json:"timeout_at"`
		Child     string     `json:"child_run_id"`
		Undo      bool       `json:"undo"`
		Error     Error      `json:"error"`
	}
	_ = json.Unmarshal(e.Data, &d)
	p.readOnly = p.readOnly || d.ReadOnly
	switch e.Type {
	case "step_intent":
		p.intent, p.undo = true, p.undo || d.Undo
	case "step_attempt_failed":
		p.attempt, p.wait = d.Attempt, d.RetryAt
		p.unsure = p.unsure || d.Error.Code == ErrOutcomeUnknown.Code
	case "sleep_started":
		p.wait = d.WakeAt
	case "signal_waiting":
		p.wait = d.TimeoutAt
	case "child_started":
		p.child = d.Child
	case "http_requested":
		p.intent, p.undo, p.unknown = true, p.undo || d.Undo, 0
	case "http_unknown":
		p.unknown = e.ID
	case "step_completed", "step_failed", "sleep_done", "signal_received", "signal_timeout", "child_done", "marker", "http_done":
		p.done = &e
	}
}

func fingerprint(kind, name string, input json.RawMessage) string {
	v := jsontext.Value(slices.Clone(input))
	// whole numbers keep their digits: large ones would otherwise look alike
	if err := v.Canonicalize(jsontext.CanonicalizeRawInts(false)); err != nil {
		v = jsontext.Value(input)
	}
	sum := sha256.Sum256([]byte(kind + "\x00" + name + "\x00" + string(v)))
	return hex.EncodeToString(sum[:])
}

// enter guards every command. After the end of the claim only deferred
// functions of the workflow can get here.
func (c *Context) enter() {
	if c.inStep {
		panic("ripwinkle: a workflow command was used inside a step")
	}
	if c.ended {
		runtime.Goexit()
	}
}

// take finds the position of a command, or returns nil if an unwind closes it.
// Compensations have the positions from at_seq up to themselves.
func (c *Context) take(kind, name string, input json.RawMessage, readOnly, undoing bool) *position {
	c.mu.Lock()
	defer c.mu.Unlock()
	from, end := c.low, len(c.pos)
	if undoing {
		from = c.unwind.AtSeq
	} else if c.unwind != nil {
		end = c.unwind.AtSeq
	}
	fp, gap, first := fingerprint(kind, name, input), -1, (*position)(nil)
	var incompatible *position
	// reset positions so far that no new command has replaced
	spare := -c.replaced
	effects, replace := false, false
	for seq := from; seq < end; seq++ {
		p := c.pos[seq]
		switch {
		case p == nil:
			if gap < 0 {
				gap = seq
			}
		case p.used:
			if !undoing && seq == c.low {
				c.low++
			}
		case p.fp == fp && (!p.started || p.readOnly == readOnly):
			if first != nil && !c.healed {
				c.healed = true
				c.log.Warn("healed: the workflow issues its commands in another order than the history",
					"command", kind, "name", name, "position", seq)
			}
			p.used = true
			if !p.started {
				p.name, p.readOnly = name, readOnly
			}
			c.issued = append(c.issued, p)
			return p
		case p.started:
			if p.fp == fp && incompatible == nil {
				incompatible = p
			}
			if first == nil {
				first = p
			}
			if !p.readOnly {
				effects, replace = true, spare > 0
			}
		default:
			spare++
		}
	}
	// Only a read can be missing from a parallel batch whose intents survived.
	if incompatible != nil && !(readOnly && gap >= 0) {
		c.mu.Unlock()
		defer c.mu.Lock()
		c.block(fmt.Sprintf("position %d (%q) has a different read-only setting", incompatible.seq, name))
	}
	if c.unwind != nil && !undoing {
		return nil
	}
	if gap < 0 && effects && !readOnly {
		if !replace {
			c.mu.Unlock()
			defer c.mu.Lock()
			c.block(fmt.Sprintf("position %d of the history is %q, but the workflow issues %s %q or has given it another input",
				first.seq, first.name, kind, name))
		}
		c.replaced++
	}
	// A gap never had an event, so no effect can have used its key.
	p := &position{seq: gap, name: name, fp: fp, readOnly: readOnly, used: true, pairedWrite: incompatible}
	if gap < 0 {
		p.seq = len(c.pos)
		c.pos = append(c.pos, p)
	} else {
		c.pos[gap] = p
	}
	c.issued = append(c.issued, p)
	return p
}

// unused returns a recorded command with effects that no command has taken.
func (c *Context) unused() *position {
	for _, p := range c.pos {
		if p != nil && p.started && !p.used && !p.readOnly && (c.unwind == nil || p.seq < c.unwind.AtSeq) {
			return p
		}
	}
	return nil
}

// result returns the terminal event of a position, unless the unwind says that
// it came too late.
func (c *Context) result(p *position) *event {
	c.mu.Lock()
	defer c.mu.Unlock()
	if p == nil || c.unwind != nil && slices.Contains(c.unwind.Open, p.seq) {
		return nil
	}
	return p.done
}

// value returns what the command at p gives to the workflow function.
func (c *Context) value(p *position) (json.RawMessage, error) {
	e := c.result(p)
	if e == nil {
		return nil, ErrCancelled
	}
	var d struct {
		Result  json.RawMessage `json:"result"`
		Payload json.RawMessage `json:"payload"`
		Value   json.RawMessage `json:"value"`
		Error   *Error          `json:"error"`
		Status  json.RawMessage `json:"status"`
	}
	if err := json.Unmarshal(e.Data, &d); err != nil && len(e.Data) > 0 {
		return nil, err
	}
	fail := func(code string) error {
		if p.next == 0 { // a retry keeps all that was issued before the function saw this
			for _, q := range c.issued {
				p.next = max(p.next, q.seq+1)
			}
		}
		f := &Error{Step: p.name, Code: code, seq: p.seq, next: p.next}
		if d.Error != nil {
			f.Message = d.Error.Message
			if code == "" {
				f.Code = d.Error.Code
			}
		}
		return f
	}
	switch e.Type {
	case "step_failed":
		return nil, fail("")
	case "signal_received":
		return d.Payload, nil
	case "signal_timeout":
		return nil, fail(ErrTimeout.Code)
	case "marker":
		return d.Value, nil
	case "child_done":
		var status string
		_ = json.Unmarshal(d.Status, &status)
		if status != "succeeded" {
			return nil, fail("child_" + status)
		}
	case "http_done":
		res, err := response(e.Data)
		if err != nil {
			f := fail("").(*Error)
			if f.Code == "" {
				f.Code = ErrOutcomeUnknown.Code
			}
			return nil, f
		}
		return res, nil
	}
	return d.Result, nil
}

func decode[O any](raw json.RawMessage, err error) (out O, _ error) {
	if err != nil || len(raw) == 0 {
		return out, err
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return out, &Error{Code: "invalid_json", Message: "recorded result: " + err.Error()}
	}
	return out, nil
}

func newEvent(p *position, typ string, data any) event {
	raw, err := json.Marshal(data)
	if err != nil {
		panic(err) // the parts are JSON already
	}
	return event{Seq: &p.seq, Type: typ, Name: p.name, Data: raw, FP: p.fp}
}

type object = map[string]any

func (c *Context) post(call string, body object, out any) error {
	body["epoch"] = c.task.Epoch
	return c.client.do(c.ctx, callTimeout, forever, "POST", "/v1/worker/runs/"+c.task.Run.ID+"/"+call, body, out)
}

// maxAppend is well below the request limit of the server, 8 MiB.
const maxAppend = 4 << 20

// append stores events, after the results that wait in the buffer. No effect
// may start before that: it could depend on one of them. So results that the
// server refuses stay in the buffer, and the next append fails too.
func (c *Context) append(events ...event) error {
	c.writing.Lock()
	defer c.writing.Unlock()
	for {
		c.mu.Lock()
		n, size, bytes := 0, 0, 0
		for ; n < len(c.buffer) && size < maxAppend-maxPayload; n++ {
			bytes += len(c.buffer[n].Data)
			size += len(c.buffer[n].Data) + len(c.buffer[n].Name) + 200 // the other fields
		}
		last := n == len(c.buffer)
		part := slices.Clone(c.buffer[:n])
		c.mu.Unlock()
		if last {
			part = append(part, events...)
		}
		if err := c.store(part); err != nil {
			return err
		}
		c.mu.Lock()
		c.buffer, c.buffered = c.buffer[n:], c.buffered-bytes
		c.mu.Unlock()
		if last {
			return nil
		}
	}
}

// record stores the outcome of an effect. The buffer can only hold results of
// steps beside it, and a refusal of those must not lose this one.
func (c *Context) record(e event) error {
	c.writing.Lock()
	defer c.writing.Unlock()
	return c.store([]event{e})
}

// store is for append and record.
func (c *Context) store(events []event) error {
	if len(events) == 0 {
		return nil
	}
	var stored struct {
		Events []event `json:"events"`
	}
	if err := c.post("events", object{"events": events}, &stored); err != nil {
		return err
	}
	for _, e := range stored.Events {
		c.apply(e)
	}
	return nil
}

// later records a result that is safe to lose, with the next append.
func (c *Context) later(e event) error {
	if c.replay != nil {
		c.leave(c.pending())
	}
	c.apply(e)
	c.mu.Lock()
	c.buffer = append(c.buffer, e)
	c.buffered += len(e.Data)
	full := c.buffered > maxPayload
	c.mu.Unlock()
	if full {
		return c.append()
	}
	return nil
}

// check ends the claim if err says that the run is no longer ours or does not
// match. Any other refusal is returned, for the workflow function.
func (c *Context) check(err error) error {
	if err == nil {
		return nil
	}
	if c.ctx.Err() != nil {
		c.log.Warn("run abandoned", "cause", context.Cause(c.ctx))
		c.exit()
	}
	var e *APIError
	if !errors.As(err, &e) {
		c.refused = true
		return err
	}
	switch e.Code {
	case "invalid_state":
		c.block(e.Message)
	case "stale_lease", "not_found", "unauthorized", "forbidden", "protocol_mismatch", "unexpected_response":
		c.log.Warn("run abandoned", "error", err)
		c.exit()
	}
	c.refused = true
	return &Error{Code: e.Code, Message: e.Message}
}

// exit stops the workflow goroutine. User code cannot catch it.
func (c *Context) exit() {
	c.ended = true
	runtime.Goexit()
}

// end makes the last call of a claim.
func (c *Context) end(call string, body object) {
	if err := c.check(c.post(call, body, nil)); err != nil {
		c.log.Error("run abandoned", "call", call, "error", err)
	}
	c.exit()
}

func (c *Context) block(message string) {
	if c.replay != nil {
		c.replay.broken = message
		c.ended = true
		runtime.Goexit()
	}
	c.log.Error("run blocked", "reason", message)
	c.ended = true // a refusal must not come back here
	if err := c.post("finish", object{"status": "blocked", "error": &Error{Code: "blocked", Message: message}}, nil); err != nil {
		c.log.Error("run abandoned", "error", err)
	}
	runtime.Goexit()
}

func (c *Context) suspend(wake *time.Time) {
	if err := c.check(c.append()); err != nil {
		c.log.Warn("results of read-only steps are lost", "error", err)
	}
	c.end("suspend", object{"wake_at": wake})
}

// checkpoint is called before anything new begins. It reports whether an unwind
// has closed the function body.
func (c *Context) checkpoint() (closed bool) {
	if c.replay != nil {
		c.leave(c.pending())
	}
	c.mu.Lock()
	stopping, begin := c.stopping, c.cancelled && c.unwind == nil
	c.mu.Unlock()
	if stopping {
		_ = c.check(c.append()) // what is lost is safe to repeat
		c.end("release", object{})
	}
	if begin {
		c.startUnwind()
	}
	return c.unwind != nil
}

// startUnwind stores what this worker has seen and learns which commands raise
// ErrCancelled, now and in every later replay.
func (c *Context) startUnwind() {
	if c.replay != nil {
		c.leave("fails and undoes its steps")
	}
	seen := []int{}
	for _, p := range c.pos {
		if p != nil && p.done != nil && (p.done.Type == "child_done" || p.done.Type == "http_done") {
			seen = append(seen, p.seq)
		}
	}
	raw, _ := json.Marshal(object{"seen": seen})
	err := c.append(event{Type: "unwind_started", Data: raw})
	if code := apiCode(err); code == "history_full" || code == "too_large" {
		// the undo must not wait for results that no recorded effect depends on
		c.mu.Lock()
		c.buffer, c.buffered = nil, 0
		c.mu.Unlock()
		c.refused = true
		err = c.append(event{Type: "unwind_started", Data: raw})
	}
	if apiCode(err) == "invalid_state" { // an HTTP call is on the wire
		c.suspend(nil)
	}
	if err := c.check(err); err != nil {
		c.log.Error("run abandoned", "error", err)
		c.exit()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pos = c.pos[:c.unwind.AtSeq] // the rest recorded nothing
	c.low = min(c.low, len(c.pos))
	c.stepCancel(nil)
	c.stepCtx, c.stepCancel = context.WithCancelCause(c.ctx)
}

// key is the idempotency key of the step at a position.
func (c *Context) key(seq int) string {
	generation := 0
	for _, from := range c.task.Resets {
		if from <= seq {
			generation++
		}
	}
	return fmt.Sprintf("%s:%d:%d", c.task.Run.ID, seq, generation)
}

// settle ends the run after the function has returned.
func (c *Context) settle(out any, err error) {
	if p := c.unused(); p != nil {
		c.block(fmt.Sprintf("position %d of the history is %q, but the workflow returned without it", p.seq, p.name))
	}
	var output json.RawMessage
	if err == nil {
		output, err = encode(out)
	}
	var next continueAsNew
	if c.unwind != nil && errors.As(err, &next) {
		err = c.continueAs(next.input, true) // the refusal that began the unwind
	}
	if c.unwind == nil {
		compensate := slices.ContainsFunc(c.undos, c.needed)
		if errors.As(err, &next) {
			if err = c.continueAs(next.input, compensate); err == nil {
				c.exit()
			}
		}
		if err == nil {
			c.finish(object{"status": "succeeded", "output": output})
		}
		// without anything to undo there is no unwind, so that a retry can
		// begin at the failed step
		c.mu.Lock()
		cancelled := c.cancelled
		c.mu.Unlock()
		if cancelled || compensate {
			c.startUnwind()
		}
	}
	if c.unwind == nil {
		body := object{"status": "dead", "error": failure(err)}
		var seqs []int
		after := 0
		failedAt(err, func(e *Error) {
			seqs = append(seqs, e.seq)
			after = max(after, e.next)
		})
		if seqs != nil {
			body["failed_seqs"], body["next_seq"] = seqs, after
		}
		c.finish(body)
	}
	failed := c.compensate()
	switch {
	case len(failed) > 0:
		c.finish(object{"status": "dead", "error": failure(&Error{Code: "compensation_failed", Message: strings.Join(failed, "; ")})})
	case c.unwind.Reason != "error":
		c.finish(object{"status": "cancelled"})
	case err == nil:
		err = errors.New("the run failed before its compensations ran")
	}
	c.finish(object{"status": "dead", "error": failure(err)})
}

func (c *Context) finish(body object) {
	if err := c.check(c.append()); err != nil {
		c.log.Warn("results of read-only steps are lost", "error", err)
	}
	c.verify(body)
	c.end("finish", body)
}

func (c *Context) continueAs(input any, compensate bool) error {
	if compensate {
		return &Error{Code: "invalid_state", Message: "cannot continue as new: the run has steps with a compensation"}
	}
	raw, err := encode(input)
	if err != nil {
		return err
	}
	if err := c.check(c.append()); err != nil {
		return err
	}
	body := object{"status": "continued", "input": raw}
	c.verify(body)
	err = c.post("finish", body, nil)
	if apiCode(err) == "invalid_state" {
		c.refused = true
		return &Error{Code: "invalid_state", Message: "cannot continue as new: " + err.Error()}
	}
	return c.check(err)
}

// wait issues a command whose result the server writes.
func (c *Context) wait(kind, name string, input any, typ string, data object) (json.RawMessage, error) {
	c.enter()
	raw, err := encode(input)
	if err != nil {
		return nil, err
	}
	p := c.take(kind, name, raw, false, false)
	if c.result(p) == nil && p != nil && c.unwind == nil && !c.checkpoint() {
		if !p.started {
			if err := c.check(c.append(newEvent(p, typ, data))); err != nil {
				return nil, err
			}
		}
		c.suspend(p.wait)
	}
	return c.value(p)
}

// Sleep waits without holding a worker.
func (c *Context) Sleep(d time.Duration) error {
	_, err := c.wait("sleep", "sleep", millis(d), "sleep_started", object{"delay_ms": millis(d)})
	return err
}

// SleepUntil waits until t, which must come from the input, a result or Now.
func (c *Context) SleepUntil(t time.Time) error {
	_, err := c.wait("sleep", "sleep", t.UTC(), "sleep_started", object{"wake_at": t.UTC()})
	return err
}

// WaitSignal waits for a signal with this name. With a timeout above 0 it gives
// up after that time and returns ErrTimeout.
func WaitSignal[T any](c *Context, name string, timeout time.Duration) (T, error) {
	data := object{}
	if timeout > 0 {
		data["timeout_ms"] = millis(timeout)
	}
	return decode[T](c.wait("signal", name, millis(timeout), "signal_waiting", data))
}

// marker returns a recorded value. It is buffered: until an effect starts,
// nothing can depend on it. An unwind that closes the function returns the value
// unrecorded, since no command can use it any more.
func marker[T any](c *Context, name string, value func(*position) T) T {
	c.enter()
	p := c.take("marker", name, json.RawMessage("null"), false, false)
	if p != nil && c.result(p) == nil {
		// a refusal comes again at the next append, which can report it
		_ = c.check(c.later(newEvent(p, "marker", object{"value": value(p)})))
	}
	v, err := decode[T](c.value(p))
	if err != nil {
		return value(p)
	}
	return v
}

// Now returns the time at which this call was first reached.
func (c *Context) Now() time.Time {
	return marker(c, "now", func(*position) time.Time { return c.now() })
}

// UUID returns a random-looking ID that is the same in every replay.
func (c *Context) UUID() string {
	return marker(c, "uuid", func(p *position) string {
		if p == nil {
			return uuid.New().String()
		}
		sum := sha256.Sum256([]byte("uuid:" + c.key(p.seq)))
		id := uuid.UUID(sum[:16])
		id[6], id[8] = id[6]&0x0f|0x80, id[8]&0x3f|0x80 // version 8
		return id.String()
	})
}

// Version reports whether this run takes the new path of a change. Runs that
// passed this place before the change was deployed get false.
func (c *Context) Version(change string) bool {
	c.enter()
	name := "version:" + change
	fp := fingerprint("marker", name, json.RawMessage("null"))
	end := len(c.pos)
	if c.unwind != nil {
		end = c.unwind.AtSeq
	}
	for _, p := range c.pos[c.low:end] {
		if p != nil && p.started && !p.used {
			if p.fp != fp {
				return false
			}
			break
		}
	}
	return marker(c, name, func(*position) bool { return true })
}
