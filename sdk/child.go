package stepwell

import (
	"encoding/json"
	"time"
)

// ChildOptions of a child run. IdempotencyKey is not used: the position in the
// parent identifies the child.
type ChildOptions struct {
	StartOptions
	Detached bool // the child goes on when the parent ends or is cancelled
}

// Child is a started child run.
type Child[O any] struct {
	c   *Context
	pos *position
}

// ID returns the ID of the child run.
func (ch *Child[O]) ID() string { return ch.pos.child }

// StartChild starts another workflow and does not wait for it.
func StartChild[O any](c *Context, workflow string, input any, o ChildOptions) (*Child[O], error) {
	c.enter()
	raw, err := encode(input)
	if err != nil {
		return nil, err
	}
	p := c.take("child", workflow, raw, false, false)
	if p == nil {
		return nil, ErrCancelled
	}
	if p.started { // also in an unwind: the steps after it need their undo
		return &Child[O]{c, p}, nil
	}
	if c.unwind != nil || c.checkpoint() {
		return nil, ErrCancelled
	}
	if err := c.check(c.append()); err != nil {
		return nil, err
	}
	o.IdempotencyKey = ""
	body := o.body(workflow, raw)
	body.Detached = o.Detached
	var child struct {
		ID string `json:"id"`
	}
	err = c.post("children", object{"seq": p.seq, "name": p.name, "fp": p.fp, "run": body}, &child)
	if apiCode(err) == "queue_full" { // give the worker slot to the runs that fill it
		wake := c.now().Add(time.Second)
		c.suspend(&wake)
	}
	if err := c.check(err); err != nil {
		return nil, err
	}
	data, _ := json.Marshal(object{"child_run_id": child.ID})
	c.apply(event{Seq: &p.seq, Type: "child_started", Data: data})
	return &Child[O]{c, p}, nil
}

// Result waits for the child to end. A child that did not succeed gives an
// Error with code "child_dead" or "child_cancelled".
func (ch *Child[O]) Result() (O, error) {
	c := ch.c
	c.enter()
	if c.result(ch.pos) == nil && c.unwind == nil && !c.checkpoint() {
		c.suspend(nil)
	}
	return decode[O](c.value(ch.pos))
}
