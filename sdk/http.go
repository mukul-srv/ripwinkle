package ripwinkle

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"
)

// Request is an HTTP call for the engine to make. {{secret:NAME}} in the URL, a
// header or the body is replaced by a secret of the server.
type Request struct {
	Method  string            `json:"method"`
	URL     string            `json:"url"`
	Headers map[string]string `json:"headers,omitempty"`
	Body    []byte            `json:"body,omitempty"`
}

// Response is any complete answer, also a 4xx or 5xx one.
type Response struct {
	Status    int               `json:"status"`
	Headers   map[string]string `json:"headers,omitempty"`
	Body      []byte            `json:"body,omitempty"`
	Truncated bool              `json:"truncated,omitempty"` // the body was over 1 MiB
}

// WithKey lets the engine repeat an HTTPStep whose outcome is unknown. It sends
// the key of the step in this header, "Idempotency-Key" if it is empty.
func WithKey(header string) Option {
	if header == "" {
		header = "Idempotency-Key"
	}
	return func(o *options) { o.keyHeader = header }
}

// HTTPStep lets the engine make a call, so that no crash of this worker can
// lose its outcome. If the outcome is unknown all the same, it fails with
// ErrOutcomeUnknown, unless WithKey or WithCheck says what to do. The retries
// are for calls that were not sent.
func HTTPStep(c *Context, name string, r Request, opts ...Option) (*Response, error) {
	o, err := build(opts)
	if err != nil {
		return nil, err
	}
	return decode[*Response](c.http(name, r, o, ""))
}

// http issues a call. undoKey is set for one that compensates.
func (c *Context) http(name string, r Request, o options, undoKey string) (json.RawMessage, error) {
	c.enter()
	if o.readOnly || o.keyHeader != "" && (o.check != nil || o.atMostOnce) || undoKey != "" && o.compensated() {
		return nil, &Error{Step: name, Code: "invalid", Message: "the options do not fit an HTTP call"}
	}
	undoing := undoKey != ""
	kind, id := "http", any(r)
	if undoing {
		kind, id = "undo", undoKey
	}
	raw, err := encode(id)
	if err != nil {
		return nil, err
	}
	p := c.take(kind, name, raw, false, undoing)
	if p == nil {
		return nil, ErrCancelled
	}
	key := undoKey
	if !undoing {
		key = c.key(p.seq)
		if o.compensated() {
			c.undos = append(c.undos, undo{name, p, key + ":undo", o})
		}
	}
	if c.result(p) != nil || c.unwind != nil && !undoing || c.checkpoint() && !undoing {
		return c.value(p)
	}

	data := object{"method": r.Method, "url": r.URL}
	if len(r.Headers) > 0 {
		data["headers"] = r.Headers
	}
	if utf8.Valid(r.Body) {
		data["body"] = string(r.Body)
	} else {
		data["body_base64"] = r.Body
	}
	switch {
	case o.keyHeader != "":
		data["mode"], data["key"], data["key_header"] = "key", key, o.keyHeader
	case o.check != nil:
		data["mode"] = "check"
	}
	if o.timeout > 0 {
		data["timeout_ms"] = millis(o.timeout)
	}
	if o.retry.Attempts > 0 {
		data["max_attempts"] = o.retry.Attempts
	}
	if o.compensated() {
		data["undo"] = true
	}

	next := newEvent(p, "http_requested", data)
	if p.started {
		if p.unknown == 0 {
			c.suspend(nil)
		}
		result, happened, err := c.lookUp(o, key)
		if c.checkpoint() && !undoing {
			return c.value(p)
		}
		switch {
		case err != nil:
			next = newEvent(p, "http_done", object{"outcome": "unknown",
				"error": &Error{Code: ErrOutcomeUnknown.Code, Message: "the check failed: " + failure(err).Message}})
		case happened:
			next = newEvent(p, "http_done", object{"outcome": "checked", "result": result})
		default:
			data["after"] = p.unknown
			next = newEvent(p, "http_requested", data)
		}
	}
	if err := c.check(c.append(next)); err != nil {
		return nil, err
	}
	if c.result(p) == nil {
		c.suspend(nil)
	}
	return c.value(p)
}

// undoByHTTP makes the call that compensates a step. An answer other than 2xx is
// a failed attempt. Only a call with a key is safe to repeat after one.
func (c *Context) undoByHTTP(u undo, r Request, o options) error {
	for n := 1; ; n++ {
		if _, err := c.http(u.name, r, o, u.key); err != nil {
			return err
		}
		var d struct {
			Outcome string `json:"outcome"`
			Status  int    `json:"status"`
		}
		if err := json.Unmarshal(c.issued[len(c.issued)-1].done.Data, &d); err != nil {
			return err
		}
		if d.Outcome != "answered" || d.Status/100 == 2 {
			return nil
		}
		if o.keyHeader == "" || n >= o.retry.attempts() {
			return &Error{Code: "http_status", Message: fmt.Sprintf("the answer has status %d", d.Status)}
		}
		raw, err := encode(fmt.Sprintf("%s:%d", u.key, n))
		if err != nil {
			return err
		}
		p := c.take("sleep", u.name, raw, false, true)
		if c.result(p) != nil {
			continue
		}
		c.checkpoint()
		if !p.started {
			if err := c.check(c.append(newEvent(p, "sleep_started", object{"delay_ms": millis(o.retry.delay(n))}))); err != nil {
				return err
			}
		}
		c.suspend(p.wait)
	}
}

// lookUp runs the check of a call whose outcome is unknown. It is tried again
// here, because the engine records no failed attempts of a check.
func (c *Context) lookUp(o options, key string) (raw json.RawMessage, happened bool, err error) {
	if o.check == nil {
		return nil, false, errors.New("the workflow has none any more")
	}
	c.mu.Lock()
	ctx := c.stepCtx
	c.mu.Unlock()
	timeout := o.timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	c.inStep = true
	defer func() { c.inStep = false }()
	for n := 1; ; n++ {
		limited, cancel := context.WithTimeout(context.WithValue(ctx, keyOf{}, key), timeout)
		var v any
		v, err = protect(c.log, func() (v any, err error) {
			v, happened, err = o.check(limited)
			return v, err
		})
		cancel()
		if err == nil && happened {
			raw, err = encode(v)
		}
		if err == nil || n >= o.retry.attempts() || errors.As(err, new(permanent)) {
			return raw, happened, err
		}
		select {
		case <-ctx.Done():
			return nil, false, err
		case <-time.After(o.retry.delay(n)):
		}
	}
}

// response reads an http_done event. The error only says that there is none.
func response(data json.RawMessage) (json.RawMessage, error) {
	var d struct {
		Outcome    string            `json:"outcome"`
		Status     int               `json:"status"`
		Headers    map[string]string `json:"headers"`
		Body       string            `json:"body"`
		BodyBase64 []byte            `json:"body_base64"`
		Truncated  bool              `json:"truncated"`
		Result     json.RawMessage   `json:"result"`
	}
	if err := json.Unmarshal(data, &d); err != nil {
		return nil, err
	}
	switch d.Outcome {
	case "checked":
		return d.Result, nil
	case "answered":
		body := d.BodyBase64
		if body == nil {
			body = []byte(d.Body)
		}
		return json.Marshal(Response{d.Status, d.Headers, body, d.Truncated})
	}
	return nil, errors.New(d.Outcome)
}
