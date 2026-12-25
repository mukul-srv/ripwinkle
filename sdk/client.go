// Package ripwinkle is the Go SDK: a client that starts and controls runs, and
// a worker that executes workflow functions.
//
// A workflow function is run again from the top after every wait or crash.
// Commands (Step, Sleep, WaitSignal and so on) that finished before return
// their recorded result. Everything else in the function must therefore give
// the same values each time: put clocks, randomness and I/O in steps, or use
// Context.Now and Context.UUID. Deferred calls run at every wait too. Before a
// run ends, the function runs once more in memory, to check that it does.
//
// "ripwinkle vet" finds many mistakes in the source, Torture crashes a workflow
// at every point in a test, and Replay checks new code against old runs.
package ripwinkle

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strings"
	"time"
	"uuid"
)

// Client talks to a Ripwinkle server.
type Client struct {
	URL   string
	Token string
	HTTP  *http.Client
}

func NewClient(url, token string) *Client {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.MaxIdleConnsPerHost = 100
	return &Client{URL: strings.TrimRight(url, "/"), Token: token, HTTP: &http.Client{Transport: t}}
}

const (
	callTimeout = 15 * time.Second
	clientTries = 5
	forever     = 0 // tries, until the context ends
)

// do sends one request, again if the server cannot be reached or is not able to
// answer. Each request of the protocol may be repeated.
func (c *Client) do(ctx context.Context, timeout time.Duration, tries int, method, path string, body, out any) error {
	var raw []byte
	if body != nil {
		var err error
		if raw, err = json.Marshal(body); err != nil {
			return err
		}
	}
	for n := 1; ; n++ {
		again, err := c.once(ctx, timeout, method, path, raw, out)
		if err == nil || !again || n == tries {
			return err
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(rand.N(min(100*time.Millisecond<<min(n, 10), 2*time.Second))):
		}
	}
}

func (c *Client) once(ctx context.Context, timeout time.Duration, method, path string, raw []byte, out any) (again bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, c.URL+path, bytes.NewReader(raw))
	if err != nil {
		return false, err
	}
	req.Header.Set("Ripwinkle-Protocol", "1")
	req.Header.Set("Content-Type", "application/json")
	if c.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.Token)
	}
	res, err := c.HTTP.Do(req)
	if err != nil {
		return true, err
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	if err != nil {
		return true, err
	}
	if res.StatusCode >= 300 {
		var e struct{ Error APIError }
		if json.Unmarshal(data, &e) != nil || e.Error.Code == "" {
			e.Error = APIError{Code: "unexpected_response", Message: res.Status}
		}
		e.Error.Status = res.StatusCode
		return res.StatusCode >= 500, &e.Error
	}
	if out == nil {
		return false, nil
	}
	return false, json.Unmarshal(data, out)
}

// Run is the state of a run.
type Run struct {
	ID           string          `json:"id"`
	Workflow     string          `json:"workflow"`
	Queue        string          `json:"queue"`
	Status       string          `json:"status"` // queued, running, waiting, succeeded, dead, cancelled, blocked or continued
	Input        json.RawMessage `json:"input"`
	Output       json.RawMessage `json:"output"`
	Error        *Error          `json:"error"`
	Crashes      int             `json:"crashes"`
	CancelReason string          `json:"cancel_reason"`
	ParentID     string          `json:"parent_id"`
	CreatedAt    time.Time       `json:"created_at"`
	FinishedAt   *time.Time      `json:"finished_at"`
	DismissedAt  *time.Time      `json:"dismissed_at"`
	ErrorPreview string          `json:"error_preview"` // in a summary, in place of Input, Output and Error
}

// StartOptions of a run. The zero value is fine.
type StartOptions struct {
	Queue          string // default "default"; for a child, the queue of its parent
	Priority       int
	IdempotencyKey string // a second start with the same key returns the first run
	ConcurrencyKey string
	Delay          time.Duration
	Deadline       time.Duration // from now
	MaxCrashes     *int
}

type startBody struct {
	Workflow       string          `json:"workflow"`
	Input          json.RawMessage `json:"input"`
	Queue          string          `json:"queue,omitempty"`
	Priority       int             `json:"priority,omitempty"`
	IdempotencyKey string          `json:"idempotency_key,omitempty"`
	ConcurrencyKey string          `json:"concurrency_key,omitempty"`
	DelayMS        int64           `json:"delay_ms,omitempty"`
	DeadlineMS     int64           `json:"deadline_ms,omitempty"`
	MaxCrashes     *int            `json:"max_crashes,omitempty"`
	Detached       bool            `json:"detached,omitempty"`
}

func (o StartOptions) body(workflow string, input json.RawMessage) startBody {
	return startBody{Workflow: workflow, Input: input, Queue: o.Queue, Priority: o.Priority,
		IdempotencyKey: o.IdempotencyKey, ConcurrencyKey: o.ConcurrencyKey, DelayMS: millis(o.Delay),
		DeadlineMS: millis(o.Deadline), MaxCrashes: o.MaxCrashes}
}

// millis rounds up, so that a short wait is not no wait.
func millis(d time.Duration) int64 {
	return int64((max(d, 0) + time.Millisecond - 1) / time.Millisecond)
}

// Start creates a run.
func (c *Client) Start(ctx context.Context, workflow string, input any, o StartOptions) (*Run, error) {
	raw, err := encode(input)
	if err != nil {
		return nil, err
	}
	if o.IdempotencyKey == "" {
		o.IdempotencyKey = uuid.New().String()
	}
	run := &Run{}
	if err := c.do(ctx, callTimeout, clientTries, "POST", "/v1/runs", o.body(workflow, raw), run); err != nil {
		return nil, err
	}
	return run, nil
}

// Get returns the run with this ID, also if it has continued as a new one.
func (c *Client) Get(ctx context.Context, id string) (*Run, error) {
	return c.get(ctx, id, "")
}

func (c *Client) get(ctx context.Context, id, query string) (*Run, error) {
	run := &Run{}
	if err := c.do(ctx, callTimeout, clientTries, "GET", "/v1/runs/"+url.PathEscape(id)+query, nil, run); err != nil {
		return nil, err
	}
	return run, nil
}

// Signal sends a signal to a run. A repeat with the same non-empty key does
// nothing.
func (c *Client) Signal(ctx context.Context, id, name string, payload any, key string) error {
	raw, err := encode(payload)
	if err != nil {
		return err
	}
	if key == "" {
		key = uuid.New().String()
	}
	return c.do(ctx, callTimeout, clientTries, "POST", "/v1/runs/"+url.PathEscape(id)+"/signals",
		map[string]any{"name": name, "payload": raw, "idempotency_key": key}, nil)
}

// Cancel asks a run to stop and compensate. With force, a run that no worker
// has is ended at once without compensations.
func (c *Client) Cancel(ctx context.Context, id string, force bool) error {
	return c.do(ctx, callTimeout, clientTries, "POST", "/v1/runs/"+url.PathEscape(id)+"/cancel",
		map[string]any{"force": force}, nil)
}

// Result waits until the run ends, follows ContinueAsNew and decodes the output
// into out, which may be nil. A run that did not succeed gives an *Error. A
// blocked run counts as ended, with code "blocked".
func (c *Client) Result(ctx context.Context, id string, out any) error {
	// shortcut: polls, at most once per second; use the event stream when many
	// clients wait for long runs
	for pause := 50 * time.Millisecond; ; pause = min(pause*3/2, time.Second) {
		run, err := c.get(ctx, id, "?follow=true")
		if err != nil {
			return err
		}
		switch run.Status {
		case "succeeded":
			if out == nil {
				return nil
			}
			return json.Unmarshal(run.Output, out)
		case "dead", "cancelled", "blocked":
			e := &Error{Code: run.Status, Message: "the run is " + run.Status}
			if run.Error != nil {
				e.Message = run.Error.Message
				if run.Status == "dead" && run.Error.Code != "" {
					e.Code = run.Error.Code
				}
			}
			return e
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pause):
		}
	}
}
