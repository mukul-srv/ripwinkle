package ripwinkle

import (
	"context"
	"encoding/json"
	"net/url"
	"strconv"
	"strings"
	"time"
)

func runPath(id, action string) string { return "/v1/runs/" + url.PathEscape(id) + "/" + action }

// Retry runs a dead or blocked run again. A run whose deadline has passed needs
// a new one, from now; 0 gives none. It is sent only once, so that a repeat
// cannot retry a run that has failed again.
func (c *Client) Retry(ctx context.Context, id string, deadline time.Duration) (*Run, error) {
	body := map[string]any{}
	if deadline > 0 {
		body["deadline_ms"] = millis(deadline)
	}
	run := &Run{}
	if err := c.do(ctx, callTimeout, 1, "POST", runPath(id, "retry"), body, run); err != nil {
		return nil, err
	}
	return run, nil
}

// Fork starts a new run that keeps the results of a run below position fromSeq.
// A nil input keeps the input of that run. It is sent only once, because a
// repeat would start a second run.
func (c *Client) Fork(ctx context.Context, id string, fromSeq int, input any) (*Run, error) {
	body := map[string]any{"from_seq": fromSeq}
	if input != nil {
		raw, err := encode(input)
		if err != nil {
			return nil, err
		}
		body["input"] = raw
	}
	run := &Run{}
	if err := c.do(ctx, callTimeout, 1, "POST", runPath(id, "fork"), body, run); err != nil {
		return nil, err
	}
	return run, nil
}

// Dismiss takes a dead run out of the dead list and the counts. The server
// prunes it after the retention time.
func (c *Client) Dismiss(ctx context.Context, id string) (*Run, error) {
	run := &Run{}
	if err := c.do(ctx, callTimeout, clientTries, "POST", runPath(id, "dismiss"), struct{}{}, run); err != nil {
		return nil, err
	}
	return run, nil
}

// ListOptions filter a list of runs. All that are set apply together.
type ListOptions struct {
	Status         []string // any of these
	Workflow       string
	Queue          string
	Worker         string // the last that claimed the run
	Parent         string
	ConcurrencyKey string
	IdempotencyKey string
	WaitingFor     string // a signal name, or "*" for any
	CreatedAfter   time.Time
	CreatedBefore  time.Time
	Dismissed      *bool  // nil: both
	Summary        bool   // no Input, Output or Error, but ErrorPreview
	Cursor         string // of the previous page
	Limit          int    // default 50, at most 500
}

// List returns one page of runs, newest first, and the cursor of the next page,
// which is empty on the last one.
func (c *Client) List(ctx context.Context, o ListOptions) (runs []*Run, next string, err error) {
	q := url.Values{}
	set := func(name, value string) {
		if value != "" {
			q.Set(name, value)
		}
	}
	set("status", strings.Join(o.Status, ","))
	set("workflow", o.Workflow)
	set("queue", o.Queue)
	set("worker", o.Worker)
	set("parent", o.Parent)
	set("concurrency_key", o.ConcurrencyKey)
	set("idempotency_key", o.IdempotencyKey)
	set("waiting_for", o.WaitingFor)
	set("cursor", o.Cursor)
	for name, t := range map[string]time.Time{"created_after": o.CreatedAfter, "created_before": o.CreatedBefore} {
		if !t.IsZero() {
			q.Set(name, t.Format(time.RFC3339Nano))
		}
	}
	if o.Dismissed != nil {
		q.Set("dismissed", strconv.FormatBool(*o.Dismissed))
	}
	if o.Summary {
		q.Set("view", "summary")
	}
	if o.Limit > 0 {
		q.Set("limit", strconv.Itoa(o.Limit))
	}
	var out struct {
		Runs []*Run `json:"runs"`
		Next string `json:"next_cursor"`
	}
	if err := c.do(ctx, callTimeout, clientTries, "GET", "/v1/runs?"+q.Encode(), nil, &out); err != nil {
		return nil, "", err
	}
	return out.Runs, out.Next, nil
}

// Schedule starts runs of a workflow at the times of a cron expression.
type Schedule struct {
	Cron     string // five fields or a descriptor such as "@daily", in UTC unless it starts with "TZ="
	Workflow string
	Input    any
	Queue    string // default "default"
	Overlap  string // "skip" or "allow"
	Paused   *bool  // nil: the current value stays
}

// SetSchedule creates or replaces the schedule with this name.
func (c *Client) SetSchedule(ctx context.Context, name string, s Schedule) error {
	input, err := encode(s.Input)
	if err != nil {
		return err
	}
	return c.do(ctx, callTimeout, clientTries, "PUT", "/v1/schedules/"+url.PathEscape(name), struct {
		Cron     string          `json:"cron"`
		Workflow string          `json:"workflow"`
		Input    json.RawMessage `json:"input"`
		Queue    string          `json:"queue,omitempty"`
		Overlap  string          `json:"overlap"`
		Paused   *bool           `json:"paused,omitempty"`
	}{s.Cron, s.Workflow, input, s.Queue, s.Overlap, s.Paused}, nil)
}

// DeleteSchedule removes a schedule.
func (c *Client) DeleteSchedule(ctx context.Context, name string) error {
	return c.do(ctx, callTimeout, clientTries, "DELETE", "/v1/schedules/"+url.PathEscape(name), nil, nil)
}

// QueueConfig is the whole configuration of a queue. A nil limit is no limit.
type QueueConfig struct {
	MaxRunning       *int     `json:"max_running,omitempty"`
	MaxRunningPerKey *int     `json:"max_running_per_key,omitempty"`
	MaxDepth         *int     `json:"max_depth,omitempty"`
	StartsPerSecond  *float64 `json:"starts_per_second,omitempty"`
	Paused           bool     `json:"paused"`
}

// SetQueue replaces the configuration of a queue: what is not given is removed.
func (c *Client) SetQueue(ctx context.Context, name string, q QueueConfig) error {
	return c.do(ctx, callTimeout, clientTries, "PUT", "/v1/queues/"+url.PathEscape(name), q, nil)
}
