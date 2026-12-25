package ripwinkle

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"net/http"
	"os"
	"path"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

var update = flag.Bool("update", false, "write the expected calls of the conformance histories")

const conformance = "../testdata/conformance/"

func readJSON(t *testing.T, file string, out any) {
	t.Helper()
	raw, err := os.ReadFile(conformance + file)
	must(t, err)
	must(t, json.Unmarshal(raw, out))
}

func TestConformanceFingerprints(t *testing.T) {
	var vectors []struct {
		Kind, Name, FP string
		Input          json.RawMessage
	}
	readJSON(t, "fingerprints.json", &vectors)
	for _, v := range vectors {
		if got := fingerprint(v.Kind, v.Name, v.Input); got != v.FP {
			t.Errorf("%s %s %s: %s, want %s", v.Kind, v.Name, v.Input, got, v.FP)
		}
	}
}

type failSpec struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Permanent bool   `json:"permanent,omitempty"`
}

type op struct {
	Op       string    `json:"op"`
	Name     string    `json:"name,omitempty"`
	Input    any       `json:"input,omitempty"`
	Mode     string    `json:"mode,omitempty"`
	Found    string    `json:"found,omitempty"`
	Fail     *failSpec `json:"fail,omitempty"`
	Catch    bool      `json:"catch,omitempty"`
	Undo     bool      `json:"undo,omitempty"`
	UndoHTTP *struct {
		Method string `json:"method"`
		URL    string `json:"url"`
	} `json:"undoHttp,omitempty"`
	Steps    []op   `json:"steps,omitempty"`
	MS       int64  `json:"ms,omitempty"`
	Time     string `json:"time,omitempty"`
	Timeout  int64  `json:"timeout,omitempty"`
	Workflow string `json:"workflow,omitempty"`
	Show     bool   `json:"show,omitempty"`
	Hide     bool   `json:"hide,omitempty"`
	Change   string `json:"change,omitempty"`
	Then     []op   `json:"then,omitempty"`
	Else     []op   `json:"else,omitempty"`
	Request  *struct {
		Method  string            `json:"method"`
		URL     string            `json:"url"`
		Headers map[string]string `json:"headers"`
		Body    string            `json:"body"`
	} `json:"request,omitempty"`
	Key     bool   `json:"key,omitempty"`
	Check   string `json:"check,omitempty"`
	Code    string `json:"code,omitempty"`
	Message string `json:"message,omitempty"`
}

type conformanceCase struct {
	Name    string `json:"name"`
	Program []op   `json:"program"`
	Task    struct {
		Events         []event         `json:"events"`
		Pages          [][]event       `json:"pages,omitempty"`
		Resets         []int           `json:"resets,omitempty"`
		ResetPositions []resetPosition `json:"reset_positions,omitempty"`
		CancelReason   string          `json:"cancel_reason,omitempty"`
	} `json:"task"`
	Unwind object   `json:"unwind,omitempty"`
	Want   [][2]any `json:"want"`
}

// script records the calls of a worker and answers them like the server.
type script struct {
	conformanceCase
	mu    sync.Mutex
	calls [][2]any
	id    int
}

func (s *script) RoundTrip(r *http.Request) (*http.Response, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	call := path.Base(r.URL.Path)
	var out any = object{}
	if call == "history" {
		n := len(r.URL.Query().Get("cursor"))
		next := strings.Repeat("x", n+1)
		if n == len(s.Task.Pages) {
			next = ""
		}
		out = object{"events": s.Task.Pages[n-1], "next": next}
	} else {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			return nil, err
		}
		var body object
		if err := json.Unmarshal(raw, &body); err != nil {
			return nil, err
		}
		delete(body, "epoch")
		if call == "children" {
			out = object{"id": "child-1"}
		}
		if events, ok := body["events"].([]any); ok {
			var stored []any
			for _, e := range events {
				e := e.(object)
				s.id++
				data := object{}
				given, _ := e["data"].(object)
				for k, v := range given {
					data[k] = v
				}
				switch e["type"] {
				case "unwind_started":
					for k, v := range s.Unwind {
						data[k] = v
					}
				case "step_attempt_failed":
					data["retry_at"] = "2099-01-01T00:00:00Z"
				case "sleep_started":
					if data["wake_at"] == nil {
						data["wake_at"] = "2099-01-01T00:00:00Z"
					}
				case "signal_waiting":
					if data["timeout_ms"] != nil {
						data["timeout_at"] = "2099-01-01T00:00:00Z"
					}
				}
				stored = append(stored, object{"id": 1000 + s.id, "seq": e["seq"], "type": e["type"], "name": e["name"], "fp": e["fp"], "data": data})
				delete(given, "started_at")
				delete(given, "retry_delay_ms")
				if e["type"] == "marker" && e["name"] == "now" {
					given["value"] = "now"
				}
				if e["type"] == "sleep_started" && e["name"] != "sleep" {
					delete(given, "delay_ms") // the random pause of an undo by HTTP
				}
			}
			out = object{"events": stored}
		}
		s.calls = append(s.calls, [2]any{call, body})
	}
	raw, err := json.Marshal(out)
	return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(bytes.NewReader(raw))}, err
}

func (s *script) note(what string, body object) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, [2]any{what, body})
}

func (s *script) call(out *any, o op) *Call {
	var opts []Option
	switch o.Mode {
	case "readOnly":
		opts = append(opts, ReadOnly())
	case "atMostOnce":
		opts = append(opts, AtMostOnce())
	case "check":
		opts = append(opts, WithCheck(func(context.Context) (any, bool, error) { return o.Found, o.Found != "", nil }))
	}
	if o.Undo {
		opts = append(opts, WithCompensation(func(ctx context.Context, result *any) error {
			note := object{"key": Key(ctx), "step_key": StepKey(ctx), "known": result != nil}
			if result != nil {
				note["result"] = *result
			}
			s.note("undo", note)
			return nil
		}))
	}
	if o.UndoHTTP != nil {
		opts = append(opts, WithHTTPCompensation(func(*any) Request { return Request{Method: o.UndoHTTP.Method, URL: o.UndoHTTP.URL} }, WithKey("")))
	}
	return Into(out, o.Name, o.Input, func(ctx context.Context, _ any) (any, error) {
		if o.Fail != nil {
			err := error(&Error{Code: o.Fail.Code, Message: o.Fail.Message})
			if o.Fail.Permanent {
				err = Permanent(err)
			}
			return nil, err
		}
		return Key(ctx), nil
	}, opts...)
}

func (s *script) run(c *Context, program []op) (out []any, err error) {
	out = []any{}
	for _, o := range program {
		var got []any
		var err error
		one := func(v any, e error) { got, err = []any{v}, e }
		switch o.Op {
		case "step":
			var v any
			err = Parallel(c, s.call(&v, o))
			one(v, err)
		case "parallel":
			got = make([]any, len(o.Steps))
			var calls []*Call
			for i, step := range o.Steps {
				calls = append(calls, s.call(&got[i], step))
			}
			err = Parallel(c, calls...)
		case "sleep":
			one("slept", c.Sleep(time.Duration(o.MS)*time.Millisecond))
		case "until":
			at, bad := time.Parse(time.RFC3339, o.Time)
			if bad != nil {
				return nil, bad
			}
			one("slept", c.SleepUntil(at))
		case "signal":
			one(WaitSignal[any](c, o.Name, time.Duration(o.Timeout)*time.Millisecond))
		case "child":
			var ch *Child[any]
			if ch, err = StartChild[any](c, o.Workflow, o.Input, ChildOptions{}); err == nil {
				one(ch.Result())
			}
		case "now":
			if now := c.Now(); o.Show {
				got = []any{now.UnixMilli()}
			}
		case "uuid":
			if id := c.UUID(); !o.Hide {
				got = []any{id}
			}
		case "version":
			branch := o.Else
			if c.Version(o.Change) {
				branch = o.Then
			}
			got, err = s.run(c, branch)
		case "http":
			got, err = s.http(c, o)
		case "continue":
			return nil, ContinueAsNew(o.Input)
		case "throw":
			return nil, &Error{Code: o.Code, Message: o.Message}
		}
		if err != nil {
			if !o.Catch {
				return nil, err
			}
			got = []any{"caught " + failure(err).Code}
		}
		out = append(out, got...)
	}
	return out, nil
}

func (s *script) http(c *Context, o op) ([]any, error) {
	var opts []Option
	if o.Key {
		opts = append(opts, WithKey(""))
	}
	if o.Check != "" {
		opts = append(opts, WithCheck(func(context.Context) (*Response, bool, error) {
			return &Response{Status: 201, Body: []byte("found")}, o.Check == "found", nil
		}))
	}
	if o.Undo {
		opts = append(opts, WithCompensation(func(ctx context.Context, r *Response) error {
			s.note("undo", object{"key": Key(ctx), "step_key": StepKey(ctx), "known": r != nil})
			return nil
		}))
	}
	r, err := HTTPStep(c, o.Name, Request{Method: o.Request.Method, URL: o.Request.URL, Headers: o.Request.Headers, Body: []byte(o.Request.Body)}, opts...)
	if err != nil {
		return nil, err
	}
	return []any{r.Status, string(r.Body)}, nil
}

// inOrder sorts the results of parallel steps, which are stored one by one.
func inOrder(calls [][2]any) [][2]any {
	seq := func(c [2]any) (int, bool) {
		events, _ := c[1].(object)["events"].([]any)
		if len(events) != 1 {
			return 0, false
		}
		e := events[0].(object)
		n, _ := e["seq"].(float64)
		return int(n), slices.Contains([]any{"step_completed", "step_failed", "step_attempt_failed"}, e["type"])
	}
	for i := range calls {
		for j := i; j > 0; j-- {
			a, ok := seq(calls[j-1])
			b, too := seq(calls[j])
			if !ok || !too || a <= b {
				break
			}
			calls[j-1], calls[j] = calls[j], calls[j-1]
		}
	}
	return calls
}

func TestConformanceHistories(t *testing.T) {
	var cases []conformanceCase
	readJSON(t, "histories.json", &cases)
	for i, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			s := &script{conformanceCase: tc}
			client := NewClient("http://conformance.test", "")
			client.HTTP = &http.Client{Transport: s}
			var claimed task
			claimed.Run.ID, claimed.Run.Workflow = "run-1", "program"
			claimed.Run.Input = json.RawMessage("null")
			claimed.Run.LeaseUntil = time.Now().Add(time.Minute)
			claimed.Run.CancelReason = tc.Task.CancelReason
			claimed.Epoch, claimed.LeaseMS = 1, 60_000
			claimed.Events, claimed.Resets, claimed.ResetPositions = tc.Task.Events, tc.Task.Resets, tc.Task.ResetPositions
			if len(tc.Task.Pages) > 0 {
				claimed.Next = "x"
			}
			c := newContext(client, quiet, claimed)
			c.development = true
			c.execute(func(c *Context, _ json.RawMessage) (any, error) { return s.run(c, tc.Program) })

			raw, err := json.Marshal(inOrder(s.calls))
			must(t, err)
			var got [][2]any
			must(t, json.Unmarshal(raw, &got))
			if *update {
				cases[i].Want = got
			} else if !reflect.DeepEqual(got, tc.Want) {
				want, err := json.Marshal(tc.Want)
				must(t, errors.Join(err))
				t.Errorf("calls\n%s\nwant\n%s", raw, want)
			}
		})
	}
	if *update {
		var out bytes.Buffer
		enc := json.NewEncoder(&out)
		enc.SetEscapeHTML(false)
		enc.SetIndent("", "  ")
		must(t, enc.Encode(cases))
		must(t, os.WriteFile(conformance+"histories.json", out.Bytes(), 0o644))
	}
}
