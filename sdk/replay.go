package ripwinkle

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/url"
	"runtime"
	"slices"
	"time"
)

// replayLimit is for a workflow function that hangs without its first answers.
const replayLimit = 10 * time.Second

// replay runs a workflow function against a history, without a server. It ends
// in one of three ways.
type replay struct {
	ending object // the function returned and the run would end like this
	broken string // the function does not match the history
	past   string // it wants something that the history does not have
}

// newReplay returns a Context that must never need its client.
func newReplay(t task, events []event) *Context {
	t.Events, t.Next, t.Run.CancelReason = events, "", ""
	c := newContext(nil, slog.New(slog.DiscardHandler), t)
	c.replay = &replay{}
	return c
}

// rerun reports false if the function has not returned in time.
func (c *Context) rerun(ctx context.Context, flow workflow) bool {
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.execute(flow)
	}()
	limit := time.NewTimer(replayLimit)
	defer limit.Stop()
	select {
	case <-done:
		return true
	case <-limit.C:
	case <-ctx.Done():
	}
	return false
}

// leave ends a replay that has reached the end of its history.
func (c *Context) leave(what string) {
	c.replay.past = what
	c.ended = true
	runtime.Goexit()
}

// pending says which command has no result.
func (c *Context) pending() string {
	what := "waits"
	for _, p := range c.issued {
		if !p.started {
			return fmt.Sprintf("issues %q", p.name)
		}
		if p.done == nil {
			what = fmt.Sprintf("waits for %q", p.name)
		}
	}
	return what
}

// commands returns the commands that the history knows, in the order of the
// calls. An unwind drops those that recorded nothing.
func (c *Context) commands() (known []*position) {
	for _, p := range c.issued {
		if p.started && p.seq < len(c.pos) && c.pos[p.seq] == p {
			known = append(known, p)
		}
	}
	return known
}

// verify replays a run that is about to end like this. A difference means that
// a crash could have changed the run, so it blocks a run in development. In
// production the effects have happened, so the run only gets a flag.
func (c *Context) verify(ending object) {
	if c.replay != nil {
		c.replay.ending = ending
		c.ended = true
		runtime.Goexit()
	}
	d := c.difference(ending)
	if d == "" {
		return
	}
	if c.development {
		c.block("the workflow is not deterministic: " + d)
	}
	c.log.Error("the workflow is not deterministic", "difference", d)
	ending["replay_difference"] = d
}

func (c *Context) difference(ending object) string {
	if c.refused { // the function has seen an answer that is not in the history
		return ""
	}
	r := newReplay(c.task, c.history)
	if !r.rerun(c.ctx, c.flow) {
		if c.ctx.Err() != nil {
			return "" // the next call finds out
		}
		return "the replay does not end"
	}
	switch {
	case r.replay.broken != "":
		return r.replay.broken
	case r.replay.past != "":
		return "the replay " + r.replay.past + ", which the run did not"
	case r.replay.ending == nil:
		return "the replay does not return"
	}
	first, second := c.commands(), r.commands()
	for i := range max(len(first), len(second)) {
		switch {
		case i >= len(second):
			return fmt.Sprintf("the replay does not issue %q", first[i].name)
		case i >= len(first):
			return fmt.Sprintf("only the replay issues %q", second[i].name)
		case first[i].name != second[i].name:
			return fmt.Sprintf("command %d is %q, and %q in the replay", i, first[i].name, second[i].name)
		case first[i].fp != second[i].fp:
			return fmt.Sprintf("command %d, %q, has another input in the replay", i, first[i].name)
		}
	}
	for _, field := range slices.Sorted(maps.Keys(ending)) {
		if field == "error" && c.unwind != nil && c.unwind.Reason != "error" {
			continue // Now and UUID give other values once the unwind has closed them
		}
		a, errA := json.Marshal(ending[field])
		b, errB := json.Marshal(r.replay.ending[field])
		if errA != nil || errB != nil || !bytes.Equal(a, b) {
			return fmt.Sprintf("%s is %.200s, and %.200s in the replay", field, a, b)
		}
	}
	return ""
}

// History is the record of a run. It can be kept as a JSON file, to test later
// versions of the workflow with Replay.
type History struct {
	Run    *Run    `json:"run"`
	Events []event `json:"events"`
}

// History returns the record of a run, finished or not.
func (c *Client) History(ctx context.Context, id string) (*History, error) {
	run, err := c.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	h := &History{Run: run}
	if err := c.do(ctx, callTimeout, clientTries, "GET", "/v1/runs/"+url.PathEscape(id)+"/events", nil, h); err != nil {
		return nil, err
	}
	if len(h.Events) == 0 {
		return nil, errors.New("ripwinkle: the server no longer has the events of this run")
	}
	return h, nil
}

// Replay checks that a workflow function can continue a run with this history:
// an error says why a worker would block the run. No step runs. The function
// may do more than the history has, and may end the run in another way.
func Replay[I, O any](h *History, fn func(*Context, I) (O, error)) error {
	if h == nil || h.Run == nil {
		return errors.New("ripwinkle: no history")
	}
	var t task
	t.Run.ID, t.Run.Workflow, t.Run.Input = h.Run.ID, h.Run.Workflow, h.Run.Input
	t.LeaseMS = time.Hour.Milliseconds()
	live, reset := []event{}, map[int]string{}
	for _, e := range h.Events {
		if e.Type != "reset" {
			live = append(live, e)
			continue
		}
		var r struct {
			Seqs []int `json:"seqs"`
			From *int  `json:"from_seq"`
		}
		if err := json.Unmarshal(e.Data, &r); err != nil {
			return fmt.Errorf("ripwinkle: reset event: %w", err)
		}
		if r.From != nil {
			t.Resets = append(t.Resets, *r.From)
		}
		live = slices.DeleteFunc(live, func(e event) bool {
			gone := e.Seq != nil && (slices.Contains(r.Seqs, *e.Seq) || r.From != nil && *e.Seq >= *r.From)
			if gone {
				reset[*e.Seq] = e.FP
			}
			return gone
		})
	}
	for _, e := range live {
		if e.Seq != nil {
			delete(reset, *e.Seq)
		}
	}
	for seq, fp := range reset {
		t.ResetPositions = append(t.ResetPositions, resetPosition{seq, fp})
	}
	c := newReplay(t, live)
	if !c.rerun(context.Background(), adapt(fn)) {
		return errors.New("ripwinkle: the replay does not end")
	}
	if c.replay.broken != "" {
		return &Error{Code: "blocked", Message: c.replay.broken}
	}
	if p := c.unused(); c.replay.past != "" && p != nil {
		return fmt.Errorf("ripwinkle: cannot check the history from %q on: the workflow %s first", p.name, c.replay.past)
	}
	return nil
}
