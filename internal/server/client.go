package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/robfig/cron/v3"

	"github.com/mukul-srv/ripwinkle/internal/store"
	"github.com/mukul-srv/ripwinkle/internal/wake"
)

type newRun struct {
	Workflow       string          `json:"workflow"`
	Input          json.RawMessage `json:"input"`
	Queue          string          `json:"queue"`
	Priority       int             `json:"priority"`
	IdempotencyKey string          `json:"idempotency_key"`
	ConcurrencyKey string          `json:"concurrency_key"`
	DelayMS        int64           `json:"delay_ms"`
	DeadlineMS     int64           `json:"deadline_ms"`
	MaxCrashes     *int            `json:"max_crashes"`
	Detached       bool            `json:"detached"` // children only
}

func (n newRun) params() (p store.NewRun, err error) {
	p = store.NewRun{Workflow: n.Workflow, Input: n.Input, Queue: n.Queue, Priority: n.Priority,
		IdempotencyKey: n.IdempotencyKey, ConcurrencyKey: n.ConcurrencyKey, MaxCrashes: n.MaxCrashes, Detached: n.Detached}
	if p.Delay, err = millis(n.DelayMS); err != nil {
		return p, err
	}
	p.Deadline, err = millis(n.DeadlineMS)
	return p, err
}

// announce tells pollers and streams that a run changed.
func (s *Server) announce(r *store.Run) {
	s.bus.Publish(wake.Message{Queue: r.Queue, RunID: r.ID, Status: r.Status})
}

// changed announces a run after a write, and its parent, which the write may
// have woken. It is a hint, so errors do not matter.
func (s *Server) changed(ctx context.Context, id string) {
	ctx = context.WithoutCancel(ctx)
	r, err := s.store.GetRun(ctx, id)
	if err != nil {
		return
	}
	s.announce(r)
	if r.ParentID != nil {
		if p, err := s.store.GetRun(ctx, *r.ParentID); err == nil {
			s.announce(p)
		}
	}
}

// changedChain is changed for the calls that follow a ContinueAsNew chain.
func (s *Server) changedChain(ctx context.Context, id string) {
	if r, err := s.store.HeadRun(context.WithoutCancel(ctx), id); err == nil {
		s.changed(ctx, r.ID)
	}
}

func (s *Server) createRun(r *http.Request) (int, any, error) {
	body, err := decode[newRun](r)
	if err != nil {
		return 0, nil, err
	}
	body.Detached = false
	p, err := body.params()
	if err != nil {
		return 0, nil, err
	}
	run, created, err := s.store.CreateRun(r.Context(), p)
	if err != nil {
		return 0, nil, err
	}
	if !created {
		return http.StatusOK, run, nil
	}
	s.announce(run)
	return http.StatusCreated, run, nil
}

// number reads an optional number from the query.
func number(r *http.Request, name string) (int64, error) {
	v := r.URL.Query().Get(name)
	if v == "" {
		return 0, nil
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: %s", store.ErrInvalid, name)
	}
	return n, nil
}

// timestamp reads an RFC 3339 time; an absent one is the zero time.
func timestamp(r *http.Request, name string) (time.Time, error) {
	v := r.URL.Query().Get(name)
	if v == "" {
		return time.Time{}, nil
	}
	t, err := time.Parse(time.RFC3339, v)
	if err != nil {
		return time.Time{}, fmt.Errorf("%w: %s", store.ErrInvalid, name)
	}
	return t, nil
}

func summaryView(r *http.Request) (bool, error) {
	switch r.URL.Query().Get("view") {
	case "":
		return false, nil
	case "summary":
		return true, nil
	}
	return false, fmt.Errorf("%w: view", store.ErrInvalid)
}

func (s *Server) listRuns(r *http.Request) (int, any, error) {
	limit, err := number(r, "limit")
	if err != nil {
		return 0, nil, err
	}
	q := r.URL.Query()
	f := store.RunFilter{Status: q.Get("status"), Workflow: q.Get("workflow"), Queue: q.Get("queue"),
		Worker: q.Get("worker"), Parent: q.Get("parent"), ConcurrencyKey: q.Get("concurrency_key"),
		IdempotencyKey: q.Get("idempotency_key"), WaitingFor: q.Get("waiting_for"),
		Cursor: q.Get("cursor"), Limit: int(limit)}
	if f.Summary, err = summaryView(r); err != nil {
		return 0, nil, err
	}
	if f.CreatedAfter, err = timestamp(r, "created_after"); err != nil {
		return 0, nil, err
	}
	if f.CreatedBefore, err = timestamp(r, "created_before"); err != nil {
		return 0, nil, err
	}
	switch v := q.Get("dismissed"); v {
	case "":
	case "true", "false":
		yes := v == "true"
		f.Dismissed = &yes
	default:
		return 0, nil, fmt.Errorf("%w: dismissed", store.ErrInvalid)
	}
	runs, next, err := s.store.ListRuns(r.Context(), f)
	return http.StatusOK, map[string]any{"runs": runs, "next_cursor": next}, err
}

func (s *Server) getRun(r *http.Request) (int, any, error) {
	get := s.store.GetRun
	if r.URL.Query().Get("follow") == "true" { // the newest run of the chain
		get = s.store.HeadRun
	}
	run, err := get(r.Context(), r.PathValue("id"))
	return http.StatusOK, run, err
}

func (s *Server) events(r *http.Request) (int, any, error) {
	after, err := number(r, "after")
	if err != nil {
		return 0, nil, err
	}
	limit, err := number(r, "limit")
	if err != nil {
		return 0, nil, err
	}
	summary, err := summaryView(r)
	if err != nil {
		return 0, nil, err
	}
	evs, err := s.store.Events(r.Context(), r.PathValue("id"), after, int(limit))
	if err != nil {
		return 0, nil, err
	}
	if summary {
		for _, e := range evs {
			if err := e.Summarize(); err != nil {
				return 0, nil, err
			}
		}
	}
	return http.StatusOK, map[string]any{"events": evs}, err
}

func (s *Server) cancel(r *http.Request) (int, any, error) {
	body, err := decode[struct {
		Force bool `json:"force"`
	}](r)
	if err != nil {
		return 0, nil, err
	}
	id := r.PathValue("id")
	forced, err := s.store.Cancel(r.Context(), id, body.Force)
	if err != nil {
		return 0, nil, err
	}
	s.changedChain(r.Context(), id)
	return http.StatusOK, map[string]bool{"forced": forced}, nil
}

func (s *Server) retry(r *http.Request) (int, any, error) {
	body, err := decode[struct {
		DeadlineMS int64 `json:"deadline_ms"`
	}](r)
	if err != nil {
		return 0, nil, err
	}
	deadline, err := millis(body.DeadlineMS)
	if err != nil {
		return 0, nil, err
	}
	id := r.PathValue("id")
	if err := s.store.Retry(r.Context(), id, deadline); err != nil {
		return 0, nil, err
	}
	s.changed(r.Context(), id)
	run, err := s.store.GetRun(r.Context(), id)
	return http.StatusOK, run, err
}

func (s *Server) dismiss(r *http.Request) (int, any, error) {
	if _, err := decode[struct{}](r); err != nil {
		return 0, nil, err
	}
	id := r.PathValue("id")
	if err := s.store.Dismiss(r.Context(), id); err != nil {
		return 0, nil, err
	}
	s.changed(r.Context(), id)
	run, err := s.store.GetRun(r.Context(), id)
	return http.StatusOK, run, err
}

func (s *Server) fork(r *http.Request) (int, any, error) {
	body, err := decode[struct {
		FromSeq *int            `json:"from_seq"`
		Input   json.RawMessage `json:"input"`
	}](r)
	if err != nil {
		return 0, nil, err
	}
	if body.FromSeq == nil {
		return 0, nil, fmt.Errorf("%w: from_seq is required", store.ErrInvalid)
	}
	run, err := s.store.Fork(r.Context(), r.PathValue("id"), *body.FromSeq, body.Input)
	if err != nil {
		return 0, nil, err
	}
	s.announce(run)
	return http.StatusCreated, run, nil
}

func (s *Server) signals(r *http.Request) (int, any, error) {
	after, err := number(r, "after")
	if err != nil {
		return 0, nil, err
	}
	limit, err := number(r, "limit")
	if err != nil {
		return 0, nil, err
	}
	list, err := s.store.Signals(r.Context(), r.PathValue("id"), after, int(limit))
	return http.StatusOK, map[string]any{"signals": list}, err
}

func (s *Server) signal(r *http.Request) (int, any, error) {
	body, err := decode[struct {
		Name           string          `json:"name"`
		Payload        json.RawMessage `json:"payload"`
		IdempotencyKey string          `json:"idempotency_key"`
	}](r)
	if err != nil {
		return 0, nil, err
	}
	id := r.PathValue("id")
	if err := s.store.Signal(r.Context(), id, body.Name, body.Payload, body.IdempotencyKey); err != nil {
		return 0, nil, err
	}
	s.changedChain(r.Context(), id)
	return http.StatusOK, struct{}{}, nil
}

func (s *Server) listQueues(r *http.Request) (int, any, error) {
	queues, err := s.store.ListQueues(r.Context())
	return http.StatusOK, map[string]any{"queues": queues}, err
}

func (s *Server) setQueue(r *http.Request) (int, any, error) {
	q, err := decode[store.Queue](r)
	if err != nil {
		return 0, nil, err
	}
	q.Name = r.PathValue("name")
	if err := s.store.SetQueue(r.Context(), q); err != nil {
		return 0, nil, err
	}
	s.bus.Publish(wake.Message{Queue: q.Name})
	return http.StatusOK, q, nil
}

// nextTime reads cron expressions: five fields or a descriptor such as @daily
// or @every 1h, in UTC unless the expression starts with TZ=.
func nextTime(spec string, after time.Time) (time.Time, error) {
	// robfig panics on a time zone with nothing after it
	if (strings.HasPrefix(spec, "TZ=") || strings.HasPrefix(spec, "CRON_TZ=")) && !strings.Contains(spec, " ") {
		return time.Time{}, fmt.Errorf("%q has a time zone and no time", spec)
	}
	sched, err := cron.ParseStandard(spec)
	if err != nil {
		return time.Time{}, err
	}
	next := sched.Next(after.UTC())
	if next.IsZero() {
		return next, fmt.Errorf("%q never comes", spec)
	}
	return next, nil
}

func (s *Server) listSchedules(r *http.Request) (int, any, error) {
	list, err := s.store.ListSchedules(r.Context())
	return http.StatusOK, map[string]any{"schedules": list}, err
}

func (s *Server) setSchedule(r *http.Request) (int, any, error) {
	sc, err := decode[store.Schedule](r)
	if err != nil {
		return 0, nil, err
	}
	sc.Name = r.PathValue("name")
	return http.StatusOK, struct{}{}, s.store.SetSchedule(r.Context(), sc, nextTime)
}

func (s *Server) deleteSchedule(r *http.Request) (int, any, error) {
	return http.StatusOK, struct{}{}, s.store.DeleteSchedule(r.Context(), r.PathValue("name"))
}

func (s *Server) listWorkers(r *http.Request) (int, any, error) {
	workers, err := s.store.ListWorkers(r.Context())
	return http.StatusOK, map[string]any{"workers": workers}, err
}

// overviewFor is how long one read of the overview answers for all callers.
const overviewFor = 2 * time.Second

type overviewCache struct {
	sync.Mutex
	until time.Time // by the process clock: only the age of the cache
	value *store.Overview
	err   error
}

func (s *Server) overview(*http.Request) (int, any, error) {
	c := &s.overviews
	c.Lock()
	defer c.Unlock()
	if !time.Now().Before(c.until) {
		// not the request's context: the others wait for this answer too
		ctx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
		defer cancel()
		c.value, c.err = s.store.Overview(ctx)
		c.until = time.Now().Add(overviewFor)
	}
	return http.StatusOK, c.value, c.err
}

// info tells a caller, such as the dashboard, what it can do here.
func (s *Server) info(r *http.Request) (int, any, error) {
	name := "admin" // also without tokens
	if s.tokens != (Tokens{}) {
		switch got, _ := s.role(r); { // guard has checked it
		case got&admin != 0:
		case got&worker != 0:
			name = "worker"
		default:
			name = "read"
		}
	}
	version := "(devel)"
	if b, ok := debug.ReadBuildInfo(); ok && b.Main.Version != "" {
		version = b.Main.Version
	}
	return http.StatusOK, map[string]any{"role": name, "version": version, "shards": len(s.store.Shards())}, nil
}

// stream sends run changes as server-sent events. It is a hint to fetch again:
// changes may be missing.
func (s *Server) stream(w http.ResponseWriter, r *http.Request) {
	messages, stop := s.bus.Subscribe()
	defer stop()
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	ping := time.NewTicker(15 * time.Second)
	defer ping.Stop()
	flush := http.NewResponseController(w)
	line := ": connected\n\n"
	for {
		if _, err := fmt.Fprint(w, line); err != nil || flush.Flush() != nil {
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-s.ctx.Done():
			return
		case <-ping.C:
			line = ": ping\n\n"
		case m := <-messages:
			m.Call = false // for gateways
			data, _ := json.Marshal(m)
			line = "event: run\ndata: " + string(data) + "\n\n"
		}
	}
}
