package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/mukul-srv/ripwinkle/internal/store"
	"github.com/mukul-srv/ripwinkle/internal/wake"
)

const (
	maxClaim = 100
	maxWait  = 30 * time.Second
)

type task struct {
	Run            *store.Run            `json:"run"`
	Epoch          int64                 `json:"epoch"`
	LeaseMS        int64                 `json:"lease_ms"`
	Events         []*store.Event        `json:"events"`
	Resets         []int                 `json:"resets"`
	ResetPositions []store.ResetPosition `json:"reset_positions"`
	Next           string                `json:"next,omitempty"`
}

func (s *Server) claim(r *http.Request) (int, any, error) {
	body, err := decode[struct {
		WorkerID  string   `json:"worker_id"`
		Queue     string   `json:"queue"`
		Workflows []string `json:"workflows"`
		Max       int      `json:"max"`
		WaitMS    int64    `json:"wait_ms"`
	}](r)
	if err != nil {
		return 0, nil, err
	}
	wait, err := millis(body.WaitMS)
	if err != nil {
		return 0, nil, err
	}
	p := store.ClaimParams{WorkerID: body.WorkerID, Queue: body.Queue, Workflows: body.Workflows,
		Max: min(body.Max, maxClaim)}
	if p.Queue == "" {
		p.Queue = "default"
	}
	claimed, err := s.longPoll(r.Context(), p, min(wait, maxWait))
	if err != nil {
		return 0, nil, err
	}
	// The worker hung up: give the runs back now, not when the next heartbeat
	// shows that it never heard of them.
	if r.Context().Err() != nil {
		for _, t := range claimed {
			if err := s.store.Release(context.Background(), t.Run.ID, t.Epoch); err == nil {
				s.changed(context.Background(), t.Run.ID)
			}
		}
		claimed = nil
	}
	tasks := []task{}
	for _, t := range claimed {
		if t.Resets == nil {
			t.Resets = []int{}
		}
		if t.ResetPositions == nil {
			t.ResetPositions = []store.ResetPosition{}
		}
		tasks = append(tasks, task{t.Run, t.Epoch, t.Lease.Milliseconds(), t.Events, t.Resets, t.ResetPositions, t.Next})
		s.bus.Publish(wake.Message{RunID: t.Run.ID, Status: t.Run.Status})
	}
	s.metrics.Add("ripwinkle_claimed_runs_total", float64(len(tasks)))
	return http.StatusOK, map[string]any{"tasks": tasks}, nil
}

func (s *Server) heartbeat(r *http.Request) (int, any, error) {
	body, err := decode[struct {
		WorkerID string        `json:"worker_id"`
		Leases   []store.Lease `json:"leases"`
	}](r)
	if err != nil {
		return 0, nil, err
	}
	if body.WorkerID == "" {
		return 0, nil, fmt.Errorf("%w: worker_id", store.ErrInvalid)
	}
	lost, unwind, err := s.store.Heartbeat(r.Context(), body.WorkerID, body.Leases)
	if err != nil {
		return 0, nil, err
	}
	if lost == nil {
		lost = []string{}
	}
	if unwind == nil {
		unwind = []store.Unwind{}
	}
	return http.StatusOK, map[string]any{"lost": lost, "unwind": unwind}, nil
}

func (s *Server) history(r *http.Request) (int, any, error) {
	epoch, err := number(r, "epoch")
	if err != nil {
		return 0, nil, err
	}
	evs, next, err := s.store.History(r.Context(), r.PathValue("id"), epoch, r.URL.Query().Get("cursor"))
	return http.StatusOK, map[string]any{"events": evs, "next": next}, err
}

func (s *Server) appendEvents(r *http.Request) (int, any, error) {
	body, err := decode[struct {
		Epoch  int64 `json:"epoch"`
		Events []struct {
			Seq  *int            `json:"seq"`
			Type string          `json:"type"`
			Name string          `json:"name"`
			Data json.RawMessage `json:"data"`
			FP   string          `json:"fp"`
		} `json:"events"`
	}](r)
	if err != nil {
		return 0, nil, err
	}
	events, call := []store.NewEvent{}, false
	for _, e := range body.Events {
		seq := 0
		if e.Seq != nil {
			seq = *e.Seq
		} else if e.Type != "unwind_started" {
			// a missing seq must not mean position 0
			return 0, nil, fmt.Errorf("%w: seq is required", store.ErrInvalid)
		}
		call = call || e.Type == "http_requested"
		events = append(events, store.NewEvent{Seq: seq, Type: e.Type, Name: e.Name, Data: e.Data, FP: e.FP})
	}
	id := r.PathValue("id")
	stored, err := s.store.AppendEvents(r.Context(), id, body.Epoch, events)
	if err != nil {
		return 0, nil, err
	}
	s.metrics.Add("ripwinkle_appended_events_total", float64(len(stored)))
	s.bus.Publish(wake.Message{RunID: id, Call: call}) // a cascade from unwind_started is found by the next poll
	return http.StatusOK, map[string]any{"events": stored}, nil
}

func (s *Server) startChild(r *http.Request) (int, any, error) {
	body, err := decode[struct {
		Epoch int64  `json:"epoch"`
		Seq   *int   `json:"seq"`
		Name  string `json:"name"`
		FP    string `json:"fp"`
		Run   newRun `json:"run"`
	}](r)
	if err != nil {
		return 0, nil, err
	}
	if body.Seq == nil {
		return 0, nil, fmt.Errorf("%w: seq is required", store.ErrInvalid)
	}
	p, err := body.Run.params()
	if err != nil {
		return 0, nil, err
	}
	child, err := s.store.StartChild(r.Context(), r.PathValue("id"), body.Epoch, *body.Seq, body.Name, body.FP, p)
	if err != nil {
		return 0, nil, err
	}
	s.announce(child)
	return http.StatusOK, child, nil
}

// epochBody is the body of suspend and release.
type epochBody struct {
	Epoch  int64      `json:"epoch"`
	WakeAt *time.Time `json:"wake_at"`
}

func (s *Server) suspend(r *http.Request) (int, any, error) {
	body, err := decode[epochBody](r)
	if err != nil {
		return 0, nil, err
	}
	id := r.PathValue("id")
	if err := s.store.Suspend(r.Context(), id, body.Epoch, body.WakeAt); err != nil {
		return 0, nil, err
	}
	s.changed(r.Context(), id)
	return http.StatusOK, struct{}{}, nil
}

func (s *Server) release(r *http.Request) (int, any, error) {
	body, err := decode[epochBody](r)
	if err != nil {
		return 0, nil, err
	}
	id := r.PathValue("id")
	if err := s.store.Release(r.Context(), id, body.Epoch); err != nil {
		return 0, nil, err
	}
	s.changed(r.Context(), id)
	return http.StatusOK, struct{}{}, nil
}

func (s *Server) finish(r *http.Request) (int, any, error) {
	body, err := decode[struct {
		Epoch      int64           `json:"epoch"`
		Status     string          `json:"status"`
		Output     json.RawMessage `json:"output"`
		Error      json.RawMessage `json:"error"`
		FailedSeqs []int           `json:"failed_seqs"`
		NextSeq    int             `json:"next_seq"`
		Input      json.RawMessage `json:"input"`
		Difference string          `json:"replay_difference"`
	}](r)
	if err != nil {
		return 0, nil, err
	}
	id := r.PathValue("id")
	next, err := s.store.Finish(r.Context(), id, body.Epoch, store.Result{Status: body.Status, Output: body.Output,
		Error: body.Error, FailedSeqs: body.FailedSeqs, NextSeq: body.NextSeq, Input: body.Input,
		ReplayDifference: body.Difference})
	if err != nil {
		return 0, nil, err
	}
	s.changed(r.Context(), id)
	if next != nil {
		s.announce(next)
	}
	return http.StatusOK, map[string]any{"next": next}, nil
}
