package server

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/mukul-srv/ripwinkle/internal/store"
)

// pollEvery is how long a poller waits without a hint: the bound on latency
// when Redis is down.
const pollEvery = time.Second

type claimResult struct {
	tasks []store.Task
	err   error
}

type waiter struct {
	p          store.ClaimParams
	workflows  string // sorted, to see which waiters ask for the same
	ch         chan claimResult
	busy, gone bool // claiming for it now; it has stopped waiting
}

// poller claims for all the requests that wait on one queue, one claim at a
// time. Its fields are under Server.mu.
type poller struct {
	waiters []*waiter
	kick    chan struct{}
}

func (p *poller) poke() {
	select {
	case p.kick <- struct{}{}:
	default:
	}
}

// kick makes the poller of a queue look now.
func (s *Server) kick(queue string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if p := s.pollers[queue]; p != nil {
		p.poke()
	}
}

func (s *Server) longPoll(ctx context.Context, params store.ClaimParams, wait time.Duration) ([]store.Task, error) {
	if wait == 0 || params.Max <= 0 || len(params.Workflows) == 0 || params.WorkerID == "" {
		return s.store.Claim(ctx, params) // which also reports what is invalid
	}
	if err := s.store.SeeWorker(ctx, params); err != nil {
		return nil, err
	}
	sorted := slices.Sorted(slices.Values(params.Workflows))
	w := &waiter{p: params, workflows: strings.Join(sorted, "\x00"), ch: make(chan claimResult, 1)}
	s.mu.Lock()
	p := s.pollers[params.Queue]
	if p == nil {
		p = &poller{kick: make(chan struct{}, 1)}
		s.pollers[params.Queue] = p
		go s.poll(params.Queue, p)
	}
	p.waiters = append(p.waiters, w)
	p.poke()
	s.mu.Unlock()

	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case res := <-w.ch:
		return res.tasks, res.err
	case <-timer.C:
	case <-ctx.Done():
	case <-s.ctx.Done():
	}
	s.mu.Lock()
	if !w.busy {
		if i := slices.Index(p.waiters, w); i >= 0 {
			p.waiters = slices.Delete(p.waiters, i, i+1)
			p.poke()
			s.mu.Unlock()
			return nil, nil
		}
	}
	w.gone = true
	s.mu.Unlock()
	res := <-w.ch // a claim in progress must not be dropped
	return res.tasks, res.err
}

// poll runs while the queue has waiters.
func (s *Server) poll(queue string, p *poller) {
	for {
		s.mu.Lock()
		if len(p.waiters) == 0 {
			delete(s.pollers, queue)
			s.mu.Unlock()
			return
		}
		batch := slices.Clone(p.waiters)
		s.mu.Unlock()

		empty := map[string]bool{}
		failed := false
		for _, w := range batch {
			s.mu.Lock()
			skip := empty[w.workflows] || failed || !slices.Contains(p.waiters, w)
			w.busy = !skip
			s.mu.Unlock()
			if skip {
				continue
			}
			// not the request's context: a cancelled commit can lose the claim
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			tasks, err := s.store.Claim(ctx, w.p)
			cancel()
			failed = err != nil
			s.mu.Lock()
			w.busy = false
			if err == nil && len(tasks) == 0 {
				empty[w.workflows] = true
			}
			if err != nil || len(tasks) > 0 || w.gone {
				p.waiters = slices.DeleteFunc(p.waiters, func(o *waiter) bool { return o == w })
				w.ch <- claimResult{tasks, err}
			}
			s.mu.Unlock()
		}

		delay := pollEvery
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if d, ok, err := s.store.NextWake(ctx, queue); err == nil && ok {
			delay = min(delay, d+time.Millisecond)
		}
		cancel()
		select {
		case <-p.kick:
		case <-time.After(delay):
		case <-s.ctx.Done():
			s.mu.Lock()
			for _, w := range p.waiters {
				w.ch <- claimResult{}
			}
			p.waiters = nil
			s.mu.Unlock()
		}
	}
}
