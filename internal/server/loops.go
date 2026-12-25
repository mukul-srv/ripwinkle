package server

import (
	"context"
	"sync"
	"time"
)

// Run runs the background loops until ctx ends: reapers, cron, pruning and the
// wake-up bus. Every server runs them; the store makes that safe.
func (s *Server) Run(ctx context.Context) {
	defer s.stop()
	var wg sync.WaitGroup
	messages, unsubscribe := s.bus.Subscribe()
	defer unsubscribe()
	wg.Go(func() { s.bus.Run(ctx) })
	wg.Go(func() {
		for {
			select {
			case <-ctx.Done():
				return
			case m := <-messages:
				if m.Queue != "" {
					s.kick(m.Queue)
				}
			}
		}
	})
	every := func(d time.Duration, name string, f func(context.Context) error) {
		wg.Go(func() {
			tick := time.NewTicker(d)
			defer tick.Stop()
			for {
				c, cancel := context.WithTimeout(ctx, time.Minute)
				if err := f(c); err != nil && ctx.Err() == nil {
					s.log.Warn("background loop", "loop", name, "error", err)
				}
				cancel()
				select {
				case <-ctx.Done():
					return
				case <-tick.C:
				}
			}
		})
	}
	for _, st := range s.store.Shards() {
		// Well under 10 s apart, or the store takes the pause for an outage. It has
		// its own loop so that no other work delays it.
		every(2*time.Second, "leases", func(c context.Context) error {
			_, err := st.ReapExpired(c)
			return err
		})
		every(time.Second, "deadlines", func(c context.Context) error {
			_, err := st.ReapDeadlines(c)
			return err
		})
		every(500*time.Millisecond, "schedules", func(c context.Context) error {
			runs, err := st.FireSchedules(c, nextTime)
			for _, r := range runs {
				s.announce(r)
			}
			return err
		})
		every(time.Minute, "prune", func(c context.Context) error {
			for _, prune := range []func(context.Context) (int, error){st.Prune, st.PruneContinued} {
				for {
					n, err := prune(c)
					if err != nil {
						return err
					}
					if n == 0 {
						break
					}
				}
			}
			return nil
		})
		if s.Traces != nil {
			every(time.Second, "traces", s.traces(st))
		}
		for _, to := range s.store.Shards() {
			if to.Num() == st.Num() {
				continue
			}
			// shortcut: a poll, up to 200 ms per message; wake it if that is too slow
			every(200*time.Millisecond, "outbox", func(c context.Context) error {
				for {
					ids, more, err := st.Deliver(c, to.Num())
					for _, id := range ids {
						s.changed(c, id)
					}
					if err != nil || !more {
						return err
					}
				}
			})
		}
	}
	<-ctx.Done()
	s.stop() // releases long polls and streams
	wg.Wait()
}
