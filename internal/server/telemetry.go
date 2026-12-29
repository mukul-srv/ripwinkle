package server

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"slices"

	"github.com/mukul-srv/ripwinkle/internal/store"
	"github.com/mukul-srv/ripwinkle/internal/telemetry"
)

// scrape serves /metrics. Prometheus sends no protocol header, so this only
// checks the token.
func (s *Server) scrape(w http.ResponseWriter, r *http.Request) {
	if s.tokens != (Tokens{}) {
		if got, ok := s.role(r); !ok || got&(read|admin) == 0 {
			replyError(w, http.StatusUnauthorized, "unauthorized", "missing or unknown token")
			return
		}
	}
	gauges := map[string]float64{}
	if s.GatewayMetrics != nil {
		s.GatewayMetrics(gauges)
	}
	for _, st := range s.store.Shards() {
		counts, err := st.Counts(r.Context())
		if err != nil {
			s.fail(w, r, err)
			return
		}
		queues := map[string]bool{}
		for _, c := range counts {
			gauges[telemetry.Series("ripwinkle_runs", "queue", c.Queue, "status", c.Status)] += float64(c.Runs)
			queues[c.Queue] = true
		}
		oldest, workers, err := st.QueueLoad(r.Context(), slices.Collect(maps.Keys(queues)))
		if err != nil {
			s.fail(w, r, err)
			return
		}
		for queue := range workers {
			queues[queue] = true
		}
		// zeros too: an alert on a missing worker needs the series
		for queue := range queues {
			gauges[telemetry.Series("ripwinkle_oldest_due_seconds", "queue", queue)] += float64(oldest[queue]) / 1000
			gauges[telemetry.Series("ripwinkle_workers", "queue", queue)] += float64(workers[queue])
		}
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	s.metrics.Write(w, gauges)
}

// traces returns a loop body that exports the runs of a shard that have ended
// since the server started, one at a time to bound memory. Tracing is best
// effort: runs that end while no server runs have no trace, and with several
// servers each one exports the same spans.
func (s *Server) traces(st *store.Store) func(context.Context) error {
	after := int64(-1)
	export := func(ctx context.Context, id string) error {
		run, err := st.GetRun(ctx, id)
		if err != nil {
			return err
		}
		events, err := st.TraceEvents(ctx, id)
		if err != nil {
			return err
		}
		return s.Traces.Export(ctx, telemetry.Spans(run, events))
	}
	return func(ctx context.Context) (err error) {
		if after < 0 {
			after, err = st.LastEvent(ctx)
			return err
		}
		for {
			ended, err := st.Ended(ctx, after)
			if err != nil {
				return err
			}
			for _, e := range ended {
				switch err := export(ctx, e.Run); {
				case errors.Is(err, telemetry.ErrRejected):
					s.metrics.Add("ripwinkle_traces_dropped_total", 1)
					s.log.Warn("trace dropped", "run", e.Run, "error", err)
				case err != nil && !errors.Is(err, store.ErrNotFound): // not found: pruned
					return err // this run again in the next pass
				}
				after = e.Event
			}
			if len(ended) < store.EndedBatch {
				return nil
			}
		}
	}
}
