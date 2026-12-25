package telemetry

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mukul-srv/ripwinkle/internal/store"
)

// Span is a span in the JSON form of OTLP.
type Span struct {
	TraceID    string      `json:"traceId"`
	SpanID     string      `json:"spanId"`
	ParentID   string      `json:"parentSpanId,omitempty"`
	Name       string      `json:"name"`
	Kind       int         `json:"kind"`
	Start      string      `json:"startTimeUnixNano"`
	End        string      `json:"endTimeUnixNano"`
	Attributes []attribute `json:"attributes,omitempty"`
	Status     status      `json:"status"`
}

type attribute struct {
	Key   string            `json:"key"`
	Value map[string]string `json:"value"`
}

type status struct {
	Code int `json:"code,omitempty"` // 2: error
}

const (
	internalSpan = 1
	failedCode   = 2
)

func id(n int, parts ...string) string {
	sum := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	return hex.EncodeToString(sum[:n])
}

func nanos(t time.Time) string { return strconv.FormatInt(t.UnixNano(), 10) }

func attributes(pairs ...string) (out []attribute) {
	for i := 0; i+1 < len(pairs); i += 2 {
		out = append(out, attribute{pairs[i], map[string]string{"stringValue": pairs[i+1]}})
	}
	return out
}

// Spans builds the trace of a finished run from its events: one span for the
// run, one for each claim by a worker and one for each recorded result. All of
// it comes from Postgres, so a crash of a worker or server loses nothing, and
// the IDs are derived, so a second export repeats the same spans. A
// continue-as-new chain is one trace.
func Spans(run *store.Run, events []*store.Event) []Span {
	chain := run.ID
	if run.FirstID != nil {
		chain = *run.FirstID
	}
	trace, root := id(16, chain), id(8, run.ID)
	end := run.CreatedAt
	if run.FinishedAt != nil {
		end = *run.FinishedAt
	}
	span := func(spanID, parent, name string, from, to time.Time, failed bool, attrs ...string) Span {
		s := Span{TraceID: trace, SpanID: spanID, ParentID: parent, Name: name, Kind: internalSpan,
			Start: nanos(from), End: nanos(to), Attributes: attributes(attrs...)}
		if failed {
			s.Status.Code = failedCode
		}
		return s
	}
	out := []Span{span(root, "", "run "+run.Workflow, run.CreatedAt, end, run.Status == store.StatusDead,
		"ripwinkle.run_id", run.ID, "ripwinkle.queue", run.Queue, "ripwinkle.status", run.Status)}

	type claim struct {
		from, to time.Time
		worker   string
		crashed  bool
	}
	claims, epochs := map[int64]*claim{}, []int64{}
	for _, e := range events {
		if e.Type == "run_claimed" {
			var data struct {
				Worker string `json:"worker_id"`
			}
			_ = json.Unmarshal(e.Data, &data)
			claims[e.Epoch], epochs = &claim{from: e.CreatedAt, to: e.CreatedAt, worker: data.Worker}, append(epochs, e.Epoch)
		}
		if c := claims[e.Epoch]; c != nil {
			// a suspend writes no event, so the last one of the claim ends it
			if e.CreatedAt.After(c.to) {
				c.to = e.CreatedAt
			}
			c.crashed = c.crashed || e.Type == "run_crashed"
		}
	}
	for _, epoch := range epochs {
		c := claims[epoch]
		out = append(out, span(id(8, run.ID, strconv.FormatInt(epoch, 10)), root, "claim", c.from, c.to, c.crashed,
			"ripwinkle.worker_id", c.worker, "ripwinkle.epoch", strconv.FormatInt(epoch, 10)))
	}

	started := map[int]time.Time{}
	for _, e := range events {
		if e.Type == "reset" { // the position runs again and begins anew
			var data struct {
				Seqs []int `json:"seqs"`
				From *int  `json:"from_seq"`
			}
			_ = json.Unmarshal(e.Data, &data)
			for seq := range started {
				if slices.Contains(data.Seqs, seq) || data.From != nil && seq >= *data.From {
					delete(started, seq)
				}
			}
		}
		if e.Seq == nil {
			continue
		}
		switch e.Type {
		case "step_intent", "sleep_started", "signal_waiting", "child_started", "http_requested":
			if _, ok := started[*e.Seq]; !ok {
				started[*e.Seq] = e.CreatedAt
			}
		case "step_completed", "step_failed", "step_attempt_failed", "sleep_done", "signal_received",
			"signal_timeout", "child_done", "http_done":
			from, ok := started[*e.Seq]
			if !ok {
				from = e.CreatedAt
			}
			parent := root
			if claims[e.Epoch] != nil {
				parent = id(8, run.ID, strconv.FormatInt(e.Epoch, 10))
			}
			out = append(out, span(id(8, run.ID, "event", strconv.FormatInt(e.ID, 10)), parent, e.Name, from, e.CreatedAt,
				e.Type == "step_failed" || e.Type == "step_attempt_failed",
				"ripwinkle.seq", strconv.Itoa(*e.Seq), "ripwinkle.event", e.Type))
		}
	}
	return out
}

// Exporter sends spans to an OpenTelemetry collector over OTLP/HTTP with JSON.
type Exporter struct {
	URL  string // of the traces endpoint
	HTTP http.Client
}

// NewExporter returns nil, which means no tracing, for an empty endpoint.
func NewExporter(endpoint string) *Exporter {
	if endpoint == "" {
		return nil
	}
	return &Exporter{URL: strings.TrimRight(endpoint, "/") + "/v1/traces", HTTP: http.Client{Timeout: 10 * time.Second}}
}

// ErrRejected means that the collector will not take these spans, however often
// they are sent.
var ErrRejected = errors.New("collector rejected the spans")

// Export sends the spans in one request.
func (x *Exporter) Export(ctx context.Context, spans []Span) error {
	body, err := json.Marshal(map[string]any{"resourceSpans": []any{map[string]any{
		"resource":   map[string]any{"attributes": attributes("service.name", "ripwinkle")},
		"scopeSpans": []any{map[string]any{"scope": map[string]string{"name": "ripwinkle"}, "spans": spans}},
	}}})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, x.URL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := x.HTTP.Do(req)
	if err != nil {
		return err
	}
	res.Body.Close()
	if res.StatusCode >= 400 && res.StatusCode < 500 && res.StatusCode != http.StatusTooManyRequests && res.StatusCode != http.StatusRequestTimeout {
		return fmt.Errorf("%w: %s", ErrRejected, res.Status)
	}
	if res.StatusCode >= 300 {
		return fmt.Errorf("collector answered %s", res.Status)
	}
	return nil
}
