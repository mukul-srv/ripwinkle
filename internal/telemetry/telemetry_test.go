package telemetry

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/mukul-srv/ripwinkle/internal/store"
)

func TestMetricsText(t *testing.T) {
	var m Metrics
	m.Add(Series("x_total", "a", `q"`), 1)
	m.Add(Series("x_total", "a", `q"`), 2)
	var b strings.Builder
	m.Write(&b, map[string]float64{"y": 4})
	want := "# TYPE x_total counter\nx_total{a=\"q\\\"\"} 3\n# TYPE y gauge\ny 4\n"
	if b.String() != want {
		t.Errorf("got %q", b.String())
	}
}

// A run that one worker lost and another ended is one trace.
func TestOneTraceAcrossWorkers(t *testing.T) {
	now, seq := time.Now(), 0
	event := func(n int64, epoch int64, typ string, seq *int, data string) *store.Event {
		return &store.Event{ID: n, Epoch: epoch, Type: typ, Seq: seq, Name: "charge", Data: []byte(data),
			CreatedAt: now.Add(time.Duration(n) * time.Second)}
	}
	end := now.Add(time.Minute)
	spans := Spans(&store.Run{ID: "r", Workflow: "order", Status: "succeeded", CreatedAt: now, FinishedAt: &end},
		[]*store.Event{
			event(1, 1, "run_claimed", nil, `{"worker_id":"a"}`),
			event(2, 1, "step_intent", &seq, `{}`),
			event(3, 1, "run_crashed", nil, `{}`),
			event(4, 2, "run_claimed", nil, `{"worker_id":"b"}`),
			event(5, 2, "step_completed", &seq, `{}`),
		})
	if len(spans) != 4 { // run, two claims, one step
		t.Fatalf("%d spans", len(spans))
	}
	for _, s := range spans[1:] {
		if s.TraceID != spans[0].TraceID {
			t.Error("another trace")
		}
	}
	if spans[1].Status.Code != failedCode || spans[3].ParentID != spans[2].SpanID {
		t.Errorf("%+v", spans)
	}

	var got []byte
	collector := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		got, _ = io.ReadAll(r.Body)
	}))
	defer collector.Close()
	if err := NewExporter(collector.URL).Export(context.Background(), spans); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(got), spans[0].TraceID) {
		t.Errorf("sent %s", got)
	}
}

// A position that a reset runs again begins anew, as in the timeline.
func TestSpanAfterReset(t *testing.T) {
	now, seq := time.Now(), 0
	var events []*store.Event
	for i, typ := range []string{"step_intent", "step_failed", "reset", "step_intent", "step_completed"} {
		e := &store.Event{ID: int64(i), Type: typ, Seq: &seq, Data: []byte(`{"seqs":[0]}`), CreatedAt: now.Add(time.Duration(i) * time.Second)}
		if typ == "reset" {
			e.Seq = nil
		}
		events = append(events, e)
	}
	spans := Spans(&store.Run{ID: "r", CreatedAt: now}, events)
	if got := spans[len(spans)-1].Start; got != nanos(now.Add(3*time.Second)) {
		t.Errorf("start %s", got)
	}
}
