package server

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/mukul-srv/ripwinkle/internal/store"
)

func TestBadInputIs400(t *testing.T) {
	st := newStore(t)
	a := start(t, st, redisOff, Tokens{})
	send := func(ctx context.Context, method, path string, body io.Reader) (int, error) {
		req, err := http.NewRequestWithContext(ctx, method, a.url+path, body)
		must(t, err)
		req.Header.Set("Ripwinkle-Protocol", "1")
		req.Header.Set("Content-Type", "application/json")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			return 0, err
		}
		res.Body.Close()
		return res.StatusCode, nil
	}
	for _, c := range [][3]string{
		{"POST", "/v1/runs", `{"workflow":"w"} {}`},
		{"POST", "/v1/runs", `{"workflow":"w"}x`},
		{"POST", "/v1/runs", `{"workflow":"w","max_crashes":2147483648}`},
		{"PUT", "/v1/queues/q", `{"max_running":2147483648}`},
		{"PUT", "/v1/schedules/s", `{"cron":"TZ=UTC","workflow":"w","overlap":"skip"}`},
		{"PUT", "/v1/schedules/s", `{"cron":"CRON_TZ=UTC","workflow":"w","overlap":"skip"}`},
	} {
		status, err := send(context.Background(), c[0], c[1], strings.NewReader(c[2]))
		must(t, err)
		if status != http.StatusBadRequest {
			t.Errorf("%v: status %d", c, status)
		}
	}

	// a chunked claim whose client goes must not take the next run
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	claim := `{"worker_id":"gone","queue":"default","workflows":["w"],"max":1,"wait_ms":20000}`
	if _, err := send(ctx, "POST", "/v1/worker/claim", io.MultiReader(strings.NewReader(claim))); err == nil {
		t.Fatal("the claim did not wait")
	}
	time.Sleep(300 * time.Millisecond) // for the server to see it
	run, _, err := st.CreateRun(context.Background(), store.NewRun{Workflow: "w"})
	must(t, err)
	status, err := send(context.Background(), "POST", "/v1/worker/claim", strings.NewReader(
		`{"worker_id":"here","queue":"default","workflows":["w"],"max":1,"wait_ms":5000}`))
	must(t, err)
	run, err = st.GetRun(context.Background(), run.ID)
	must(t, err)
	if status != http.StatusOK || run.WorkerID == nil || *run.WorkerID != "here" || run.Epoch != 1 {
		t.Fatalf("status %d, worker %v, epoch %d", status, run.WorkerID, run.Epoch)
	}
}
