package enginetest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Ended is a run at its end.
type Ended struct {
	ID     string          `json:"id"`
	Status string          `json:"status"`
	Output json.RawMessage `json:"output"`
	Error  *struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

// Worker makes the command of a worker process for the server at url.
type Worker func(url string) *exec.Cmd

// KillEverywhere starts a run again and again, and kills its worker process
// before and after each call that it makes for the run. check sees every run at
// its end. It returns the number of calls.
func (e *Engine) KillEverywhere(t *testing.T, worker Worker, start func() string, check func(Ended)) int {
	t.Helper()
	for n := 1; ; n++ {
		for _, after := range []bool{false, true} {
			run, killed := e.Work(t, worker, start(), n, after)
			check(run)
			if t.Failed() {
				t.Fatalf("killed at call %d, after it: %v", n, after)
			}
			if !killed {
				return n - 1
			}
		}
	}
}

// Work runs a worker process until the run ends. It kills the process at the
// call with this number, if there is one, and starts another.
func (e *Engine) Work(t *testing.T, worker Worker, run string, call int, after bool) (ended Ended, killed bool) {
	t.Helper()
	first := e.spawn(t, worker, call, after)
	defer func() { first.stop() }()
	died := first.died
	for deadline := time.Now().Add(time.Minute); time.Now().Before(deadline); {
		select {
		case <-died:
			died = nil
			if !first.hit.Load() {
				t.Fatalf("the worker ended by itself: %s", first.output.String())
			}
			killed = true
			first.stop()
			// instead of waiting for the leases to expire; refused for a run that has gone on
			for id, lease := range first.leases {
				_, _ = e.call("POST", "/v1/worker/runs/"+id+"/release", lease)
			}
			first = e.spawn(t, worker, 0, false)
			died = first.died
		case <-time.After(20 * time.Millisecond):
		}
		raw, err := e.call("GET", "/v1/runs/"+run+"?follow=true", nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, &ended); err != nil {
			t.Fatal(err)
		}
		switch ended.Status {
		case "succeeded", "dead", "cancelled", "blocked":
			return ended, killed || first.hit.Load()
		}
	}
	t.Fatalf("run %s is still %s", run, ended.Status)
	return
}

// Start starts a run and returns its ID.
func (e *Engine) Start(t *testing.T, workflow string, input any) string {
	t.Helper()
	body, err := json.Marshal(map[string]any{"workflow": workflow, "input": input})
	if err != nil {
		t.Fatal(err)
	}
	return e.Post(t, "/v1/runs", body)
}

// Post makes a call that must succeed and returns the ID in the answer.
func (e *Engine) Post(t *testing.T, path string, body []byte) string {
	t.Helper()
	raw, err := e.call("POST", path, body)
	if err != nil {
		t.Fatal(err)
	}
	var out struct{ ID, Error any }
	if err := json.Unmarshal(raw, &out); err != nil || out.Error != nil && path == "/v1/runs" && out.ID == nil {
		t.Fatalf("%s: %s", path, raw)
	}
	id, _ := out.ID.(string)
	return id
}

func (e *Engine) call(method, path string, body []byte) ([]byte, error) {
	r, err := http.NewRequest(method, e.URL+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Ripwinkle-Protocol", "1")
	res, err := http.DefaultClient.Do(r)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	return io.ReadAll(res.Body)
}

type process struct {
	cmd    *exec.Cmd
	proxy  *httptest.Server
	output bytes.Buffer
	died   chan struct{}
	hit    atomic.Bool // it was killed at its call

	mu     sync.Mutex
	leases map[string][]byte // {"epoch": n} by run ID
}

// spawn starts a process behind a proxy of its own, which kills it.
func (e *Engine) spawn(t *testing.T, worker Worker, call int, after bool) *process {
	t.Helper()
	p := &process{died: make(chan struct{}), leases: map[string][]byte{}}
	var calls atomic.Int64
	p.proxy = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			return
		}
		kill := strings.HasPrefix(r.URL.Path, "/v1/worker/runs/") && calls.Add(1) == int64(call)
		if !kill || after {
			out, err := http.NewRequestWithContext(r.Context(), r.Method, e.URL+r.URL.RequestURI(), bytes.NewReader(body))
			if err != nil {
				return
			}
			out.Header = r.Header.Clone()
			res, err := http.DefaultClient.Do(out)
			if err != nil {
				return
			}
			defer res.Body.Close()
			answer, err := io.ReadAll(res.Body)
			if err != nil {
				return
			}
			p.claimed(answer)
			if !kill {
				w.WriteHeader(res.StatusCode)
				_, _ = w.Write(answer)
				return
			}
		}
		p.hit.Store(true)
		_ = p.cmd.Process.Kill()
		<-r.Context().Done()
	}))
	p.cmd = worker(p.proxy.URL)
	p.cmd.Stdout, p.cmd.Stderr = &p.output, &p.output
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { _ = p.cmd.Wait(); close(p.died) }()
	return p
}

// claimed notes the leases in the answer to a claim. Other answers have none.
func (p *process) claimed(answer []byte) {
	var out struct {
		Tasks []struct {
			Run   struct{ ID string }
			Epoch int64
		}
	}
	_ = json.Unmarshal(answer, &out)
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, task := range out.Tasks {
		p.leases[task.Run.ID] = fmt.Appendf(nil, `{"epoch": %d}`, task.Epoch)
	}
}

func (p *process) stop() {
	_ = p.cmd.Process.Kill()
	<-p.died
	p.proxy.CloseClientConnections()
	p.proxy.Close()
}
