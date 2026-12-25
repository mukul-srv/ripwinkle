package ripwinkle

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"slices"
	"sync"
	"time"
	"uuid"
)

const (
	claimWait  = 30 * time.Second
	claimSlack = 10 * time.Second // for the way of a claim request and its answer
	beatEvery  = 10 * time.Second
	maxClaim   = 100
)

type workflow func(*Context, json.RawMessage) (any, error)

// WorkerOptions of a worker. The zero value is fine.
type WorkerOptions struct {
	Queue       string // default "default"
	Concurrency int    // runs at the same time, default 10
	// ShutdownTimeout is how long running steps may go on after the context of
	// Run has ended, before their own contexts end too. Default 30 s.
	ShutdownTimeout time.Duration
	Logger          *slog.Logger
	// Development blocks a run whose workflow function is not deterministic.
	// Every run is replayed in memory before it ends, to find that out. Without
	// Development a difference is logged and recorded with the run.
	Development bool
}

// Worker executes runs of the workflows that are registered with it.
type Worker struct {
	client *Client
	o      WorkerOptions
	id     string
	flows  map[string]workflow

	mu   sync.Mutex
	held map[string]*Context // by run ID
}

func NewWorker(client *Client, o WorkerOptions) *Worker {
	if o.Queue == "" {
		o.Queue = "default"
	}
	if o.Concurrency <= 0 {
		o.Concurrency = 10
	}
	if o.ShutdownTimeout <= 0 {
		o.ShutdownTimeout = 30 * time.Second
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	host, _ := os.Hostname()
	return &Worker{client: client, o: o, id: host + "-" + uuid.New().String(), flows: map[string]workflow{}, held: map[string]*Context{}}
}

// Register adds a workflow. Call it before Run.
func Register[I, O any](w *Worker, name string, fn func(*Context, I) (O, error)) {
	w.flows[name] = adapt(fn)
}

func adapt[I, O any](fn func(*Context, I) (O, error)) workflow {
	return func(c *Context, raw json.RawMessage) (any, error) {
		in, err := decode[I](raw, nil)
		if err != nil {
			return nil, &Error{Code: "invalid_input", Message: err.Error()}
		}
		return fn(c, in)
	}
}

// Run claims and executes runs until ctx ends. Then it lets the running steps
// finish, gives the unfinished runs back and returns nil. It returns an error
// if the server refuses this worker.
func (w *Worker) Run(ctx context.Context) error {
	if len(w.flows) == 0 {
		return errors.New("ripwinkle: no workflow is registered")
	}
	beating, stopBeating := context.WithCancel(context.Background())
	var heart, runs sync.WaitGroup
	heart.Go(func() { w.beat(beating) })
	defer heart.Wait()
	defer stopBeating()

	slots := make(chan struct{}, w.o.Concurrency)
	var refused error
	for refused == nil && ctx.Err() == nil {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			continue
		}
		free := 1
		for more := true; more && free < maxClaim; {
			select {
			case slots <- struct{}{}:
				free++
			default:
				more = false
			}
		}
		tasks, err := w.claim(ctx, free, claimWait)
		for range free - len(tasks) {
			<-slots
		}
		for _, t := range tasks {
			c := newContext(w.client, w.o.Logger, t)
			c.development = w.o.Development
			w.mu.Lock()
			w.held[t.Run.ID] = c
			w.mu.Unlock()
			runs.Go(func() {
				c.execute(w.flows[t.Run.Workflow])
				w.mu.Lock()
				if w.held[t.Run.ID] == c { // or it has been claimed again
					delete(w.held, t.Run.ID)
				}
				w.mu.Unlock()
				<-slots
			})
		}
		if err == nil || ctx.Err() != nil {
			continue
		}
		var api *APIError
		if errors.As(err, &api) && api.Status < http.StatusInternalServerError && api.Status != http.StatusTooManyRequests {
			refused = err
			continue
		}
		w.o.Logger.Warn("claim", "error", err)
		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
		}
	}

	w.stop(false)
	hurry := time.AfterFunc(w.o.ShutdownTimeout, func() { w.stop(true) })
	defer hurry.Stop()
	runs.Wait()
	return refused
}

func (w *Worker) stop(now bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, c := range w.held {
		c.stop(now)
	}
}

func (w *Worker) claim(ctx context.Context, free int, wait time.Duration) ([]task, error) {
	var out struct {
		Tasks []task `json:"tasks"`
	}
	err := w.client.do(ctx, claimWait+claimSlack, 1, "POST", "/v1/worker/claim", object{"worker_id": w.id, "queue": w.o.Queue,
		"workflows": slices.Sorted(maps.Keys(w.flows)), "max": free, "wait_ms": wait.Milliseconds()}, &out)
	return out.Tasks, err
}

// beat renews the leases. A beat without runs matters too: it makes the server
// take back runs whose claim answer was lost.
func (w *Worker) beat(ctx context.Context) {
	pause := beatEvery
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(pause):
		}
		pause = beatEvery
		if err := w.heartbeat(ctx); err != nil && ctx.Err() == nil {
			w.o.Logger.Warn("heartbeat", "error", err)
			pause = time.Second
		}
	}
}

func (w *Worker) heartbeat(ctx context.Context) error {
	w.mu.Lock()
	held := maps.Clone(w.held)
	w.mu.Unlock()
	leases := []object{}
	for id, c := range held {
		leases = append(leases, object{"run_id": id, "epoch": c.task.Epoch})
	}
	var out struct {
		Lost   []string `json:"lost"`
		Unwind []struct {
			RunID string `json:"run_id"`
		} `json:"unwind"`
	}
	sent := time.Now()
	if err := w.client.do(ctx, beatEvery, 1, "POST", "/v1/worker/heartbeat", object{"worker_id": w.id, "leases": leases}, &out); err != nil {
		return err
	}
	for _, id := range out.Lost {
		if c := held[id]; c != nil {
			c.lose()
			delete(held, id)
		}
	}
	for _, c := range held {
		c.extend(sent)
	}
	for _, u := range out.Unwind {
		if c := held[u.RunID]; c != nil {
			c.requestUnwind()
		}
	}
	return nil
}
