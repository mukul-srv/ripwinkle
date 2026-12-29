// Package sdkts_test runs the TypeScript SDK against a real server.
package sdkts_test

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mukul-srv/ripwinkle/internal/enginetest"
	"github.com/mukul-srv/ripwinkle/internal/gateway"
)

func TestClient(t *testing.T) {
	t.Parallel()
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("needs node")
	}
	e := enginetest.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, node, "test/client.ts")
	cmd.Env = append(os.Environ(), "RIPWINKLE_URL="+e.URL)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
}

func TestKilledParallelGap(t *testing.T) {
	t.Parallel()
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("needs node")
	}
	e := enginetest.New(t)
	effects := t.TempDir()
	hold := "1"
	worker := func(url string) *exec.Cmd {
		cmd := exec.Command(node, "test/worker.ts")
		cmd.Env = append(os.Environ(), "RIPWINKLE_URL="+url, "EFFECTS="+effects, "RIPWINKLE_HOLD_READ="+hold)
		hold = "0"
		return cmd
	}
	id := e.Start(t, "gap", "")
	// The read hangs until the kill. Call one stores the intent, two the write result.
	run, killed := e.Work(t, worker, id, 2, true)
	if !killed || run.Status != "succeeded" || string(run.Output) != `["read","write"]` {
		t.Fatalf("killed=%v, %s %s: %+v", killed, run.Status, run.Output, run.Error)
	}
	if writes, err := os.ReadFile(filepath.Join(effects, "writes")); err != nil || string(writes) != id+":1:0\n" {
		t.Fatalf("writes: %q, %v", writes, err)
	}
}

// Whatever call the worker process dies at, a trip has all its effects or none.
func TestKill(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("needs node")
	}
	for _, test := range []struct {
		name  string
		input map[string]bool
		want  string
	}{
		{"succeeds", map[string]bool{"again": true}, `succeeded ["hotel","car","sun","seen","ok",true,true]`},
		{"fails", map[string]bool{"fail": true}, "dead no_seat"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			e := enginetest.New(t)
			var mu sync.Mutex
			paid := map[string]bool{} // by key; a repeat with the same key does nothing
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				paid[r.URL.Path+" "+r.Header.Get("Idempotency-Key")] = true
				_, _ = io.WriteString(w, "ok")
			}))
			t.Cleanup(target.Close)
			quiet := slog.New(slog.DiscardHandler)
			config, err := gateway.ParseConfig(strings.TrimPrefix(target.URL, "http://"), "127.0.0.0/8", "", t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			g, err := gateway.New(e.Store, e.Bus, config, quiet)
			if err != nil {
				t.Fatal(err)
			}
			running, cancel := context.WithCancel(context.Background())
			var wg sync.WaitGroup
			wg.Go(func() { g.Run(running) })
			t.Cleanup(func() { cancel(); wg.Wait() })

			effects := t.TempDir()
			worker := func(url string) *exec.Cmd {
				cmd := exec.Command(node, "test/worker.ts")
				cmd.Env = append(os.Environ(), "RIPWINKLE_URL="+url, "TARGET_URL="+target.URL, "EFFECTS="+effects)
				return cmd
			}
			calls := e.KillEverywhere(t, worker, func() string { return e.Start(t, "trip", test.input) }, func(run enginetest.Ended) {
				got := run.Status + " " + string(run.Output)
				if run.Error != nil {
					got = run.Status + " " + run.Error.Code
				}
				if got != test.want {
					t.Errorf("%s, want %s (%+v)", got, test.want, run.Error)
				}
				files, err := filepath.Glob(filepath.Join(effects, "*"))
				if err != nil {
					t.Fatal(err)
				}
				mu.Lock()
				defer mu.Unlock()
				pays, refunds := 0, 0
				for call := range paid {
					if strings.HasPrefix(call, "/pay ") {
						pays++
					} else {
						refunds++
					}
				}
				if run.Status == "succeeded" && (len(files) != 2 || pays != 1 || refunds != 0) || run.Status == "dead" && (len(files) != 0 || pays != 1 || refunds != 1) {
					t.Errorf("%s with %d files, %d payments, %d refunds", run.Status, len(files), pays, refunds)
				}
				clear(paid)
				for _, f := range files {
					if err := os.Remove(f); err != nil {
						t.Fatal(err)
					}
				}
			})
			if calls < 10 {
				t.Errorf("only %d calls", calls)
			}
			t.Logf("killed before and after each of %d calls", calls)
		})
	}
}
