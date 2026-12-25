// Package agent_test kills the worker process of the agent.
package agent_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/mukul-srv/ripwinkle/internal/enginetest"
)

const (
	refunded = `succeeded "Order 1001 is refunded."`
	denied   = `succeeded "Order 1001 was not refunded: a person denied it"`
)

func TestAgent(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("needs node")
	}
	e := enginetest.New(t)
	ledger := t.TempDir()
	worker := func(url string) *exec.Cmd {
		cmd := exec.Command(node, "main.ts", "worker")
		cmd.Env = append(os.Environ(), "RIPWINKLE_URL="+url, "AGENT_LEDGER="+ledger, "AGENT_MODEL=")
		return cmd
	}
	start := func(budget int, answer string) string {
		run := e.Start(t, "agent", map[string]any{"goal": "Refund order 1001.", "budget": budget})
		e.Post(t, "/v1/runs/"+run+"/signals", []byte(`{"name": "approve:toolu_fake_2", "payload": `+answer+`, "idempotency_key": "1"}`))
		return run
	}
	check := func(run enginetest.Ended, want string, refunds int) {
		t.Helper()
		got := run.Status + " " + string(run.Output)
		if run.Error != nil {
			got = run.Status + " " + run.Error.Code
		}
		files, err := filepath.Glob(filepath.Join(ledger, "*"))
		if err != nil {
			t.Fatal(err)
		}
		if got != want || len(files) != refunds {
			t.Errorf("%s with %d refunds, want %s with %d (%+v)", got, len(files), want, refunds, run.Error)
		}
		for _, f := range files {
			if err := os.Remove(f); err != nil {
				t.Fatal(err)
			}
		}
	}

	calls := e.KillEverywhere(t, worker, func() string { return start(50_000, `{"approved": true}`) },
		func(run enginetest.Ended) { check(run, refunded, 1) })
	if calls < 8 {
		t.Errorf("only %d calls", calls)
	}
	t.Logf("killed before and after each of %d calls", calls)

	run, _ := e.Work(t, worker, start(50_000, `{"approved": false}`), 0, false)
	check(run, denied, 0)
	run, _ = e.Work(t, worker, start(300, `{"approved": true}`), 0, false)
	check(run, "dead budget", 1)
	run, _ = e.Work(t, worker, start(150, `{"approved": true}`), 0, false)
	check(run, "dead budget", 0)
}
