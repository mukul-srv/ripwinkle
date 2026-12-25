// Package webtest runs the dashboard in real browsers, with Playwright.
//
//	npm ci && npx playwright install
//	RIPWINKLE_BROWSERS=chromium,firefox,webkit go test -count=1 -v ./internal/server/webtest
package webtest

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/mukul-srv/ripwinkle/internal/enginetest"
)

func TestBrowser(t *testing.T) {
	browsers := os.Getenv("RIPWINKLE_BROWSERS")
	if browsers == "" {
		t.Skip("set RIPWINKLE_BROWSERS, such as chromium,firefox,webkit")
	}
	bin := filepath.Join(t.TempDir(), "ripwinkle")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	run(t, nil, "go", "build", "-o", bin, "github.com/mukul-srv/ripwinkle/cmd/ripwinkle")
	for _, browser := range strings.Split(browsers, ",") {
		t.Run(browser, func(t *testing.T) {
			e := enginetest.New(t) // a schema of its own for each browser
			seed(t, e.URL)
			run(t, []string{"RIPWINKLE_BIN=" + bin, "RIPWINKLE_DSN=" + e.DSN},
				"node", "node_modules/@playwright/test/cli.js", "test", "--project="+browser)
		})
	}
}

func run(t *testing.T, env []string, name string, args ...string) {
	t.Helper()
	cmd := exec.Command(name, args...)
	cmd.Env = append(os.Environ(), env...)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		t.Fatal(err)
	}
}

// seed makes one run or more in each state that the tests look at.
func seed(t *testing.T, url string) {
	t.Helper()
	call := func(method, path string, body, answer any) {
		t.Helper()
		data, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequest(method, url+path, bytes.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Ripwinkle-Protocol", "1")
		req.Header.Set("Content-Type", "application/json")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		text, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode >= 300 {
			t.Fatal(method, path, res.Status, string(text), err)
		}
		if answer != nil {
			if err := json.Unmarshal(text, answer); err != nil {
				t.Fatal(err)
			}
		}
	}
	type m = map[string]any
	start := func(workflow string, more m) string {
		t.Helper()
		body := m{"workflow": workflow}
		for k, v := range more {
			body[k] = v
		}
		var r struct{ ID string }
		call("POST", "/v1/runs", body, &r)
		return r.ID
	}
	// claim takes the one due run of the workflow
	claim := func(workflow string) (string, int64) {
		t.Helper()
		var answer struct {
			Tasks []struct {
				Run   struct{ ID string }
				Epoch int64
			}
		}
		call("POST", "/v1/worker/claim", m{"worker_id": "seeder", "queue": "default", "workflows": []string{workflow},
			"max": 1, "wait_ms": 2000}, &answer)
		if len(answer.Tasks) != 1 {
			t.Fatal("nothing to claim for ", workflow)
		}
		return answer.Tasks[0].Run.ID, answer.Tasks[0].Epoch
	}
	finish := func(workflow, status string) string {
		t.Helper()
		start(workflow, m{"input": m{"of": workflow}})
		id, epoch := claim(workflow)
		body := m{"epoch": epoch, "status": status}
		switch status {
		case "succeeded":
			body["output"] = m{"ok": true}
		case "dead", "blocked":
			body["error"] = m{"code": "boom", "message": "the " + workflow + " failed"}
		}
		call("POST", "/v1/worker/runs/"+id+"/finish", body, nil)
		return id
	}

	finish("done", "succeeded")
	finish("broken", "dead")
	finish("stuck", "blocked")
	finish("loop", "continued") // and its successor, queued
	dismissed := finish("forgotten", "dead")
	call("POST", "/v1/runs/"+dismissed+"/dismiss", m{}, nil)
	call("POST", "/v1/runs/"+start("gone", nil)+"/cancel", m{}, nil)

	start("approval", nil)
	id, epoch := claim("approval")
	call("POST", "/v1/worker/runs/"+id+"/events", m{"epoch": epoch,
		"events": []m{{"seq": 0, "type": "signal_waiting", "name": "approve", "fp": "approve"}}}, nil)
	call("POST", "/v1/worker/runs/"+id+"/suspend", m{"epoch": epoch}, nil)

	start("parent", nil)
	id, epoch = claim("parent")
	call("POST", "/v1/worker/runs/"+id+"/children", m{"epoch": epoch, "seq": 0, "name": "kid", "fp": "kid",
		"run": m{"workflow": "kid"}}, nil)
	call("POST", "/v1/worker/runs/"+id+"/suspend", m{"epoch": epoch}, nil)

	start("keyed", m{"queue": "other", "concurrency_key": "customer-7", "idempotency_key": "order-42",
		"input": m{"text": strings.Repeat("unbroken", 40)}})
	call("PUT", "/v1/schedules/seeded", m{"cron": "@every 1h", "workflow": "report-" + strings.Repeat("x", 60),
		"overlap": "skip", "input": nil}, nil)
}
