package server

import (
	"testing"
	"time"
)

func TestReadSide(t *testing.T) {
	a := start(t, newStore(t), redisOff, Tokens{})
	id := a.create(obj{"workflow": "wf", "input": 1})
	c := a.claimOne("wf")
	a.step(c, 0, "signal_waiting", "go", obj{})
	a.worker(c, "suspend", obj{})

	since := time.Now().Add(-time.Hour).UTC().Format(time.RFC3339Nano)
	runs := a.do(200, "GET", "/v1/runs?view=summary&status=waiting,dead&waiting_for=go&dismissed=false&worker=w-default"+
		"&created_after="+since, nil)["runs"].([]any)
	if len(runs) != 1 {
		t.Fatal(runs)
	}
	run := runs[0].(obj)
	if _, ok := run["input"]; ok || run["id"] != id || run["waiting_for"].([]any)[0] != "go" {
		t.Fatal(run)
	}
	if a.status(id, "waiting")["input"] != 1.0 {
		t.Fatal("no input in the full run")
	}
	for _, bad := range []string{"view=all", "dismissed=1", "created_after=yesterday", "created_before=1"} {
		a.fails(400, "invalid", "GET", "/v1/runs?"+bad, nil)
	}
}
