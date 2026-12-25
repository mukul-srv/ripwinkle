package server

import (
	"fmt"
	"strings"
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

	big := strings.Repeat("x", 2000)
	a.do(200, "POST", "/v1/runs/"+id+"/signals", obj{"name": "extra", "payload": big})
	a.do(200, "POST", "/v1/runs/"+id+"/signals", obj{"name": "go", "payload": 2})
	c = a.claimOne("wf")
	a.step(c, 1, "step_completed", "a", obj{"result": big, "small": "\u0000"})

	events := "/v1/runs/" + id + "/events"
	all := a.do(200, "GET", events, nil)["events"].([]any)
	page := a.do(200, "GET", events+"?limit=2", nil)["events"].([]any)
	if len(all) <= 2 || len(page) != 2 {
		t.Fatal(len(all), len(page))
	}
	sum := a.do(200, "GET", events+"?view=summary", nil)["events"].([]any)
	last := sum[len(sum)-1].(obj)
	data := last["data"].(obj)
	if len(sum) != len(all) || data["result"] != nil || data["small"] != "\u0000" ||
		last["omitted"].([]any)[0] != "result" || sum[0].(obj)["omitted"] != nil {
		t.Fatal(last)
	}
	signals := a.do(200, "GET", "/v1/runs/"+id+"/signals", nil)["signals"].([]any)
	extra, read := signals[0].(obj), signals[1].(obj)
	if len(signals) != 2 || extra["name"] != "extra" || extra["payload"] != big || extra["consumed_at"] != nil ||
		read["consumed_at"] == nil || read["consumed_seq"] != 0.0 || read["created_at"] == nil {
		t.Fatal(signals)
	}
	a.fails(404, "not_found", "GET", "/v1/runs/nope/signals", nil)

	// the full event
	full := a.do(200, "GET", fmt.Sprintf("%s?after=%.0f&limit=1", events, last["id"].(float64)-1), nil)
	if full["events"].([]any)[0].(obj)["data"].(obj)["result"] != big {
		t.Fatal(full)
	}
	a.fails(400, "invalid", "GET", events+"?limit=-1", nil)
	a.fails(400, "invalid", "GET", events+"?view=all", nil)
}
