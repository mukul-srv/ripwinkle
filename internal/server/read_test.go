package server

import (
	"fmt"
	"strings"
	"sync"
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

func TestOverviewInfoAndSignalPages(t *testing.T) {
	a := start(t, newStore(t), redisOff, Tokens{})
	id := a.create(obj{"workflow": "wf"})
	for i := range 101 {
		a.do(200, "POST", "/v1/runs/"+id+"/signals", obj{"name": "s", "payload": i})
	}
	signals := func(query string) []any {
		return a.do(200, "GET", "/v1/runs/"+id+"/signals"+query, nil)["signals"].([]any)
	}
	first := signals("")
	if len(first) != 20 || len(signals("?limit=1000")) != 100 {
		t.Fatal(len(first))
	}
	next := signals(fmt.Sprintf("?limit=1&after=%.0f", first[19].(obj)["id"]))
	if len(next) != 1 || next[0].(obj)["payload"] != 20.0 {
		t.Fatal(next)
	}
	a.fails(400, "invalid", "GET", "/v1/runs/"+id+"/signals?limit=-1", nil)
	a.fails(400, "invalid", "GET", "/v1/runs/"+id+"/signals?after=x", nil)

	overview := func() obj { return a.do(200, "GET", "/v1/overview", nil) }
	o := overview()
	if o["queues"].([]any)[0].(obj)["runs"].(obj)["queued"] != 1.0 || o["outbox"] != 0.0 ||
		o["unserved"].([]any)[0].(obj)["workflow"] != "wf" || len(o["ended"].([]any)) != 0 {
		t.Fatal(o)
	}
	a.create(obj{"workflow": "wf"})
	if overview()["queues"].([]any)[0].(obj)["runs"].(obj)["queued"] != 1.0 {
		t.Fatal("not cached")
	}

	info := a.do(200, "GET", "/v1/info", nil)
	if info["role"] != "admin" || info["shards"] != 1.0 || info["version"] == "" {
		t.Fatal(info)
	}
}

// An idle worker that waits behind another one is seen all the same.
func TestWaitingWorkersAreSeen(t *testing.T) {
	a := start(t, newStore(t), redisOff, Tokens{})
	var wg sync.WaitGroup
	for _, id := range []string{"one", "two"} {
		wg.Go(func() {
			a.do(200, "POST", "/v1/worker/claim",
				obj{"worker_id": id, "queue": "default", "workflows": []string{"wf"}, "max": 1, "wait_ms": 500})
		})
	}
	wg.Wait()
	workers := a.do(200, "GET", "/v1/workers", nil)["workers"].([]any)
	if len(workers) != 2 || workers[0].(obj)["running"] != 0.0 || workers[0].(obj)["seen_ms_ago"] == nil {
		t.Fatal(workers)
	}
}

func TestInfoRoles(t *testing.T) {
	a := start(t, newStore(t), redisOff, Tokens{Admin: "a", Worker: "w", Read: "r"})
	for token, role := range map[string]string{"a": "admin", "w": "worker", "r": "read"} {
		res := a.send("GET", "/v1/info", nil, map[string]string{"Authorization": "Bearer " + token, "Ripwinkle-Protocol": "1"})
		if res.status != 200 || res.body["role"] != role {
			t.Fatal(token, res.status, res.body)
		}
	}
}
