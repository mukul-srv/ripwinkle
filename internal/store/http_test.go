package store

import (
	"fmt"
	"strings"
	"testing"
)

const httpGet = `{"method":"GET","url":"https://api.example.com/x"%s}`

func request(t testing.TB, s *Store, task Task, seq int, extra string) *Event {
	t.Helper()
	return add(t, s, task, seq, "http_requested", "call", fmt.Sprintf(httpGet, extra))
}

func claimCall(t testing.TB, s *Store) *Call {
	t.Helper()
	sql(t, s, `UPDATE http_calls SET run_at = now() - interval '1 second'`) // skip the backoff
	calls, err := s.ClaimCalls(ctx, "g", 10, 100, nil)
	must(t, err)
	if len(calls) != 1 {
		t.Fatalf("claimed %d calls, want 1", len(calls))
	}
	return calls[0]
}

func noCall(t testing.TB, s *Store) {
	t.Helper()
	sql(t, s, `UPDATE http_calls SET run_at = now() - interval '1 second'`)
	calls, err := s.ClaimCalls(ctx, "g", 10, 100, nil)
	must(t, err)
	equal(t, len(calls), 0)
}

func sendCall(t testing.TB, s *Store) *Call {
	t.Helper()
	c := claimCall(t, s)
	must(t, s.BeginCall(ctx, "g", c))
	return c
}

func settled(t testing.TB, s *Store, c *Call, outcome string) *Run {
	t.Helper()
	r, err := s.SettleCall(ctx, c, Outcome{Outcome: outcome, Error: &CallError{outcome, "why"}})
	must(t, err)
	return r
}

func suspend(t testing.TB, s *Store, task Task) {
	t.Helper()
	must(t, s.Suspend(ctx, task.Run.ID, task.Epoch, nil))
}

// lastData is the data of the latest live event of a run.
func lastData(t testing.TB, s *Store, id string) string {
	t.Helper()
	evs, err := s.LiveHistory(ctx, id)
	must(t, err)
	return string(evs[len(evs)-1].Data)
}

func reapCalls(t testing.TB, s *Store) int {
	t.Helper()
	runs, err := s.ReapCalls(ctx)
	must(t, err)
	return len(runs)
}

func TestCallAnswered(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	task := running(t, s)
	first := request(t, s, task, 0, "")
	equal(t, request(t, s, task, 0, "").ID, first.ID)
	suspend(t, s, task)
	equal(t, len(claim(t, s, "wf", 1)), 0)

	c := sendCall(t, s)
	equal(t, history(t, s, task.Run.ID), "[0:http_requested 0:http_sending]")
	noCall(t, s)
	wantErr(t, s.BeginCall(ctx, "g", c), ErrStaleLease)
	_, err := s.SettleCall(ctx, c, Outcome{Outcome: Answered, Status: 200, Body: "a\x00b"})
	must(t, err)
	_, err = s.SettleCall(ctx, c, Outcome{Outcome: Answered, Status: 200})
	wantErr(t, err, ErrStaleLease)
	equal(t, lastData(t, s, task.Run.ID), `{"outcome":"answered","status":200,"body":"a\u0000b","attempt":1}`)
	task = claimOne(t, s)

	// the gateway's result cannot be replaced
	_, err = appendEv(s, task, 0, "http_done", "call", `{"outcome":"unknown"}`)
	wantErr(t, err, ErrInvalidState)
	equal(t, request(t, s, task, 0, "").ID, first.ID)
}

func TestCallRefusesBadRequests(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	task := running(t, s)
	for _, data := range []string{
		`{}`, `{"method":"GET"}`, `{"method":"get","url":"https://a.b"}`, `{"method":"CONNECT","url":"https://a.b"}`,
		`{"method":"GET","url":"file:///etc/passwd"}`, `{"method":"GET","url":"/x"}`,
		`{"method":"GET","url":"https://me:pw@a.b"}`, `{"method":"GET","url":"https://{{secret:HOST}}/"}`,
		fmt.Sprintf(httpGet, `,"mod":"key"`), fmt.Sprintf(httpGet, `,"mode":"key"`), fmt.Sprintf(httpGet, `,"mode":"x"`),
		fmt.Sprintf(httpGet, `,"key":"k"`), fmt.Sprintf(httpGet, `,"headers":{"Host":"evil"}`),
		fmt.Sprintf(httpGet, `,"headers":{"A":"x\r\nB: y"}`), fmt.Sprintf(httpGet, `,"headers":{"A b":"x"}`),
		fmt.Sprintf(httpGet, `,"headers":{"A":"x\u0001"}`), fmt.Sprintf(httpGet, `,"headers":{"A":"x\u007f"}`),
		fmt.Sprintf(httpGet, `,"mode":"key","key":"a\nb"`), fmt.Sprintf(httpGet, `,"mode":"key","key":"a\u001f"`),
		fmt.Sprintf(httpGet, `,"mode":"key","key":"k","key_header":"Content-Length"`),
		fmt.Sprintf(httpGet, `,"timeout_ms":3600001`), fmt.Sprintf(httpGet, `,"timeout_ms":-1`),
		fmt.Sprintf(httpGet, `,"max_response_bytes":1048577`), fmt.Sprintf(httpGet, `,"body":"a","body_base64":"YQ=="`),
	} {
		if _, err := appendEv(s, task, 0, "http_requested", "call", data); err == nil {
			t.Errorf("accepted %s", data)
		} else {
			wantErr(t, err, ErrInvalid)
		}
	}
	for _, typ := range []string{"http_sending", "http_retry", "http_unknown"} {
		_, err := appendEv(s, task, 0, typ, "call", `{}`)
		wantErr(t, err, ErrInvalid)
	}
	_, err := appendEv(s, task, 0, "http_requested", "call", fmt.Sprintf(httpGet, `,"after":7`))
	wantErr(t, err, ErrInvalidState)
	_, err = appendEv(s, task, 0, "http_done", "call", `{"outcome":"checked"}`)
	wantErr(t, err, ErrInvalidState)
	_, err = appendEv(s, task, 0, "http_done", "call", `{"outcome":"answered"}`)
	wantErr(t, err, ErrInvalid)
	equal(t, history(t, s, task.Run.ID), "[]")
}

func TestCallModes(t *testing.T) {
	t.Parallel()
	const key = `,"mode":"key","key":"k","max_attempts":2`
	for _, c := range []struct{ name, extra, first, then, want string }{
		{"not sent is sent again", "", NotSent, Answered, Answered},
		{"unknown is final", "", Unknown, "", Unknown},
		{"a key allows another try", key, Unknown, Answered, Answered},
		{"attempts end", key, Unknown, Unknown, Unknown},
		{"an unknown attempt stays unknown", key, Unknown, NotSent, Unknown},
		{"not sent at all", `,"max_attempts":2`, NotSent, NotSent, NotSent},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			s := newStore(t)
			task := running(t, s)
			request(t, s, task, 0, c.extra)
			settled(t, s, sendCall(t, s), c.first)
			if c.then != "" {
				if h := history(t, s, task.Run.ID); !strings.HasSuffix(h, "0:http_retry]") {
					t.Fatal(h)
				}
				settled(t, s, sendCall(t, s), c.then)
			}
			if h := history(t, s, task.Run.ID); !strings.HasSuffix(h, "0:http_done]") {
				t.Fatal(h)
			}
			if d := lastData(t, s, task.Run.ID); !strings.Contains(d, `"outcome":"`+c.want+`"`) {
				t.Fatal(d)
			}
			noCall(t, s)
		})
	}
}

func TestCallCheck(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	task := running(t, s)
	request(t, s, task, 0, `,"mode":"check"`)
	suspend(t, s, task)
	settled(t, s, sendCall(t, s), Unknown)
	noCall(t, s)
	task = claimOne(t, s)
	evs, err := s.LiveHistory(ctx, task.Run.ID)
	must(t, err)
	ask := evs[len(evs)-1]
	equal(t, ask.Type, "http_unknown")

	// it did not happen: once more, but only once
	again := request(t, s, task, 0, fmt.Sprintf(`,"mode":"check","after":%d`, ask.ID))
	equal(t, request(t, s, task, 0, fmt.Sprintf(`,"mode":"check","after":%d`, ask.ID)).ID, again.ID)
	settled(t, s, sendCall(t, s), Unknown)
	equal(t, request(t, s, task, 0, fmt.Sprintf(`,"mode":"check","after":%d`, ask.ID)).ID, again.ID)
	noCall(t, s)

	// it did happen
	done := add(t, s, task, 0, "http_done", "call", `{"outcome":"checked","result":1}`)
	equal(t, add(t, s, task, 0, "http_done", "call", `{"outcome":"checked","result":1}`).ID, done.ID)
	noCall(t, s)
}

func TestReapCalls(t *testing.T) {
	t.Parallel()
	const lapse = `UPDATE http_calls SET lease_until = now() - interval '1 second'`
	s := newStore(t)
	equal(t, reapCalls(t, s), 0) // starts the record of passes
	task := running(t, s)
	id := task.Run.ID

	// a gateway that died before the call: nothing happened
	request(t, s, task, 0, "")
	old := claimCall(t, s)
	equal(t, reapCalls(t, s), 0)
	sql(t, s, lapse)
	equal(t, reapCalls(t, s), 1)
	equal(t, history(t, s, id), "[0:http_requested]")
	wantErr(t, s.BeginCall(ctx, "g", old), ErrStaleLease)

	// after an outage of all gateways the spool has time to arrive
	c := sendCall(t, s)
	wantErr(t, s.BeginCall(ctx, "g", old), ErrStaleLease)
	_, err := s.SettleCall(ctx, old, Outcome{Outcome: Answered})
	wantErr(t, err, ErrStaleLease)
	sql(t, s, lapse)
	sql(t, s, `UPDATE reaper SET last_reap_at = now() - interval '1 minute' WHERE name = 'calls'`)
	equal(t, reapCalls(t, s), 0)
	equal(t, reapCalls(t, s), 0)
	sql(t, s, `UPDATE reaper SET quiet_until = now() - interval '1 second' WHERE name = 'calls'`)
	equal(t, reapCalls(t, s), 1)
	if d := lastData(t, s, id); !strings.Contains(d, codeUnknown) {
		t.Fatal(d)
	}
	_, err = s.SettleCall(ctx, c, Outcome{Outcome: Answered})
	wantErr(t, err, ErrStaleLease)

	// with a key, an answer that arrives late still saves the next attempt
	request(t, s, task, 1, `,"mode":"key","key":"k"`)
	c = sendCall(t, s)
	sql(t, s, lapse)
	equal(t, reapCalls(t, s), 1)
	settled(t, s, c, Answered)
	noCall(t, s)
}

func TestCancelAndCalls(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	task := running(t, s)
	id := task.Run.ID
	request(t, s, task, 0, `,"undo":true`)
	request(t, s, task, 1, "")
	calls, err := s.ClaimCalls(ctx, "g", 1, 100, nil)
	must(t, err)
	c := calls[0]
	must(t, s.BeginCall(ctx, "g", c))
	must(t, cancel(s, id))

	// the unwind waits for the call on the wire; the other is never sent
	noCall(t, s)
	_, err = s.AppendEvents(ctx, id, task.Epoch, []NewEvent{{Type: "unwind_started"}})
	wantErr(t, err, ErrInvalidState)
	suspend(t, s, task)
	equal(t, len(claim(t, s, "wf", 1)), 0)
	settled(t, s, c, Answered)
	task = claimOne(t, s)
	equal(t, history(t, s, id), "[0:http_requested 0:http_sending 0:http_done 1:http_requested unwind_started]")

	// an undo may be a call too
	request(t, s, task, 2, "")
	settled(t, s, sendCall(t, s), Answered)
	must(t, finish(s, id, task.Epoch, StatusCancelled, nil, nil))
}

func TestCancelBeforeBeginCall(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	task := running(t, s)
	request(t, s, task, 0, "")
	c := claimCall(t, s)
	must(t, cancel(s, task.Run.ID))
	wantErr(t, s.BeginCall(ctx, "g", c), ErrStaleLease)
	noCall(t, s)
	equal(t, history(t, s, task.Run.ID), "[0:http_requested]")
}

func TestRetryAndCalls(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	task := running(t, s)
	id := task.Run.ID
	request(t, s, task, 0, "")
	request(t, s, task, 1, "")
	calls, err := s.ClaimCalls(ctx, "g", 1, 100, nil)
	must(t, err)
	must(t, s.BeginCall(ctx, "g", calls[0]))
	_, err = s.Finish(ctx, id, task.Epoch, Result{Status: StatusDead, Error: js(`{}`), FailedSeqs: []int{0}, NextSeq: 1})
	must(t, err)
	noCall(t, s) // a dead run sends nothing
	wantErr(t, retry(s, id), ErrInvalidState)
	settled(t, s, calls[0], Unknown)
	must(t, retry(s, id))
	task = claimOne(t, s)
	request(t, s, task, 0, "")
	settled(t, s, claimCall(t, s), NotSent)
}

func TestContinueWithOpenCall(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	task := running(t, s)
	request(t, s, task, 0, "")
	_, err := s.Finish(ctx, task.Run.ID, task.Epoch, Result{Status: StatusContinued, Input: js(`1`)})
	wantErr(t, err, ErrInvalidState)
	settled(t, s, sendCall(t, s), Answered)
	_, err = s.Finish(ctx, task.Run.ID, task.Epoch, Result{Status: StatusContinued, Input: js(`1`)})
	must(t, err)
}

func TestForkKeepsCallUndo(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	task := running(t, s)
	request(t, s, task, 0, `,"undo":true`)
	settled(t, s, sendCall(t, s), Answered)
	request(t, s, task, 1, `,"undo":true,"max_attempts":1`)
	settled(t, s, sendCall(t, s), NotSent)
	must(t, finish(s, task.Run.ID, task.Epoch, StatusSucceeded, js(`1`), nil))
	f, err := s.Fork(ctx, task.Run.ID, 2, nil)
	must(t, err)
	equal(t, history(t, s, f.ID), "[0:http_requested 0:http_done 1:http_done]")
	noCall(t, s)
}

func TestForkRefusesOpenCall(t *testing.T) {
	t.Parallel()
	const key, check = `,"mode":"key","key":"k"`, `,"mode":"check"`
	for _, c := range []struct {
		name, extra string
		reach       func(*testing.T, *Store, Task)
	}{
		{"not sent yet", "", func(*testing.T, *Store, Task) {}},
		{"in flight", "", func(t *testing.T, s *Store, _ Task) { sendCall(t, s) }},
		{"not sent, waits for a retry", "", func(t *testing.T, s *Store, _ Task) { settled(t, s, sendCall(t, s), NotSent) }},
		{"unknown, waits for a retry", key, func(t *testing.T, s *Store, _ Task) { settled(t, s, sendCall(t, s), Unknown) }},
		{"waits for a check", check, func(t *testing.T, s *Store, _ Task) { settled(t, s, sendCall(t, s), Unknown) }},
		{"answered but closed by an unwind", "", func(t *testing.T, s *Store, task Task) {
			settled(t, s, sendCall(t, s), Answered)
			must(t, cancel(s, task.Run.ID))
			add(t, s, task, 0, "unwind_started", "", "")
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			s := newStore(t)
			task := running(t, s)
			add(t, s, task, 0, "step_completed", "a", `{"result":1}`)
			request(t, s, task, 1, c.extra)
			c.reach(t, s, task)
			_, err := s.Fork(ctx, task.Run.ID, 2, nil)
			wantErr(t, err, ErrInvalidState)
			f, err := s.Fork(ctx, task.Run.ID, 1, nil)
			must(t, err)
			equal(t, history(t, s, f.ID), "[0:step_completed]")
		})
	}
}
