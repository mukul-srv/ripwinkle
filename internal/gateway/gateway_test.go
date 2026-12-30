package gateway

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mukul-srv/ripwinkle/internal/store"
	"github.com/mukul-srv/ripwinkle/internal/wake"
)

var ctx = context.Background()

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func parse(t testing.TB, allow, private string) Config {
	t.Helper()
	c, err := ParseConfig(allow, private, "", t.TempDir())
	must(t, err)
	return c
}

func TestSpoolScrapeBudget(t *testing.T) {
	c := parse(t, "api.example.com", "")
	g, err := New(nil, nil, c, slog.Default())
	must(t, err)
	for i := range 257 {
		must(t, os.WriteFile(fmt.Sprintf("%s/%d.json", c.Spool, i), []byte("0"), 0600))
	}
	m := map[string]float64{}
	g.Metrics(m)
	if m["ripwinkle_spool_truncated"] != 1 || m["ripwinkle_spool_bytes"] != 256 {
		t.Fatal(m)
	}
}

func TestSpoolMetrics(t *testing.T) {
	c := parse(t, "api.example.com", "")
	g, err := New(nil, nil, c, slog.Default())
	must(t, err)
	m := map[string]float64{}
	g.Metrics(m)
	if len(m) != 6 || m["ripwinkle_spool_bytes"] != 0 {
		t.Fatal(m)
	}
	e := entry{Call: store.Call{ID: "example"}}
	must(t, g.save(&e))
	old := time.Now().Add(-time.Hour)
	must(t, os.Chtimes(e.file, old, old))
	g.Metrics(m)
	if m["ripwinkle_spool_bytes"] <= 0 || m["ripwinkle_spool_oldest_seconds"] < 3599 {
		t.Fatal(m)
	}
	must(t, os.WriteFile(e.file, []byte("{"), 0600))
	g.spooled()
	g.Metrics(m)
	if m["ripwinkle_spool_errors_total"] != 1 {
		t.Fatal(m)
	}
	must(t, os.Remove(e.file))
	must(t, os.Remove(c.Spool))
	g.Metrics(m)
	if m["ripwinkle_spool_unreadable"] != 1 {
		t.Fatal(m)
	}
}

func TestAllowlist(t *testing.T) {
	c := parse(t, "api.example.com, *.good.org,db.test:5000,[2606:4700::1]:443", "")
	for u, want := range map[string]bool{
		"https://api.example.com/x": true, "http://API.example.com.": true, "https://api.example.com:8443": false,
		"https://example.com": false, "https://api.example.com.evil.net": false, "https://x.api.example.com": false,
		"https://a.b.good.org": true, "https://good.org": false, "https://evilgood.org": false,
		"http://db.test:5000": true, "http://db.test": false, "https://[2606:4700::1]/": true,
	} {
		p, err := url.Parse(u)
		must(t, err)
		if c.allowed(p) != want {
			t.Errorf("%s: want %v", u, want)
		}
	}
	for _, bad := range []string{"*", "*.", "https://a.b", "a.*.b", ":80"} {
		if _, err := ParseConfig(bad, "", "", ""); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestReachable(t *testing.T) {
	c := parse(t, "", "10.1.0.0/16")
	for a, want := range map[string]bool{
		"1.1.1.1": true, "2606:4700::1111": true, "10.1.2.3": true, "::ffff:10.1.2.3": true, "::ffff:1.1.1.1": true,
		"10.2.0.1": false, "127.0.0.1": false, "169.254.169.254": false, "172.31.0.1": false, "192.168.1.1": false,
		"100.64.0.1": false, "0.0.0.0": false, "224.0.0.1": false, "255.255.255.255": false, "198.18.0.1": false,
		"::1": false, "::": false, "fe80::1": false, "fc00::1": false, "ff02::1": false, "::ffff:127.0.0.1": false,
		"64:ff9b::7f00:1": false, "2002:7f00:1::": false, "2001::1": false, "2001:db8::1": false,
	} {
		if c.reachable(netip.MustParseAddr(a)) != want {
			t.Errorf("%s: want %v", a, want)
		}
	}
}

// bench is a gateway with a database and a run whose worker is the test.
type bench struct {
	t      *testing.T
	store  *store.Store
	pool   *pgxpool.Pool
	config Config
	roots  *x509.CertPool
	log    lockedBuffer
	task   store.Task
	seq    int
}

type lockedBuffer struct {
	sync.Mutex
	bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.Lock()
	defer b.Unlock()
	return b.Buffer.Write(p)
}

var schemas atomic.Int64

func newBench(t *testing.T, target *httptest.Server) *bench {
	t.Helper()
	dsn := "postgres://ripwinkle:ripwinkle@127.0.0.1:55432/ripwinkle"
	if v := os.Getenv("RIPWINKLE_TEST_DSN"); v != "" {
		dsn = v
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	must(t, err)
	schema := fmt.Sprintf("ripwinkle_gw_%d_%d", time.Now().UnixNano(), schemas.Add(1))
	cfg.MaxConns = 6
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	must(t, err)
	t.Cleanup(pool.Close)
	_, err = pool.Exec(ctx, "CREATE SCHEMA "+schema)
	must(t, err)
	t.Cleanup(func() {
		if _, err := pool.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	must(t, store.Migrate(ctx, pool))
	b := &bench{t: t, store: store.New(pool), pool: pool}
	b.config = parse(t, strings.SplitN(target.URL, "://", 2)[1], "127.0.0.0/8")
	for _, name := range []string{"TOKEN", "NONE"} {
		b.config.Secrets[name] = []string{strings.SplitN(target.URL, "://", 2)[1]}
	}
	_, _, err = b.store.CreateRun(ctx, store.NewRun{Workflow: "wf"})
	must(t, err)
	tasks, err := b.store.Claim(ctx, store.ClaimParams{WorkerID: "w", Workflows: []string{"wf"}, Max: 1})
	must(t, err)
	b.task = tasks[0]
	return b
}

// run starts the gateway and returns its stop.
func (b *bench) run() func() {
	b.t.Helper()
	bus, err := wake.New("")
	must(b.t, err)
	g, err := New(b.store, bus, b.config, slog.New(slog.NewTextHandler(&b.log, nil)))
	must(b.t, err)
	g.roots = b.roots
	c, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		g.Run(c)
		close(done)
	}()
	stop := sync.OnceFunc(func() {
		cancel()
		<-done
	})
	b.t.Cleanup(stop)
	return stop
}

type obj = map[string]any

func (b *bench) ask(request obj) int {
	b.t.Helper()
	data, err := json.Marshal(request)
	must(b.t, err)
	seq := b.seq
	b.seq++
	_, err = b.store.AppendEvents(ctx, b.task.Run.ID, b.task.Epoch,
		[]store.NewEvent{{Seq: seq, Type: "http_requested", Name: "call", Data: data}})
	must(b.t, err)
	return seq
}

type result struct {
	store.Outcome
	Attempt int `json:"attempt"`
}

func (b *bench) wait(seq int) (r result) {
	b.t.Helper()
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(30 * time.Millisecond) {
		var data []byte
		err := b.pool.QueryRow(ctx, `SELECT data FROM events WHERE run_id = $1 AND seq = $2 AND type = 'http_done'`,
			b.task.Run.ID, seq).Scan(&data)
		if err == nil {
			must(b.t, json.Unmarshal(data, &r))
			return r
		}
	}
	b.t.Fatalf("no result for call %d; log: %s", seq, b.log.String())
	return r
}

func (b *bench) want(r result, outcome, code string) {
	b.t.Helper()
	if r.Outcome.Outcome != outcome || code == "" != (r.Error == nil) || r.Error != nil && r.Error.Code != code {
		b.t.Fatalf("got %+v %+v, want %s %s", r, r.Error, outcome, code)
	}
}

func TestCall(t *testing.T) {
	t.Setenv("RIPWINKLE_SECRET_TOKEN", "s3cr3t/&+ value")
	var b *bench
	var hits, second atomic.Int64
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { second.Add(1) }))
	defer other.Close()
	target := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		switch r.URL.Path {
		case "/echo":
			// the request may only be here if Postgres says so
			var sending int
			_ = b.pool.QueryRow(ctx, `SELECT count(*) FROM events WHERE type = 'http_sending' AND seq = 0`).Scan(&sending)
			body := new(bytes.Buffer)
			_, _ = body.ReadFrom(r.Body)
			w.Header().Set("Set-Cookie", "session=1")
			w.Header().Add("X-Echo", r.Header.Get("Authorization"))
			w.WriteHeader(http.StatusTeapot)
			fmt.Fprintf(w, "%d %s %s %s %s|%s", sending, r.Method, r.Header.Get("Idempotency-Key"),
				r.URL.Query().Get("q"), r.URL.RawQuery, body)
		case "/redirect":
			http.Redirect(w, r, other.URL, http.StatusFound)
		case "/big":
			_, _ = w.Write([]byte(strings.Repeat("é", 1000)))
		case "/secrets":
			_, _ = w.Write([]byte(strings.Repeat("s3cr3t/&+ value", 200)))
		case "/binary":
			_, _ = w.Write([]byte{0xff, 0})
		case "/slow":
			select {
			case <-r.Context().Done():
			case <-time.After(5 * time.Second):
			}
		case "/half":
			w.Header().Set("Content-Length", "100")
			_, _ = w.Write([]byte("half"))
		case "/drop":
			panic(http.ErrAbortHandler)
		}
	}))
	target.Config.ErrorLog = slog.NewLogLogger(slog.DiscardHandler, slog.LevelError)
	defer target.Close()
	b = newBench(t, target)
	b.roots = x509.NewCertPool()
	b.roots.AddCert(target.Certificate())
	b.run()

	r := b.wait(b.ask(obj{"method": "POST", "url": target.URL + "/echo?q={{secret:TOKEN}}", "mode": "key", "key": "k1",
		"headers": obj{"Authorization": "Bearer {{secret:TOKEN}}"}, "body": "b={{secret:TOKEN}}"}))
	b.want(r, store.Answered, "")
	if r.Status != http.StatusTeapot || r.Body != "1 POST k1 [secret] q=[secret]|b=[secret]" ||
		r.Headers["x-echo"] != "Bearer [secret]" || r.Headers["set-cookie"] != "" {
		t.Fatalf("%+v", r)
	}
	r = b.wait(b.ask(obj{"method": "GET", "url": target.URL + "/redirect"}))
	if b.want(r, store.Answered, ""); r.Status != http.StatusFound || second.Load() != 0 {
		t.Fatalf("%+v, %d requests at the other host", r, second.Load())
	}
	r = b.wait(b.ask(obj{"method": "GET", "url": target.URL + "/big", "max_response_bytes": 5}))
	if b.want(r, store.Answered, ""); r.Body != "éé" || !r.Truncated {
		t.Fatalf("%+v", r)
	}
	r = b.wait(b.ask(obj{"method": "GET", "url": target.URL + "/secrets", "max_response_bytes": 1000,
		"headers": obj{"X": "{{secret:TOKEN}}"}}))
	if b.want(r, store.Answered, ""); !r.Truncated || strings.Contains(r.Body, "s3") {
		t.Fatalf("%+v", r)
	}
	r = b.wait(b.ask(obj{"method": "GET", "url": target.URL + "/binary"}))
	if b.want(r, store.Answered, ""); !bytes.Equal(r.BodyBase64, []byte{0xff, 0}) {
		t.Fatalf("%+v", r)
	}
	before := hits.Load()
	for i, path := range []string{"/slow", "/half", "/drop"} {
		r = b.wait(b.ask(obj{"method": "GET", "url": target.URL + path, "timeout_ms": 700}))
		b.want(r, store.Unknown, "outcome_unknown")
		if n := hits.Load() - before; n != int64(i+1) {
			t.Fatalf("%s: %d requests in total, want %d", path, n, i+1)
		}
	}
	// made only of requests that must not leave
	before = hits.Load()
	b.want(b.wait(b.ask(obj{"method": "GET", "url": "https://example.com/"})), store.NotSent, codeHost)
	b.want(b.wait(b.ask(obj{"method": "GET", "url": target.URL, "body": "{{secret:NONE}}"})), store.NotSent, codeSecret)
	if hits.Load() != before {
		t.Fatal("a refused call was sent")
	}

	var stored string
	must(t, b.pool.QueryRow(ctx, `SELECT string_agg(data::text, ' ') FROM events`).Scan(&stored))
	b.log.Lock()
	defer b.log.Unlock()
	if strings.Contains(stored, "s3cr3t") || strings.Contains(b.log.String(), "s3cr3t") {
		t.Fatal("a secret was stored or logged")
	}
	if files, err := os.ReadDir(b.config.Spool); err != nil || len(files) != 0 {
		t.Fatalf("spool: %v %v", files, err)
	}
}

func TestPrivateAddressIsRefused(t *testing.T) {
	var hits atomic.Int64
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
	defer target.Close()
	b := newBench(t, target)
	address := strings.Replace(target.URL, "127.0.0.1", "localhost", 1) // a name that resolves to loopback
	b.config = parse(t, strings.TrimPrefix(address, "http://"), "")
	b.run()
	b.want(b.wait(b.ask(obj{"method": "GET", "url": address})), store.NotSent, codeAddress)
	if hits.Load() != 0 {
		t.Fatal("the call reached loopback")
	}
}

func TestRefusedConnectionIsTriedAgain(t *testing.T) {
	var hits atomic.Int64
	target := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
	address := target.Listener.Addr().String()
	target.URL = "http://" + address
	b := newBench(t, target)
	must(t, target.Listener.Close())
	b.run()
	seq := b.ask(obj{"method": "GET", "url": target.URL})
	for end := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		var n int
		must(t, b.pool.QueryRow(ctx, `SELECT count(*) FROM events WHERE type = 'http_retry'`).Scan(&n))
		if n > 0 {
			break
		}
		if time.Now().After(end) {
			t.Fatal("no retry")
		}
	}
	l, err := net.Listen("tcp", address)
	must(t, err)
	target.Listener = l
	target.Start()
	defer target.Close()
	r := b.wait(seq)
	b.want(r, store.Answered, "")
	if r.Attempt < 2 || hits.Load() != 1 {
		t.Fatalf("attempt %d, %d requests", r.Attempt, hits.Load())
	}
}

func TestStopWaitsForCalls(t *testing.T) {
	arrived := make(chan struct{})
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(arrived)
		time.Sleep(500 * time.Millisecond)
		_, _ = w.Write([]byte("ok"))
	}))
	defer target.Close()
	b := newBench(t, target)
	stop := b.run()
	seq := b.ask(obj{"method": "GET", "url": target.URL})
	<-arrived
	stop()
	if r := b.wait(seq); r.Body != "ok" {
		t.Fatalf("%+v", r)
	}
}

func TestLateWriteIsRefused(t *testing.T) {
	a, z := net.Pipe()
	defer z.Close()
	c := &conn{Conn: a, deadline: time.Now().Add(-time.Second)}
	if _, err := c.Write([]byte("x")); err == nil || c.state.Load() != untouched {
		t.Fatalf("%v, state %d", err, c.state.Load())
	}
	c.deadline = time.Now().Add(time.Minute)
	c.state.Store(closed)
	if _, err := c.Write([]byte("x")); !errors.Is(err, net.ErrClosed) {
		t.Fatal(err)
	}
}

func TestSecretsAreBoundToHosts(t *testing.T) {
	t.Setenv("RIPWINKLE_SECRET_TOKEN", "hunter2")
	t.Setenv("RIPWINKLE_SECRET_OTHER", "hunter3")
	c, err := ParseConfig("a.test,b.test", "", "TOKEN=a.test,TOKEN=*.a.test", "")
	must(t, err)
	for request, want := range map[string]string{
		`{"method":"GET","url":"https://a.test/?q={{secret:TOKEN}}"}`:                "",
		`{"method":"GET","url":"https://b.test/?q={{secret:TOKEN}}"}`:                codeUnbound,
		`{"method":"GET","url":"https://b.test","headers":{"X":"{{secret:TOKEN}}"}}`: codeUnbound,
		`{"method":"POST","url":"https://b.test","body":"{{secret:TOKEN}}"}`:         codeUnbound,
		`{"method":"POST","url":"https://a.test","body":"{{secret:OTHER}}"}`:         codeUnbound,
		`{"method":"GET","url":"http://a.test/?q={{secret:TOKEN}}"}`:                 codePlain,
		`{"method":"GET","url":"http://a.test","headers":{"X":"{{secret:TOKEN}}"}}`:  codePlain,
		`{"method":"POST","url":"http://a.test","body":"{{secret:TOKEN}}"}`:          codePlain,
		`{"method":"GET","url":"http://a.test"}`:                                     "",
	} {
		_, o := c.prepare(&store.Call{Request: []byte(request)})
		got := ""
		if o != nil {
			got = o.Error.Code
		}
		if got != want {
			t.Errorf("%s: got %q, want %q", request, got, want)
		}
	}
	for _, bad := range []string{"TOKEN", "=a.test", "TOKEN=", "TOKEN=*"} {
		if _, err := ParseConfig("", "", bad, ""); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestSlowHostLeavesPlaces(t *testing.T) {
	release := make(chan struct{})
	var held atomic.Int32
	slow := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		held.Add(1)
		<-release
	}))
	defer slow.Close()
	fast := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer fast.Close()
	b := newBench(t, slow)
	b.config.Allow = append(b.config.Allow, strings.TrimPrefix(fast.URL, "http://"))
	for range perHost + 5 {
		b.ask(obj{"method": "GET", "url": slow.URL})
	}
	last := b.ask(obj{"method": "GET", "url": fast.URL})
	stop := b.run()
	defer stop()
	defer close(release)
	b.want(b.wait(last), store.Answered, "")
	for end := time.Now().Add(10 * time.Second); held.Load() < perHost && time.Now().Before(end); {
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(1500 * time.Millisecond) // past a tick of the gateway
	if n := held.Load(); n != perHost {
		t.Fatalf("%d calls to the slow host, want %d", n, perHost)
	}
}

func TestSecretWithControlCharacterIsFinal(t *testing.T) {
	c, err := ParseConfig("a.test", "", "TOKEN=a.test", "")
	must(t, err)
	call := &store.Call{Request: []byte(`{"method":"GET","url":"https://a.test","headers":{"X":"{{secret:TOKEN}}"}}`)}
	for _, bad := range []string{"a\nb", "a\x01", "a\x7f"} {
		t.Setenv("RIPWINKLE_SECRET_TOKEN", bad)
		if _, o := c.prepare(call); o == nil || o.Error.Code != codeInvalid || !o.Final {
			t.Errorf("%q: got %+v, want a final %s", bad, o, codeInvalid)
		}
	}
	t.Setenv("RIPWINKLE_SECRET_TOKEN", "a\tb é")
	if _, o := c.prepare(call); o != nil {
		t.Errorf("got %+v", o.Error)
	}
}

func TestEscapedSecretIsRedacted(t *testing.T) {
	t.Setenv("RIPWINKLE_SECRET_TOKEN", `s3/&+ "v`)
	c, err := ParseConfig("a.test", "", "TOKEN=a.test", "")
	must(t, err)
	for _, request := range []string{
		`{"method":"GET","url":"https://a.test/?q={{secret:TOKEN}}"}`,
		`{"method":"GET","url":"https://a.test","headers":{"X":"{{secret:TOKEN}}"}}`,
		`{"method":"POST","url":"https://a.test","body":"{{secret:TOKEN}}"}`,
	} {
		r, o := c.prepare(&store.Call{Request: []byte(request)})
		if o != nil {
			t.Fatalf("%s: %+v", request, o.Error)
		}
		for _, form := range []string{`s3/&+ "v`, `s3%2F%26%2B+%22v`, `s3%2f%26%2b+%22v`, `s3%2F%26%2B%20%22v`,
			`s3%2F&+%20%22v`, `s3/&+ \"v`, `s3/\u0026+ \"v`} {
			if got := r.secrets.redact("<" + form + ">"); got != "<[secret]>" {
				t.Errorf("%s: %s became %s", request, form, got)
			}
		}
	}
}
