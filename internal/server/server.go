// Package server is the HTTP API of docs and the loops that run beside it. It
// holds no state: any number of servers can share one Postgres.
package server

import (
	"cmp"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/mukul-srv/ripwinkle/internal/store"
	"github.com/mukul-srv/ripwinkle/internal/telemetry"
	"github.com/mukul-srv/ripwinkle/internal/wake"
)

// MaxBody is the largest request body.
const MaxBody = 8 << 20

// Tokens by role. With all of them empty there is no authentication, and only
// loopback requests are accepted.
type Tokens struct {
	Admin, Worker, Read string
}

type role int

const (
	admin role = 1 << iota
	worker
	read
)

// Server is one API server. Run must be running for long polls and timers.
type Server struct {
	// Traces gets the trace of each run that ends; nil: no tracing. Set it before Run.
	Traces         *telemetry.Exporter
	GatewayMetrics func(map[string]float64)
	// Hosts, if set, are the only Host headers accepted, without their ports.
	Hosts   []string
	metrics telemetry.Metrics

	store  *store.Store
	bus    *wake.Bus
	tokens Tokens
	log    *slog.Logger

	ctx  context.Context // ends when the server stops
	stop context.CancelFunc

	mu      sync.Mutex
	pollers map[string]*poller // by queue

	overviews overviewCache
}

func New(st *store.Store, bus *wake.Bus, tokens Tokens, log *slog.Logger) *Server {
	ctx, stop := context.WithCancel(context.Background())
	return &Server{store: st, bus: bus, tokens: tokens, log: log, ctx: ctx, stop: stop, pollers: map[string]*poller{}}
}

// handler returns the status and body of a response, or an error.
type handler func(r *http.Request) (int, any, error)

// Handler serves the HTTP API.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	route := func(pattern string, allow role, h handler) {
		counted := s.guard(allow, func(w http.ResponseWriter, r *http.Request) {
			status, body, err := h(r)
			code := ""
			if err != nil {
				status, code = s.fail(w, r, err)
			} else {
				reply(w, status, body)
			}
			s.metrics.Add(telemetry.Series("ripwinkle_requests_total", "route", pattern,
				"status", strconv.Itoa(status), "code", code), 1)
		})
		if allow == admin { // every admin route writes
			counted = s.audit(pattern, counted)
		}
		mux.Handle(pattern, counted)
	}
	route("POST /v1/runs", worker, s.createRun)
	route("GET /v1/runs", read, s.listRuns)
	route("GET /v1/runs/{id}", read, s.getRun)
	route("GET /v1/runs/{id}/events", read, s.events)
	route("POST /v1/runs/{id}/cancel", admin, s.cancel)
	route("POST /v1/runs/{id}/retry", admin, s.retry)
	route("POST /v1/runs/{id}/fork", admin, s.fork)
	route("POST /v1/runs/{id}/dismiss", admin, s.dismiss)
	route("GET /v1/runs/{id}/signals", read, s.signals)
	route("POST /v1/runs/{id}/signals", admin, s.signal)
	route("GET /v1/queues", read, s.listQueues)
	route("PUT /v1/queues/{name}", admin, s.setQueue)
	route("GET /v1/schedules", read, s.listSchedules)
	route("PUT /v1/schedules/{name}", admin, s.setSchedule)
	route("DELETE /v1/schedules/{name}", admin, s.deleteSchedule)
	route("GET /v1/workers", read, s.listWorkers)
	route("GET /v1/overview", read, s.overview)
	route("GET /v1/info", read|worker, s.info)
	mux.Handle("GET /v1/stream", s.guard(read, func(w http.ResponseWriter, r *http.Request) {
		// counted as it starts: it stays open for long
		s.metrics.Add(telemetry.Series("ripwinkle_requests_total", "route", "GET /v1/stream", "status", "200", "code", ""), 1)
		s.stream(w, r)
	}))

	route("POST /v1/worker/claim", worker, s.claim)
	route("POST /v1/worker/heartbeat", worker, s.heartbeat)
	route("GET /v1/worker/runs/{id}/history", worker, s.history)
	route("POST /v1/worker/runs/{id}/events", worker, s.appendEvents)
	route("POST /v1/worker/runs/{id}/children", worker, s.startChild)
	route("POST /v1/worker/runs/{id}/suspend", worker, s.suspend)
	route("POST /v1/worker/runs/{id}/finish", worker, s.finish)
	route("POST /v1/worker/runs/{id}/release", worker, s.release)

	dashboard(mux)
	mux.HandleFunc("GET /metrics", s.scrape)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		reply(w, http.StatusOK, map[string]bool{"ok": true})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if err := s.store.Ping(r.Context()); err != nil {
			replyError(w, http.StatusServiceUnavailable, "unavailable", "Postgres is not ready")
			return
		}
		reply(w, http.StatusOK, map[string]bool{"ok": true})
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		replyError(w, http.StatusNotFound, "not_found", "no such endpoint")
	})
	if s.tokens == (Tokens{}) {
		return s.allowHosts(loopbackOnly(mux))
	}
	return s.allowHosts(mux)
}

// allowHosts rejects a request for a host that is not in Hosts, if that is set:
// a web page that rebinds its DNS name to this machine sends its own name.
func (s *Server) allowHosts(next http.Handler) http.Handler {
	if len(s.Hosts) == 0 {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host := hostname(r.Host)
		if !slices.ContainsFunc(s.Hosts, func(h string) bool { return strings.EqualFold(hostname(strings.TrimSpace(h)), host) }) {
			replyError(w, http.StatusForbidden, "forbidden", "this server does not accept this Host")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// hostname drops the port and the brackets of a Host header.
func hostname(hostport string) string {
	if host, _, err := net.SplitHostPort(hostport); err == nil {
		return host
	}
	return strings.Trim(hostport, "[]")
}

// audit logs one line for each admin write, refused ones too. It never logs a
// token, a body or an error text, which can repeat the body.
func (s *Server) audit(route string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		answer := &statusWriter{ResponseWriter: w}
		next.ServeHTTP(answer, r)
		s.log.Info("admin write", "route", route, "target", cmp.Or(r.PathValue("id"), r.PathValue("name")),
			"status", answer.status, "remote", r.RemoteAddr)
	})
}

// statusWriter keeps the status of an answer. Every answer of the API sets one.
type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

// guard checks the protocol version and the token of an API request.
func (s *Server) guard(allow role, next http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if major, _, _ := strings.Cut(r.Header.Get("Ripwinkle-Protocol"), "."); major != "1" {
			replyError(w, http.StatusBadRequest, "protocol_mismatch", "this server speaks Ripwinkle-Protocol: 1")
			return
		}
		if s.tokens != (Tokens{}) {
			got, ok := s.role(r)
			if !ok {
				replyError(w, http.StatusUnauthorized, "unauthorized", "missing or unknown token")
				return
			}
			if got&(allow|admin) == 0 {
				replyError(w, http.StatusForbidden, "forbidden", "the token does not allow this")
				return
			}
		}
		r.Body = http.MaxBytesReader(w, r.Body, MaxBody)
		next(w, r)
	})
}

func (s *Server) role(r *http.Request) (got role, ok bool) {
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return 0, false
	}
	have := sha256.Sum256([]byte(token))
	for _, t := range []struct {
		token string
		role  role
	}{{s.tokens.Admin, admin}, {s.tokens.Worker, worker}, {s.tokens.Read, read}} {
		want := sha256.Sum256([]byte(t.token))
		if subtle.ConstantTimeCompare(have[:], want[:]) == 1 && t.token != "" {
			got |= t.role
		}
	}
	return got, got != 0
}

// Loopback reports whether a host name or address is this machine only.
func Loopback(host string) bool {
	ip := net.ParseIP(strings.Trim(host, "[]"))
	return strings.EqualFold(host, "localhost") || ip != nil && ip.IsLoopback()
}

// loopbackOnly protects a server without tokens from browsers: DNS rebinding
// (a foreign Host) and cross-site forms (another content type).
func loopbackOnly(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host, _, err := net.SplitHostPort(r.Host)
		if err != nil {
			host = r.Host
		}
		if !Loopback(host) {
			replyError(w, http.StatusForbidden, "forbidden", "without tokens only loopback hosts are accepted")
			return
		}
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			if t, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type")); t != "application/json" {
				replyError(w, http.StatusUnsupportedMediaType, "invalid", "Content-Type must be application/json")
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func reply(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(body) // the client has gone
}

func replyError(w http.ResponseWriter, status int, code, message string) {
	reply(w, status, map[string]any{"error": map[string]string{"code": code, "message": message}})
}

var storeErrors = []struct {
	err    error
	status int
	code   string
}{
	{store.ErrStaleLease, http.StatusConflict, "stale_lease"},
	{store.ErrNotFound, http.StatusNotFound, "not_found"},
	{store.ErrQueueFull, http.StatusTooManyRequests, "queue_full"},
	{store.ErrIdempotencyConflict, http.StatusConflict, "idempotency_conflict"},
	{store.ErrInvalidState, http.StatusConflict, "invalid_state"},
	{store.ErrInvalid, http.StatusBadRequest, "invalid"},
	{store.ErrTooLarge, http.StatusRequestEntityTooLarge, "too_large"},
	{store.ErrHistoryFull, http.StatusConflict, "history_full"},
	{store.ErrCompensated, http.StatusConflict, "compensated"},
	{store.ErrDeadlinePassed, http.StatusConflict, "deadline_passed"},
}

func (s *Server) fail(w http.ResponseWriter, r *http.Request, err error) (status int, code string) {
	answer := func(status int, code, message string) (int, string) {
		replyError(w, status, code, message)
		return status, code
	}
	var tooBig *http.MaxBytesError
	if errors.As(err, &tooBig) {
		return answer(http.StatusRequestEntityTooLarge, "too_large", "request body over 8 MiB")
	}
	for _, e := range storeErrors {
		if errors.Is(err, e.err) {
			if e.status == http.StatusTooManyRequests {
				w.Header().Set("Retry-After", "1")
			}
			return answer(e.status, e.code, err.Error())
		}
	}
	var pg *pgconn.PgError
	if errors.As(err, &pg) && strings.HasPrefix(pg.Code, "22") { // data Postgres cannot hold, like NUL in a name
		return answer(http.StatusBadRequest, "invalid", pg.Message)
	}
	// Postgres is down or something is broken: the caller may try again.
	s.log.Error("request failed", "method", r.Method, "path", r.URL.Path, "error", err)
	return answer(http.StatusServiceUnavailable, "unavailable", "try again")
}

// decode reads a request body to its end; an empty one is an empty object. The
// server notices that a client has gone only after the end of the body.
func decode[T any](r *http.Request) (v T, err error) {
	d := json.NewDecoder(r.Body)
	err = d.Decode(&v)
	if err == nil {
		if _, err = d.Token(); err == nil {
			err = errors.New("data after the value")
		}
	}
	if err != io.EOF {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			return v, err
		}
		return v, fmt.Errorf("%w: body: %v", store.ErrInvalid, err)
	}
	return v, nil
}

// millis turns a number of milliseconds from outside into a duration.
func millis(ms int64) (time.Duration, error) {
	if ms < 0 || ms > int64(100*365*24*time.Hour/time.Millisecond) {
		return 0, fmt.Errorf("%w: duration", store.ErrInvalid)
	}
	return time.Duration(ms) * time.Millisecond, nil
}
