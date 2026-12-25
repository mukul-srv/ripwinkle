package gateway

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/mukul-srv/ripwinkle/internal/store"
)

// Codes of a call that was not sent. Trying again helps only for the last one.
const (
	codeInvalid = "invalid_request"
	codeSecret  = "secret_missing"
	codeUnbound = "secret_not_allowed"
	codePlain   = "secret_needs_https"
	codeHost    = "host_not_allowed"
	codeAddress = "address_refused"
	codeNotSent = "not_sent"
)

const connectTimeout = 10 * time.Second // well under the lease of a claimed call

func notSent(code, message string) store.Outcome {
	return store.Outcome{Outcome: store.NotSent, Final: code != codeNotSent,
		Error: &store.CallError{Code: code, Message: message}}
}

// request is a call that is ready to be sent.
type request struct {
	*http.Request
	secrets secrets
	limit   int
	timeout time.Duration
}

// prepare fills in the secrets and checks the host. The outcome is not nil if
// the call cannot be made.
func (c Config) prepare(call *store.Call) (*request, *store.Outcome) {
	fail := func(code, message string) (*request, *store.Outcome) {
		o := notSent(code, message)
		return nil, &o
	}
	q, err := store.ParseHTTPRequest(call.Request)
	if err != nil {
		return fail(codeInvalid, err.Error())
	}
	r := &request{limit: q.MaxResponseBytes, timeout: time.Duration(q.TimeoutMS) * time.Millisecond}
	template, err := url.Parse(q.URL)
	if err != nil {
		return fail(codeInvalid, "url")
	}
	if !c.allowed(template) {
		return fail(codeHost, "host is not on the allowlist: "+template.Host)
	}
	r.secrets.refuse = func(name string) error {
		if !matches(c.Secrets[name], template) {
			return errUnbound
		}
		if template.Scheme != "https" {
			return errPlain
		}
		return nil
	}
	refuse := func(err error) (*request, *store.Outcome) {
		if errors.Is(err, errUnbound) {
			return fail(codeUnbound, err.Error())
		}
		if errors.Is(err, errPlain) {
			return fail(codePlain, err.Error())
		}
		return fail(codeSecret, err.Error())
	}
	address, err := r.secrets.expand(q.URL, urlEscape)
	if err != nil {
		return refuse(err)
	}
	body := string(q.BodyBase64)
	if q.BodyBase64 == nil {
		if body, err = r.secrets.expand(q.Body, nil); err != nil {
			return refuse(err)
		}
	}
	r.Request, err = http.NewRequest(q.Method, address, strings.NewReader(body))
	if err != nil || r.URL.Host != template.Host {
		return fail(codeInvalid, "url") // not the error, which quotes it
	}
	r.Header.Set("User-Agent", "ripwinkle")
	for name, value := range q.Headers {
		if value, err = r.secrets.expand(value, nil); err != nil {
			return refuse(err)
		}
		if !store.ValidHeaderValue(value) {
			return fail(codeInvalid, "header "+name)
		}
		r.Header.Set(name, value)
	}
	if q.Key != "" {
		r.Header.Set(q.KeyHeader, q.Key)
	}
	return r, nil
}

type addressError struct{ netip.Addr }

func (e addressError) Error() string { return "address is not public: " + e.String() }

// connect opens a new connection, with TLS if the URL asks for it. No byte of
// the request is sent.
func (g *Gateway) connect(u *url.URL) (*conn, net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), connectTimeout)
	defer cancel()
	d := net.Dialer{Control: func(_, address string, _ syscall.RawConn) error {
		a, err := netip.ParseAddrPort(address) // resolved, so DNS cannot change it any more
		if err != nil {
			return err
		}
		if !g.config.reachable(a.Addr()) {
			return addressError{a.Addr()}
		}
		return nil
	}}
	raw, err := d.DialContext(ctx, "tcp", net.JoinHostPort(u.Hostname(), port(u)))
	if err != nil {
		return nil, nil, err
	}
	var plain net.Conn = raw
	if u.Scheme == "https" {
		t := tls.Client(raw, &tls.Config{ServerName: strings.TrimSuffix(u.Hostname(), "."), RootCAs: g.roots,
			MinVersion: tls.VersionTLS12, NextProtos: []string{"http/1.1"}})
		if err := t.HandshakeContext(ctx); err != nil {
			raw.Close()
			return nil, nil, err
		}
		plain = t
	}
	c := &conn{Conn: plain}
	return c, raw, nil
}

// conn knows whether a byte of the request may have been sent.
type conn struct {
	net.Conn
	deadline time.Time
	state    atomic.Int32
}

const (
	untouched = iota
	written
	closed // no byte was sent, and none will be
)

func (c *conn) Write(b []byte) (int, error) {
	// the wall clock also counts the time that the machine slept
	if time.Now().Round(0).After(c.deadline.Round(0)) {
		return 0, errors.New("too late to send")
	}
	if !c.state.CompareAndSwap(untouched, written) && c.state.Load() == closed {
		return 0, net.ErrClosed
	}
	return c.Conn.Write(b)
}

// send makes the call on c and reads the answer. It never follows a redirect,
// tries again or uses a second connection.
func (r *request) send(c *conn, deadline time.Time) store.Outcome {
	defer c.Close()
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	c.deadline = deadline
	if err := c.SetDeadline(deadline); err != nil {
		return notSent(codeNotSent, err.Error())
	}
	var taken atomic.Bool
	dial := func(context.Context, string, string) (net.Conn, error) {
		if taken.Swap(true) {
			return nil, errors.New("one connection per call")
		}
		return c, nil
	}
	t := &http.Transport{DialContext: dial, DialTLSContext: dial, DisableKeepAlives: true, DisableCompression: true,
		MaxResponseHeaderBytes: 64 << 10}
	defer t.CloseIdleConnections()
	failed := func(what string, err error) store.Outcome {
		message := clean(r.secrets.redact(what + err.Error()))
		if c.state.CompareAndSwap(untouched, closed) || c.state.Load() == closed {
			return notSent(codeNotSent, message)
		}
		return store.Outcome{Outcome: store.Unknown, Error: &store.CallError{Code: "outcome_unknown", Message: message}}
	}
	res, err := t.RoundTrip(r.WithContext(ctx))
	if err != nil {
		return failed("", err)
	}
	defer res.Body.Close()
	margin := r.secrets.longest()
	window := r.limit + 1 + margin
	raw, err := io.ReadAll(io.LimitReader(res.Body, int64(window)))
	if err != nil {
		return failed(fmt.Sprintf("status %d, then the body stopped: ", res.StatusCode), err)
	}
	o := store.Outcome{Outcome: store.Answered, Status: res.StatusCode, Headers: map[string]string{}}
	for name, values := range res.Header {
		if name != "Set-Cookie" { // credentials
			o.Headers[strings.ToLower(clean(name))] = clean(r.secrets.redact(strings.Join(values, ", ")))
		}
	}
	body := r.secrets.redact(string(raw))
	if len(raw) == window { // the end may hold a part of a secret
		body, o.Truncated = body[:max(0, len(body)-margin)], true
	}
	if len(body) > r.limit {
		body, o.Truncated = body[:r.limit], true
	}
	if o.Truncated { // do not cut a character in two
		for i := range min(utf8.UTFMax, len(body)) {
			if utf8.ValidString(body[:len(body)-i]) {
				body = body[:len(body)-i]
				break
			}
		}
	}
	if utf8.ValidString(body) {
		o.Body = body
	} else {
		o.BodyBase64 = []byte(body)
	}
	return o
}

func clean(s string) string { return strings.ToValidUTF8(s, "\uFFFD") }
