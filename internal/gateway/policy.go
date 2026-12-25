package gateway

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strings"
)

// Config says what the gateway may reach.
type Config struct {
	Allow   []string            // host, *.host, host:port; without a port, 80 and 443
	Secrets map[string][]string // by secret name, the hosts that may get it
	Private []netip.Prefix      // non-public addresses that are allowed all the same
	Spool   string              // directory for outcomes that Postgres does not have yet
}

// ParseConfig reads comma-separated lists of allowed hosts, private CIDRs and
// NAME=host pairs that bind secrets to hosts.
func ParseConfig(allow, private, secrets, spool string) (Config, error) {
	c := Config{Spool: spool, Secrets: map[string][]string{}}
	for _, a := range split(allow) {
		p, err := pattern(a)
		if err != nil {
			return c, fmt.Errorf("allowed host %w", err)
		}
		c.Allow = append(c.Allow, p)
	}
	for _, b := range split(secrets) {
		name, host, ok := strings.Cut(b, "=")
		p, err := pattern(host)
		if !ok || name == "" || err != nil {
			return c, fmt.Errorf("secret binding %q: want NAME=host, NAME=*.host or NAME=host:port", b)
		}
		c.Secrets[name] = append(c.Secrets[name], p)
	}
	for _, s := range split(private) {
		p, err := netip.ParsePrefix(s)
		if err != nil {
			return c, err
		}
		c.Private = append(c.Private, p.Masked())
	}
	return c, nil
}

func pattern(a string) (string, error) {
	p := strings.ToLower(a)
	name := strings.TrimPrefix(p, "*.")
	if strings.ContainsAny(name, "*/@{} ") || strings.Trim(name, ".") == "" || strings.HasPrefix(name, ":") {
		return "", fmt.Errorf("%q: want host, *.host or host:port", a)
	}
	return p, nil
}

func split(list string) []string {
	return strings.FieldsFunc(list, func(r rune) bool { return r == ',' || r == ' ' })
}

func port(u *url.URL) string {
	if u.Scheme == "https" {
		return cmp.Or(u.Port(), "443")
	}
	return cmp.Or(u.Port(), "80")
}

func (c Config) allowed(u *url.URL) bool { return matches(c.Allow, u) }

func matches(patterns []string, u *url.URL) bool {
	host, port := strings.ToLower(strings.TrimSuffix(u.Hostname(), ".")), port(u)
	return slices.ContainsFunc(patterns, func(p string) bool {
		if h, want, err := net.SplitHostPort(p); err == nil {
			if port != want {
				return false
			}
			p = h
		} else if port != "80" && port != "443" {
			return false
		}
		if suffix, ok := strings.CutPrefix(p, "*"); ok {
			return strings.HasSuffix(host, suffix) && host != suffix
		}
		return host == strings.Trim(p, "[]")
	})
}

var refused = func() (out []netip.Prefix) {
	for _, s := range []string{
		"0.0.0.0/8", "10.0.0.0/8", "100.64.0.0/10", "127.0.0.0/8", "169.254.0.0/16", "172.16.0.0/12",
		"192.0.0.0/24", "192.0.2.0/24", "192.88.99.0/24", "192.168.0.0/16", "198.18.0.0/15",
		"198.51.100.0/24", "203.0.113.0/24", "224.0.0.0/3",
		"2001::/23", "2001:db8::/32", "2002::/16", "3fff::/20", // these can carry or stand for other addresses
	} {
		out = append(out, netip.MustParsePrefix(s))
	}
	return out
}()

var publicV6 = netip.MustParsePrefix("2000::/3")

// reachable reports whether the gateway may connect to an address.
func (c Config) reachable(a netip.Addr) bool {
	a = a.Unmap()
	in := func(p netip.Prefix) bool { return p.Contains(a) }
	if slices.ContainsFunc(c.Private, in) {
		return true
	}
	return !slices.ContainsFunc(refused, in) && (a.Is4() || publicV6.Contains(a))
}

const secretPrefix = "RIPWINKLE_SECRET_"

var secretRE = regexp.MustCompile(`\{\{secret:([^{}]*)\}\}`)

// secrets replaces placeholders, and removes the values it used from what comes
// back.
type secrets struct {
	refuse func(name string) error // why this call may not get the secret
	used   []string
}

var (
	errSecret  = errors.New("secret is not set")
	errUnbound = errors.New("secret is not bound to this host")
	errPlain   = errors.New("secret needs an https URL")
)

func (s *secrets) expand(text string, escape func(string) string) (string, error) {
	var err error
	out := secretRE.ReplaceAllStringFunc(text, func(m string) string {
		name := secretRE.FindStringSubmatch(m)[1]
		if no := s.refuse(name); no != nil {
			err = fmt.Errorf("%w: %s%s", no, secretPrefix, name)
			return ""
		}
		v := os.Getenv(secretPrefix + name)
		if name == "" || v == "" {
			err = fmt.Errorf("%w: %s%s", errSecret, secretPrefix, name)
			return ""
		}
		s.used = append(s.used, forms(v)...)
		if escape != nil {
			v = escape(v)
		}
		return v
	})
	return out, err
}

var hexRE = regexp.MustCompile(`%[0-9A-F]{2}`)

// urlEscape is right in a path and in a query.
func urlEscape(v string) string { return strings.ReplaceAll(url.QueryEscape(v), "+", "%20") }

// forms returns a secret as an answer may repeat it: as it is, or escaped for a
// URL, a form or a JSON string.
func forms(v string) []string {
	out := []string{v}
	for _, e := range []string{url.QueryEscape(v), urlEscape(v), url.PathEscape(v)} {
		out = append(out, e, hexRE.ReplaceAllStringFunc(e, strings.ToLower))
	}
	for _, html := range []bool{true, false} {
		var b strings.Builder
		j := json.NewEncoder(&b)
		j.SetEscapeHTML(html)
		if j.Encode(v) == nil {
			out = append(out, strings.Trim(b.String(), "\n")[1:b.Len()-2])
		}
	}
	return out
}

func (s *secrets) longest() (n int) {
	for _, v := range s.used {
		n = max(n, len(v))
	}
	return n
}

func (s *secrets) redact(text string) string {
	// longest first: one secret may be a part of another
	slices.SortFunc(s.used, func(a, b string) int { return len(b) - len(a) })
	for _, v := range s.used {
		text = strings.ReplaceAll(text, v, "[secret]")
	}
	return text
}
