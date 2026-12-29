// Package gateway makes the HTTP calls of workflows. Each request goes out only
// after Postgres has recorded that it may, and an outcome is on disk before it
// goes to Postgres. So a call is never made again without knowing how the last
// attempt ended, unless its mode allows that.
package gateway

import (
	"context"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mukul-srv/ripwinkle/internal/store"
	"github.com/mukul-srv/ripwinkle/internal/wake"
)

const (
	parallel = 100
	perHost  = 10 // so that a slow host leaves places to the others
)

// Gateway is one gateway process or role.
type Gateway struct {
	id          string
	store       *store.Store
	bus         *wake.Bus
	config      Config
	log         *slog.Logger
	roots       *x509.CertPool // nil: those of the system
	spoolErrors atomic.Uint64
	unknown     atomic.Uint64
}

// New creates the spool directory.
func New(st *store.Store, bus *wake.Bus, config Config, log *slog.Logger) (*Gateway, error) {
	if len(config.Allow) == 0 {
		return nil, errors.New("the gateway needs a list of allowed hosts: set RIPWINKLE_HTTP_ALLOW")
	}
	if err := os.MkdirAll(config.Spool, 0o700); err != nil {
		return nil, fmt.Errorf("spool: %w", err)
	}
	return &Gateway{id: rand.Text(), store: st, bus: bus, config: config, log: log}, nil
}

// Run makes calls until ctx ends, and then waits for those on the wire.
func (g *Gateway) Run(ctx context.Context) {
	var wg sync.WaitGroup
	defer wg.Wait()
	// the spool goes first, or the reaper could call an answered call unknown
	for _, e := range g.spooled() {
		if !g.settle(e) {
			wg.Go(func() { g.deliver(ctx, e) })
		}
	}
	for _, st := range g.store.Shards() {
		wg.Go(func() { g.serve(ctx, st) })
	}
}

// serve makes the calls of one shard. The limits hold for each shard, so that
// one that is down keeps no place from the others.
func (g *Gateway) serve(ctx context.Context, st *store.Store) {
	var wg sync.WaitGroup
	defer wg.Wait()
	messages, unsubscribe := g.bus.Subscribe()
	defer unsubscribe()
	wg.Go(func() {
		// Well under 10 s apart, or the store takes the pause for an outage.
		tick := time.NewTicker(2 * time.Second)
		defer tick.Stop()
		for {
			c, cancel := context.WithTimeout(ctx, time.Minute)
			runs, err := st.ReapCalls(c)
			cancel()
			for _, r := range runs {
				g.announce(r)
			}
			if err != nil && ctx.Err() == nil {
				g.log.Warn("gateway: reap calls", "error", err)
			}
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
		}
	})

	places := make(chan struct{}, parallel)
	freed := make(chan struct{}, 1)
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	var mu sync.Mutex
	busy := map[string]int{} // calls under way, by host
	for ctx.Err() == nil {
		free := cap(places) - len(places)
		var calls []*store.Call
		if free > 0 {
			var err error
			c, cancel := context.WithTimeout(ctx, 10*time.Second)
			mu.Lock()
			now := maps.Clone(busy)
			mu.Unlock()
			calls, err = st.ClaimCalls(c, g.id, free, perHost, now)
			cancel()
			if err != nil && ctx.Err() == nil {
				g.log.Warn("gateway: claim calls", "error", err)
			}
		}
		for _, c := range calls {
			places <- struct{}{}
			mu.Lock()
			busy[c.Host]++
			mu.Unlock()
			wg.Go(func() {
				g.call(ctx, c)
				mu.Lock()
				if busy[c.Host]--; busy[c.Host] == 0 {
					delete(busy, c.Host)
				}
				mu.Unlock()
				<-places
				select {
				case freed <- struct{}{}:
				default:
				}
			})
		}
		if free > 0 && len(calls) == free {
			continue // there may be more
		}
		for wait := true; wait; {
			select {
			case <-ctx.Done():
				wait = false
			case <-tick.C:
				wait = false
			case <-freed:
				wait = false // a full gateway or host has left calls behind
			case m := <-messages:
				wait = !m.Call
			}
		}
	}
}

// call makes one attempt. ctx ends only the retries of its delivery.
func (g *Gateway) call(ctx context.Context, c *store.Call) {
	unsent := func(o store.Outcome) { g.deliver(ctx, entry{Call: *c, Outcome: o, Final: o.Final, Free: o.Free}) }
	r, bad := g.config.prepare(c)
	if bad != nil {
		unsent(*bad)
		return
	}
	conn, raw, err := g.connect(r.URL)
	if err != nil {
		code := codeNotSent
		if errors.As(err, new(addressError)) {
			code = codeAddress
		}
		unsent(notSent(code, clean(r.secrets.redact(err.Error()))))
		return
	}
	defer raw.Close()
	deadline := time.Now().Add(r.timeout) // from before the lease starts, so that it ends first
	b, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	err = g.store.BeginCall(b, g.id, c)
	cancel()
	if errors.Is(err, store.ErrStaleLease) || errors.Is(err, store.ErrNotFound) {
		return
	}
	if err != nil {
		g.log.Warn("gateway: begin call", "run_id", c.RunID, "seq", c.Seq, "error", err)
		o := notSent(codeNotSent, "Postgres did not confirm the start of the call")
		o.Free = true
		unsent(o)
		return
	}
	o := r.send(conn, deadline)
	if o.Outcome == store.Unknown {
		g.unknown.Add(1)
		g.log.Warn("gateway: unknown HTTP outcome; reconcile before manual retry", "run_id", c.RunID, "seq", c.Seq, "call_id", c.ID, "epoch", c.Epoch)
	}
	e := entry{Call: *c, Outcome: o, Final: o.Final}
	if err := g.save(&e); err != nil {
		g.spoolErrors.Add(1)
		g.log.Error("gateway: the outcome is in memory only", "run_id", c.RunID, "seq", c.Seq, "error", err)
	}
	g.deliver(ctx, e)
}

// entry is an outcome on its way to Postgres.
type entry struct {
	Call    store.Call
	Outcome store.Outcome
	Final   bool
	Free    bool
	file    string // empty: not on disk
}

// deliver tries until Postgres has the outcome or ctx ends. What is on disk then
// is delivered by the next start.
func (g *Gateway) deliver(ctx context.Context, e entry) {
	for !g.settle(e) {
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

// settle reports whether nothing is left to do for an outcome.
func (g *Gateway) settle(e entry) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	o := e.Outcome
	o.Final, o.Free = e.Final, e.Free
	run, err := g.store.SettleCall(ctx, &e.Call, o)
	switch {
	case err == nil:
		g.announce(run)
	case errors.Is(err, store.ErrStaleLease), errors.Is(err, store.ErrNotFound):
		// normal if an earlier try did commit
		g.log.Info("gateway: outcome not needed", "run_id", e.Call.RunID, "seq", e.Call.Seq, "outcome", o.Outcome)
	default:
		g.log.Warn("gateway: record outcome", "run_id", e.Call.RunID, "seq", e.Call.Seq, "error", err)
		return false
	}
	if e.file != "" {
		if err := os.Remove(e.file); err != nil && !errors.Is(err, os.ErrNotExist) {
			g.log.Warn("gateway: spool", "error", err)
		}
	}
	return true
}

func (g *Gateway) announce(r *store.Run) {
	g.bus.Publish(wake.Message{Queue: r.Queue, RunID: r.ID, Status: r.Status})
}

// save puts an outcome on disk so that it survives a crash of the machine.
func (g *Gateway) save(e *entry) error {
	kept := *e
	kept.Call.Request = nil // Postgres has it
	data, err := json.Marshal(kept)
	if err != nil {
		return err
	}
	file := filepath.Join(g.config.Spool, fmt.Sprintf("%s-%d.json", e.Call.ID, e.Call.Epoch))
	f, err := os.OpenFile(file+".tmp", os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err := os.Rename(file+".tmp", file); err != nil {
		return err
	}
	e.file = file
	if runtime.GOOS == "windows" { // cannot sync a directory
		return nil
	}
	dir, err := os.Open(g.config.Spool)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

// Metrics reads only file metadata, never response bodies or per-run labels.
func (g *Gateway) Metrics(m map[string]float64) {
	m["ripwinkle_gateway_unknown_total"] = float64(g.unknown.Load())
	m["ripwinkle_spool_errors_total"] = float64(g.spoolErrors.Load())
	// A failed database can leave a large backlog. Bound both memory and stats per scrape.
	const budget = 256
	dir, err := os.Open(g.config.Spool)
	if err != nil {
		m["ripwinkle_spool_unreadable"] = 1
		return
	}
	defer dir.Close()
	files, err := dir.ReadDir(budget + 1)
	if err != nil && !errors.Is(err, io.EOF) {
		m["ripwinkle_spool_unreadable"] = 1
		return
	}
	m["ripwinkle_spool_truncated"] = 0
	if len(files) > budget {
		m["ripwinkle_spool_truncated"] = 1
		files = files[:budget]
	}
	var oldest, bytes float64
	m["ripwinkle_spool_unreadable"] = 0
	for _, file := range files {
		if !strings.HasSuffix(file.Name(), ".json") {
			continue
		}
		info, err := file.Info()
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				m["ripwinkle_spool_unreadable"] = 1
			}
			continue
		}
		oldest = max(oldest, time.Since(info.ModTime()).Seconds())
		bytes += float64(info.Size())
	}
	m["ripwinkle_spool_oldest_seconds"] = oldest
	m["ripwinkle_spool_bytes"] = bytes
}

// spooled returns the outcomes that an earlier process left.
func (g *Gateway) spooled() (out []entry) {
	files, err := os.ReadDir(g.config.Spool)
	if err != nil {
		g.log.Error("gateway: spool", "error", err)
	}
	for _, f := range files {
		if !strings.HasSuffix(f.Name(), ".json") {
			continue
		}
		e := entry{file: filepath.Join(g.config.Spool, f.Name())}
		data, err := os.ReadFile(e.file)
		if err == nil {
			err = json.Unmarshal(data, &e)
		}
		if err != nil || e.Call.ID == "" {
			g.spoolErrors.Add(1)
			g.log.Error("gateway: unreadable spool file", "file", e.file, "error", err)
			continue
		}
		out = append(out, e)
	}
	return out
}
