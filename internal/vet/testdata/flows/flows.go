// Package flows has workflows with mistakes. A want comment is a part of the
// message for its line.
package flows

import (
	"context"
	crand "crypto/rand"
	"maps"
	"math/rand/v2"
	"net/http"
	"os"
	"slices"
	"sync"
	"time"
	"uuid"

	ripwinkle "github.com/mukul-srv/ripwinkle/sdk"
)

func Clocks(c *ripwinkle.Context, _ string) (string, error) {
	start := time.Now()     // want "time.Now gives another time"
	_ = time.Since(start)   // want "time.Since gives"
	time.Sleep(time.Second) // want "use Context.Sleep"
	clock := time.Now       // want "time.Now gives"
	_ = clock
	_ = c.Now().Add(time.Hour)
	return start.String(), c.Sleep(time.Second)
}

func Values(c *ripwinkle.Context, _ string) (string, error) {
	_ = rand.IntN(3)     // want "math/rand/v2.IntN gives another value"
	_ = rand.N(3)        // want "math/rand/v2.N gives another value"
	_ = crand.Text()     // want "crypto/rand.Text gives"
	_ = uuid.New()       // want "use Context.UUID"
	_ = os.Getenv("X")   // want "os.Getenv reaches outside"
	_, _ = http.Get("x") // want "net/http.Get reaches outside"
	seeded := rand.New(rand.NewPCG(1, 2))
	_ = seeded.IntN(3)
	return helper(), nil
}

// helper is checked because a workflow calls it.
func helper() string {
	return time.Now().String() // want "time.Now gives"
}

func unused() string { return time.Now().String() }

func Goroutines(c *ripwinkle.Context, _ string) (string, error) {
	ch := make(chan string, 1)
	go func() { // want "a goroutine runs"
		ch <- "" // want "a channel does not"
	}()
	select { // want "select can take"
	case <-ch: // want "a channel does not"
	default:
	}
	for range ch { // want "a channel does not"
	}
	var wg sync.WaitGroup
	wg.Go(func() {}) // want "starts a goroutine"
	return "", nil
}

func Maps(c *ripwinkle.Context, in map[string]int) (int, error) {
	sum := 0
	for _, n := range in {
		sum += n
	}
	for name := range in { // want "another order"
		if _, err := ripwinkle.Step(c, name, 0, step); err != nil {
			return 0, err
		}
	}
	var calls []*ripwinkle.Call
	for name := range maps.Keys(in) { // want "another order"
		calls = append(calls, ripwinkle.Into(new(int), name, 0, step))
	}
	for _, name := range slices.Sorted(maps.Keys(in)) {
		if err := c.Sleep(time.Duration(in[name])); err != nil {
			return 0, err
		}
	}
	return sum, ripwinkle.Parallel(c, calls...)
}

func step(context.Context, int) (int, error) { return time.Now().Second(), nil }

func Steps(c *ripwinkle.Context, _ string) (int, error) {
	undo := func(context.Context, *int) error { time.Sleep(1); return nil }
	return ripwinkle.Step(c, "s", 0, func(ctx context.Context, _ int) (int, error) {
		go func() {}()
		return rand.IntN(3), nil
	}, ripwinkle.WithCompensation(undo))
}

func Register(w *ripwinkle.Worker) {
	_ = time.Now()
	ripwinkle.Register(w, "wf", func(c *ripwinkle.Context, _ string) (string, error) {
		return time.Now().String(), nil // want "time.Now gives"
	})
}

type flows struct{}

func (flows) Method(c *ripwinkle.Context, _ string) (string, error) {
	return generic(1), nil
}

func generic[T any](T) string {
	return time.Now().String() // want "time.Now gives"
}
