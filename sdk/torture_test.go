package ripwinkle

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestTorture(t *testing.T) {
	w := newWorld(t, nil)
	double := func(k *Worker) {
		Register(k, "double", func(c *Context, n int) (int, error) { return n * 2, c.Sleep(time.Millisecond) })
	}
	runs := 0
	Torture(t, w.Client, func(c *Context, round int) (string, error) {
		child, err := StartChild[int](c, "double", 21, ChildOptions{})
		if err != nil {
			return "", err
		}
		var a, b string
		if err := Parallel(c, Into(&a, "p", "a", echo), Into(&b, "p", "b", echo, ReadOnly())); err != nil {
			return "", err
		}
		n, err := child.Result()
		if err != nil {
			return "", err
		}
		if round == 0 {
			return "", ContinueAsNew(1)
		}
		got, err := WaitSignal[string](c, "go", 0)
		return fmt.Sprint(a, b, n, got), err
	}, 0, TortureOptions{Register: double,
		Started: func(id string) { must(t, w.Signal(ctx, id, "go", "!", "")) },
		Ended:   func(run *Run) { runs++; equal(t, "output", string(run.Output), `"ab42!"`) }})
	if runs < 40 {
		t.Errorf("only %d runs", runs)
	}
}

// An effect that ignores its key is what Torture has to find.
func TestTortureFindsRepeatedEffect(t *testing.T) {
	w := newWorld(t, nil)
	var stock atomic.Int64
	f := &fatal{T: t}
	func() {
		defer func() {
			if p := recover(); p != nil && p != any(f) {
				panic(p)
			}
		}()
		Torture(f, w.Client, func(c *Context, _ string) (int64, error) {
			return Step(c, "take", "", func(context.Context, string) (int64, error) { return stock.Add(-1), nil })
		}, "", TortureOptions{Started: func(string) { stock.Store(10) }})
	}()
	if !strings.Contains(f.message, "before call 3: events") || !strings.Contains(f.message, "succeeded 8") {
		t.Errorf("message %q", f.message)
	}
}
