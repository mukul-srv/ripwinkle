package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	ripwinkle "github.com/mukul-srv/ripwinkle/sdk"
)

const effectsSchema = ripwinkle.EffectsSchema

// chaosWorker runs the workflows of the chaos lab until it is killed.
func chaosWorker(ctx context.Context) error {
	target := os.Getenv("RIPWINKLE_CHAOS_TARGET")
	db, err := pgxpool.New(ctx, os.Getenv("RIPWINKLE_CHAOS_DSN"))
	if err != nil {
		return err
	}
	defer db.Close()
	client := ripwinkle.NewClient(os.Getenv("RIPWINKLE_CHAOS_URL"), "")

	effect := func(ctx context.Context, step string, n int) error {
		time.Sleep(10 * time.Millisecond) // so that kills fall into steps
		q := url.Values{"n": {strconv.Itoa(n)}, "step": {step}, "key": {ripwinkle.Key(ctx)}}
		req, err := http.NewRequestWithContext(ctx, "POST", target+"/?"+q.Encode(), nil)
		if err != nil {
			return err
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			return err
		}
		res.Body.Close()
		if res.StatusCode != 200 {
			return fmt.Errorf("%s: %s", step, res.Status)
		}
		return nil
	}
	step := func(c *ripwinkle.Context, name string, n int, opts ...ripwinkle.Option) error {
		_, err := ripwinkle.Step(c, name, n, func(ctx context.Context, n int) (bool, error) {
			return true, effect(ctx, name, n)
		}, opts...)
		return err
	}
	undo := func(name string, n int) ripwinkle.Option {
		return ripwinkle.WithCompensation(func(ctx context.Context, _ *bool) error { return effect(ctx, "undo-"+name, n) })
	}
	order := func(c *ripwinkle.Context, n int) (string, error) {
		for _, name := range []string{"reserve", "charge"} {
			if err := step(c, name, n, undo(name, n)); err != nil {
				return "", err
			}
		}
		// the database can be cut for longer than the default retries last
		if _, err := ripwinkle.TxStep(c, db, "book", n, func(ctx context.Context, tx pgx.Tx, n int) (bool, error) {
			_, err := tx.Exec(ctx, `INSERT INTO booked (n) VALUES ($1)`, n)
			return true, err
		}, ripwinkle.WithRetry(ripwinkle.Retry{Attempts: 1000, Max: time.Second})); err != nil {
			return "", err
		}
		out := "order-" + strconv.Itoa(n)
		if hasChild(n) {
			child, err := ripwinkle.StartChild[string](c, "ship", n, ripwinkle.ChildOptions{
				StartOptions: ripwinkle.StartOptions{Queue: limitedQueue, ConcurrencyKey: shipKey(n)}})
			if err != nil {
				return "", err
			}
			shipped, err := child.Result()
			if err != nil {
				return "", err
			}
			out += " " + shipped
		}
		if n%3 == 0 {
			if err := c.Sleep(200 * time.Millisecond); err != nil {
				return "", err
			}
		}
		if fails(n) {
			return "", errors.New("the parcel is too large")
		}
		return out, nil
	}
	ship := func(c *ripwinkle.Context, n int) (string, error) {
		return "shipped-" + strconv.Itoa(n), step(c, "ship", n)
	}

	var wg sync.WaitGroup
	for _, queue := range []string{chaosQueue, limitedQueue} {
		w := ripwinkle.NewWorker(client, ripwinkle.WorkerOptions{Queue: queue, Concurrency: 40})
		ripwinkle.Register(w, "order", order)
		ripwinkle.Register(w, "ship", ship)
		wg.Go(func() {
			if err := w.Run(ctx); err != nil {
				fmt.Fprintln(os.Stderr, "ripwinkle: worker:", err)
			}
		})
	}
	wg.Wait()
	return nil
}
