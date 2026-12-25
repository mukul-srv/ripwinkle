package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mukul-srv/ripwinkle/internal/server"
	"github.com/mukul-srv/ripwinkle/internal/store"
	"github.com/mukul-srv/ripwinkle/internal/wake"
	ripwinkle "github.com/mukul-srv/ripwinkle/sdk"
)

const benchQueues = 4

func bench(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("bench", flag.ContinueOnError)
	dsn := flags.String("dsn", "", "Postgres URL (RIPWINKLE_DSN); the shards are schemas in it")
	runs := flags.Int("runs", 2000, "runs in each case")
	steps := flags.Int("steps", 5, "steps in each run")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *runs < 1 || *steps < 1 {
		return errors.New("-runs and -steps must be at least 1")
	}
	fmt.Printf("%d runs of %d steps, %d queues; server, workers and clients in one process\n", *runs, *steps, benchQueues)
	fmt.Println("shards  steps     runs/s  steps/s  idle run p50")
	for _, shards := range []int{1, 2} {
		for _, readOnly := range []bool{false, true} {
			if err := benchCase(ctx, os.Stdout, labDSN(*dsn), shards, *runs, *steps, readOnly); err != nil {
				return err
			}
		}
	}
	fmt.Println("The two shards are two schemas of one Postgres: this shows the cost of sharding, not its scaling.")
	return nil
}

func benchCase(ctx context.Context, out io.Writer, dsn string, shards, runs, steps int, readOnly bool) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	dsns, drop, err := scratch(ctx, dsn, shards)
	if err != nil {
		return err
	}
	var pools []*pgxpool.Pool
	defer func() {
		for _, p := range pools {
			p.Close()
		}
		drop()
	}()
	for _, one := range dsns {
		pool, err := pgxpool.New(ctx, one)
		if err != nil {
			return err
		}
		pools = append(pools, pool)
		if err := store.Migrate(ctx, pool); err != nil {
			return err
		}
	}
	st, err := store.Open(ctx, pools...)
	if err != nil {
		return err
	}
	bus, err := wake.New("")
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	api := server.New(st, bus, server.Tokens{}, quiet())
	web := &http.Server{Handler: api.Handler()}
	var wg sync.WaitGroup
	defer wg.Wait()
	defer web.Close()
	defer cancel()
	wg.Go(func() { api.Run(ctx) })
	wg.Go(func() { _ = web.Serve(listener) })

	client := ripwinkle.NewClient("http://"+listener.Addr().String(), "") // NOSONAR: loopback
	var opts []ripwinkle.Option
	name := "effect"
	if readOnly {
		opts, name = []ripwinkle.Option{ripwinkle.ReadOnly()}, "read-only"
	}
	queue := func(i int) string { return fmt.Sprintf("bench-%d", i%benchQueues) }
	for i := range benchQueues {
		w := ripwinkle.NewWorker(client, ripwinkle.WorkerOptions{Queue: queue(i), Concurrency: 50, Logger: quiet(),
			ShutdownTimeout: time.Second})
		ripwinkle.Register(w, "bench", func(c *ripwinkle.Context, n int) (int, error) {
			for range steps {
				var err error
				n, err = ripwinkle.Step(c, "add", n, func(_ context.Context, n int) (int, error) { return n + 1, nil }, opts...)
				if err != nil {
					return 0, err
				}
			}
			return n, nil
		})
		wg.Go(func() {
			if err := w.Run(ctx); err != nil {
				fmt.Fprintln(os.Stderr, "ripwinkle: worker:", err)
				cancel()
			}
		})
	}

	// one run at a time, before the load
	var idle []time.Duration
	for i := range 50 {
		began := time.Now()
		run, err := client.Start(ctx, "bench", 0, ripwinkle.StartOptions{Queue: queue(i)})
		if err != nil {
			return err
		}
		// not Result, which polls with growing pauses
		for {
			got, err := client.Get(ctx, run.ID)
			if err != nil {
				return err
			}
			if got.Status == "succeeded" {
				break
			}
			time.Sleep(time.Millisecond)
		}
		idle = append(idle, time.Since(began))
	}
	slices.Sort(idle)

	left := func() (n int, err error) {
		for _, p := range pools {
			var one int
			if err := p.QueryRow(ctx, `SELECT count(*) FROM runs WHERE status <> 'succeeded'`).Scan(&one); err != nil {
				return 0, err
			}
			n += one
		}
		return n, nil
	}
	began := time.Now()
	next := make(chan int)
	failed := make(chan error, 32)
	var starters sync.WaitGroup
	for range 32 {
		starters.Go(func() {
			for i := range next {
				if _, err := client.Start(ctx, "bench", 0, ripwinkle.StartOptions{Queue: queue(i)}); err != nil {
					select {
					case failed <- err:
					default:
					}
				}
			}
		})
	}
	for i := range runs {
		next <- i
	}
	close(next)
	starters.Wait()
	if len(failed) > 0 {
		return <-failed
	}
	for {
		n, err := left()
		if err != nil {
			return err
		}
		if n == 0 {
			break
		}
		if time.Since(began) > 5*time.Minute {
			return fmt.Errorf("%d runs did not end", n)
		}
		time.Sleep(20 * time.Millisecond)
	}
	rate := float64(runs) / time.Since(began).Seconds()
	fmt.Fprintf(out, "%-7d %-9s %6.0f  %7.0f  %s\n", shards, name, rate, rate*float64(steps),
		idle[len(idle)/2].Round(100*time.Microsecond))
	return nil
}
