package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"

	"github.com/jackc/pgx/v5/pgxpool"

	stepwell "github.com/mukul-srv/stepwell/sdk"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "order:", err)
		os.Exit(1)
	}
}

// run works on the queue and places one order.
func run(ctx context.Context, args []string) error {
	if len(args) != 1 || os.Getenv("STEPWELL_DSN") == "" {
		return errors.New("set STEPWELL_DSN and give the address")
	}
	db, err := pgxpool.New(ctx, os.Getenv("STEPWELL_DSN"))
	if err != nil {
		return err
	}
	defer db.Close()
	if _, err := db.Exec(ctx, Schema); err != nil {
		return err
	}
	client := stepwell.NewClient(cmp.Or(os.Getenv("STEPWELL_URL"), "http://127.0.0.1:7233"), os.Getenv("STEPWELL_TOKEN"))
	worker := stepwell.NewWorker(client, stepwell.WorkerOptions{Development: true})
	stepwell.Register(worker, "order", shop{db}.order)
	working, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- worker.Run(working) }()

	receipt, err := place(ctx, client, Order{"lamp", 2, args[0]})
	stop()
	if err := errors.Join(err, <-done); err != nil {
		return err
	}
	fmt.Printf("%d %s for %d cents\n", receipt.Quantity, receipt.Item, receipt.Cents)
	return nil
}

func place(ctx context.Context, client *stepwell.Client, o Order) (receipt Receipt, err error) {
	run, err := client.Start(ctx, "order", o, stepwell.StartOptions{})
	if err != nil {
		return receipt, err
	}
	return receipt, client.Result(ctx, run.ID, &receipt)
}
