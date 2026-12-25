package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"

	"github.com/jackc/pgx/v5/pgxpool"

	ripwinkle "github.com/mukul-srv/ripwinkle/sdk"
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
	if len(args) != 1 || os.Getenv("RIPWINKLE_DSN") == "" {
		return errors.New("set RIPWINKLE_DSN and give the address")
	}
	db, err := pgxpool.New(ctx, os.Getenv("RIPWINKLE_DSN"))
	if err != nil {
		return err
	}
	defer db.Close()
	if _, err := db.Exec(ctx, Schema); err != nil {
		return err
	}
	client := ripwinkle.NewClient(cmp.Or(os.Getenv("RIPWINKLE_URL"), "http://127.0.0.1:7233"), os.Getenv("RIPWINKLE_TOKEN"))
	worker := ripwinkle.NewWorker(client, ripwinkle.WorkerOptions{Development: true})
	ripwinkle.Register(worker, "order", shop{db}.order)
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

func place(ctx context.Context, client *ripwinkle.Client, o Order) (receipt Receipt, err error) {
	run, err := client.Start(ctx, "order", o, ripwinkle.StartOptions{})
	if err != nil {
		return receipt, err
	}
	return receipt, client.Result(ctx, run.ID, &receipt)
}
