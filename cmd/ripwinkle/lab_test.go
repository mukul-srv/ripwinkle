package main

import (
	"context"
	"io"
	"os"
	"testing"
)

func TestBenchCase(t *testing.T) {
	t.Parallel()
	if err := benchCase(context.Background(), io.Discard, labDSN(os.Getenv("RIPWINKLE_TEST_DSN")), 2, 8, 2, false); err != nil {
		t.Fatal(err)
	}
}

// The lab without faults: the workload and the checks themselves. The faults
// take over a minute: run "ripwinkle chaos" for them.
func TestChaosLabCalm(t *testing.T) {
	t.Parallel()
	p := spawn(t, "cli", nil, "chaos", "-calm", "-runs", "100", "-shards", "2",
		"-dsn", labDSN(os.Getenv("RIPWINKLE_TEST_DSN")))
	if err := p.Wait(); err != nil {
		t.Fatalf("%v\n%s", err, p.output())
	}
}
