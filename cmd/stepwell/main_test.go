package main

import (
	"context"
	"strings"
	"testing"

	"github.com/mukul-srv/stepwell/internal/gateway"
)

func TestServeWithoutTokensRefusesPublicAddress(t *testing.T) {
	for _, name := range []string{"STEPWELL_ADMIN_TOKEN", "STEPWELL_WORKER_TOKEN", "STEPWELL_READ_TOKEN"} {
		t.Setenv(name, "")
	}
	for _, addr := range []string{":7233", "0.0.0.0:7233"} {
		if err := serve(context.Background(), nil, addr, "", gateway.Config{}); err == nil || !strings.Contains(err.Error(), "loopback") {
			t.Errorf("%s: %v", addr, err)
		}
	}
}
