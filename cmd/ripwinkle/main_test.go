package main

import (
	"context"
	"strings"
	"testing"

	"github.com/mukul-srv/ripwinkle/internal/gateway"
)

func TestServeWithoutTokensRefusesPublicAddress(t *testing.T) {
	for _, name := range []string{"RIPWINKLE_ADMIN_TOKEN", "RIPWINKLE_WORKER_TOKEN", "RIPWINKLE_READ_TOKEN"} {
		t.Setenv(name, "")
	}
	for _, addr := range []string{":7233", "0.0.0.0:7233"} {
		if err := serve(context.Background(), nil, addr, "", gateway.Config{}); err == nil || !strings.Contains(err.Error(), "loopback") {
			t.Errorf("%s: %v", addr, err)
		}
	}
}

func TestOldSettingNamesAreRefused(t *testing.T) {
	t.Setenv("STEPWELL_ADMIN_TOKEN", "secret")
	err := run(context.Background(), []string{"bench"})
	if err == nil || !strings.Contains(err.Error(), "RIPWINKLE_ADMIN_TOKEN") || strings.Contains(err.Error(), "secret") {
		t.Error(err)
	}
}
