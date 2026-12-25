package main

import (
	"context"
	"strings"
	"testing"
	"time"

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

func TestRetention(t *testing.T) {
	for v, want := range map[string]time.Duration{"": 0, "1h": time.Hour, "720h": 720 * time.Hour} {
		if got, err := retention(v); err != nil || got != want {
			t.Errorf("%q: %v %v, want %v", v, got, err, want)
		}
	}
	for _, v := range []string{"59m59s", "0", "-720h", "30d", "720"} {
		if _, err := retention(v); err == nil {
			t.Errorf("%q is accepted", v)
		}
	}
	// serve refuses to start with it
	t.Setenv("RIPWINKLE_RETENTION", "1m")
	err := serve(context.Background(), nil, "127.0.0.1:0", "", gateway.Config{})
	if err == nil || !strings.Contains(err.Error(), "RIPWINKLE_RETENTION") {
		t.Error(err)
	}
}
