// S3lect <https://s3lect.dev>
// Copyright The Podplane Authors
// SPDX-License-Identifier: Apache-2.0

package s3lect

import (
	"strings"
	"testing"
	"time"

	"github.com/podplane/adapters/coordination/memory"
)

// TestValidate checks Validate's required fields, key limits, defaults and
// interval invariants.
func TestValidate(t *testing.T) {
	// Test empty group
	config := &Config{
		ServerID: "test",
	}
	err := config.Validate()
	if err == nil {
		t.Error("Expected validation error for empty group")
	}

	// Test empty ServerID
	config = &Config{
		LockfileKey: "test-locks/test.json",
	}
	err = config.Validate()
	if err == nil {
		t.Error("Expected validation error for empty ServerID")
	}

	// A store can only hold keys that pass coordination.ValidateKey,
	// whose segments are at most 84 bytes
	for key, valid := range map[string]bool{
		"locks/" + strings.Repeat("a", 84): true,
		"locks/" + strings.Repeat("a", 85): false,
	} {
		config = &Config{LockfileKey: key, ServerID: "test-id"}
		if err := config.Validate(); (err == nil) != valid {
			t.Errorf("Validate with a %d-byte lockfile key returned %v, want valid %v", len(key), err, valid)
		}
	}

	// ServerAddr is only needed in peer mode
	config = &Config{LockfileKey: "test-locks/test.json", ServerID: "test-id"}
	if err := config.Validate(); err != nil {
		t.Errorf("ServerAddr should be optional without peer mode: %v", err)
	}
	config.PeerMode = true
	if err := config.Validate(); err == nil {
		t.Error("Expected validation error for empty ServerAddr in peer mode")
	}

	// Test valid config with defaults
	config = &Config{
		LockfileKey: "test-locks/test.json",
		ServerID:    "test-id",
		ServerAddr:  "test:8443",
	}
	err = config.Validate()
	if err != nil {
		t.Errorf("Valid config should not have errors: %v", err)
	}

	if config.FrequentInterval != 0 || config.LeaderTimeout != 0 || config.PeerHealthPath != "" {
		t.Errorf("Validate changed the config: %+v", config)
	}
	config.StoreTimeout = -time.Second
	if err := config.Validate(); err == nil {
		t.Error("accepted negative store timeout")
	}
	config.StoreTimeout = 0
	config.HandoverGrace = -time.Second
	if err := config.Validate(); err == nil {
		t.Error("accepted negative handover grace")
	}

	// Compare the effective timeout and interval, including defaults.
	for _, tc := range []struct {
		store, frequent time.Duration
		valid           bool
	}{
		{time.Second - time.Nanosecond, time.Second, true},
		{time.Second, time.Second, false},
		{time.Second + time.Nanosecond, time.Second, false},
		{0, 2 * time.Second, false},
		{0, time.Second, false},
		{5 * time.Second, 0, false},
	} {
		cfg := Config{LockfileKey: "leader.json", ServerID: "test", StoreTimeout: tc.store, FrequentInterval: tc.frequent}
		if err := cfg.Validate(); (err == nil) != tc.valid {
			t.Errorf("StoreTimeout %s, FrequentInterval %s: got %v, want valid %v", tc.store, tc.frequent, err, tc.valid)
		}
	}

	// Interval invariants. The defaults (5s, 30s, 15s) are valid even
	// though InfrequentInterval is longer than LeaderTimeout.
	for _, tc := range []struct {
		frequent, infrequent, timeout time.Duration
		valid                         bool
	}{
		{0, 0, 0, true},
		{-time.Second, 0, 0, false},
		{0, 0, -time.Second, false},
		{15 * time.Second, 0, 0, false},                              // leader would miss its own timeout
		{14 * time.Second, 0, 0, true},                               // just under the default timeout
		{10 * time.Second, 9 * time.Second, 20 * time.Second, false}, // infrequent below frequent
		{10 * time.Second, 10 * time.Second, 20 * time.Second, true},
	} {
		config := &Config{
			LockfileKey: "test-locks/test.json", ServerID: "test-id", ServerAddr: "test:8443",
			FrequentInterval: tc.frequent, InfrequentInterval: tc.infrequent, LeaderTimeout: tc.timeout,
		}
		if err := config.Validate(); (err == nil) != tc.valid {
			t.Errorf("Validate(%v, %v, %v) = %v, want valid %v", tc.frequent, tc.infrequent, tc.timeout, err, tc.valid)
		}
	}
}

// TestConfigDefaults checks that New and UpdateConfig apply defaults to
// their own copy of the config, and that Config returns the result.
func TestConfigDefaults(t *testing.T) {
	cfg := &Config{
		LockfileKey: "leader.json", ServerID: "server-1",
		LeaderTimeout: 20 * time.Second, PeerHealthPath: "health",
	}
	elector, err := New(Options{Config: cfg, Store: memory.New()})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.FrequentInterval != 0 || cfg.LeaderShutdownGrace != 0 || cfg.PeerHealthPath != "health" {
		t.Errorf("New changed the caller's config: %+v", cfg)
	}
	check := func(when string, got *Config, wantTimeout time.Duration) {
		t.Helper()
		if got.FrequentInterval != 5*time.Second || got.InfrequentInterval != 30*time.Second ||
			got.StoreTimeout != 2*time.Second || got.LeaderTimeout != wantTimeout || got.LeaderShutdownGrace != wantTimeout/5 ||
			got.PeerTimeout != 3*time.Second || got.HandoverGrace != 2*time.Second || got.PeerHealthPath != "/health" {
			t.Errorf("%s: Config returned %+v, want defaults in the zero fields", when, got)
		}
	}
	// LeaderShutdownGrace defaults to a fifth of the LeaderTimeout given
	check("after New", elector.Config(), 20*time.Second)

	if err := elector.UpdateConfig(Config{LockfileKey: "leader.json", ServerID: "server-1", PeerHealthPath: "health"}); err != nil {
		t.Fatal(err)
	}
	check("after UpdateConfig", elector.Config(), 15*time.Second)
}
