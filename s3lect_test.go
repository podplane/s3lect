// S3lect <https://s3lect.dev>
// Copyright The Podplane Authors
// SPDX-License-Identifier: Apache-2.0

package s3lect

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// resignationStorage wraps a Storage so tests can inspect each read and write
// made during resignation. It still passes every call through unchanged.
type resignationStorage struct {
	Storage
	beforeGet func(context.Context)
	beforePut func(context.Context, string)
}

// Get runs the beforeGet check, then fails if the context is already done,
// just like a real storage call would.
func (s *resignationStorage) Get(ctx context.Context, key string) ([]byte, string, error) {
	s.beforeGet(ctx)
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	return s.Storage.Get(ctx, key)
}

// PutIfMatch runs the beforePut check, which can also sneak in a write from
// another server, then fails if the context is already done.
func (s *resignationStorage) PutIfMatch(ctx context.Context, key string, data []byte, etag string) error {
	s.beforePut(ctx, etag)
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.Storage.PutIfMatch(ctx, key, data, etag)
}

// TestResignationAfterHookCancellation checks that resigning still works when
// the caller's context is cancelled while OnLoseLeadership runs: the hook
// itself isn't cancelled, storage calls get a fresh timeout, and we still
// never overwrite a record owned by another server.
func TestResignationAfterHookCancellation(t *testing.T) {
	const interval = 2 * time.Second
	for _, scenario := range []string{"owned", "different owner", "same ID, other instance", "concurrent takeover"} {
		t.Run(scenario, func(t *testing.T) {
			store, err := NewMockStorage(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			const key = "leader.json"
			tokenPath := writeTokenFile(t, "token-1")
			record := LeaderRecord{LeaderID: "server-1", LeaderToken: "token-1", LastUpdated: time.Now().UTC()}
			switch scenario {
			case "different owner":
				record.LeaderID = "server-2"
			case "same ID, other instance":
				record.LeaderToken = "token-2"
			}
			data, err := json.Marshal(record)
			if err != nil {
				t.Fatal(err)
			}
			if err := store.PutIfMatch(context.Background(), key, data, ""); err != nil {
				t.Fatal(err)
			}
			_, originalETag, err := store.Get(context.Background(), key)
			if err != nil {
				t.Fatal(err)
			}
			hookCtx, cancel := context.WithCancel(context.Background())
			defer cancel()
			hookReturned := false
			var hookFinished time.Time
			var storageCtx context.Context
			puts := 0
			observed := &resignationStorage{
				Storage: store,
				beforeGet: func(ctx context.Context) {
					if !hookReturned {
						t.Fatal("storage accessed before cleanup hook returned")
					}
					if err := ctx.Err(); err != nil {
						t.Fatalf("storage inherited canceled hook context: %v", err)
					}
					deadline, ok := ctx.Deadline()
					if !ok || deadline.Before(hookFinished.Add(interval)) || deadline.After(time.Now().Add(interval)) {
						t.Fatalf("expected a full %s storage budget after cleanup, got deadline %v", interval, deadline)
					}
					storageCtx = ctx
				},
				beforePut: func(ctx context.Context, etag string) {
					puts++
					if ctx != storageCtx || ctx.Err() != nil {
						t.Fatal("write did not share the live storage budget")
					}
					if etag != originalETag {
						t.Fatalf("write lost the read ETag: got %q, want %q", etag, originalETag)
					}
					if scenario == "concurrent takeover" {
						record.LeaderID = "server-2"
						competingData, err := json.Marshal(record)
						if err != nil {
							t.Fatal(err)
						}
						if err := store.PutIfMatch(context.Background(), key, competingData, etag); err != nil {
							t.Fatal(err)
						}
					}
				},
			}
			elector, err := NewS3Elector(S3ElectorOptions{
				Storage: observed,
				Config: &ElectorConfig{
					LockfilePath: key, ServerID: "server-1", ServerAddr: "localhost:8443",
					FrequentInterval: interval, ServerTokenPath: tokenPath,
					OnLoseLeadership: func(ctx context.Context) error {
						cancel()
						if ctx.Err() != nil {
							t.Fatal("hook context was cancelled with the caller's")
						}
						hookReturned = true
						hookFinished = time.Now()
						return nil
					},
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			elector.onLose = elector.config.OnLoseLeadership
			elector.resignLeadership(hookCtx, true)
			if storageCtx == nil {
				t.Fatal("resignation never read the leader record")
			}
			if !errors.Is(storageCtx.Err(), context.Canceled) {
				t.Fatal("storage context not canceled after resignation")
			}
			wantPuts := 1
			if scenario == "different owner" || scenario == "same ID, other instance" {
				wantPuts = 0
			}
			if puts != wantPuts {
				t.Fatalf("got %d conditional writes, want %d", puts, wantPuts)
			}
			data, _, err = store.Get(context.Background(), key)
			if err != nil {
				t.Fatal(err)
			}
			var result LeaderRecord
			if err := json.Unmarshal(data, &result); err != nil {
				t.Fatal(err)
			}
			if scenario == "owned" {
				if result.LeaderID != "server-1" || !result.LastUpdated.Equal(record.LastUpdated) || result.ResignedAt == nil {
					t.Fatalf("owned record not resigned: %+v", result)
				}
			} else if result.LeaderID != record.LeaderID || result.LeaderToken != record.LeaderToken ||
				!result.LastUpdated.Equal(record.LastUpdated) || result.ResignedAt != nil {
				t.Fatalf("another owner's record was changed: %+v", result)
			}
		})
	}
}

// TestTakeoverWait checks that a server doesn't claim the record of a leader
// that timed out without resigning until LeaderShutdownGrace +
// FrequentInterval more has passed, so that leader has time to shut down.
// Until then it writes nothing. When
// it does claim, or when no other leader can be running, it leads straight
// away.
func TestTakeoverWait(t *testing.T) {
	const interval, timeout, grace = 100 * time.Millisecond, 300 * time.Millisecond, 50 * time.Millisecond
	waitedOut := timeout + grace + interval
	now := time.Now()
	for _, tc := range []struct {
		name   string
		record *LeaderRecord
		wait   bool
	}{
		{"no record", nil, false},
		{"resigned", &LeaderRecord{LeaderID: "server-2", LastUpdated: now, ResignedAt: &now}, false},
		{"resigned before v1.1.0", &LeaderRecord{LeaderID: "server-2"}, false},
		{"just timed out", &LeaderRecord{LeaderID: "server-2", LastUpdated: now.Add(-timeout)}, true},
		{"almost waited out", &LeaderRecord{LeaderID: "server-2", LastUpdated: now.Add(-waitedOut + 20*time.Millisecond)}, true},
		{"waited out", &LeaderRecord{LeaderID: "server-2", LastUpdated: now.Add(-waitedOut)}, false},
		// Written by another instance with our ID, or by a version without tokens
		{"our ID, just timed out", &LeaderRecord{LeaderID: "server-1", LeaderToken: "token-2", LastUpdated: now.Add(-timeout)}, true},
		// Written by this instance before it restarted
		{"our own active record", &LeaderRecord{LeaderID: "server-1", LeaderToken: "token-1", LastUpdated: now}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			acquired := 0
			elector, store := newCountingElector(t, tc.record, ElectorConfig{
				FrequentInterval: interval, LeaderTimeout: timeout, LeaderShutdownGrace: grace, ServerTokenPath: writeTokenFile(t, "token-1"),
				OnAcquireLeadership: func(context.Context) error { acquired++; return nil },
			})
			if elector.performElectionCycle(context.Background(), false) {
				t.Fatal("taking over should stay frequent")
			}
			if tc.wait {
				if elector.IsLeader() || acquired != 0 || store.puts.Load() != 0 {
					t.Fatalf("should wait without writing: IsLeader %v, %d acquire hook calls, %d writes", elector.IsLeader(), acquired, store.puts.Load())
				}
			} else if !elector.IsLeader() || acquired != 1 {
				t.Fatalf("should lead straight away: IsLeader %v with %d acquire hook calls", elector.IsLeader(), acquired)
			}
		})
	}
}

// storedRecord reads the leader record from s.
func storedRecord(s Storage) (LeaderRecord, error) {
	var record LeaderRecord
	data, _, err := s.Get(context.Background(), "leader.json")
	if err == nil {
		err = json.Unmarshal(data, &record)
	}
	return record, err
}

// writeTokenFile writes an server token file and returns its path.
func writeTokenFile(t *testing.T, token string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(path, []byte(token+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestServerToken checks that a missing token file is created, with its
// parent directories, and reused by the next elector, and that an instance
// never takes over an active record written by another instance with the
// same ServerID.
func TestServerToken(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a", "b", "token")
	first, _ := newCountingElector(t, nil, ElectorConfig{ServerTokenPath: path})
	data, err := os.ReadFile(path)
	if err != nil || strings.TrimSpace(string(data)) != first.token || first.token == "" {
		t.Fatalf("token file holds %q (error %v), want the elector's token %q", data, err, first.token)
	}
	if second, _ := newCountingElector(t, nil, ElectorConfig{ServerTokenPath: path}); second.token != first.token {
		t.Fatal("a restarted elector should reuse the token in its file")
	}
	if a, _ := newCountingElector(t, nil, ElectorConfig{}); a.token == "" || a.token == first.token {
		t.Fatal("without a token file, each elector should get its own random token")
	}

	duplicate, store := newCountingElector(t,
		&LeaderRecord{LeaderID: "server-1", LeaderToken: "token-2", LastUpdated: time.Now()}, ElectorConfig{})
	for range 2 {
		duplicate.performElectionCycle(context.Background(), false)
	}
	if duplicate.IsLeader() || store.puts.Load() != 0 {
		t.Fatalf("took over another instance's active record with the same ServerID: IsLeader %v, %d writes", duplicate.IsLeader(), store.puts.Load())
	}
}

// TestStopWaitsForElectionCycle checks that an election cycle already running
// when Stop is called can't claim leadership again after Stop has resigned.
func TestStopWaitsForElectionCycle(t *testing.T) {
	store, err := NewMockStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const key = "leader.json"

	// Once armed, the next read made by an election cycle pauses until released.
	var armed atomic.Bool
	paused := make(chan struct{})
	release := make(chan struct{})
	observed := &resignationStorage{
		Storage: store,
		beforeGet: func(context.Context) {
			if armed.CompareAndSwap(true, false) {
				close(paused)
				<-release
			}
		},
		beforePut: func(context.Context, string) {},
	}
	elector, err := NewS3Elector(S3ElectorOptions{
		Storage: observed,
		Config: &ElectorConfig{
			LockfilePath: key, ServerID: "server-1", ServerAddr: "localhost:8443",
			FrequentInterval: 20 * time.Millisecond,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := elector.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := elector.WaitForLeadership(ctx); err != nil {
		t.Fatal(err)
	}

	// Pause the next cycle partway through, then stop while it's paused.
	armed.Store(true)
	select {
	case <-paused:
	case <-ctx.Done():
		t.Fatal("election cycle never read the leader record")
	}
	elector.mu.RLock()
	cycleDone := elector.electionCycleDone
	elector.mu.RUnlock()

	stopped := make(chan struct{})
	go func() {
		_ = elector.Stop()
		close(stopped)
	}()
	// Give Stop time to resign if it doesn't wait for the cycle, then let the
	// paused cycle carry on.
	select {
	case <-stopped:
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	for _, ch := range []chan struct{}{stopped, cycleDone} {
		select {
		case <-ch:
		case <-ctx.Done():
			t.Fatal("Stop or the paused election cycle never finished")
		}
	}

	data, _, err := store.Get(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	var record LeaderRecord
	if err := json.Unmarshal(data, &record); err != nil {
		t.Fatal(err)
	}
	if record.ResignedAt == nil {
		t.Fatalf("leadership was claimed again after Stop resigned: %+v", record)
	}
}

// TestStopDuringAcquireHook checks what happens when Stop is called while
// OnAcquireLeadership is still running: IsLeader turns false straight away,
// the hook's context is cancelled, OnLoseLeadership runs once and only after
// the acquire hook returns, and the record ends up resigned, only after
// OnLoseLeadership. That holds whether the hook ignores the cancellation or
// returns its error.
func TestStopDuringAcquireHook(t *testing.T) {
	for _, returnCtxErr := range []bool{false, true} {
		t.Run(fmt.Sprintf("returns ctx error %v", returnCtxErr), func(t *testing.T) {
			testStopDuringAcquireHook(t, returnCtxErr)
		})
	}
}

func testStopDuringAcquireHook(t *testing.T, returnCtxErr bool) {
	store, err := NewMockStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const key = "leader.json"

	entered := make(chan struct{})
	release := make(chan struct{})
	var events []string
	var acquireCtxErr error
	elector, err := NewS3Elector(S3ElectorOptions{
		Storage: store,
		Config: &ElectorConfig{
			LockfilePath: key, ServerID: "server-1", ServerAddr: "localhost:8443",
			FrequentInterval: 20 * time.Millisecond,
			// This hook ignores cancellation, so the test controls when it returns.
			OnAcquireLeadership: func(ctx context.Context) error {
				close(entered)
				<-release
				acquireCtxErr = ctx.Err()
				events = append(events, "acquire")
				if returnCtxErr {
					return ctx.Err()
				}
				return nil
			},
			OnLoseLeadership: func(context.Context) error {
				events = append(events, "lose")
				if record, err := storedRecord(store); err != nil || record.resigned() {
					t.Errorf("record resigned before OnLoseLeadership ran (error %v)", err)
				}
				return nil
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := elector.Start(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("OnAcquireLeadership was never called")
	}

	stopped := make(chan struct{})
	go func() {
		_ = elector.Stop()
		close(stopped)
	}()
	for elector.IsLeader() {
		if ctx.Err() != nil {
			t.Fatal("IsLeader still true after Stop was called")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case <-stopped:
		t.Fatal("Stop returned while OnAcquireLeadership was still running")
	case <-time.After(50 * time.Millisecond):
	}

	close(release)
	select {
	case <-stopped:
	case <-ctx.Done():
		t.Fatal("Stop never returned")
	}

	if !errors.Is(acquireCtxErr, context.Canceled) {
		t.Errorf("OnAcquireLeadership context wasn't cancelled by Stop: %v", acquireCtxErr)
	}
	if len(events) != 2 || events[0] != "acquire" || events[1] != "lose" {
		t.Errorf("got hook calls %v, want [acquire lose]", events)
	}
	data, _, err := store.Get(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	var record LeaderRecord
	if err := json.Unmarshal(data, &record); err != nil {
		t.Fatal(err)
	}
	if record.LeaderID != "server-1" || record.ResignedAt == nil {
		t.Errorf("record not resigned after Stop: %+v", record)
	}
}

func TestS3Elector(t *testing.T) {
	// Create temp storage
	tempDir := filepath.Join(os.TempDir(), "s3lect-election-test")
	defer func() {
		_ = os.RemoveAll(tempDir)
	}()

	mockStorage, err := NewMockStorage(tempDir)
	if err != nil {
		t.Fatalf("Failed to create mock storage: %v", err)
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	t.Run("SingleInstanceBecomesLeader", func(t *testing.T) {
		config := &ElectorConfig{
			LockfilePath:     "test-locks/test-group.json",
			ServerID:         "instance-1",
			ServerAddr:       "test-instance-1:8443",
			FrequentInterval: 100 * time.Millisecond,
		}

		elector, err := NewS3Elector(S3ElectorOptions{
			Config:  config,
			Storage: mockStorage,
			Logger:  logger,
		})
		if err != nil {
			t.Fatalf("Failed to create elector: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		// Start the elector
		err = elector.Start(ctx)
		if err != nil {
			t.Fatalf("Failed to start elector: %v", err)
		}
		defer func() {
			_ = elector.Stop()
		}()

		// Wait for leadership
		err = elector.WaitForLeadership(ctx)
		if err != nil {
			t.Fatalf("Failed to acquire leadership: %v", err)
		}

		// Verify leadership
		if !elector.IsLeader() {
			t.Error("Expected to be leader")
		}

		if elector.LeaderID() != "instance-1" {
			t.Errorf("Expected leader ID to be 'instance-1', got '%s'", elector.LeaderID())
		}

		status := elector.GetLeadershipStatus()
		if !status.IsLeader {
			t.Error("Status should indicate leadership")
		}
		if status.LeaderID != "instance-1" {
			t.Error("Status should show correct leader ID")
		}
	})

	t.Run("LeaderElectionWithCompetition", func(t *testing.T) {
		// Clear any existing leader records
		if err := mockStorage.Cleanup(); err != nil {
			t.Fatalf("Failed to cleanup storage: %v", err)
		}

		config1 := &ElectorConfig{
			LockfilePath:     "test-locks/competition-group.json",
			ServerID:         "instance-1",
			ServerAddr:       "test-instance-1:8443",
			FrequentInterval: 50 * time.Millisecond,
		}

		config2 := &ElectorConfig{
			LockfilePath:     "test-locks/competition-group.json",
			ServerID:         "instance-2",
			ServerAddr:       "test-instance-2:8443",
			FrequentInterval: 50 * time.Millisecond,
		}

		elector1, err := NewS3Elector(S3ElectorOptions{
			Config:  config1,
			Storage: mockStorage,
			Logger:  logger,
		})
		if err != nil {
			t.Fatalf("Failed to create elector1: %v", err)
		}

		elector2, err := NewS3Elector(S3ElectorOptions{
			Config:  config2,
			Storage: mockStorage,
			Logger:  logger,
		})
		if err != nil {
			t.Fatalf("Failed to create elector2: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		// Start both electors
		if err := elector1.Start(ctx); err != nil {
			t.Fatalf("Failed to start elector1: %v", err)
		}
		defer func() {
			_ = elector1.Stop()
		}()

		if err := elector2.Start(ctx); err != nil {
			t.Fatalf("Failed to start elector2: %v", err)
		}
		defer func() {
			_ = elector2.Stop()
		}()

		// Wait a bit for the election to settle
		time.Sleep(500 * time.Millisecond)

		// Exactly one should be leader
		leaders := 0
		var leaderID string

		if elector1.IsLeader() {
			leaders++
			leaderID = elector1.LeaderID()
		}
		if elector2.IsLeader() {
			leaders++
			leaderID = elector2.LeaderID()
		}

		if leaders != 1 {
			t.Errorf("Expected exactly 1 leader, got %d", leaders)
		}

		// Both should agree on who the leader is
		if elector1.LeaderID() != elector2.LeaderID() {
			t.Error("Electors disagree on leader identity")
		}

		if elector1.LeaderID() != leaderID {
			t.Error("Leader ID mismatch")
		}
	})

	t.Run("LeaderFailover", func(t *testing.T) {
		// Clear any existing leader records
		if err := mockStorage.Cleanup(); err != nil {
			t.Fatalf("Failed to cleanup storage: %v", err)
		}

		config1 := &ElectorConfig{
			LockfilePath:     "test-locks/failover-group.json",
			ServerID:         "instance-1",
			ServerAddr:       "test-instance-1:8443",
			FrequentInterval: 100 * time.Millisecond,
			LeaderTimeout:    300 * time.Millisecond,
		}

		config2 := &ElectorConfig{
			LockfilePath:       "test-locks/failover-group.json",
			ServerID:           "instance-2",
			ServerAddr:         "test-instance-2:8443",
			FrequentInterval:   100 * time.Millisecond,
			InfrequentInterval: 400 * time.Millisecond,
			LeaderTimeout:      300 * time.Millisecond,
		}

		elector1, err := NewS3Elector(S3ElectorOptions{
			Config:  config1,
			Storage: mockStorage,
			Logger:  logger,
		})
		if err != nil {
			t.Fatalf("Failed to create elector1: %v", err)
		}

		elector2, err := NewS3Elector(S3ElectorOptions{
			Config:  config2,
			Storage: mockStorage,
			Logger:  logger,
		})
		if err != nil {
			t.Fatalf("Failed to create elector2: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		// Start first elector
		if err := elector1.Start(ctx); err != nil {
			t.Fatalf("Failed to start elector1: %v", err)
		}

		// Wait for it to become leader
		time.Sleep(200 * time.Millisecond)

		if !elector1.IsLeader() {
			t.Fatal("Elector1 should be leader")
		}

		// Start second elector
		if err := elector2.Start(ctx); err != nil {
			t.Fatalf("Failed to start elector2: %v", err)
		}
		defer func() {
			_ = elector2.Stop()
		}()

		// Wait a bit - elector2 should remain follower
		time.Sleep(300 * time.Millisecond)

		if elector2.IsLeader() {
			t.Error("Elector2 should not be leader while elector1 is active")
		}

		// Stop elector1 (simulating failure)
		if err := elector1.Stop(); err != nil {
			t.Logf("Warning: failed to stop elector1: %v", err)
		}

		// Wait for failover to occur
		time.Sleep(1 * time.Second)

		// Elector2 should now be leader
		if !elector2.IsLeader() {
			t.Error("Elector2 should be leader after elector1 stopped")
		}

		if elector2.LeaderID() != "instance-2" {
			t.Error("Elector2 should recognize itself as leader")
		}
	})

	t.Run("ConfigValidation", func(t *testing.T) {
		// Test empty group
		config := &ElectorConfig{
			ServerID: "test",
		}
		err := config.Validate()
		if err == nil {
			t.Error("Expected validation error for empty group")
		}

		// Test empty ServerID
		config = &ElectorConfig{
			LockfilePath: "test-locks/test.json",
		}
		err = config.Validate()
		if err == nil {
			t.Error("Expected validation error for empty ServerID")
		}

		// ServerAddr is only needed in peer mode, including peer mode
		// enabled later on
		config = &ElectorConfig{LockfilePath: "test-locks/test.json", ServerID: "test-id"}
		elector, err := NewS3Elector(S3ElectorOptions{Config: config, Storage: NewMock()})
		if err != nil {
			t.Errorf("ServerAddr should be optional without peer mode: %v", err)
		} else if err := elector.EnablePeerMode(nil); err == nil || elector.GetConfig().PeerMode {
			t.Error("EnablePeerMode should refuse an empty ServerAddr")
		}
		config.PeerMode = true
		if err := config.Validate(); err == nil {
			t.Error("Expected validation error for empty ServerAddr in peer mode")
		}

		// Test valid config with defaults
		config = &ElectorConfig{
			LockfilePath: "test-locks/test.json",
			ServerID:     "test-id",
			ServerAddr:   "test:8443",
		}
		err = config.Validate()
		if err != nil {
			t.Errorf("Valid config should not have errors: %v", err)
		}

		if config.FrequentInterval == 0 {
			t.Error("Default frequent interval should be set")
		}
		if config.LeaderTimeout == 0 {
			t.Error("Default leader timeout should be set")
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
			config := &ElectorConfig{
				LockfilePath: "test-locks/test.json", ServerID: "test-id", ServerAddr: "test:8443",
				FrequentInterval: tc.frequent, InfrequentInterval: tc.infrequent, LeaderTimeout: tc.timeout,
			}
			if err := config.Validate(); (err == nil) != tc.valid {
				t.Errorf("Validate(%v, %v, %v) = %v, want valid %v", tc.frequent, tc.infrequent, tc.timeout, err, tc.valid)
			}
		}
	})

	t.Run("InitialElectionUsesEmptyETag", func(t *testing.T) {
		// Verify that the first election attempt uses PutIfMatch with empty ETag
		// to ensure we don't overwrite an existing lockfile (race condition protection)

		spyStorage := &SpyStorage{
			MockStorage: NewMock(),
		}

		config := &ElectorConfig{
			LockfilePath:     "race-check.json",
			ServerID:         "race-instance",
			ServerAddr:       "race-host:8443",
			FrequentInterval: 100 * time.Millisecond,
		}

		elector, err := NewS3Elector(S3ElectorOptions{
			Config:  config,
			Storage: spyStorage,
			Logger:  logger,
		})
		if err != nil {
			t.Fatalf("Failed to create elector: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		if err := elector.Start(ctx); err != nil {
			t.Fatalf("Failed to start elector: %v", err)
		}
		defer func() { _ = elector.Stop() }()

		if err := elector.WaitForLeadership(ctx); err != nil {
			t.Fatalf("Failed to acquire leadership: %v", err)
		}

		// Stop the elector immediately to freeze the state and trigger resignation.
		// This prevents the background loop from making heartbeat calls that would
		// confuse our assertion below.
		if err := elector.Stop(); err != nil {
			t.Fatalf("Failed to stop elector: %v", err)
		}

		// Check calls
		spyStorage.mu.Lock()
		calls := append([]PutIfMatchCall(nil), spyStorage.putIfMatchCalls...) // Copy
		spyStorage.mu.Unlock()

		// We expect exactly 2 calls:
		// 1. Acquire leadership (empty ETag)
		// 2. Resign leadership (non-empty ETag)
		if len(calls) != 2 {
			t.Errorf("Expected exactly 2 PutIfMatch calls (acquire + resign), got %d: %+v", len(calls), calls)
		} else {
			// First call MUST be acquisition with empty ETag (the bug fix)
			if calls[0].ETag != "" {
				t.Errorf("First call (acquire) should have empty ETag, got %q", calls[0].ETag)
			}
			if calls[0].Key != config.LockfilePath {
				t.Errorf("First call key mismatch: got %q, want %q", calls[0].Key, config.LockfilePath)
			}

			// Second call MUST be resignation with non-empty ETag
			if calls[1].ETag == "" {
				t.Error("Second call (resign) should have non-empty ETag")
			}
		}
	})
}

func TestS3ElectorHooks(t *testing.T) {
	tempDir := filepath.Join(os.TempDir(), "nstance-election-hooks-test")
	defer func() {
		_ = os.RemoveAll(tempDir)
	}()

	mockStorage, err := NewMockStorage(tempDir)
	if err != nil {
		t.Fatalf("Failed to create mock storage: %v", err)
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	t.Run("OnAcquireLeadershipSuccess", func(t *testing.T) {
		if err := mockStorage.Cleanup(); err != nil {
			t.Fatalf("Failed to cleanup storage: %v", err)
		}

		acquireCalled := make(chan bool, 1)

		config := &ElectorConfig{
			LockfilePath:     "test-locks/hooks-group-1.json",
			ServerID:         "hooks-instance-1",
			ServerAddr:       "test-hooks:8443",
			FrequentInterval: 100 * time.Millisecond,
			OnAcquireLeadership: func(ctx context.Context) error {
				acquireCalled <- true
				return nil
			},
		}

		elector, err := NewS3Elector(S3ElectorOptions{
			Config:  config,
			Storage: mockStorage,
			Logger:  logger,
		})
		if err != nil {
			t.Fatalf("Failed to create elector: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		err = elector.Start(ctx)
		if err != nil {
			t.Fatalf("Failed to start elector: %v", err)
		}
		defer func() {
			_ = elector.Stop()
		}()

		select {
		case <-acquireCalled:
		case <-time.After(2 * time.Second):
			t.Error("OnAcquireLeadership hook was not called")
		}

		if !elector.IsLeader() {
			t.Error("Expected to be leader after successful hook")
		}
	})

	t.Run("OnAcquireLeadershipFailureResigns", func(t *testing.T) {
		if err := mockStorage.Cleanup(); err != nil {
			t.Fatalf("Failed to cleanup storage: %v", err)
		}

		config := &ElectorConfig{
			LockfilePath:     "test-locks/hooks-group-2.json",
			ServerID:         "hooks-instance-2",
			ServerAddr:       "test-hooks-2:8443",
			FrequentInterval: 100 * time.Millisecond,
			OnAcquireLeadership: func(ctx context.Context) error {
				return context.Canceled
			},
		}

		elector, err := NewS3Elector(S3ElectorOptions{
			Config:  config,
			Storage: mockStorage,
			Logger:  logger,
		})
		if err != nil {
			t.Fatalf("Failed to create elector: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		err = elector.Start(ctx)
		if err != nil {
			t.Fatalf("Failed to start elector: %v", err)
		}
		defer func() {
			_ = elector.Stop()
		}()

		time.Sleep(1 * time.Second)

		if elector.IsLeader() {
			t.Error("Should not be leader after hook failure")
		}
	})

	t.Run("OnLoseLeadershipCalled", func(t *testing.T) {
		if err := mockStorage.Cleanup(); err != nil {
			t.Fatalf("Failed to cleanup storage: %v", err)
		}

		loseCalled := make(chan bool, 1)

		config1 := &ElectorConfig{
			LockfilePath:     "test-locks/hooks-group-3.json",
			ServerID:         "hooks-instance-3a",
			ServerAddr:       "test-hooks-3a:8443",
			FrequentInterval: 50 * time.Millisecond,
			LeaderTimeout:    200 * time.Millisecond,
			OnLoseLeadership: func(ctx context.Context) error {
				loseCalled <- true
				return nil
			},
		}

		config2 := &ElectorConfig{
			LockfilePath:     "test-locks/hooks-group-3.json",
			ServerID:         "hooks-instance-3b",
			ServerAddr:       "test-hooks-3b:8443",
			FrequentInterval: 50 * time.Millisecond,
			LeaderTimeout:    200 * time.Millisecond,
		}

		elector1, err := NewS3Elector(S3ElectorOptions{
			Config:  config1,
			Storage: mockStorage,
			Logger:  logger,
		})
		if err != nil {
			t.Fatalf("Failed to create elector1: %v", err)
		}

		elector2, err := NewS3Elector(S3ElectorOptions{
			Config:  config2,
			Storage: mockStorage,
			Logger:  logger,
		})
		if err != nil {
			t.Fatalf("Failed to create elector2: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		if err := elector1.Start(ctx); err != nil {
			t.Fatalf("Failed to start elector1: %v", err)
		}

		time.Sleep(200 * time.Millisecond)

		if !elector1.IsLeader() {
			t.Fatal("Elector1 should be leader")
		}

		if err := elector2.Start(ctx); err != nil {
			t.Fatalf("Failed to start elector2: %v", err)
		}
		defer func() {
			_ = elector2.Stop()
		}()

		if err := elector1.Stop(); err != nil {
			t.Logf("Warning: failed to stop elector1: %v", err)
		}

		select {
		case <-loseCalled:
		case <-time.After(2 * time.Second):
			t.Error("OnLoseLeadership hook was not called")
		}
	})
}

func TestWaitForNextElection(t *testing.T) {
	tempDir := filepath.Join(os.TempDir(), "s3lect-next-election-test")
	defer func() {
		_ = os.RemoveAll(tempDir)
	}()

	mockStorage, err := NewMockStorage(tempDir)
	if err != nil {
		t.Fatalf("Failed to create mock storage: %v", err)
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	t.Run("WaitZeroTimestamp", func(t *testing.T) {
		if err := mockStorage.Cleanup(); err != nil {
			t.Fatalf("Failed to cleanup storage: %v", err)
		}

		config := &ElectorConfig{
			LockfilePath:     "test-locks/next-election-1.json",
			ServerID:         "instance-1",
			ServerAddr:       "test-instance-1:8443",
			FrequentInterval: 100 * time.Millisecond,
		}

		elector, err := NewS3Elector(S3ElectorOptions{
			Config:  config,
			Storage: mockStorage,
			Logger:  logger,
		})
		if err != nil {
			t.Fatalf("Failed to create elector: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		// Start elector
		if err := elector.Start(ctx); err != nil {
			t.Fatalf("Failed to start elector: %v", err)
		}
		defer func() { _ = elector.Stop() }()

		// Wait for first election (since zero time)
		status, err := elector.WaitForNextElection(ctx, time.Time{})
		if err != nil {
			t.Fatalf("WaitForNextElection failed: %v", err)
		}

		if !status.IsLeader {
			t.Error("Expected to be leader")
		}
	})

	t.Run("WaitForNextTimestamp", func(t *testing.T) {
		if err := mockStorage.Cleanup(); err != nil {
			t.Fatalf("Failed to cleanup storage: %v", err)
		}

		config := &ElectorConfig{
			LockfilePath:     "test-locks/next-election-2.json",
			ServerID:         "instance-2",
			ServerAddr:       "test-instance-2:8443",
			FrequentInterval: 100 * time.Millisecond,
		}

		elector, err := NewS3Elector(S3ElectorOptions{
			Config:  config,
			Storage: mockStorage,
			Logger:  logger,
		})
		if err != nil {
			t.Fatalf("Failed to create elector: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		// Start elector
		if err := elector.Start(ctx); err != nil {
			t.Fatalf("Failed to start elector: %v", err)
		}
		defer func() { _ = elector.Stop() }()

		// Wait for initial election first
		if _, err := elector.WaitForNextElection(ctx, time.Time{}); err != nil {
			t.Fatalf("Failed to wait for first election: %v", err)
		}

		// Capture current time
		now := time.Now()

		// Wait for the next election cycle that completes after 'now'.
		// Since the election loop runs every 100ms, this should complete quickly.
		status, err := elector.WaitForNextElection(ctx, now)
		if err != nil {
			t.Fatalf("WaitForNextElection failed: %v", err)
		}

		if !status.IsLeader {
			t.Error("Expected to be leader")
		}
	})
}

// countingStorage counts reads and writes, and can make them fail.
type countingStorage struct {
	Storage
	gets, puts         atomic.Int32
	failGets, failPuts atomic.Bool
	// hang makes calls block until it's cleared or their context is done
	hang atomic.Bool
	// lastPut is when the last successful write started, in Unix nanoseconds
	lastPut atomic.Int64
}

// waitWhileHung blocks while hang is set, unless the context is done first.
func (s *countingStorage) waitWhileHung(ctx context.Context) error {
	for s.hang.Load() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
	return nil
}

func (s *countingStorage) Get(ctx context.Context, key string) ([]byte, string, error) {
	s.gets.Add(1)
	if err := s.waitWhileHung(ctx); err != nil {
		return nil, "", err
	}
	if s.failGets.Load() {
		return nil, "", errors.New("injected read failure")
	}
	return s.Storage.Get(ctx, key)
}

func (s *countingStorage) PutIfMatch(ctx context.Context, key string, data []byte, etag string) (err error) {
	s.puts.Add(1)
	start := time.Now()
	defer func() {
		if err == nil {
			s.lastPut.Store(start.UnixNano())
		}
	}()
	if err := s.waitWhileHung(ctx); err != nil {
		return err
	}
	if s.failPuts.Load() {
		return errors.New("injected write failure")
	}
	return s.Storage.PutIfMatch(ctx, key, data, etag)
}

// newCountingElector creates "server-1", with record already in storage if
// it isn't nil.
func newCountingElector(t *testing.T, record *LeaderRecord, cfg ElectorConfig) (*S3Elector, *countingStorage) {
	t.Helper()
	mock, err := NewMockStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cfg.LockfilePath, cfg.ServerID, cfg.ServerAddr = "leader.json", "server-1", "localhost:8443"
	if record != nil {
		data, err := json.Marshal(record)
		if err != nil {
			t.Fatal(err)
		}
		if err := mock.PutIfMatch(context.Background(), cfg.LockfilePath, data, ""); err != nil {
			t.Fatal(err)
		}
	}
	store := &countingStorage{Storage: mock}
	elector, err := NewS3Elector(S3ElectorOptions{Storage: store, Config: &cfg})
	if err != nil {
		t.Fatal(err)
	}
	return elector, store
}

// TestElectionCycleStability checks which outcomes let the next cycle wait
// InfrequentInterval. Only a follower that found an active leader may wait.
func TestElectionCycleStability(t *testing.T) {
	ctx := context.Background()
	otherLeader := func(age time.Duration) *LeaderRecord {
		return &LeaderRecord{LeaderID: "server-2", LeaderAddr: "localhost:9443", LastUpdated: time.Now().Add(-age)}
	}

	t.Run("leader stays frequent", func(t *testing.T) {
		elector, store := newCountingElector(t, nil, ElectorConfig{})
		if elector.performElectionCycle(ctx, false) || !elector.IsLeader() {
			t.Fatal("acquiring leadership should stay frequent")
		}
		// Even if the loop passed stable, a leader must renew on time
		if elector.performElectionCycle(ctx, true) || store.puts.Load() != 2 {
			t.Fatalf("renewal should stay frequent, puts = %d", store.puts.Load())
		}
		store.failPuts.Store(true)
		if elector.performElectionCycle(ctx, true) {
			t.Fatal("failed renewal should stay frequent")
		}
	})

	t.Run("follower of active leader goes infrequent", func(t *testing.T) {
		elector, _ := newCountingElector(t, otherLeader(0), ElectorConfig{})
		if !elector.performElectionCycle(ctx, false) || elector.IsLeader() {
			t.Fatal("follower of an active leader should go infrequent")
		}
	})

	t.Run("stale leader stays frequent", func(t *testing.T) {
		elector, _ := newCountingElector(t, otherLeader(time.Minute), ElectorConfig{})
		if elector.performElectionCycle(ctx, true) || !elector.IsLeader() {
			t.Fatal("taking over a stale leader should stay frequent")
		}
	})

	t.Run("lost race stays frequent", func(t *testing.T) {
		elector, store := newCountingElector(t, nil, ElectorConfig{})
		store.failPuts.Store(true)
		if elector.performElectionCycle(ctx, true) || elector.IsLeader() {
			t.Fatal("a failed claim should stay frequent")
		}
	})

	t.Run("hung read gives up after LeaderTimeout", func(t *testing.T) {
		elector, store := newCountingElector(t, otherLeader(0), ElectorConfig{FrequentInterval: 20 * time.Millisecond, LeaderTimeout: 100 * time.Millisecond})
		store.hang.Store(true)
		start := time.Now()
		if elector.performElectionCycle(ctx, true) {
			t.Fatal("a hung read should go frequent")
		}
		if took := time.Since(start); took < 100*time.Millisecond || took > time.Second {
			t.Fatalf("hung read took %s, want LeaderTimeout", took)
		}
	})

	t.Run("storage error stays frequent then recovers", func(t *testing.T) {
		elector, store := newCountingElector(t, otherLeader(0), ElectorConfig{})
		store.failGets.Store(true)
		if elector.performElectionCycle(ctx, true) {
			t.Fatal("a read error should go frequent")
		}
		store.failGets.Store(false)
		if !elector.performElectionCycle(ctx, false) {
			t.Fatal("a successful read should go back to infrequent")
		}
	})
}

// TestPeerModeStableFollower checks that only stable followers ask the
// leader, and that a failed peer check reads storage and goes frequent.
func TestPeerModeStableFollower(t *testing.T) {
	var requests atomic.Int32
	var down, otherLeader atomic.Bool
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if down.Load() {
			http.Error(w, "down", http.StatusInternalServerError)
			return
		}
		record := LeaderRecord{LeaderID: "server-2", LeaderAddr: r.Host, LeaderToken: "token-2", LastUpdated: time.Now()}
		if otherLeader.Load() {
			// The address now belongs to the leader of another election
			record.LeaderToken = "token-3"
		}
		_ = json.NewEncoder(w).Encode(record)
	}))
	defer server.Close()
	addr := strings.TrimPrefix(server.URL, "https://")
	caCert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})

	ctx := context.Background()
	elector, store := newCountingElector(t,
		&LeaderRecord{LeaderID: "server-2", LeaderAddr: addr, LeaderToken: "token-2", LastUpdated: time.Now()},
		ElectorConfig{PeerMode: true, PeerCACert: caCert})
	check := func(stable, wantStable bool, wantGets, wantRequests int32) {
		t.Helper()
		if got := elector.performElectionCycle(ctx, stable); got != wantStable {
			t.Fatalf("performElectionCycle(stable=%v) = %v, want %v", stable, got, wantStable)
		}
		if store.gets.Load() != wantGets || requests.Load() != wantRequests {
			t.Fatalf("got %d reads and %d peer requests, want %d and %d", store.gets.Load(), requests.Load(), wantGets, wantRequests)
		}
	}

	check(false, true, 1, 0) // a frequent cycle reads storage, not the peer
	check(true, true, 1, 1)  // a stable cycle asks the peer and skips storage
	down.Store(true)
	check(true, false, 2, 4) // three failed attempts, then storage, then frequent
	down.Store(false)
	check(false, true, 3, 4) // the next frequent cycle reads storage directly
	otherLeader.Store(true)
	check(true, false, 4, 5) // a leader with another token isn't ours, so read storage
	if elector.IsLeader() {
		t.Fatal("follower should not take over a leader that's still in storage")
	}
}

// TestElectionLoopIntervals checks the running loop: the leader renews every
// FrequentInterval, a follower waits InfrequentInterval, UpdateConfig
// reschedules straight away, and failover happens within LeaderTimeout plus
// InfrequentInterval.
func TestElectionLoopIntervals(t *testing.T) {
	mock, err := NewMockStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	newElector := func(id string, infrequent time.Duration) (*S3Elector, *countingStorage) {
		store := &countingStorage{Storage: mock}
		elector, err := NewS3Elector(S3ElectorOptions{Storage: store, Config: &ElectorConfig{
			LockfilePath: "leader.json", ServerID: id, ServerAddr: id + ":8443",
			FrequentInterval: 20 * time.Millisecond, InfrequentInterval: infrequent, LeaderTimeout: 200 * time.Millisecond,
		}})
		if err != nil {
			t.Fatal(err)
		}
		return elector, store
	}
	leader, leaderStore := newElector("server-1", time.Second)
	follower, followerStore := newElector("server-2", 10*time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := leader.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = leader.Stop() }()
	if err := leader.WaitForLeadership(ctx); err != nil {
		t.Fatal(err)
	}
	if err := follower.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = follower.Stop() }()

	putsBefore := leaderStore.puts.Load()
	time.Sleep(500 * time.Millisecond)
	if puts := leaderStore.puts.Load() - putsBefore; puts < 10 {
		t.Errorf("leader renewed %d times in 500ms, want about 25 at FrequentInterval", puts)
	}
	if gets := followerStore.gets.Load(); gets != 1 {
		t.Errorf("follower read storage %d times in 500ms, want 1 before its 10s InfrequentInterval", gets)
	}

	// A shorter InfrequentInterval applies without waiting out the old 10s
	newConfig := *follower.GetConfig()
	newConfig.InfrequentInterval = 50 * time.Millisecond
	if err := follower.UpdateConfig(newConfig); err != nil {
		t.Fatal(err)
	}
	getsBefore := followerStore.gets.Load()
	time.Sleep(300 * time.Millisecond)
	if gets := followerStore.gets.Load() - getsBefore; gets < 2 || gets > 9 {
		t.Errorf("follower read storage %d times in 300ms, want about 6 at the new 50ms InfrequentInterval", gets)
	}

	newConfig.ServerID = "server-3"
	if err := follower.UpdateConfig(newConfig); err == nil {
		t.Error("UpdateConfig should refuse to change ServerID while running")
	}

	// The leader stops renewing without resigning, as if it had crashed
	start := time.Now()
	leaderStore.failPuts.Store(true)
	if err := follower.WaitForLeadership(ctx); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed > 250*time.Millisecond+200*time.Millisecond {
		t.Errorf("failover took %s, want under LeaderTimeout + InfrequentInterval (250ms) plus slack", elapsed)
	}
}

// TestPeerModeIgnoresInfrequentInterval checks that a stable peer-mode
// follower asks the leader every FrequentInterval. Its checks don't read
// storage, so waiting InfrequentInterval would only slow failover.
func TestPeerModeIgnoresInfrequentInterval(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		_ = json.NewEncoder(w).Encode(LeaderRecord{LeaderID: "server-1", LeaderAddr: r.Host, LeaderToken: "token-1", LastUpdated: time.Now()})
	}))
	defer server.Close()
	caCert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})

	mock, err := NewMockStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	newElector := func(id, addr string, store Storage) *S3Elector {
		elector, err := NewS3Elector(S3ElectorOptions{Storage: store, Config: &ElectorConfig{
			LockfilePath: "leader.json", ServerID: id, ServerAddr: addr, ServerTokenPath: writeTokenFile(t, "token-"+strings.TrimPrefix(id, "server-")),
			FrequentInterval: 20 * time.Millisecond, InfrequentInterval: 10 * time.Second, LeaderTimeout: 200 * time.Millisecond,
			PeerMode: true, PeerCACert: caCert,
		}})
		if err != nil {
			t.Fatal(err)
		}
		return elector
	}
	// The leader advertises the test server as its peer health endpoint
	leader := newElector("server-1", strings.TrimPrefix(server.URL, "https://"), mock)
	followerStore := &countingStorage{Storage: mock}
	follower := newElector("server-2", "localhost:8443", followerStore)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := leader.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = leader.Stop() }()
	if err := leader.WaitForLeadership(ctx); err != nil {
		t.Fatal(err)
	}
	if err := follower.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = follower.Stop() }()

	time.Sleep(300 * time.Millisecond)
	if gets := followerStore.gets.Load(); gets != 1 {
		t.Errorf("follower read storage %d times, want only its first read", gets)
	}
	if got := requests.Load(); got < 5 {
		t.Errorf("follower made %d peer checks in 300ms, want about 15 at FrequentInterval", got)
	}
}

// TestLeaseFencing checks that a leader that can't renew its record stops
// counting as leader, and runs OnLoseLeadership, as soon as its lease runs
// out, so the hook gets all of LeaderShutdownGrace before another server may
// take over. It must run OnAcquireLeadership again when it later takes back
// leadership.
func TestLeaseFencing(t *testing.T) {
	const leaderTimeout = 300 * time.Millisecond
	for _, failure := range []string{"failed renewals", "failed reads", "hung storage"} {
		t.Run(failure, func(t *testing.T) {
			acquired := make(chan struct{}, 2)
			lost := make(chan time.Time, 2)
			// Cycles run 150ms apart, so the regular cycle after the lease
			// runs out comes up to 150ms later. Neither IsLeader nor
			// OnLoseLeadership may wait for it.
			elector, store := newCountingElector(t, nil, ElectorConfig{
				FrequentInterval: 150 * time.Millisecond, LeaderTimeout: leaderTimeout,
				OnAcquireLeadership: func(context.Context) error { acquired <- struct{}{}; return nil },
				OnLoseLeadership:    func(context.Context) error { lost <- time.Now(); return nil },
			})
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := elector.Start(ctx); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = elector.Stop() }()
			<-acquired

			switch failure {
			case "failed renewals":
				store.failPuts.Store(true)
			case "failed reads":
				store.failGets.Store(true)
			case "hung storage":
				store.hang.Store(true)
			}

			// Let any write already under way finish. The lease then runs
			// out LeaderTimeout after the last successful write started.
			time.Sleep(20 * time.Millisecond)
			stepDownAt := time.Unix(0, store.lastPut.Load()).Add(leaderTimeout)
			for time.Now().Before(stepDownAt.Add(10 * time.Millisecond)) {
				time.Sleep(5 * time.Millisecond)
			}
			if elector.IsLeader() || elector.GetLeadershipStatus().IsLeader {
				t.Fatal("still counted as leader after the lease ran out")
			}
			select {
			case at := <-lost:
				if late := at.Sub(stepDownAt); late > 50*time.Millisecond {
					t.Fatalf("OnLoseLeadership ran %s after the lease ran out, want straight away", late)
				}
			case <-time.After(time.Second):
				t.Fatal("OnLoseLeadership didn't run after the lease ran out")
			}

			store.failPuts.Store(false)
			store.failGets.Store(false)
			store.hang.Store(false)
			select {
			case <-acquired:
			case <-time.After(time.Second):
				t.Fatal("OnAcquireLeadership didn't run when taking leadership back")
			}
			if !elector.IsLeader() {
				t.Fatal("should be leader again once storage recovers")
			}
		})
	}
}

// TestWaitForLeadership checks that:
//  1. WaitForLeadership waits until this instance is actually leader, even
//     if it led and lost leadership before the call.
//  2. All callers waiting at once are woken.
//  3. Calling Stop wakes anyone still waiting, with ErrStopped.
func TestWaitForLeadership(t *testing.T) {
	elector, store := newCountingElector(t, nil, ElectorConfig{
		FrequentInterval: 50 * time.Millisecond, LeaderTimeout: 200 * time.Millisecond,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := elector.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = elector.Stop() }()
	if err := elector.WaitForLeadership(ctx); err != nil {
		t.Fatal(err)
	}

	// Lose leadership with nobody waiting
	store.failPuts.Store(true)
	for elector.IsLeader() {
		time.Sleep(5 * time.Millisecond)
	}

	results := make(chan bool, 2)
	for range 2 {
		go func() {
			err := elector.WaitForLeadership(ctx)
			results <- err == nil && elector.IsLeader()
		}()
	}
	select {
	case <-results:
		t.Fatal("WaitForLeadership returned while not leader")
	case <-time.After(300 * time.Millisecond):
	}
	store.failPuts.Store(false)
	for range 2 {
		select {
		case ok := <-results:
			if !ok {
				t.Fatal("WaitForLeadership returned without leadership")
			}
		case <-ctx.Done():
			t.Fatal("a waiter never woke after leadership was regained")
		}
	}

	// A waiter that will never lead wakes with an error on Stop
	follower, _ := newCountingElector(t,
		&LeaderRecord{LeaderID: "server-2", LastUpdated: time.Now().Add(time.Hour)}, ElectorConfig{})
	if err := follower.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitErr := make(chan error, 1)
	go func() { waitErr <- follower.WaitForLeadership(ctx) }()
	time.Sleep(50 * time.Millisecond)
	_ = follower.Stop()
	select {
	case err := <-waitErr:
		if !errors.Is(err, ErrStopped) {
			t.Fatalf("WaitForLeadership returned %v after Stop, want ErrStopped", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Stop didn't wake a waiter")
	}
}

// TestStopLetsLoseHookFinish checks that Stop doesn't cancel an
// OnLoseLeadership hook that's already running, so cleanup (e.g. flushing
// object storage writes) can finish, and that Stop waits for it.
func TestStopLetsLoseHookFinish(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var hookCtxErr error
	elector, store := newCountingElector(t, nil, ElectorConfig{
		FrequentInterval: 20 * time.Millisecond, LeaderTimeout: 100 * time.Millisecond,
		OnLoseLeadership: func(ctx context.Context) error {
			close(entered)
			<-release
			hookCtxErr = ctx.Err()
			return nil
		},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := elector.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := elector.WaitForLeadership(ctx); err != nil {
		t.Fatal(err)
	}

	// Lose leadership in the election loop, then Stop while the hook runs
	store.failPuts.Store(true)
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("OnLoseLeadership never ran")
	}
	stopped := make(chan struct{})
	go func() {
		_ = elector.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
		t.Fatal("Stop returned while OnLoseLeadership was still running")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	<-stopped
	if hookCtxErr != nil {
		t.Fatalf("OnLoseLeadership context was cancelled: %v", hookCtxErr)
	}
}

// TestLeaderShutdownDeadline checks the deadline OnLoseLeadership gets:
// LeaderTimeout + LeaderShutdownGrace after the last successful renewal, both
// when renewals fail and on Stop, and none when another instance had already
// taken over.
func TestLeaderShutdownDeadline(t *testing.T) {
	const leaderTimeout, grace = 300 * time.Millisecond, 100 * time.Millisecond
	type result struct {
		deadline time.Time
		ok       bool
	}
	newElector := func(t *testing.T) (*S3Elector, *countingStorage, chan result) {
		results := make(chan result, 1)
		elector, store := newCountingElector(t, nil, ElectorConfig{
			FrequentInterval: 50 * time.Millisecond, LeaderTimeout: leaderTimeout, LeaderShutdownGrace: grace,
			OnLoseLeadership: func(ctx context.Context) error {
				deadline, ok := LeaderShutdownDeadline(ctx)
				results <- result{deadline, ok}
				return nil
			},
		})
		return elector, store, results
	}
	// The record's LastUpdated is taken just before the write starts
	checkDeadline := func(t *testing.T, store *countingStorage, got result) {
		t.Helper()
		want := time.Unix(0, store.lastPut.Load()).Add(leaderTimeout + grace)
		if !got.ok || got.deadline.After(want) || got.deadline.Before(want.Add(-20*time.Millisecond)) {
			t.Fatalf("got deadline %v (ok %v), want just before %v", got.deadline, got.ok, want)
		}
	}

	for _, how := range []string{"renewals fail", "stop"} {
		t.Run(how, func(t *testing.T) {
			elector, store, results := newElector(t)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := elector.Start(ctx); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = elector.Stop() }()
			if err := elector.WaitForLeadership(ctx); err != nil {
				t.Fatal(err)
			}
			if how == "stop" {
				_ = elector.Stop()
			} else {
				store.failPuts.Store(true)
			}
			select {
			case got := <-results:
				checkDeadline(t, store, got)
			case <-ctx.Done():
				t.Fatal("OnLoseLeadership never ran")
			}
		})
	}

	t.Run("already taken over", func(t *testing.T) {
		elector, store, results := newElector(t)
		elector.performElectionCycle(context.Background(), false)
		if !elector.IsLeader() {
			t.Fatal("should lead with no existing record")
		}
		_, etag, err := store.Get(context.Background(), "leader.json")
		if err != nil {
			t.Fatal(err)
		}
		data, err := json.Marshal(LeaderRecord{LeaderID: "server-2", LastUpdated: time.Now()})
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Storage.PutIfMatch(context.Background(), "leader.json", data, etag); err != nil {
			t.Fatal(err)
		}
		elector.performElectionCycle(context.Background(), false)
		if got := <-results; got.ok {
			t.Fatalf("got deadline %v after another instance took over, want none", got.deadline)
		}
	})
}

// TestResign checks that Resign gives up leadership straight away, runs
// OnLoseLeadership exactly once, marks the record resigned, and stops this
// instance claiming leadership again until every follower has had a chance
// to. Returning an error from OnAcquireLeadership must pause the same way.
func TestResign(t *testing.T) {
	// Without peer mode, followers check every InfrequentInterval, so the
	// pause is InfrequentInterval + FrequentInterval, 420ms, which is longer
	// than LeaderTimeout
	const leaderTimeout, infrequent = 300 * time.Millisecond, 400 * time.Millisecond
	run := func(t *testing.T, onAcquire func(e *S3Elector, call int) error) (*S3Elector, *countingStorage, *atomic.Int32, *atomic.Int32) {
		t.Helper()
		var acquired, lost atomic.Int32
		var elector *S3Elector
		var store *countingStorage
		elector, store = newCountingElector(t, nil, ElectorConfig{
			FrequentInterval: 20 * time.Millisecond, InfrequentInterval: infrequent, LeaderTimeout: leaderTimeout,
			OnAcquireLeadership: func(context.Context) error {
				return onAcquire(elector, int(acquired.Add(1)))
			},
			OnLoseLeadership: func(context.Context) error {
				lost.Add(1)
				// Another instance could take over a resigned record while
				// we're still cleaning up
				if record, err := storedRecord(store); err != nil || record.resigned() {
					t.Errorf("record resigned before OnLoseLeadership ran (error %v)", err)
				}
				return nil
			},
		})
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		t.Cleanup(cancel)
		if err := elector.Start(ctx); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = elector.Stop() })
		return elector, store, &acquired, &lost
	}
	waitFor := func(t *testing.T, what string, cond func() bool) {
		t.Helper()
		for deadline := time.Now().Add(2 * time.Second); !cond(); time.Sleep(5 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s", what)
			}
		}
	}
	recordResigned := func(t *testing.T, store *countingStorage) bool {
		t.Helper()
		data, _, err := store.Storage.Get(context.Background(), "leader.json")
		if err != nil {
			t.Fatal(err)
		}
		var record LeaderRecord
		if err := json.Unmarshal(data, &record); err != nil {
			t.Fatal(err)
		}
		return record.resigned()
	}
	// checkPaused checks that the instance stays out past LeaderTimeout,
	// then takes leadership back once nobody else has
	checkPaused := func(t *testing.T, elector *S3Elector, acquired *atomic.Int32, resignedAt time.Time) {
		t.Helper()
		for time.Since(resignedAt) < leaderTimeout+50*time.Millisecond {
			if acquired.Load() != 1 {
				t.Fatal("claimed leadership again while paused after resigning")
			}
			time.Sleep(10 * time.Millisecond)
		}
		waitFor(t, "leadership to be taken back after the pause", func() bool { return acquired.Load() == 2 && elector.IsLeader() })
	}

	t.Run("called by the application", func(t *testing.T) {
		elector, store, acquired, lost := run(t, func(*S3Elector, int) error { return nil })
		waitFor(t, "leadership", elector.IsLeader)
		resignedAt := time.Now()
		elector.Resign()
		if elector.IsLeader() {
			t.Fatal("still leader straight after Resign")
		}
		waitFor(t, "the record to be resigned", func() bool { return recordResigned(t, store) })
		if lost.Load() != 1 {
			t.Fatalf("OnLoseLeadership ran %d times, want 1", lost.Load())
		}
		checkPaused(t, elector, acquired, resignedAt)
	})

	t.Run("called from OnAcquireLeadership", func(t *testing.T) {
		var resignedAt atomic.Int64
		elector, store, _, lost := run(t, func(e *S3Elector, call int) error {
			if call == 1 {
				resignedAt.Store(time.Now().UnixNano())
				e.Resign()
			}
			return nil
		})
		waitFor(t, "the record to be resigned", func() bool { return resignedAt.Load() != 0 && recordResigned(t, store) })
		if elector.IsLeader() || lost.Load() != 1 {
			t.Fatalf("got IsLeader %v and %d OnLoseLeadership calls, want false and 1", elector.IsLeader(), lost.Load())
		}
	})

	t.Run("OnAcquireLeadership fails", func(t *testing.T) {
		var failedAt atomic.Int64
		elector, _, acquired, lost := run(t, func(_ *S3Elector, call int) error {
			if call == 1 {
				failedAt.Store(time.Now().UnixNano())
				return errors.New("bootstrap failed")
			}
			return nil
		})
		waitFor(t, "OnAcquireLeadership to fail", func() bool { return lost.Load() == 1 })
		checkPaused(t, elector, acquired, time.Unix(0, failedAt.Load()))
	})

	t.Run("called from OnAcquireLeadership, which then fails", func(t *testing.T) {
		elector, store, _, lost := run(t, func(e *S3Elector, call int) error {
			if call == 1 {
				e.Resign()
				return errors.New("bootstrap failed")
			}
			return nil
		})
		waitFor(t, "the record to be resigned", func() bool { return lost.Load() == 1 && recordResigned(t, store) })
		if elector.IsLeader() || lost.Load() != 1 {
			t.Fatalf("got IsLeader %v and %d OnLoseLeadership calls, want false and 1", elector.IsLeader(), lost.Load())
		}
	})

	t.Run("pause covers a follower check", func(t *testing.T) {
		cfg := ElectorConfig{FrequentInterval: 5 * time.Second, InfrequentInterval: 30 * time.Second, LeaderTimeout: 15 * time.Second}
		if got := resignPause(&cfg); got != 35*time.Second {
			t.Errorf("pause without peer mode = %s, want 35s", got)
		}
		cfg.PeerMode = true
		if got := resignPause(&cfg); got != 15*time.Second {
			t.Errorf("pause in peer mode = %s, want LeaderTimeout, 15s", got)
		}
	})

	t.Run("Stop before the loop finishes resigning", func(t *testing.T) {
		stopped := make(chan struct{})
		elector, _, _, lost := run(t, func(e *S3Elector, call int) error {
			if call == 1 {
				e.Resign()
				go func() { _ = e.Stop(); close(stopped) }()
				// Make sure the loop exits without finishing the resign, so
				// Stop has to run the hook Resign owes
				for {
					e.mu.RLock()
					stopping := e.stopDone != nil
					e.mu.RUnlock()
					if stopping {
						break
					}
					time.Sleep(time.Millisecond)
				}
				<-e.resignRequested
			}
			return nil
		})
		<-stopped
		if elector.IsLeader() || lost.Load() != 1 {
			t.Fatalf("got IsLeader %v and %d OnLoseLeadership calls, want false and 1", elector.IsLeader(), lost.Load())
		}
	})
}

// lateAckStorage commits writes straight away, then acknowledges them late
type lateAckStorage struct {
	Storage
	delay time.Duration
}

func (s *lateAckStorage) PutIfMatch(ctx context.Context, key string, data []byte, etag string) error {
	err := s.Storage.PutIfMatch(ctx, key, data, etag)
	time.Sleep(s.delay)
	return err
}

// TestLateClaimAcknowledgement checks that a claim acknowledged after its
// lease ran out doesn't lead, as another instance may already have taken
// over, and that the next claim acknowledged in time does.
func TestLateClaimAcknowledgement(t *testing.T) {
	mock, err := NewMockStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	store := &lateAckStorage{Storage: mock, delay: 150 * time.Millisecond}
	acquired := 0
	elector, err := NewS3Elector(S3ElectorOptions{Storage: store, Config: &ElectorConfig{
		LockfilePath: "leader.json", ServerID: "server-1",
		FrequentInterval: 20 * time.Millisecond, LeaderTimeout: 100 * time.Millisecond,
		OnAcquireLeadership: func(context.Context) error { acquired++; return nil },
	}})
	if err != nil {
		t.Fatal(err)
	}
	elector.performElectionCycle(context.Background(), false)
	if elector.IsLeader() || acquired != 0 {
		t.Fatalf("led after a late acknowledgement: IsLeader %v, %d acquire hook calls", elector.IsLeader(), acquired)
	}
	store.delay = 0
	elector.performElectionCycle(context.Background(), false)
	if !elector.IsLeader() || acquired != 1 {
		t.Fatalf("should lead once a claim is acknowledged in time: IsLeader %v, %d acquire hook calls", elector.IsLeader(), acquired)
	}
}

// TestStartDuringStop checks that Start fails while Stop is still shutting
// down, that a second Stop waits for the same shutdown, and that Start works
// once it has finished.
func TestStartDuringStop(t *testing.T) {
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	elector, store := newCountingElector(t, nil, ElectorConfig{
		FrequentInterval: 20 * time.Millisecond, LeaderTimeout: 200 * time.Millisecond,
		OnLoseLeadership: func(context.Context) error {
			entered <- struct{}{}
			<-release
			return nil
		},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := elector.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := elector.WaitForLeadership(ctx); err != nil {
		t.Fatal(err)
	}

	stopped := make(chan struct{}, 2)
	go func() { _ = elector.Stop(); stopped <- struct{}{} }()
	<-entered
	go func() { _ = elector.Stop(); stopped <- struct{}{} }()
	if err := elector.Start(ctx); err == nil {
		t.Fatal("Start succeeded while Stop was still shutting down")
	}
	select {
	case <-stopped:
		t.Fatal("Stop returned while OnLoseLeadership was still running")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	<-stopped
	<-stopped
	if record, err := storedRecord(store); err != nil || !record.resigned() {
		t.Fatalf("record not resigned after Stop: %+v (error %v)", record, err)
	}

	if err := elector.Start(ctx); err != nil {
		t.Fatalf("Start after Stop finished: %v", err)
	}
	defer func() { _ = elector.Stop() }()
	if err := elector.WaitForLeadership(ctx); err != nil {
		t.Fatal(err)
	}
}

// TestStartContextCancel checks that cancelling Start's ctx shuts down just
// as Stop does: OnLoseLeadership runs, the record is resigned, and Start
// can be called again.
func TestStartContextCancel(t *testing.T) {
	var lost atomic.Int32
	elector, store := newCountingElector(t, nil, ElectorConfig{
		FrequentInterval: 20 * time.Millisecond, LeaderTimeout: 200 * time.Millisecond,
		OnLoseLeadership: func(context.Context) error { lost.Add(1); return nil },
	})
	runCtx, cancelRun := context.WithCancel(context.Background())
	if err := elector.Start(runCtx); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := elector.WaitForLeadership(ctx); err != nil {
		t.Fatal(err)
	}
	cancelRun()
	for {
		elector.mu.RLock()
		started := elector.started
		elector.mu.RUnlock()
		if !started {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("cancelling Start's ctx never shut the elector down")
		}
		time.Sleep(time.Millisecond)
	}
	if record, err := storedRecord(store); err != nil || !record.resigned() || lost.Load() != 1 || elector.IsLeader() {
		t.Fatalf("got record %+v (error %v), %d OnLoseLeadership calls, IsLeader %v; want resigned, 1, false",
			record, err, lost.Load(), elector.IsLeader())
	}
	if err := elector.Start(ctx); err != nil {
		t.Fatalf("Start after its ctx was cancelled: %v", err)
	}
	_ = elector.Stop()
}

// TestConfigOwnership checks that the elector keeps its own copy of the
// config, and that losing leadership runs the OnLoseLeadership hook it
// became leader with, even after UpdateConfig removes it.
func TestConfigOwnership(t *testing.T) {
	var lost atomic.Int32
	cfg := &ElectorConfig{
		LockfilePath: "leader.json", ServerID: "server-1",
		FrequentInterval: 20 * time.Millisecond, LeaderTimeout: 200 * time.Millisecond,
		OnLoseLeadership: func(context.Context) error { lost.Add(1); return nil },
	}
	elector, err := NewS3Elector(S3ElectorOptions{Storage: NewMock(), Config: cfg})
	if err != nil {
		t.Fatal(err)
	}
	cfg.LockfilePath = "changed.json"
	if got := elector.GetConfig().LockfilePath; got != "leader.json" {
		t.Fatalf("changing the caller's config changed the elector's lockfile path to %q", got)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := elector.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := elector.WaitForLeadership(ctx); err != nil {
		t.Fatal(err)
	}
	newConfig := elector.GetConfig()
	newConfig.OnLoseLeadership = nil
	if err := elector.UpdateConfig(*newConfig); err != nil {
		t.Fatal(err)
	}
	_ = elector.Stop()
	if lost.Load() != 1 {
		t.Fatalf("OnLoseLeadership ran %d times after UpdateConfig removed it, want 1", lost.Load())
	}
}

// TestHealthServerStart checks that Start reports a port that's in use, and
// that the server can be stopped and started again.
func TestHealthServerStart(t *testing.T) {
	busy := httptest.NewTLSServer(http.NotFoundHandler())
	defer busy.Close()
	elector, _ := newCountingElector(t, nil, ElectorConfig{})
	newServer := func(addr string) *HealthServer {
		hs, err := NewHealthServer(HealthServerConfig{BindAddress: addr, Certificate: busy.TLS.Certificates[0], Elector: elector})
		if err != nil {
			t.Fatal(err)
		}
		return hs
	}
	if err := newServer(busy.Listener.Addr().String()).Start(context.Background()); err == nil {
		t.Fatal("Start succeeded on a port that's in use")
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	_ = listener.Close()
	hs := newServer(addr)
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}}
	for i := range 2 {
		if err := hs.Start(context.Background()); err != nil {
			t.Fatalf("start %d: %v", i+1, err)
		}
		resp, err := client.Get("https://" + addr + "/health/leadership")
		if err != nil {
			t.Fatalf("start %d: server not serving: %v", i+1, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("start %d: got status %d from a server that isn't leading, want 404", i+1, resp.StatusCode)
		}
		if err := hs.Stop(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
}
