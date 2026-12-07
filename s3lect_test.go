// S3lect <https://s3lect.dev>
// Copyright The Podplane Authors
// SPDX-License-Identifier: Apache-2.0

package s3lect

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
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
// the OnLoseLeadership hook cancels its context: storage calls get a fresh
// timeout, but we still never overwrite a record owned by another server.
func TestResignationAfterHookCancellation(t *testing.T) {
	const interval = 2 * time.Second
	for _, scenario := range []string{"owned", "different owner", "concurrent takeover"} {
		t.Run(scenario, func(t *testing.T) {
			store, err := NewMockStorage(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			const key = "leader.json"
			record := LeaderRecord{LeaderID: "server-1", LastUpdated: time.Now().UTC()}
			if scenario == "different owner" {
				record.LeaderID = "server-2"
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
					FrequentInterval: interval,
					OnLoseLeadership: func(ctx context.Context) error {
						if ctx != hookCtx {
							t.Fatal("hook context changed")
						}
						cancel()
						hookReturned = true
						hookFinished = time.Now()
						return ctx.Err()
					},
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			elector.resignLeadership(hookCtx, true)
			if storageCtx == nil {
				t.Fatal("resignation never read the leader record")
			}
			if !errors.Is(storageCtx.Err(), context.Canceled) {
				t.Fatal("storage context not canceled after resignation")
			}
			wantPuts := 1
			if scenario == "different owner" {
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
			} else if result.LeaderID != "server-2" || !result.LastUpdated.Equal(record.LastUpdated) {
				t.Fatalf("another owner's record was changed: %+v", result)
			}
		})
	}
}

// TestResignedAtTakeover checks that a record marked with resignedAt is taken
// over straight away, even when its lastUpdated is still recent.
func TestResignedAtTakeover(t *testing.T) {
	for _, resigned := range []bool{false, true} {
		t.Run(fmt.Sprintf("resigned=%v", resigned), func(t *testing.T) {
			store, err := NewMockStorage(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			const key = "leader.json"
			now := time.Now()
			record := LeaderRecord{LeaderID: "server-2", LastUpdated: now}
			if resigned {
				record.ResignedAt = &now
			}
			data, err := json.Marshal(record)
			if err != nil {
				t.Fatal(err)
			}
			if err := store.PutIfMatch(context.Background(), key, data, ""); err != nil {
				t.Fatal(err)
			}
			elector, err := NewS3Elector(S3ElectorOptions{
				Storage: store,
				Config:  &ElectorConfig{LockfilePath: key, ServerID: "server-1", ServerAddr: "localhost:8443"},
			})
			if err != nil {
				t.Fatal(err)
			}
			elector.performElectionCycle(context.Background())
			if elector.IsLeader() != resigned {
				t.Fatalf("got IsLeader %v, want %v", elector.IsLeader(), resigned)
			}
		})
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
// the acquire hook returns, and the record ends up resigned.
func TestStopDuringAcquireHook(t *testing.T) {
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
				return nil
			},
			OnLoseLeadership: func(context.Context) error {
				events = append(events, "lose")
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
	select {
	case isLeader := <-elector.leadershipChan:
		if isLeader {
			t.Error("last leadership notification was true, want false")
		}
	default:
		t.Error("Stop didn't send a leadership notification")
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
			LockfilePath:     "test-locks/failover-group.json",
			ServerID:         "instance-2",
			ServerAddr:       "test-instance-2:8443",
			FrequentInterval: 100 * time.Millisecond,
			LeaderTimeout:    300 * time.Millisecond,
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
