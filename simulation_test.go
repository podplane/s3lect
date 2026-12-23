// S3lect <https://s3lect.dev>
// Copyright The Podplane Authors
// SPDX-License-Identifier: Apache-2.0

package s3lect

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/podplane/adapters/coordination"
)

// simStorage is an in-memory Store with the faults real object storage
// has: slow calls, failed calls, writes acknowledged late, writes that commit
// but report an error, and writes that commit after the caller gave up.
type simStorage struct {
	coordination.Store // unused: only Get and Put are called
	mu                 sync.Mutex
	rng                *rand.Rand
	data               []byte
	version            int
}

// delay returns a random call latency: usually short, occasionally longer
// than LeaderTimeout.
func (s *simStorage) delay() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.rng.IntN(40) == 0 {
		return time.Duration(s.rng.IntN(500)) * time.Millisecond
	}
	return time.Duration(s.rng.IntN(20)) * time.Millisecond
}

// chance returns true with probability 1/n.
func (s *simStorage) chance(n int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.rng.IntN(n) == 0
}

// sleepCtx simulates a delay that ends early if the caller cancels.
func sleepCtx(ctx context.Context, d time.Duration) error {
	select {
	case <-time.After(d):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Get simulates read failures and delays on both sides of the read.
func (s *simStorage) Get(ctx context.Context, key string) (coordination.Record, error) {
	if err := sleepCtx(ctx, s.delay()); err != nil {
		return coordination.Record{}, err
	}
	if s.chance(20) {
		return coordination.Record{}, errors.New("injected read failure")
	}
	s.mu.Lock()
	data, version := s.data, coordination.Version(fmt.Sprint(s.version))
	s.mu.Unlock()
	// The record may change while the response is on its way
	if err := sleepCtx(ctx, s.delay()); err != nil {
		return coordination.Record{}, err
	}
	if data == nil {
		return coordination.Record{}, coordination.ErrNotFound
	}
	return coordination.Record{Key: key, Value: data, Version: version}, nil
}

// Put simulates failures before or after a commit, even if the caller times out.
func (s *simStorage) Put(ctx context.Context, key string, data []byte, options ...coordination.PutOption) (coordination.RecordInfo, error) {
	opts := coordination.NewPutOptions(options...)
	if s.chance(20) {
		_ = sleepCtx(ctx, s.delay())
		return coordination.RecordInfo{}, errors.New("injected write failure")
	}
	// The write commits after a delay, even if the caller gives up first
	type result struct {
		version coordination.Version
		err     error
	}
	committed := make(chan result, 1)
	go func() {
		time.Sleep(s.delay())
		s.mu.Lock()
		defer s.mu.Unlock()
		if (opts.IfNotExist && s.data != nil) || (opts.IfMatch != "" && opts.IfMatch != coordination.Version(fmt.Sprint(s.version))) {
			committed <- result{err: coordination.ErrPreconditionFailed}
			return
		}
		s.data, s.version = data, s.version+1
		committed <- result{version: coordination.Version(fmt.Sprint(s.version))}
	}()
	var res result
	select {
	case res = <-committed:
	case <-ctx.Done():
		return coordination.RecordInfo{}, ctx.Err()
	}
	if res.err == nil && s.chance(20) {
		return coordination.RecordInfo{}, errors.New("injected failure after commit")
	}
	if err := sleepCtx(ctx, s.delay()); err != nil {
		return coordination.RecordInfo{}, err
	}
	return coordination.RecordInfo{Key: key, Version: res.version}, res.err
}

// TestSimulatedElection runs three electors against storage with injected
// faults and clock skew, stopping, restarting and resigning them at random,
// and checks the safety properties: leader-only work (from the start of
// OnAcquireLeadership to the end of OnLoseLeadership) never overlaps,
// IsLeader is never true on two electors at once, every term is higher than
// the last, and every OnAcquireLeadership is followed by one
// OnLoseLeadership. Clock skew stays within the README's bounds, and hooks
// finish within LeaderShutdownGrace.
func TestSimulatedElection(t *testing.T) {
	for seed := range uint64(50) {
		runSynctest(t, fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			simulateElection(t, seed)
		})
	}
}

// simulateElection checks leadership and hook ordering for one sequence of faults.
func simulateElection(t *testing.T, seed uint64) {
	const (
		frequent = 100 * time.Millisecond
		timeout  = 300 * time.Millisecond
		grace    = 60 * time.Millisecond
		maxSkew  = 40 * time.Millisecond
		runFor   = 60 * time.Second
		count    = 3
	)
	rng := rand.New(rand.NewPCG(seed, 0))
	var rngMu sync.Mutex
	randDuration := func(max time.Duration) time.Duration {
		rngMu.Lock()
		defer rngMu.Unlock()
		return time.Duration(rng.Int64N(int64(max)))
	}
	randInt := func(n int) int {
		rngMu.Lock()
		defer rngMu.Unlock()
		return rng.IntN(n)
	}
	store := &simStorage{rng: rand.New(rand.NewPCG(seed, 1))}

	var mu sync.Mutex
	working := -1 // the elector doing leader-only work, if any
	var lastTerm uint64
	acquisitions := 0
	electors := make([]*Elector, count)
	for i := range electors {
		cfg := &Config{
			LockfileKey: "leader.json", ServerID: fmt.Sprintf("server-%d", i),
			StoreTimeout:     40 * time.Millisecond,
			FrequentInterval: frequent, InfrequentInterval: 2 * frequent, LeaderTimeout: timeout, LeaderShutdownGrace: grace,
			OnAcquireLeadership: func(ctx context.Context) error {
				term, _ := LeaderTerm(ctx)
				mu.Lock()
				if working != -1 {
					t.Errorf("server-%d started leading in term %d while server-%d was still working", i, term, working)
				}
				if term <= lastTerm {
					t.Errorf("server-%d led in term %d after term %d", i, term, lastTerm)
				}
				working, lastTerm = i, term
				acquisitions++
				mu.Unlock()
				_ = sleepCtx(ctx, randDuration(30*time.Millisecond))
				if randInt(10) == 0 {
					return errors.New("injected acquire failure")
				}
				return nil
			},
			OnLoseLeadership: func(ctx context.Context) error {
				time.Sleep(randDuration(grace))
				mu.Lock()
				if working != i {
					t.Errorf("server-%d ran OnLoseLeadership without leading", i)
				}
				working = -1
				mu.Unlock()
				return nil
			},
		}
		elector, err := New(Options{Store: store, Config: cfg, Logger: slog.New(slog.DiscardHandler)})
		if err != nil {
			t.Fatal(err)
		}
		elector.skew = randDuration(maxSkew)
		electors[i] = elector
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	running := make([]bool, count)
	for i, elector := range electors {
		if err := elector.Start(ctx); err != nil {
			t.Fatal(err)
		}
		running[i] = true
	}
	// Sample IsLeader every millisecond
	sampled := make(chan struct{})
	go func() {
		defer close(sampled)
		for ctx.Err() == nil {
			leaders := 0
			for _, elector := range electors {
				if elector.IsLeader() {
					leaders++
				}
			}
			if leaders > 1 {
				t.Errorf("%d electors report IsLeader at once", leaders)
			}
			time.Sleep(time.Millisecond)
		}
	}()

	for end := time.Now().Add(runFor); time.Now().Before(end); {
		time.Sleep(randDuration(400 * time.Millisecond))
		i := randInt(count)
		switch {
		case !running[i]:
			if err := electors[i].Start(ctx); err != nil {
				t.Fatal(err)
			}
			running[i] = true
		case randInt(3) == 0:
			electors[i].Resign()
		case randInt(2) == 0:
			// Shutting down right after resigning races the loop's resign
			electors[i].Resign()
			time.Sleep(randDuration(5 * time.Millisecond))
			_ = electors[i].Stop()
			running[i] = false
		default:
			_ = electors[i].Stop()
			running[i] = false
		}
	}
	for _, elector := range electors {
		_ = elector.Stop()
	}
	cancel()
	<-sampled
	// Let writes that committed after their caller gave up finish
	time.Sleep(time.Second)

	if working != -1 {
		t.Errorf("server-%d never ran OnLoseLeadership", working)
	}
	if acquisitions < 10 {
		t.Errorf("only %d leadership terms in %s, want regular failover", acquisitions, runFor)
	}
}
