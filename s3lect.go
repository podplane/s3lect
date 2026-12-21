// S3lect <https://s3lect.dev>
// Copyright The Podplane Authors
// SPDX-License-Identifier: Apache-2.0

package s3lect

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// ErrStopped is returned by WaitForLeadership when Stop is called while it
// waits.
var ErrStopped = errors.New("elector stopped")

// S3Elector implements leader election using S3 as the coordination mechanism
type S3Elector struct {
	config  *ElectorConfig
	storage Storage
	logger  *slog.Logger

	mu       sync.RWMutex
	isLeader bool
	// leaseExpires is when we stop counting as leader, even if storage calls
	// are failing or hanging: LeaderTimeout after our last successful write.
	leaseExpires time.Time
	// shutdownDeadline is when our LeaderShutdownGrace ends, after which other
	// servers may take over
	shutdownDeadline  time.Time
	currentLeaderID   string
	currentLeaderAddr string
	// currentLeaderToken is the leader's token from the last storage read,
	// which a peer health check must match
	currentLeaderToken string
	// currentLeaderTerm is the leader's term from the last read or write
	currentLeaderTerm uint64
	lastLeaderSeen    time.Time
	lastElectionTime  time.Time
	lastCheckTime     time.Time
	consecutiveFails  int
	// noClaimUntil stops us claiming leadership for a while after we resign,
	// so other instances get the first chance to take over
	noClaimUntil time.Time
	// resignOwesHook says Resign stepped down and OnLoseLeadership hasn't
	// run yet. Whoever clears it under e.mu runs the hook.
	resignOwesHook bool
	successor      string // Preferred successor for the pending resignation.
	// onLose is the OnLoseLeadership hook from the config that made us
	// leader, so cleanup matches the work OnAcquireLeadership started even
	// if UpdateConfig replaces the hooks
	onLose func(ctx context.Context) error
	// term is the term we became leader with, for the hooks' contexts
	term uint64
	// skew is added to the wall-clock times we write to records and compare
	// with them, to simulate clock skew in tests. Leases use the local
	// monotonic clock, so skew doesn't affect them.
	skew time.Duration
	// token identifies this instance in the records it writes, so a record
	// with our ServerID but another token isn't counted as ours
	token string
	// started stays true until shutdown has finished, so Start can't overlap
	// it
	started    bool
	cancelLoop context.CancelFunc
	// stopDone is set once shutdown begins, by Stop or by Start's ctx
	// ending, and closed when it finishes
	stopDone chan struct{}
	// stopOwesHook says shutdown stepped down from leadership and still owes
	// an OnLoseLeadership call
	stopOwesHook bool
	// electionCycleDone is closed and replaced after every election cycle,
	// and when Stop finishes, to wake everyone waiting on one
	electionCycleDone chan struct{}
	// configChanged wakes the election loop so it reschedules with the
	// intervals from UpdateConfig.
	configChanged chan struct{}
	// resignRequested wakes the election loop to finish a Resign
	resignRequested chan struct{}
	wake            chan struct{}
	// renewalRecord is used only by the election loop. Its ETag lets us
	// renew conditionally without reading the record back first.
	renewalRecord *LeaderRecord
	// Only the election loop uses takeoverAt to bring the next poll forward.
	takeoverAt time.Time
}

// LeaderRecord represents the leader information stored in S3
type LeaderRecord struct {
	LeaderID   string `json:"leaderID,omitempty"`
	LeaderAddr string `json:"leaderAddr,omitempty"`
	// LeaderToken identifies the instance that wrote the record, in case
	// two instances are given the same LeaderID by mistake
	LeaderToken string `json:"leaderToken,omitempty"`
	// Term goes up by one each time an instance claims the record, and
	// stays the same while it renews it, so writes from an older leader can
	// be rejected (see LeaderTerm)
	Term        uint64               `json:"term,omitempty"`
	LastUpdated time.Time            `json:"lastUpdated"`
	ResignedAt  *time.Time           `json:"resignedAt,omitempty"`
	Successor   string               `json:"successor,omitempty"`
	Metadata    LeaderRecordMetadata `json:"-"`
}

// resigned reports whether the leader in this record has resigned. Versions
// before v1.1.0 mark resignation only by zeroing LastUpdated.
func (r *LeaderRecord) resigned() bool {
	return r.ResignedAt != nil || r.LastUpdated.IsZero()
}

// LeaderRecordMetadata represents the S3 metadata of the LeaderRecord file
type LeaderRecordMetadata struct {
	ETag string
}

// S3ElectorOptions contains options for creating a new S3Elector
type S3ElectorOptions struct {
	Config  *ElectorConfig
	Storage Storage
	Logger  *slog.Logger
}

// NewS3Elector creates a new S3-based leader elector
func NewS3Elector(opts S3ElectorOptions) (*S3Elector, error) {
	if opts.Config == nil {
		return nil, fmt.Errorf("config is required")
	}
	if opts.Storage == nil {
		return nil, fmt.Errorf("storage is required")
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}

	// Keep our own copy, so later changes to the caller's config can't
	// bypass validation or the lock; UpdateConfig makes changes
	cfg := *opts.Config
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("config validation failed: %w", err)
	}

	token, err := loadServerToken(cfg.ServerTokenPath)
	if err != nil {
		return nil, fmt.Errorf("failed to load server token: %w", err)
	}

	return &S3Elector{
		config:            &cfg,
		token:             token,
		storage:           opts.Storage,
		logger:            opts.Logger,
		electionCycleDone: make(chan struct{}),
		configChanged:     make(chan struct{}, 1),
		resignRequested:   make(chan struct{}, 1),
		wake:              make(chan struct{}, 1),
	}, nil
}

// Start begins the leader election process. It returns an error if the
// elector is running or still stopping. Cancelling ctx shuts the elector
// down as Stop does, stepping down once any running election check returns.
func (e *S3Elector) Start(ctx context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.started {
		return fmt.Errorf("elector already started, or still stopping")
	}

	e.started = true
	e.logger.Info("Starting leader election", "lockfilePath", e.config.LockfilePath, "serverID", e.config.ServerID, "serverAddr", e.config.ServerAddr)

	// Start the election loop. Shutdown cancels its context, which also
	// cancels any storage call or hook that's running at the time.
	ctx, e.cancelLoop = context.WithCancel(ctx)
	go func() {
		e.electionLoop(ctx)
		e.shutdown()
	}()

	return nil
}

// Stop stops the leader election process and waits for shutdown to finish.
// Calls made while it's already stopping wait for the same shutdown.
func (e *S3Elector) Stop() error {
	e.mu.Lock()
	if !e.started {
		e.mu.Unlock()
		return nil
	}
	done := e.beginShutdown()
	e.mu.Unlock()
	<-done
	return nil
}

// beginShutdown steps down from leadership straight away, so callers stop
// doing leader-only work, and cancels the election loop, unless shutdown has
// already begun. Cancelling under the lock means a running cycle either set
// isLeader before this point, or will see the cancellation and won't. It
// returns a channel that's closed once shutdown finishes. The caller must
// hold e.mu.
func (e *S3Elector) beginShutdown() chan struct{} {
	if e.stopDone == nil {
		e.logger.Info("Stopping leader election", "lockfilePath", e.config.LockfilePath)
		e.stopDone = make(chan struct{})
		e.stopOwesHook = e.isLeader || e.resignOwesHook
		e.isLeader = false
		e.resignOwesHook = false
		e.cancelLoop()
	}
	return e.stopDone
}

// shutdown runs once the election loop has exited, whether Stop or Start's
// ctx ended it. Waiting for the loop means no cycle can claim our resigned
// record again, or still be running OnAcquireLeadership when we call
// OnLoseLeadership. We don't hold the lock while resigning, so IsLeader and
// other readers aren't blocked.
func (e *S3Elector) shutdown() {
	e.mu.Lock()
	e.beginShutdown()
	owesHook := e.stopOwesHook
	e.stopOwesHook = false
	e.mu.Unlock()

	e.resignLeadership(context.Background(), owesHook)

	// Wake Stop callers, and anyone waiting for leadership, so they see
	// we've stopped
	e.mu.Lock()
	e.started = false
	close(e.stopDone)
	e.stopDone = nil
	close(e.electionCycleDone)
	e.electionCycleDone = make(chan struct{})
	e.mu.Unlock()
}

// Resign gives up leadership, if this instance holds it, and stays a
// candidate. IsLeader returns false straight away. The election loop then
// runs OnLoseLeadership and marks the record resigned, so another instance
// can take over without waiting for the timeout. This instance won't claim
// leadership again until every follower has had a chance to: at least
// LeaderTimeout, and one follower check interval plus FrequentInterval.
// Resign doesn't wait for any of this, so it's safe to call from a hook.
func (e *S3Elector) Resign() {
	e.ResignTo("")
}

// ResignTo gives nodeID FrequentInterval plus HandoverGrace to claim the lock
// before other servers can compete. An empty nodeID is equivalent to Resign.
func (e *S3Elector) ResignTo(nodeID string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.isLeader {
		return
	}
	e.logger.Info("Resigning leadership", "lockfilePath", e.config.LockfilePath)
	e.isLeader = false
	e.resignOwesHook = true
	e.successor = nodeID
	e.noClaimUntil = time.Now().Add(resignPause(e.config))
	select {
	case e.resignRequested <- struct{}{}:
	default:
	}
}

// Wake requests an immediate election cycle. Call it on the preferred successor
// when it receives the handover notification so it checks storage without
// waiting for the next poll or contacting the old leader.
// Wake returns immediately. Concurrent requests may coalesce.
func (e *S3Elector) Wake() {
	select {
	case e.wake <- struct{}{}:
	default:
	}
}

// resignPause is how long an instance that resigned waits before claiming
// leadership again: long enough for every follower to check the lockfile at
// least once (every FrequentInterval in peer mode, InfrequentInterval
// otherwise) and claim it, and at least LeaderTimeout.
func resignPause(cfg *ElectorConfig) time.Duration {
	check := cfg.InfrequentInterval
	if cfg.PeerMode {
		check = cfg.FrequentInterval
	}
	return max(cfg.LeaderTimeout, check+cfg.FrequentInterval)
}

// finishResign runs OnLoseLeadership, if Resign still owes it, and marks our
// record resigned. It runs in the election loop, between cycles.
func (e *S3Elector) finishResign(ctx context.Context) {
	e.mu.Lock()
	owesHook := e.resignOwesHook
	e.resignOwesHook = false
	e.mu.Unlock()
	// If Stop took over the hook, it resigns the record once the hook has
	// run. Resigning it here first would let another instance take over
	// before cleanup.
	if !owesHook {
		return
	}
	e.resignLeadership(context.WithoutCancel(ctx), true)

	// Count the pause from when the record was resigned, as a slow election
	// cycle may have delayed this since Resign was called
	e.mu.Lock()
	e.noClaimUntil = time.Now().Add(resignPause(e.config))
	e.mu.Unlock()
}

// IsLeader returns true if this instance is currently the leader
func (e *S3Elector) IsLeader() bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.holdsLease()
}

// HoldsTerm reports whether this instance's lease is still valid for term.
func (e *S3Elector) HoldsTerm(term uint64) bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return term != 0 && e.term == term && e.holdsLease()
}

// holdsLease reports whether we're leader and our lease hasn't run out. The
// caller must hold e.mu.
func (e *S3Elector) holdsLease() bool {
	return e.isLeader && time.Now().Before(e.leaseExpires)
}

// WaitForLeadership blocks until this instance becomes leader. It returns
// ctx's error if ctx is done first, or ErrStopped if Stop is called while it
// waits.
func (e *S3Elector) WaitForLeadership(ctx context.Context) error {
	for {
		e.mu.RLock()
		leader := e.holdsLease()
		cycleDone := e.electionCycleDone
		e.mu.RUnlock()
		if leader {
			return nil
		}

		// Leadership only starts at the end of an election cycle
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-cycleDone:
		}

		e.mu.RLock()
		started := e.started
		e.mu.RUnlock()
		if !started {
			return ErrStopped
		}
	}
}

// WaitForNextElection blocks until an election cycle completes after the given timestamp
// If the timestamp is zero/empty, blocks until the first-ever election cycle completes
// Returns the leadership status after the election completes
func (e *S3Elector) WaitForNextElection(ctx context.Context, since time.Time) (*LeadershipStatus, error) {
	// Get current state
	e.mu.RLock()
	lastCheck := e.lastCheckTime
	cycleDone := e.electionCycleDone
	e.mu.RUnlock()

	// If we've already checked after 'since', return immediately
	// Note: time.Time{}.After(since) is false unless since is negative, so we check IsZero explicitly for the "wait for first" case
	if !lastCheck.IsZero() && lastCheck.After(since) {
		return e.GetLeadershipStatus(), nil
	}

	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-cycleDone:
			e.mu.RLock()
			lastCheck = e.lastCheckTime
			cycleDone = e.electionCycleDone
			e.mu.RUnlock()

			if !lastCheck.IsZero() && lastCheck.After(since) {
				return e.GetLeadershipStatus(), nil
			}
		}
	}
}

// LeaderID returns the current leader's identity
func (e *S3Elector) LeaderID() string {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.currentLeaderID
}

// GetLeadershipStatus returns detailed leadership status
func (e *S3Elector) GetLeadershipStatus() *LeadershipStatus {
	e.mu.RLock()
	defer e.mu.RUnlock()

	status := &LeadershipStatus{
		IsLeader:         e.holdsLease(),
		LeaderID:         e.currentLeaderID,
		LeaderAddr:       e.currentLeaderAddr,
		LeaderToken:      e.currentLeaderToken,
		Term:             e.currentLeaderTerm,
		LeaderLastSeen:   e.lastLeaderSeen,
		LockfilePath:     e.config.LockfilePath,
		ServerID:         e.config.ServerID,
		LastElectionTime: e.lastElectionTime,
		ConsecutiveFails: e.consecutiveFails,
	}
	if status.IsLeader {
		status.LeaseExpiresAt = e.leaseExpires
	}
	return status
}

// electionLoop runs the main leader election loop
func (e *S3Elector) electionLoop(ctx context.Context) {
	// Run the first cycle straight away, in frequent mode
	timer := time.NewTimer(0)
	defer timer.Stop()
	stable := false
	var lastCycle time.Time

	for {
		select {
		case <-ctx.Done():
			e.logger.Info("Election loop stopped")
			return
		case <-e.configChanged:
			// Reschedule below with the new intervals
		case <-e.resignRequested:
			e.finishResign(ctx)
		case <-e.wake:
			lastCycle = time.Now()
			stable = e.performElectionCycle(ctx, false)
		case <-timer.C:
			lastCycle = time.Now()
			stable = e.performElectionCycle(ctx, stable)
		}

		// Count the interval from when the last cycle started, so slow storage
		// calls don't stretch it. An overdue cycle runs straight away. In peer
		// mode stable cycles don't read storage, so waiting longer would only
		// slow failover.
		cfg := e.currentConfig()
		interval := cfg.FrequentInterval
		if stable && !cfg.PeerMode {
			interval = cfg.InfrequentInterval
		}
		next := lastCycle.Add(interval)
		if !e.takeoverAt.IsZero() && e.takeoverAt.Before(next) {
			next = e.takeoverAt
		}
		// A leader whose renewals are failing must step down, and run
		// OnLoseLeadership, as soon as its lease runs out. Leaving it to the
		// next regular cycle would use up the time the hook has to finish.
		e.mu.RLock()
		if e.isLeader && e.leaseExpires.Before(next) {
			next = e.leaseExpires
		}
		e.mu.RUnlock()
		timer.Reset(time.Until(next))
	}
}

// currentConfig returns the config in use. UpdateConfig and EnablePeerMode
// replace e.config instead of changing it, so callers can read the result
// without holding the lock.
func (e *S3Elector) currentConfig() *ElectorConfig {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.config
}

// performElectionCycle performs one cycle of the election algorithm. stable
// says whether the last cycle found another server leading, which lets a
// peer-mode follower ask that leader instead of reading storage. It returns
// whether this cycle found that, so the next one can ask the leader in peer
// mode, or otherwise wait InfrequentInterval.
// Leaders always return false: they must renew their record every
// FrequentInterval, before LeaderTimeout runs out.
func (e *S3Elector) performElectionCycle(ctx context.Context, stable bool) bool {
	e.takeoverAt = time.Time{}
	defer func() {
		e.mu.Lock()
		e.lastCheckTime = time.Now()
		// Signal waiting routines
		close(e.electionCycleDone)
		e.electionCycleDone = make(chan struct{})
		e.mu.Unlock()
	}()

	e.mu.RLock()
	// Let the loop finish a pending Resign first. A cycle could hold up
	// OnLoseLeadership past the time another instance may take over.
	if e.resignOwesHook {
		e.mu.RUnlock()
		e.finishResign(ctx)
		return false
	}
	cfg := e.config
	isLeader := e.isLeader
	leaseExpires := e.leaseExpires
	cachedLeaderAddr := e.currentLeaderAddr
	cachedLeaderToken := e.currentLeaderToken
	e.mu.RUnlock()
	lockKey := cfg.LockfilePath

	// Give up on a leader's storage calls once its lease runs out, so a hung
	// call can't keep us from stepping down. Other instances give up
	// after LeaderTimeout, so a hung call can't stop them
	// taking over, and a claim acknowledged later than that couldn't lead
	// anyway.
	storageDeadline := time.Now().Add(cfg.LeaderTimeout)
	if isLeader {
		if !time.Now().Before(leaseExpires) {
			e.stepDownIfLeaseExpired(ctx)
			return false
		}
		storageDeadline = leaseExpires
	}
	storageCtx, cancel := context.WithDeadline(ctx, storageDeadline)
	defer cancel()

	e.logger.Debug("Performing election cycle", "lockKey", lockKey, "isLeader", isLeader, "stable", stable)

	var leaderRecord *LeaderRecord
	var err error
	peerFailed := false

	// Only a successful write supplies the next ETag. After any failure
	// or leadership change, read storage again to resolve ambiguous commits.
	cached := e.renewalRecord
	e.renewalRecord = nil
	if isLeader && cached != nil {
		leaderRecord = cached
	} else if stable && !isLeader && cfg.PeerMode && cachedLeaderAddr != "" {
		// Try peer health check using cached leader address
		peerRecord, peerErr := e.tryPeerHealthCheck(ctx, cfg, cachedLeaderAddr)
		// The address may now belong to another instance, even a leader of
		// another election, so only trust the leader we found in storage
		if peerErr == nil && peerRecord.LeaderToken != cachedLeaderToken {
			peerErr = fmt.Errorf("peer at %s isn't the leader in storage", cachedLeaderAddr)
		}
		if peerErr == nil {
			// Peer check succeeded, use peer data (no S3 read needed!)
			leaderRecord = peerRecord
			e.logger.Debug("Used peer health check", "leaderAddress", cachedLeaderAddr)
		} else {
			// Peer check failed, fall back to S3
			e.logger.Debug("Peer health check failed, falling back to S3", "error", peerErr)
			peerFailed = true
			leaderRecord, err = e.readLeaderRecord(storageCtx, lockKey)
		}
	} else {
		// Leaders, transitions, non-peer mode, or no cached address - use S3
		leaderRecord, err = e.readLeaderRecord(storageCtx, lockKey)
	}

	if err != nil {
		e.logger.Warn("Failed to read leader record", "error", err)
		e.incrementFailureCount()
		e.stepDownIfLeaseExpired(ctx)
		return false
	}

	now := time.Now().Add(e.skew)
	var leaderActive, ownRecord bool

	// Update cached leader information
	if leaderRecord != nil {
		e.mu.Lock()
		e.currentLeaderID = leaderRecord.LeaderID
		e.currentLeaderAddr = leaderRecord.LeaderAddr
		e.currentLeaderToken = leaderRecord.LeaderToken
		e.currentLeaderTerm = leaderRecord.Term
		e.lastLeaderSeen = leaderRecord.LastUpdated
		e.mu.Unlock()

		timeSinceUpdate := now.Sub(leaderRecord.LastUpdated)
		leaderActive = !leaderRecord.resigned() && timeSinceUpdate < cfg.LeaderTimeout
		ownRecord = e.isOwn(leaderRecord, cfg)

		// If we're leader and our record is still active, renew it. If the
		// record is ours but we aren't leader (after a restart with the same
		// token, or after our lease ran out), claim it below so the acquire
		// hook runs.
		if isLeader && ownRecord && leaderActive {
			written, err := e.updateLeaderRecord(storageCtx, cfg, leaderRecord.Metadata.ETag, leaderRecord.Term)
			if err != nil {
				e.logger.Error("Failed to update leader record", "error", err)
				e.incrementFailureCount()
				if errors.Is(err, ErrStoragePrecondition) {
					// The record changed. Step down even if our local lease hasn't expired.
					e.mu.Lock()
					wasLeader := e.isLeader
					e.isLeader = false
					e.mu.Unlock()
					if wasLeader {
						e.runOnLoseLeadership(ctx, false)
					}
				} else {
					e.stepDownIfLeaseExpired(ctx)
				}
				return false
			}

			e.mu.Lock()
			// Even a successful write can't revive an expired local lease.
			if !e.holdsLease() {
				e.mu.Unlock()
				e.stepDownIfLeaseExpired(ctx)
				return false
			}
			e.setLease(cfg, written)
			e.consecutiveFails = 0
			e.mu.Unlock()
			return false
		}

		// If the leader is still active but not us, we're a follower
		if leaderActive && !ownRecord {
			var shouldCallHook bool
			if leaderRecord.LeaderID == cfg.ServerID {
				e.logger.Error("Another instance is leading with our server ID", "serverID", cfg.ServerID)
			}

			e.mu.Lock()
			if e.isLeader {
				e.isLeader = false
				shouldCallHook = true
			}
			e.consecutiveFails = 0
			e.mu.Unlock()

			if shouldCallHook {
				e.logger.Info("Lost leadership", "currentLeader", leaderRecord.LeaderID)

				// Another server already holds the record, so there's no
				// shutdown deadline left to give the hook
				e.runOnLoseLeadership(ctx, false)
			}
			// A failed peer check may mean the leader is going away, so read
			// storage every FrequentInterval until a read finds it again.
			return !peerFailed
		}

		if !leaderActive {
			e.logger.Info("Leader appears inactive", "leaderID", leaderRecord.LeaderID, "timeSinceUpdate", timeSinceUpdate)
		}

		if leaderRecord.ResignedAt != nil && leaderRecord.Successor != "" && leaderRecord.Successor != cfg.ServerID {
			deadline := leaderRecord.ResignedAt.Add(cfg.FrequentInterval).Add(cfg.HandoverGrace)
			if now.Before(deadline) {
				e.takeoverAt = deadline.Add(-e.skew)
				return false
			}
		}

		// A leader that times out without resigning stops leading at
		// LeaderTimeout, then has LeaderShutdownGrace to shut down its
		// leader-only work. Wait that long, plus FrequentInterval for clock
		// skew, before claiming its record.
		wait := cfg.LeaderTimeout + cfg.LeaderShutdownGrace + cfg.FrequentInterval
		if !isLeader && !ownRecord && !leaderRecord.resigned() && timeSinceUpdate < wait {
			e.takeoverAt = leaderRecord.LastUpdated.Add(wait - e.skew)
			e.mu.Lock()
			e.consecutiveFails = 0
			e.mu.Unlock()
			return false
		}
	}

	// Never switch terms while still leading, even if a slow read returned
	// an expired record. A new claim needs a fresh acquire hook.
	if isLeader {
		e.stepDownIfLeaseExpired(ctx)
		return false
	}

	// Don't claim leadership again straight after resigning
	e.mu.RLock()
	paused := time.Now().Before(e.noClaimUntil)
	e.mu.RUnlock()
	if paused {
		return false
	}

	// Step 3: No active leader, attempt to become leader
	// Each claim starts a new term. If two instances race to claim the same
	// record, the conditional write lets only one of them have it.
	term := uint64(1)
	if leaderRecord != nil {
		term = leaderRecord.Term + 1
	}
	written, err := e.attemptLeadership(storageCtx, cfg, leaderRecord, term)
	if err != nil {
		e.logger.Warn("Failed to acquire leadership", "error", err)
		e.incrementFailureCount()
		return false
	}

	// Successfully claimed the record.
	e.mu.Lock()
	e.setLease(cfg, written)
	// Don't start leading if Stop has started or the acknowledgement
	// came after our lease ran out.
	becameLeader := ctx.Err() == nil && time.Now().Before(e.leaseExpires)
	if becameLeader {
		e.isLeader = true
		e.lastElectionTime = now
		e.onLose = cfg.OnLoseLeadership
		e.term = term
	}
	e.currentLeaderID = cfg.ServerID
	e.currentLeaderAddr = cfg.ServerAddr
	e.currentLeaderToken = e.token
	e.currentLeaderTerm = term
	e.lastLeaderSeen = now
	e.consecutiveFails = 0
	e.mu.Unlock()

	if becameLeader {
		e.logger.Info("Acquired leadership", "lockfilePath", cfg.LockfilePath)

		// Call OnAcquireLeadership hook
		if cfg.OnAcquireLeadership != nil {
			if err := cfg.OnAcquireLeadership(context.WithValue(ctx, leaderTermKey{}, term)); err != nil {
				e.logger.Error("OnAcquireLeadership hook failed, resigning leadership", "error", err)

				// Resign leadership immediately, as Resign does. If Stop or
				// Resign has already stepped down, they run OnLoseLeadership
				// and then resign the record themselves. Resigning it here
				// first would let another instance take over before cleanup.
				e.mu.Lock()
				wasLeader := e.isLeader
				e.isLeader = false
				e.lastElectionTime = time.Time{}
				e.noClaimUntil = time.Now().Add(resignPause(cfg))
				e.mu.Unlock()
				if !wasLeader {
					return false
				}

				// Clean up and mark the record resigned so others can take over
				e.resignLeadership(context.WithoutCancel(ctx), true)
				return false
			}
		}
	}
	return false
}

// readLeaderRecord reads the current leader record from storage
func (e *S3Elector) readLeaderRecord(ctx context.Context, key string) (*LeaderRecord, error) {
	// read
	data, etag, err := e.storage.Get(ctx, key)
	if errors.Is(err, ErrStorageNotFound) {
		return nil, nil // No leader record exists yet
	} else if err != nil {
		return nil, fmt.Errorf("failed to read leader record: %w", err)
	}

	// unmarshal
	var record LeaderRecord
	if err := json.Unmarshal(data, &record); err != nil {
		return nil, fmt.Errorf("failed to unmarshal leader record: %w", err)
	}
	record.Metadata.ETag = etag

	return &record, nil
}

// updateLeaderRecord updates the leader record in storage using conditional
// write, with the given term. It returns when the write started, which
// leases are timed from.
func (e *S3Elector) updateLeaderRecord(ctx context.Context, cfg *ElectorConfig, etag string, term uint64) (time.Time, error) {
	started := time.Now()
	record := &LeaderRecord{
		LeaderID:    cfg.ServerID,
		LeaderAddr:  cfg.ServerAddr,
		LeaderToken: e.token,
		Term:        term,
		LastUpdated: started.Add(e.skew),
	}

	data, err := json.Marshal(record)
	if err != nil {
		return time.Time{}, fmt.Errorf("failed to marshal leader record: %w", err)
	}

	record.Metadata.ETag, err = putIfMatch(ctx, e.storage, cfg.LockfilePath, data, etag)
	if err != nil {
		return time.Time{}, err
	}
	if record.Metadata.ETag != "" {
		e.renewalRecord = record
	}
	return started, nil
}

// setLease records when our lease runs out after a successful write at
// written: we stop leading LeaderTimeout after it, and must have shut down
// leader-only work LeaderShutdownGrace later. The caller must hold e.mu.
func (e *S3Elector) setLease(cfg *ElectorConfig, written time.Time) {
	e.leaseExpires = written.Add(cfg.LeaderTimeout)
	e.shutdownDeadline = e.leaseExpires.Add(cfg.LeaderShutdownGrace)
}

// shutdownDeadlineKey is the context key for LeaderShutdownDeadline.
type shutdownDeadlineKey struct{}

// LeaderShutdownDeadline returns when another instance may take over, for an
// OnLoseLeadership hook to decide what to do with work that isn't finished by
// then, such as abandoning a flush. s3lect never cancels the hook's context.
// ok is false when another instance had already taken over before the hook
// ran.
func LeaderShutdownDeadline(ctx context.Context) (deadline time.Time, ok bool) {
	deadline, ok = ctx.Value(shutdownDeadlineKey{}).(time.Time)
	return deadline, ok
}

// leaderTermKey is the context key for LeaderTerm.
type leaderTermKey struct{}

// LeaderTerm returns the term this instance led in, from the context of an
// OnAcquireLeadership or OnLoseLeadership hook. Terms only go up, so leader-
// only work can pass the term with each write, and the resource it writes to
// can reject writes with a lower term than it has already seen. That stops a
// leader that was paused, and replaced, from overwriting its successor.
func LeaderTerm(ctx context.Context) (term uint64, ok bool) {
	term, ok = ctx.Value(leaderTermKey{}).(uint64)
	return term, ok
}

// attemptLeadership attempts to acquire leadership with the given term,
// through conditional writes
func (e *S3Elector) attemptLeadership(ctx context.Context, cfg *ElectorConfig, currentRecord *LeaderRecord, term uint64) (time.Time, error) {
	// Get the ETag from current record if it exists, empty string if not
	etag := ""
	if currentRecord != nil {
		etag = currentRecord.Metadata.ETag
	} else if !cfg.SkipStorageCheck {
		// Make sure storage can stop two instances creating it at once
		if err := CheckStorage(ctx, e.storage, cfg.LockfilePath); err != nil {
			return time.Time{}, fmt.Errorf("storage check failed: %w", err)
		}
	}

	// Create new leader record with conditional write
	return e.updateLeaderRecord(ctx, cfg, etag, term)
}

// isOwn reports whether this instance wrote record. Records from another
// instance with the same ServerID, or from versions without tokens, aren't.
func (e *S3Elector) isOwn(record *LeaderRecord, cfg *ElectorConfig) bool {
	return record.LeaderID == cfg.ServerID && record.LeaderToken == e.token
}

// loadServerToken reads the server token from path. If path is empty, or
// the file doesn't exist yet, it generates a random token, and writes it to
// path when set. A token kept in a file lets a restarted instance reclaim its
// own lockfile/record straight away.
func loadServerToken(path string) (string, error) {
	if path != "" {
		data, err := os.ReadFile(path)
		if token := strings.TrimSpace(string(data)); err == nil && token != "" {
			return token, nil
		} else if err != nil && !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
	}
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	token := hex.EncodeToString(b)
	if path != "" {
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			return "", err
		}
		if err := os.WriteFile(path, []byte(token+"\n"), 0o600); err != nil {
			return "", err
		}
	}
	return token, nil
}

// resignLeadership attempts to resign from leadership
// wasLeader says whether this server was leader, and so still owes an
// OnLoseLeadership call. The record is checked either way, as an election
// cycle may have claimed it just as Stop began, without becoming leader.
func (e *S3Elector) resignLeadership(ctx context.Context, wasLeader bool) {
	e.mu.Lock()
	cfg := e.config
	successor := e.successor
	e.successor = ""
	e.mu.Unlock()
	lockKey := cfg.LockfilePath

	// Call OnLoseLeadership hook first
	if wasLeader {
		e.runOnLoseLeadership(ctx, true)
	}

	// The hook may have used up (or canceled) the caller's context, so give the
	// read and write below a fresh timeout of one election interval. This is
	// still safe: we only write if we're still the leader, and the ETag check
	// stops us overwriting a new leader who took over in the meantime.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.FrequentInterval)
	defer cancel()

	// Read current record to get ETag
	record, err := e.readLeaderRecord(ctx, lockKey)
	if err != nil {
		e.logger.Warn("Failed to read leader record during resignation", "error", err)
		return
	}

	// Only resign a record this instance wrote that isn't already resigned
	if record == nil || !e.isOwn(record, cfg) || record.resigned() {
		if wasLeader {
			e.logger.Warn("Failed to resign from leadership - no longer the current leader")
		}
		return
	}

	// Mark as resigned. Versions before v1.1.0 don't know about ResignedAt,
	// so they wait for LeaderTimeout instead, as if this leader had stopped
	// responding.
	resignedAt := time.Now().Add(e.skew)
	record.ResignedAt = &resignedAt
	record.Successor = successor
	data, err := json.Marshal(record)
	if err != nil {
		e.logger.Warn("Failed to marshal resignation record", "error", err)
		return
	}
	if _, err := putIfMatch(ctx, e.storage, lockKey, data, record.Metadata.ETag); err != nil {
		e.logger.Warn("Failed to update leader record during resignation", "error", err)
	} else {
		e.logger.Info("Successfully resigned from leadership")
		if successor != "" && cfg.OnResigned != nil {
			cfg.OnResigned(successor)
		}
	}
}

// stepDownIfLeaseExpired stops us counting as leader once our lease has run
// out without a renewal, and runs OnLoseLeadership. Another server may
// already have taken over. If Stop has already stepped down, it calls the
// hook itself.
func (e *S3Elector) stepDownIfLeaseExpired(ctx context.Context) {
	e.mu.Lock()
	expired := e.isLeader && !time.Now().Before(e.leaseExpires)
	if expired {
		e.isLeader = false
	}
	e.mu.Unlock()
	if !expired {
		return
	}

	e.logger.Warn("Lost leadership: lease expired without a successful renewal")
	e.runOnLoseLeadership(ctx, true)
}

// runOnLoseLeadership runs the OnLoseLeadership hook from the config we
// became leader with, if set, with a context that Stop doesn't cancel, so the
// shutdown, such as flushing writes, can finish. withDeadline adds
// LeaderShutdownDeadline to the context.
func (e *S3Elector) runOnLoseLeadership(ctx context.Context, withDeadline bool) {
	e.mu.RLock()
	onLose := e.onLose
	deadline := e.shutdownDeadline
	term := e.term
	e.mu.RUnlock()
	if onLose == nil {
		return
	}
	ctx = context.WithValue(context.WithoutCancel(ctx), leaderTermKey{}, term)
	if withDeadline {
		ctx = context.WithValue(ctx, shutdownDeadlineKey{}, deadline)
	}
	if err := onLose(ctx); err != nil {
		e.logger.Warn("OnLoseLeadership hook failed", "error", err)
	}
}

// incrementFailureCount increments the consecutive failure count
func (e *S3Elector) incrementFailureCount() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.consecutiveFails++
}

// EnablePeerMode enables peer mode with the provided CA certificate
func (e *S3Elector) EnablePeerMode(caCert []byte) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.config.ServerAddr == "" {
		return fmt.Errorf("server address is required in peer mode")
	}

	// Replace the config instead of changing it, as a running cycle may be
	// reading it without the lock
	cfg := *e.config
	cfg.PeerMode = true
	cfg.PeerCACert = caCert
	e.config = &cfg
	e.logger.Info("Peer mode enabled for cost optimization")
	return nil
}

// UpdateConfig allows dynamic reconfiguration of the elector. New intervals
// take effect straight away. LockfilePath and ServerID can't change once the
// elector has started. Losing the current leadership still runs the
// OnLoseLeadership hook we became leader with.
func (e *S3Elector) UpdateConfig(newConfig ElectorConfig) error {
	if err := newConfig.Validate(); err != nil {
		return fmt.Errorf("config validation failed: %w", err)
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	if e.started && (newConfig.LockfilePath != e.config.LockfilePath || newConfig.ServerID != e.config.ServerID) {
		return fmt.Errorf("lockfile path and server ID can't change while the elector is running")
	}

	e.config = &newConfig
	e.logger.Info("Configuration updated", "lockfilePath", newConfig.LockfilePath, "serverID", newConfig.ServerID)

	// Wake the election loop so it reschedules with the new intervals
	select {
	case e.configChanged <- struct{}{}:
	default:
	}
	return nil
}

// GetConfig returns the current configuration
func (e *S3Elector) GetConfig() *ElectorConfig {
	e.mu.RLock()
	defer e.mu.RUnlock()

	// Return a copy to prevent external modification
	configCopy := *e.config
	return &configCopy
}

// tryPeerHealthCheck attempts to check leader health via peer communication
func (e *S3Elector) tryPeerHealthCheck(ctx context.Context, cfg *ElectorConfig, leaderAddress string) (*LeaderRecord, error) {
	if !cfg.PeerMode || leaderAddress == "" {
		return nil, fmt.Errorf("peer mode not enabled or no leader address")
	}

	return e.retryOperation(ctx, func() (*LeaderRecord, error) {
		return e.performPeerHealthCheck(ctx, cfg, leaderAddress)
	})
}

// performPeerHealthCheck makes an HTTPS request to the leader health endpoint
func (e *S3Elector) performPeerHealthCheck(ctx context.Context, cfg *ElectorConfig, leaderAddress string) (*LeaderRecord, error) {
	// Create HTTP client with CA certificate validation if available
	client := &http.Client{
		Timeout: cfg.PeerTimeout,
	}

	if cfg.PeerCACert != nil {
		// Create CA certificate pool
		caCertPool := x509.NewCertPool()
		if !caCertPool.AppendCertsFromPEM(cfg.PeerCACert) {
			return nil, fmt.Errorf("failed to parse CA certificate")
		}

		// Configure TLS with CA verification
		client.Transport = &http.Transport{
			TLSClientConfig: &tls.Config{
				RootCAs:    caCertPool,
				MinVersion: tls.VersionTLS12,
			},
		}
	}

	// Construct URL (assume HTTPS)
	url := fmt.Sprintf("https://%s%s", leaderAddress, cfg.PeerHealthPath)

	// Create request with context
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	// Make the request
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	// Check status code
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("leader returned status %d", resp.StatusCode)
	}

	// Read and parse response
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read response: %w", err)
	}

	var leaderRecord LeaderRecord
	if err := json.Unmarshal(body, &leaderRecord); err != nil {
		return nil, fmt.Errorf("failed to parse response: %w", err)
	}

	return &leaderRecord, nil
}

// retryOperation performs an operation with retry logic (immediate, 100ms delay, 1s delay)
func (e *S3Elector) retryOperation(ctx context.Context, operation func() (*LeaderRecord, error)) (*LeaderRecord, error) {
	result, err := operation()
	for _, delay := range []time.Duration{100 * time.Millisecond, time.Second} {
		if err == nil {
			return result, nil
		}
		select {
		case <-time.After(delay):
			result, err = operation()
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return result, err
}
