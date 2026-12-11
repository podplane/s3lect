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

// S3Elector implements leader election using S3 as the coordination mechanism
type S3Elector struct {
	config  *ElectorConfig
	storage Storage
	logger  *slog.Logger

	mu       sync.RWMutex
	isLeader bool
	// leaseExpires is when other servers may take over, LeaderTimeout after
	// our last successful write. We stop counting as leader at that point,
	// even if storage calls are failing or hanging.
	leaseExpires      time.Time
	currentLeaderID   string
	currentLeaderAddr string
	lastLeaderSeen    time.Time
	lastElectionTime  time.Time
	lastCheckTime     time.Time
	consecutiveFails  int
	// token identifies this instance in the records it writes, so a record
	// with our ServerID but another token isn't counted as ours
	token             string
	started           bool
	cancelLoop        context.CancelFunc
	loopDone          chan struct{}
	leadershipChan    chan bool
	electionCycleDone chan struct{}
	// configChanged wakes the election loop so it reschedules with the
	// intervals from UpdateConfig.
	configChanged chan struct{}
}

// LeaderRecord represents the leader information stored in S3
type LeaderRecord struct {
	LeaderID   string `json:"leaderID,omitempty"`
	LeaderAddr string `json:"leaderAddr,omitempty"`
	// LeaderToken identifies the instance that wrote the record, in case
	// two instances are given the same LeaderID by mistake
	LeaderToken string               `json:"leaderToken,omitempty"`
	LastUpdated time.Time            `json:"lastUpdated"`
	ResignedAt  *time.Time           `json:"resignedAt,omitempty"`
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

	if err := opts.Config.Validate(); err != nil {
		return nil, fmt.Errorf("config validation failed: %w", err)
	}

	token, err := loadServerToken(opts.Config.ServerTokenPath)
	if err != nil {
		return nil, fmt.Errorf("failed to load server token: %w", err)
	}

	return &S3Elector{
		config:            opts.Config,
		token:             token,
		storage:           opts.Storage,
		logger:            opts.Logger,
		leadershipChan:    make(chan bool, 1),
		electionCycleDone: make(chan struct{}),
		configChanged:     make(chan struct{}, 1),
	}, nil
}

// Start begins the leader election process
func (e *S3Elector) Start(ctx context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.started {
		return fmt.Errorf("elector already started")
	}

	e.started = true
	e.logger.Info("Starting leader election", "lockfilePath", e.config.LockfilePath, "serverID", e.config.ServerID, "serverAddr", e.config.ServerAddr)

	// Start the election loop. Stop cancels its context, which also cancels
	// any storage call or hook that's running at the time.
	ctx, e.cancelLoop = context.WithCancel(ctx)
	loopDone := make(chan struct{})
	e.loopDone = loopDone
	go func() {
		defer close(loopDone)
		e.electionLoop(ctx)
	}()

	return nil
}

// Stop stops the leader election process
func (e *S3Elector) Stop() error {
	e.mu.Lock()
	if !e.started {
		e.mu.Unlock()
		return nil
	}

	e.logger.Info("Stopping leader election", "lockfilePath", e.config.LockfilePath)
	e.started = false
	// Stop counting as leader straight away, so callers stop doing leader-only
	// work. Cancelling under the lock means a running cycle either set
	// isLeader before this point, or will see the cancellation and won't.
	wasLeader := e.isLeader
	e.isLeader = false
	e.cancelLoop()
	loopDone := e.loopDone
	e.mu.Unlock()

	if wasLeader {
		e.notifyLeadershipChange(false)
	}

	// Wait for any cycle that's already running to finish. Otherwise it could
	// see our resigned record as an inactive leader and claim it again, or
	// still be running OnAcquireLeadership when we call OnLoseLeadership.
	// The cancellation above should make this quick. We don't hold the lock
	// while waiting or resigning, so IsLeader and other readers aren't blocked.
	<-loopDone

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	e.resignLeadership(ctx, wasLeader)

	return nil
}

// IsLeader returns true if this instance is currently the leader
func (e *S3Elector) IsLeader() bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.holdsLease()
}

// holdsLease reports whether we're leader and our lease hasn't run out. The
// caller must hold e.mu.
func (e *S3Elector) holdsLease() bool {
	return e.isLeader && time.Now().Before(e.leaseExpires)
}

// WaitForLeadership blocks until this instance becomes leader
func (e *S3Elector) WaitForLeadership(ctx context.Context) error {
	if e.IsLeader() {
		return nil
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case isLeader := <-e.leadershipChan:
		if isLeader {
			return nil
		}
		return fmt.Errorf("lost leadership while waiting")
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

	return &LeadershipStatus{
		IsLeader:         e.holdsLease(),
		LeaderID:         e.currentLeaderID,
		LeaderAddr:       e.currentLeaderAddr,
		LeaderLastSeen:   e.lastLeaderSeen,
		LockfilePath:     e.config.LockfilePath,
		ServerID:         e.config.ServerID,
		LastElectionTime: e.lastElectionTime,
		ConsecutiveFails: e.consecutiveFails,
	}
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
		// A leader whose renewals are failing must step down, and run
		// OnLoseLeadership, as soon as its lease runs out. Followers wait an
		// extra FrequentInterval past that before taking over, so leaving it
		// to the next regular cycle would use up their whole margin.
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
	defer func() {
		e.mu.Lock()
		e.lastCheckTime = time.Now()
		// Signal waiting routines
		if e.electionCycleDone != nil {
			close(e.electionCycleDone)
			e.electionCycleDone = make(chan struct{})
		}
		e.mu.Unlock()
	}()

	e.mu.RLock()
	cfg := e.config
	isLeader := e.isLeader
	leaseExpires := e.leaseExpires
	cachedLeaderAddr := e.currentLeaderAddr
	e.mu.RUnlock()
	lockKey := cfg.LockfilePath

	// Give up on a leader's storage calls once its lease runs out, so a hung
	// call can't keep us from stepping down. If the lease has already run
	// out, the read below fails straight away and we step down.
	storageCtx := ctx
	if isLeader {
		var cancel context.CancelFunc
		storageCtx, cancel = context.WithDeadline(ctx, leaseExpires)
		defer cancel()
	}

	e.logger.Debug("Performing election cycle", "lockKey", lockKey, "isLeader", isLeader, "stable", stable)

	var leaderRecord *LeaderRecord
	var err error
	peerFailed := false

	// Stable followers in peer mode ask the leader instead of reading S3
	if stable && !isLeader && cfg.PeerMode && cachedLeaderAddr != "" {
		// Try peer health check using cached leader address
		peerRecord, peerErr := e.tryPeerHealthCheck(ctx, cfg, cachedLeaderAddr)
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
		e.stepDownIfLeaseExpired(ctx, cfg)
		return false
	}

	now := time.Now()
	var leaderActive, ownRecord bool

	// Update cached leader information
	if leaderRecord != nil {
		e.mu.Lock()
		e.currentLeaderID = leaderRecord.LeaderID
		e.currentLeaderAddr = leaderRecord.LeaderAddr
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
			expires, err := e.updateLeaderRecord(storageCtx, cfg, leaderRecord.Metadata.ETag)
			if err != nil {
				e.logger.Error("Failed to update leader record", "error", err)
				e.incrementFailureCount()
				e.stepDownIfLeaseExpired(ctx, cfg)
				return false
			}

			e.mu.Lock()
			e.leaseExpires = expires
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

				// Call OnLoseLeadership hook (outside lock)
				if cfg.OnLoseLeadership != nil {
					if err := cfg.OnLoseLeadership(ctx); err != nil {
						e.logger.Warn("OnLoseLeadership hook failed", "error", err)
					}
				}

				e.notifyLeadershipChange(false)
			}
			// A failed peer check may mean the leader is going away, so read
			// storage every FrequentInterval until a read finds it again.
			return !peerFailed
		}

		if !leaderActive {
			e.logger.Info("Leader appears inactive", "leaderID", leaderRecord.LeaderID, "timeSinceUpdate", timeSinceUpdate)
		}

		// A leader that times out without resigning may not know it yet: it
		// steps down at its first check after its lease runs out, up to
		// FrequentInterval later. Wait that long before claiming its record,
		// so it has stopped by the time we lead.
		if !isLeader && !ownRecord && !leaderRecord.resigned() && timeSinceUpdate < cfg.LeaderTimeout+cfg.FrequentInterval {
			e.mu.Lock()
			e.consecutiveFails = 0
			e.mu.Unlock()
			return false
		}
	}

	// Step 3: No active leader, attempt to become leader
	expires, err := e.attemptLeadership(storageCtx, cfg, leaderRecord)
	if err != nil {
		e.logger.Warn("Failed to acquire leadership", "error", err)
		e.incrementFailureCount()

		// If we thought we were leader but failed to update, we're no longer
		// leader. Check under the lock, as Stop may have already stepped down
		// and will call the hook itself.
		e.mu.Lock()
		wasLeader := e.isLeader
		e.isLeader = false
		e.mu.Unlock()
		if wasLeader {
			e.logger.Info("Lost leadership due to update failure")

			// Call OnLoseLeadership hook
			if cfg.OnLoseLeadership != nil {
				if err := cfg.OnLoseLeadership(ctx); err != nil {
					e.logger.Warn("OnLoseLeadership hook failed", "error", err)
				}
			}

			e.notifyLeadershipChange(false)
		}
		return false
	}

	// Successfully became/remained leader
	e.mu.Lock()
	// As above, don't take leadership if Stop has started.
	becameLeader := !e.isLeader && ctx.Err() == nil
	if becameLeader {
		e.isLeader = true
		e.lastElectionTime = now
	}
	e.leaseExpires = expires
	e.currentLeaderID = cfg.ServerID
	e.currentLeaderAddr = cfg.ServerAddr
	e.lastLeaderSeen = now
	e.consecutiveFails = 0
	e.mu.Unlock()

	if becameLeader {
		e.logger.Info("Acquired leadership", "lockfilePath", cfg.LockfilePath)

		// Call OnAcquireLeadership hook
		if cfg.OnAcquireLeadership != nil {
			if err := cfg.OnAcquireLeadership(ctx); err != nil {
				e.logger.Error("OnAcquireLeadership hook failed, resigning leadership", "error", err)

				// Resign leadership immediately. If Stop has already stepped
				// down, it calls OnLoseLeadership itself.
				e.mu.Lock()
				wasLeader := e.isLeader
				e.isLeader = false
				e.lastElectionTime = time.Time{}
				e.mu.Unlock()

				// Clean up and mark the record resigned so others can take over
				e.resignLeadership(ctx, wasLeader)
				return false
			}
		}

		// Skip the notification if Stop stepped down while the hook ran, so
		// it doesn't arrive after Stop's "false".
		e.mu.Lock()
		if e.isLeader {
			e.notifyLeadershipChange(true)
		}
		e.mu.Unlock()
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
// write. It returns when our lease expires: other servers count the record as
// active for LeaderTimeout after the LastUpdated time we write.
func (e *S3Elector) updateLeaderRecord(ctx context.Context, cfg *ElectorConfig, etag string) (time.Time, error) {
	record := &LeaderRecord{
		LeaderID:    cfg.ServerID,
		LeaderAddr:  cfg.ServerAddr,
		LeaderToken: e.token,
		LastUpdated: time.Now(),
	}

	data, err := json.Marshal(record)
	if err != nil {
		return time.Time{}, fmt.Errorf("failed to marshal leader record: %w", err)
	}

	if err := e.storage.PutIfMatch(ctx, cfg.LockfilePath, data, etag); err != nil {
		return time.Time{}, err
	}
	return record.LastUpdated.Add(cfg.LeaderTimeout), nil
}

// attemptLeadership attempts to acquire leadership through conditional writes
func (e *S3Elector) attemptLeadership(ctx context.Context, cfg *ElectorConfig, currentRecord *LeaderRecord) (time.Time, error) {
	// Get the ETag from current record if it exists, empty string if not
	etag := ""
	if currentRecord != nil {
		etag = currentRecord.Metadata.ETag
	}

	// Create new leader record with conditional write
	return e.updateLeaderRecord(ctx, cfg, etag)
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
	cfg := e.currentConfig()
	lockKey := cfg.LockfilePath

	// Call OnLoseLeadership hook first
	if wasLeader && cfg.OnLoseLeadership != nil {
		if err := cfg.OnLoseLeadership(ctx); err != nil {
			e.logger.Warn("OnLoseLeadership hook failed during resignation", "error", err)
		}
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
	resignedAt := time.Now()
	record.ResignedAt = &resignedAt
	data, err := json.Marshal(record)
	if err != nil {
		e.logger.Warn("Failed to marshal resignation record", "error", err)
		return
	}
	if err := e.storage.PutIfMatch(ctx, lockKey, data, record.Metadata.ETag); err != nil {
		e.logger.Warn("Failed to update leader record during resignation", "error", err)
	} else {
		e.logger.Info("Successfully resigned from leadership")
	}
}

// stepDownIfLeaseExpired stops us counting as leader once our lease has run
// out without a renewal, and runs OnLoseLeadership. Another server may
// already have taken over. If Stop has already stepped down, it calls the
// hook itself.
func (e *S3Elector) stepDownIfLeaseExpired(ctx context.Context, cfg *ElectorConfig) {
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
	if cfg.OnLoseLeadership != nil {
		if err := cfg.OnLoseLeadership(ctx); err != nil {
			e.logger.Warn("OnLoseLeadership hook failed", "error", err)
		}
	}
	e.notifyLeadershipChange(false)
}

// incrementFailureCount increments the consecutive failure count
func (e *S3Elector) incrementFailureCount() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.consecutiveFails++
}

// notifyLeadershipChange notifies about leadership changes
func (e *S3Elector) notifyLeadershipChange(isLeader bool) {
	// Send non-blocking notification to leadership channel
	select {
	case e.leadershipChan <- isLeader:
	default:
		// Channel is full, skip
	}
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
// elector has started.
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
