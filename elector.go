// S3lect <https://s3lect.dev>
// Copyright The Podplane Authors
// SPDX-License-Identifier: Apache-2.0

package s3lect

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// Elector handles leader election for a distributed system
type Elector interface {
	// Start begins the leader election process. It returns an error if the
	// elector is already running, or still stopping. Cancelling ctx shuts
	// the elector down as Stop does, stepping down once any running election
	// check returns.
	Start(ctx context.Context) error

	// Stop stops the leader election process. IsLeader returns false as soon
	// as Stop is called. Stop then cancels any election check that's running
	// (including a running OnAcquireLeadership) and waits for it to finish.
	// Finally, if this instance was the leader, it runs OnLoseLeadership to
	// completion and gives up the lock, which takes as long as the hook plus
	// up to one FrequentInterval. Calls made while it's already stopping
	// wait for the same shutdown. Don't call Stop from a hook, as it would
	// wait for itself forever; use `go elector.Stop()` instead.
	Stop() error

	// Resign gives up leadership, if this instance holds it, and stays a
	// candidate. IsLeader returns false straight away. The election loop
	// then runs OnLoseLeadership and marks the record resigned, so another
	// instance can take over without waiting for the timeout. This instance
	// won't claim leadership again until every follower has had a chance to:
	// at least LeaderTimeout, and one follower check interval
	// (FrequentInterval in PeerMode, InfrequentInterval otherwise) plus
	// FrequentInterval. Resign doesn't wait for any of this, so it's safe to
	// call from a hook.
	Resign()

	// IsLeader returns true if this instance is currently the leader. It
	// returns false once LeaderTimeout has passed since the last successful
	// renewal, even if the election loop hasn't noticed yet.
	IsLeader() bool

	// WaitForLeadership blocks until this instance becomes leader. It
	// returns ctx's error if ctx is done first, or ErrStopped if Stop is
	// called while it waits.
	WaitForLeadership(ctx context.Context) error

	// WaitForNextElection blocks until an election cycle completes after the given timestamp
	// If the timestamp is zero/empty, blocks until the first-ever election cycle completes
	// Returns the leadership status after the election completes
	WaitForNextElection(ctx context.Context, since time.Time) (*LeadershipStatus, error)

	// LeaderID returns the current leader's identity
	LeaderID() string

	// GetLeadershipStatus returns detailed leadership status
	GetLeadershipStatus() *LeadershipStatus

	// EnablePeerMode enables peer mode with the provided CA certificate. It
	// returns an error if ServerAddr isn't set.
	EnablePeerMode(caCert []byte) error

	// UpdateConfig allows dynamic reconfiguration of the elector. New
	// intervals take effect straight away. LockfilePath and ServerID can't
	// change once the elector has started. It replaces the whole config,
	// including the hooks, but losing the current leadership still runs the
	// OnLoseLeadership hook this instance became leader with.
	UpdateConfig(newConfig ElectorConfig) error

	// GetConfig returns the current configuration
	GetConfig() *ElectorConfig
}

// LeadershipStatus is a snapshot of the election from this instance's perspective.
// LeaseExpiresAt is zero unless this instance is the leader. The lease can
// be renewed or leadership can end before that deadline.
type LeadershipStatus struct {
	ServerID         string    `json:"serverID"`
	LockfilePath     string    `json:"lockfilePath"`
	IsLeader         bool      `json:"isLeader"`
	LeaderID         string    `json:"leaderID"`
	LeaderAddr       string    `json:"leaderAddr"`
	LeaderToken      string    `json:"leaderToken,omitempty"`
	Term             uint64    `json:"term,omitempty"`
	LeaderLastSeen   time.Time `json:"leaderLastSeen"`
	LastElectionTime time.Time `json:"lastElectionTime"`
	ConsecutiveFails int       `json:"consecutiveFails"`
	LeaseExpiresAt   time.Time `json:"leaseExpiresAt,omitzero"`
}

// ElectorConfig contains configuration for leader election
type ElectorConfig struct {
	// LockfilePath is the S3 object key/path for the leader lockfile (e.g., "leader/my-group.json")
	LockfilePath string

	// ServerID is this instance's unique identifier
	ServerID string

	// ServerTokenPath is a file holding a token that identifies this
	// instance in the lockfile, so another instance given the same ServerID
	// by mistake can't take over its record. If the file doesn't exist,
	// NewS3Elector creates any missing parent directories, then writes the
	// file with a random token. Keep it on storage only this instance uses,
	// such as a Kubernetes emptyDir, so a restart can reclaim its own record
	// straight away. If empty, each elector uses a random token, and a
	// restart waits for its old record to time out.
	ServerTokenPath string

	// ServerAddr is the address to advertise for peer health checks.
	// Required in PeerMode, as followers can't check a leader without one.
	ServerAddr string

	// FrequentInterval is how often the leader renews its record, and how
	// often other instances check storage during transitions or after an
	// error (default: 5s). Must be less than LeaderTimeout.
	FrequentInterval time.Duration

	// InfrequentInterval is how often a follower reads storage once it has
	// found an active leader (default: 30s). Must be at least
	// FrequentInterval. A follower can take up to LeaderTimeout +
	// InfrequentInterval to notice that the leader has stopped. It doesn't
	// apply in PeerMode, where followers ask the leader every
	// FrequentInterval instead of reading storage.
	InfrequentInterval time.Duration

	// LeaderTimeout is how long a leader can go without renewing its record
	// before it stops leading (default: 15s). Other instances wait a further
	// LeaderShutdownGrace + FrequentInterval before taking over.
	LeaderTimeout time.Duration

	// LeaderShutdownGrace is how long a leader that stopped leading at
	// LeaderTimeout has to shut down its leader-only work before another
	// instance can take over (default: a fifth of LeaderTimeout, 3s with the
	// defaults). Set it above your slowest shutdown. Stop gives
	// OnLoseLeadership at least this long too, usually much longer, and never
	// cuts it short.
	LeaderShutdownGrace time.Duration

	// HandoverGrace gives the preferred successor extra time beyond one
	// FrequentInterval to claim the lock (default: 2s). Set it on all
	// instances to allow for clock skew and notification delays.
	HandoverGrace time.Duration

	// PeerMode enables HTTP-based leader health checks to reduce S3 operations
	PeerMode bool

	// PeerHealthPath is the HTTP path for the peer leader health check endpoint (default: "/health/leadership")
	PeerHealthPath string

	// PeerTimeout is timeout for peer health check requests (default: 3s)
	PeerTimeout time.Duration

	// PeerCACert is the CA certificate for validating peer HTTPS connections
	PeerCACert []byte

	// SkipStorageCheck stops the elector running CheckStorage before it
	// creates the lockfile. Skip it only for storage you've already verified.
	SkipStorageCheck bool

	// OnResigned runs after a successful ResignTo write with a nonempty
	// successor. Notify that server to call Wake. Return promptly and don't
	// call Stop directly, as with the other hooks.
	OnResigned func(successor string)

	// OnAcquireLeadership is called after successfully claiming leadership in S3.
	// This is useful for critical operations like attaching network interfaces.
	// Returning an error is the same as calling Resign: OnLoseLeadership
	// runs, the record is marked resigned, and this instance waits before
	// claiming leadership again. The record isn't
	// renewed while the hook runs, so it must return well within
	// LeaderTimeout; if it doesn't, the lease runs out and leadership is lost
	// once it returns. ctx lasts until Stop, so it can be the parent of
	// leader-only work, which OnLoseLeadership should then stop. The hook
	// should return promptly once ctx is cancelled, because Stop cancels it
	// and waits for it to return. LeaderTerm(ctx) returns the term to fence
	// leader-only writes with, in both hooks.
	OnAcquireLeadership func(ctx context.Context) error

	// OnLoseLeadership is called after losing leadership, to shut down
	// leader-only work, such as detaching network interfaces, stopping
	// leader-only services, or flushing writes. Errors are logged but don't
	// prevent the leadership transition. Its ctx is never cancelled, so the
	// shutdown can run to completion, even during Stop. When renewals fail,
	// it has LeaderShutdownGrace to finish before another instance can take
	// over. LeaderShutdownDeadline(ctx) returns that time, so the hook can
	// decide what to do with work that won't finish by then. Hooks must not call Stop directly (see Stop). OnLoseLeadership
	// only runs after OnAcquireLeadership returns.
	OnLoseLeadership func(ctx context.Context) error
}

// Validate validates the elector configuration
func (c *ElectorConfig) Validate() error {
	if c.LockfilePath == "" {
		return fmt.Errorf("lockfile path is required")
	}
	if c.ServerID == "" {
		return fmt.Errorf("server ID is required")
	}
	if c.PeerMode && c.ServerAddr == "" {
		return fmt.Errorf("server address is required in peer mode")
	}
	if c.FrequentInterval == 0 {
		c.FrequentInterval = 5 * time.Second
	}
	if c.InfrequentInterval == 0 {
		c.InfrequentInterval = 30 * time.Second
	}
	if c.LeaderTimeout == 0 {
		c.LeaderTimeout = 15 * time.Second
	}
	if c.PeerHealthPath == "" {
		c.PeerHealthPath = "/health/leadership"
	} else if !strings.HasPrefix(c.PeerHealthPath, "/") {
		c.PeerHealthPath = "/" + c.PeerHealthPath
	}
	if c.PeerTimeout == 0 {
		c.PeerTimeout = 3 * time.Second
	}
	if c.LeaderShutdownGrace == 0 {
		c.LeaderShutdownGrace = c.LeaderTimeout / 5
	}
	if c.HandoverGrace == 0 {
		c.HandoverGrace = 2 * time.Second
	}
	if c.FrequentInterval < 0 || c.InfrequentInterval < 0 || c.LeaderTimeout < 0 ||
		c.PeerTimeout < 0 || c.LeaderShutdownGrace < 0 || c.HandoverGrace < 0 {
		return fmt.Errorf("intervals and timeouts must be positive")
	}
	if c.FrequentInterval >= c.LeaderTimeout {
		return fmt.Errorf("frequent interval (%s) must be less than leader timeout (%s)", c.FrequentInterval, c.LeaderTimeout)
	}
	if c.FrequentInterval > c.InfrequentInterval {
		return fmt.Errorf("frequent interval (%s) must not be more than infrequent interval (%s)", c.FrequentInterval, c.InfrequentInterval)
	}
	return nil
}
