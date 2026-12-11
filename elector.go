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
	// Start begins the leader election process
	Start(ctx context.Context) error

	// Stop stops the leader election process. IsLeader returns false as soon
	// as Stop is called. Stop then cancels the context of any election check
	// that's running (including a running hook) and waits for it to finish.
	// Finally, if this instance was the leader, it runs OnLoseLeadership and
	// gives up the lock, which can take up to 5s for the hook plus one
	// FrequentInterval. Don't call Stop from a hook, as it would wait for
	// itself forever; use `go elector.Stop()` instead.
	Stop() error

	// IsLeader returns true if this instance is currently the leader. It
	// returns false once LeaderTimeout has passed since the last successful
	// renewal, even if the election loop hasn't stepped down yet.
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
	// change once the elector has started.
	UpdateConfig(newConfig ElectorConfig) error

	// GetConfig returns the current configuration
	GetConfig() *ElectorConfig
}

// LeadershipStatus contains detailed information about current leadership
type LeadershipStatus struct {
	ServerID         string    `json:"serverID"`
	LockfilePath     string    `json:"lockfilePath"`
	IsLeader         bool      `json:"isLeader"`
	LeaderID         string    `json:"leaderID"`
	LeaderAddr       string    `json:"leaderAddr"`
	LeaderLastSeen   time.Time `json:"leaderLastSeen"`
	LastElectionTime time.Time `json:"lastElectionTime"`
	ConsecutiveFails int       `json:"consecutiveFails"`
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

	// LeaderTimeout is how long to wait before considering leader dead (default: 15s)
	LeaderTimeout time.Duration

	// PeerMode enables HTTP-based leader health checks to reduce S3 operations
	PeerMode bool

	// PeerHealthPath is the HTTP path for the peer leader health check endpoint (default: "/health/leadership")
	PeerHealthPath string

	// PeerTimeout is timeout for peer health check requests (default: 3s)
	PeerTimeout time.Duration

	// PeerCACert is the CA certificate for validating peer HTTPS connections
	PeerCACert []byte

	// OnAcquireLeadership is called after successfully claiming leadership in S3.
	// If this hook returns an error, leadership will be automatically resigned.
	// This is useful for critical operations like attaching network interfaces.
	OnAcquireLeadership func(ctx context.Context) error

	// OnLoseLeadership is called after losing leadership.
	// Errors are logged but do not prevent leadership transition (best effort cleanup).
	// This is useful for detaching network interfaces or stopping leader-only services.
	// Hooks should return promptly once ctx is cancelled, because Stop waits
	// for a running hook before it finishes. Hooks must not call Stop directly
	// (see Stop). OnLoseLeadership only runs after OnAcquireLeadership returns.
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
	if c.FrequentInterval < 0 || c.InfrequentInterval < 0 || c.LeaderTimeout < 0 || c.PeerTimeout < 0 {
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
