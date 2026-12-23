// S3lect <https://s3lect.dev>
// Copyright The Podplane Authors
// SPDX-License-Identifier: Apache-2.0

package s3lect

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/podplane/adapters/coordination"
)

// LeadershipStatus is a snapshot of the election from this instance's perspective.
// LeaseExpiresAt is zero unless this instance is the leader. The lease can
// be renewed or leadership can end before that deadline.
type LeadershipStatus struct {
	ServerID         string    `json:"serverID"`
	LockfileKey      string    `json:"lockfileKey"`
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

// Config contains configuration for leader election
type Config struct {
	// LockfileKey is the key of the leader record in the store, such as
	// "leader/my-group.json". It must pass coordination.ValidateKey.
	LockfileKey string

	// ServerID is this instance's unique identifier
	ServerID string

	// ServerTokenPath is a file holding a token that identifies this
	// instance in the leader record, so another instance given the same ServerID
	// by mistake can't take over its record. If the file doesn't exist,
	// New creates any missing parent directories, then writes the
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

	// StoreTimeout limits each store request (default: 2s). It must be
	// less than FrequentInterval so a timeout leaves room for a retry.
	StoreTimeout time.Duration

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

	// PeerMode enables HTTP-based leader health checks to reduce storage reads
	PeerMode bool

	// PeerHealthPath is the HTTP path for the peer leader health check endpoint (default: "/health/leadership")
	PeerHealthPath string

	// PeerTimeout is timeout for peer health check requests (default: 3s)
	PeerTimeout time.Duration

	// PeerCACert is the CA certificate for validating peer HTTPS connections
	PeerCACert []byte

	// OnResigned runs after a successful ResignTo write with a nonempty
	// successor. Notify that server to call Wake. Return promptly and don't
	// call Stop directly, as with the other hooks.
	OnResigned func(successor string)

	// OnAcquireLeadership is called after successfully claiming leadership in storage.
	// This is useful for critical operations like attaching network interfaces.
	// Returning an error is the same as calling Resign: OnLoseLeadership
	// runs, the record is marked resigned, and this instance waits before
	// claiming leadership again. The record isn't renewed while the hook
	// runs, so it must return well within LeaderTimeout - FrequentInterval
	// (10s by default). If the lease expires, the elector steps down when
	// the hook returns. ctx lasts until Stop, so it can be the parent of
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

// Validate reports whether the configuration is valid once defaults are
// applied to its zero fields. It doesn't change c; New and UpdateConfig apply
// the defaults to their own copy, which Elector.Config returns.
func (c Config) Validate() error {
	c = c.withDefaults()
	if err := coordination.ValidateKey(c.LockfileKey); err != nil {
		return fmt.Errorf("lockfile key: %w", err)
	}
	if c.ServerID == "" {
		return fmt.Errorf("server ID is required")
	}
	if c.PeerMode && c.ServerAddr == "" {
		return fmt.Errorf("server address is required in peer mode")
	}
	if c.FrequentInterval < 0 || c.InfrequentInterval < 0 || c.LeaderTimeout < 0 || c.StoreTimeout < 0 ||
		c.PeerTimeout < 0 || c.LeaderShutdownGrace < 0 || c.HandoverGrace < 0 {
		return fmt.Errorf("intervals and timeouts must be positive")
	}
	if c.StoreTimeout >= c.FrequentInterval {
		return fmt.Errorf("store timeout (%s) must be less than frequent interval (%s)", c.StoreTimeout, c.FrequentInterval)
	}
	if c.FrequentInterval >= c.LeaderTimeout {
		return fmt.Errorf("frequent interval (%s) must be less than leader timeout (%s)", c.FrequentInterval, c.LeaderTimeout)
	}
	if c.FrequentInterval > c.InfrequentInterval {
		return fmt.Errorf("frequent interval (%s) must not be more than infrequent interval (%s)", c.FrequentInterval, c.InfrequentInterval)
	}
	return nil
}

// withDefaults returns c with defaults in its zero fields, and a leading
// "/" on PeerHealthPath. LeaderShutdownGrace's default depends on
// LeaderTimeout, so it comes after it.
func (c Config) withDefaults() Config {
	if c.FrequentInterval == 0 {
		c.FrequentInterval = 5 * time.Second
	}
	if c.StoreTimeout == 0 {
		c.StoreTimeout = 2 * time.Second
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
	return c
}
