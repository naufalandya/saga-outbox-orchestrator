package fencing

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

var (
	// ErrInvalidResource is returned when a resource name is empty.
	ErrInvalidResource = errors.New("fencing: resource name must not be empty")
	// ErrInvalidHolder is returned when a holder ID is empty.
	ErrInvalidHolder = errors.New("fencing: holder ID must not be empty")
	// ErrInvalidTTL is returned when a lease TTL is non-positive.
	ErrInvalidTTL = errors.New("fencing: TTL must be positive")
	// ErrLeaseHeld is returned when another holder currently owns an unexpired lease.
	ErrLeaseHeld = errors.New("fencing: lease is currently held")
	// ErrLeaseExpired is returned when renewing or releasing an expired lease.
	ErrLeaseExpired = errors.New("fencing: lease has expired")
	// ErrLeaseNotFound is returned when no active lease exists for the resource.
	ErrLeaseNotFound = errors.New("fencing: lease not found")
	// ErrLeaseOwnership is returned when the caller's holder ID or token does not match.
	ErrLeaseOwnership = errors.New("fencing: caller does not own lease")
)

// Lease represents an exclusive time-bounded lock paired with a strictly
// monotonically increasing fencing token (Kleppmann, "How to do distributed locking").
type Lease struct {
	Resource   string
	HolderID   string
	Token      uint64
	AcquiredAt time.Time
	ExpiresAt  time.Time
}

// IsExpired reports whether the lease has expired at timestamp now.
func (l Lease) IsExpired(now time.Time) bool {
	return !now.Before(l.ExpiresAt)
}

// CoordinatorStats exposes operational counters for observability and testing.
type CoordinatorStats struct {
	Acquisitions     uint64
	Takeovers        uint64
	Renewals         uint64
	Releases         uint64
	ContentionErrors uint64
	LastIssuedToken  uint64
	ActiveLeases     int
}

// LeaseCoordinator manages distributed leases and issues strictly monotonically
// increasing uint64 fencing tokens on every new acquisition or expired takeover.
type LeaseCoordinator struct {
	mu        sync.Mutex
	clock     Clock
	nextToken uint64
	leases    map[string]Lease
	stats     CoordinatorStats
}

// NewLeaseCoordinator creates a LeaseCoordinator using clk (or RealClock if nil).
func NewLeaseCoordinator(clk Clock) *LeaseCoordinator {
	if clk == nil {
		clk = RealClock{}
	}
	return &LeaseCoordinator{
		clock:  clk,
		leases: make(map[string]Lease),
	}
}

// Acquire grants an exclusive lease on resource for ttl if no unexpired lease
// exists. Every successful acquisition or expired-lease takeover increments the
// coordinator's global fencing token strictly monotonically (starting at 1).
func (c *LeaseCoordinator) Acquire(resource, holderID string, ttl time.Duration) (Lease, error) {
	if resource == "" {
		return Lease{}, ErrInvalidResource
	}
	if holderID == "" {
		return Lease{}, ErrInvalidHolder
	}
	if ttl <= 0 {
		return Lease{}, ErrInvalidTTL
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	now := c.clock.Now()
	if existing, ok := c.leases[resource]; ok {
		if !existing.IsExpired(now) {
			c.stats.ContentionErrors++
			return Lease{}, fmt.Errorf("%w: resource=%s holder=%s token=%d expires_at=%s",
				ErrLeaseHeld, resource, existing.HolderID, existing.Token, existing.ExpiresAt.Format(time.RFC3339Nano))
		}
		c.stats.Takeovers++
	}

	c.nextToken++
	lease := Lease{
		Resource:   resource,
		HolderID:   holderID,
		Token:      c.nextToken,
		AcquiredAt: now,
		ExpiresAt:  now.Add(ttl),
	}
	c.leases[resource] = lease
	c.stats.Acquisitions++
	c.stats.LastIssuedToken = c.nextToken
	return lease, nil
}

// Renew extends the expiration of an active lease held by holderID with matching
// fencing token. Renewing preserves the existing fencing token; only a fresh
// Acquire after expiration or release advances the token.
func (c *LeaseCoordinator) Renew(resource, holderID string, token uint64, ttl time.Duration) (Lease, error) {
	if resource == "" {
		return Lease{}, ErrInvalidResource
	}
	if holderID == "" {
		return Lease{}, ErrInvalidHolder
	}
	if ttl <= 0 {
		return Lease{}, ErrInvalidTTL
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	existing, ok := c.leases[resource]
	if !ok {
		return Lease{}, ErrLeaseNotFound
	}
	now := c.clock.Now()
	if existing.IsExpired(now) {
		return Lease{}, ErrLeaseExpired
	}
	if existing.HolderID != holderID || existing.Token != token {
		return Lease{}, ErrLeaseOwnership
	}

	existing.ExpiresAt = now.Add(ttl)
	c.leases[resource] = existing
	c.stats.Renewals++
	return existing, nil
}

// Release relinquishes an active lease early if the caller still owns it.
func (c *LeaseCoordinator) Release(resource, holderID string, token uint64) error {
	if resource == "" {
		return ErrInvalidResource
	}
	if holderID == "" {
		return ErrInvalidHolder
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	existing, ok := c.leases[resource]
	if !ok {
		return ErrLeaseNotFound
	}
	if existing.HolderID != holderID || existing.Token != token {
		return ErrLeaseOwnership
	}
	delete(c.leases, resource)
	c.stats.Releases++
	return nil
}

// Inspect returns the currently active (unexpired) lease for resource, if any.
func (c *LeaseCoordinator) Inspect(resource string) (Lease, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	existing, ok := c.leases[resource]
	if !ok {
		return Lease{}, false
	}
	if existing.IsExpired(c.clock.Now()) {
		return Lease{}, false
	}
	return existing, true
}

// Stats returns a point-in-time snapshot of coordinator statistics.
func (c *LeaseCoordinator) Stats() CoordinatorStats {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := c.clock.Now()
	active := 0
	for _, l := range c.leases {
		if !l.IsExpired(now) {
			active++
		}
	}
	s := c.stats
	s.ActiveLeases = active
	return s
}
