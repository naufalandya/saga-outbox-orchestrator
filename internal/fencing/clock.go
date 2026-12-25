package fencing

import (
	"sync"
	"time"
)

// Clock supplies timestamps for lease acquisition and expiration checks.
type Clock interface {
	Now() time.Time
}

// RealClock returns wall-clock time via time.Now().
type RealClock struct{}

// Now returns the current UTC time.
func (RealClock) Now() time.Time {
	return time.Now().UTC()
}

// FakeClock is a thread-safe controllable clock for deterministic lease
// expiration and zombie-worker pause simulations.
type FakeClock struct {
	mu  sync.RWMutex
	now time.Time
}

// NewFakeClock initializes a FakeClock at start (or Unix epoch + 1h if zero).
func NewFakeClock(start time.Time) *FakeClock {
	if start.IsZero() {
		start = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	}
	return &FakeClock{now: start.UTC()}
}

// Now returns the current simulated time.
func (c *FakeClock) Now() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.now
}

// Advance moves the simulated clock forward by d.
func (c *FakeClock) Advance(d time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	return c.now
}

// Set sets the simulated clock to t.
func (c *FakeClock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t.UTC()
}
