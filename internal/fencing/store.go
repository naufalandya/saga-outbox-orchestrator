package fencing

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"
)

var (
	// ErrInvalidFencingToken is returned when a zero fencing token is supplied.
	ErrInvalidFencingToken = errors.New("fencing: fencing token must be greater than zero")
	// ErrStaleFencingToken is returned when a write carries a fencing token strictly
	// less than the highest token already observed by the storage scope.
	ErrStaleFencingToken = errors.New("fencing: stale fencing token rejected")
)

// StaleTokenError wraps ErrStaleFencingToken with diagnostic token context.
type StaleTokenError struct {
	Scope         string
	Key           string
	SuppliedToken uint64
	HighestToken  uint64
}

func (e *StaleTokenError) Error() string {
	return fmt.Sprintf("%v: scope=%s key=%s supplied=%d highest_seen=%d",
		ErrStaleFencingToken, e.Scope, e.Key, e.SuppliedToken, e.HighestToken)
}

func (e *StaleTokenError) Unwrap() error {
	return ErrStaleFencingToken
}

// Record represents a versioned value stored in FencedStore.
type Record struct {
	Scope     string
	Key       string
	Value     []byte
	Token     uint64
	Version   uint64
	UpdatedAt time.Time
}

// StoreMetrics tracks fencing enforcement decisions on a FencedStore.
type StoreMetrics struct {
	AcceptedWrites     uint64
	RejectedStale      uint64
	RejectedInvalid    uint64
	LastRejectedToken  uint64
	LastHighestOnStale uint64
}

type scopeState struct {
	highestToken uint64
	records      map[string]Record
}

// FencedStore is a concurrency-safe storage engine that enforces monotonic
// fencing tokens per resource scope. Any mutation with token < highestSeenToken
// is rejected with ErrStaleFencingToken, defeating GC-pause zombie workers.
type FencedStore struct {
	mu      sync.RWMutex
	clock   Clock
	scopes  map[string]*scopeState
	metrics StoreMetrics
}

// NewFencedStore constructs a FencedStore with clk (or RealClock if nil).
func NewFencedStore(clk Clock) *FencedStore {
	if clk == nil {
		clk = RealClock{}
	}
	return &FencedStore{
		clock:  clk,
		scopes: make(map[string]*scopeState),
	}
}

func (s *FencedStore) getOrCreateScopeLocked(scope string) *scopeState {
	st, ok := s.scopes[scope]
	if !ok {
		st = &scopeState{
			records: make(map[string]Record),
		}
		s.scopes[scope] = st
	}
	return st
}

func (s *FencedStore) validateAndAdvanceLocked(scope, key string, token uint64) (*scopeState, error) {
	if token == 0 {
		s.metrics.RejectedInvalid++
		return nil, ErrInvalidFencingToken
	}
	st := s.getOrCreateScopeLocked(scope)
	if token < st.highestToken {
		s.metrics.RejectedStale++
		s.metrics.LastRejectedToken = token
		s.metrics.LastHighestOnStale = st.highestToken
		return nil, &StaleTokenError{
			Scope:         scope,
			Key:           key,
			SuppliedToken: token,
			HighestToken:  st.highestToken,
		}
	}
	if token > st.highestToken {
		st.highestToken = token
	}
	return st, nil
}

// Fence registers a fencing token against scope without mutating a key.
// Useful when a new leader immediately fences out previous holders upon failover.
func (s *FencedStore) Fence(scope string, token uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.validateAndAdvanceLocked(scope, "*", token)
	return err
}

// Put writes value to (scope, key) if token >= highestSeenToken(scope).
func (s *FencedStore) Put(scope, key string, token uint64, value []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	st, err := s.validateAndAdvanceLocked(scope, key, token)
	if err != nil {
		return err
	}

	prev := st.records[key]
	st.records[key] = Record{
		Scope:     scope,
		Key:       key,
		Value:     slices.Clone(value),
		Token:     token,
		Version:   prev.Version + 1,
		UpdatedAt: s.clock.Now(),
	}
	s.metrics.AcceptedWrites++
	return nil
}

// Delete removes (scope, key) if token >= highestSeenToken(scope).
func (s *FencedStore) Delete(scope, key string, token uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	st, err := s.validateAndAdvanceLocked(scope, key, token)
	if err != nil {
		return err
	}
	delete(st.records, key)
	s.metrics.AcceptedWrites++
	return nil
}

// Update atomically reads, transforms, and writes (scope, key) under the
// fencing token check. If fn returns an error, the store state is unchanged
// (though a valid higher token still advances the scope's fence).
func (s *FencedStore) Update(scope, key string, token uint64, fn func(current []byte, exists bool) ([]byte, error)) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	st, err := s.validateAndAdvanceLocked(scope, key, token)
	if err != nil {
		return err
	}

	prev, exists := st.records[key]
	var prevVal []byte
	if exists {
		prevVal = slices.Clone(prev.Value)
	}
	nextVal, err := fn(prevVal, exists)
	if err != nil {
		return err
	}

	st.records[key] = Record{
		Scope:     scope,
		Key:       key,
		Value:     slices.Clone(nextVal),
		Token:     token,
		Version:   prev.Version + 1,
		UpdatedAt: s.clock.Now(),
	}
	s.metrics.AcceptedWrites++
	return nil
}

// Get returns a defensive copy of the record at (scope, key).
func (s *FencedStore) Get(scope, key string) (Record, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	st, ok := s.scopes[scope]
	if !ok {
		return Record{}, false
	}
	rec, ok := st.records[key]
	if !ok {
		return Record{}, false
	}
	rec.Value = slices.Clone(rec.Value)
	return rec, true
}

// HighestToken returns the highest fencing token accepted for scope.
func (s *FencedStore) HighestToken(scope string) uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()

	st, ok := s.scopes[scope]
	if !ok {
		return 0
	}
	return st.highestToken
}

// Metrics returns a snapshot of store fencing metrics.
func (s *FencedStore) Metrics() StoreMetrics {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.metrics
}
