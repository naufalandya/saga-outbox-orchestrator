package outbox

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/naufalandya/saga-outbox-orchestrator/internal/fencing"
)

// EventStatus describes the lifecycle state of an outbox event.
type EventStatus string

const (
	StatusPending    EventStatus = "PENDING"
	StatusPublished  EventStatus = "PUBLISHED"
	StatusDeadLetter EventStatus = "DEAD_LETTER"
)

var (
	// ErrEventNotFound is returned when an outbox event ID does not exist.
	ErrEventNotFound = errors.New("outbox: event not found")
	// ErrDuplicateEventID is returned when two events share the same ID.
	ErrDuplicateEventID = errors.New("outbox: duplicate event ID")
	// ErrInvalidEvent is returned when required event fields are missing.
	ErrInvalidEvent = errors.New("outbox: invalid event")
)

// Event is an immutable domain event persisted atomically alongside state changes.
type Event struct {
	ID            string          `json:"id"`
	AggregateType string          `json:"aggregate_type"`
	AggregateID   string          `json:"aggregate_id"`
	EventType     string          `json:"event_type"`
	Topic         string          `json:"topic"`
	Payload       json.RawMessage `json:"payload"`
	FencingToken  uint64          `json:"fencing_token,omitempty"`
	Status        EventStatus     `json:"status"`
	Attempts      int             `json:"attempts"`
	NextAttemptAt time.Time       `json:"next_attempt_at"`
	CreatedAt     time.Time       `json:"created_at"`
	PublishedAt   *time.Time      `json:"published_at,omitempty"`
	LastError     string          `json:"last_error,omitempty"`
}

// StoreStats reports counts across outbox event states.
type StoreStats struct {
	TotalEvents       int
	PendingEvents     int
	PublishedEvents   int
	DeadLetterEvents  int
	CommittedTxCount  uint64
	RolledBackTxCount uint64
}

type walOpKind string

const (
	walCommitTx      walOpKind = "COMMIT_TX"
	walMarkPublished walOpKind = "MARK_PUBLISHED"
	walMarkRetry     walOpKind = "MARK_RETRY"
)

type walEntry struct {
	Kind          walOpKind         `json:"kind"`
	Timestamp     time.Time         `json:"timestamp"`
	StatePuts     map[string][]byte `json:"state_puts,omitempty"`
	StateDeletes  []string          `json:"state_deletes,omitempty"`
	Events        []Event           `json:"events,omitempty"`
	EventID       string            `json:"event_id,omitempty"`
	Status        EventStatus       `json:"status,omitempty"`
	Attempts      int               `json:"attempts,omitempty"`
	NextAttemptAt time.Time         `json:"next_attempt_at,omitempty"`
	PublishedAt   *time.Time        `json:"published_at,omitempty"`
	LastError     string            `json:"last_error,omitempty"`
}

// Tx buffers state mutations and outbox events inside a single atomic boundary.
type Tx struct {
	store     *Store
	puts      map[string][]byte
	deletes   map[string]struct{}
	events    []Event
	seenEvIDs map[string]struct{}
}

// GetState reads from the uncommitted transaction buffer first, falling back
// to the committed store snapshot.
func (tx *Tx) GetState(key string) ([]byte, bool) {
	if _, deleted := tx.deletes[key]; deleted {
		return nil, false
	}
	if val, ok := tx.puts[key]; ok {
		return slices.Clone(val), true
	}
	val, ok := tx.store.state[key]
	if !ok {
		return nil, false
	}
	return slices.Clone(val), true
}

// PutState stages a domain state write in the transaction.
func (tx *Tx) PutState(key string, value []byte) {
	delete(tx.deletes, key)
	tx.puts[key] = slices.Clone(value)
}

// DeleteState stages a domain state deletion in the transaction.
func (tx *Tx) DeleteState(key string) {
	delete(tx.puts, key)
	tx.deletes[key] = struct{}{}
}

// AppendEvent stages an outbox event to be committed atomically with state changes.
func (tx *Tx) AppendEvent(ev Event) error {
	if ev.ID == "" || ev.Topic == "" || ev.EventType == "" {
		return fmt.Errorf("%w: id, topic, and event_type are required", ErrInvalidEvent)
	}
	if _, dup := tx.seenEvIDs[ev.ID]; dup {
		return fmt.Errorf("%w: %s", ErrDuplicateEventID, ev.ID)
	}
	if _, exists := tx.store.eventIndex[ev.ID]; exists {
		return fmt.Errorf("%w: %s", ErrDuplicateEventID, ev.ID)
	}
	now := tx.store.clock.Now()
	ev.Status = StatusPending
	ev.Attempts = 0
	if ev.CreatedAt.IsZero() {
		ev.CreatedAt = now
	}
	if ev.NextAttemptAt.IsZero() {
		ev.NextAttemptAt = now
	}
	ev.Payload = slices.Clone(ev.Payload)
	tx.seenEvIDs[ev.ID] = struct{}{}
	tx.events = append(tx.events, ev)
	return nil
}

// Store implements an atomic transactional state + outbox log.
// When walPath is non-empty, every transaction commit and relay status transition
// is durably appended and fsynced to disk as JSONL.
type Store struct {
	mu           sync.RWMutex
	clock        fencing.Clock
	walPath      string
	walFile      *os.File
	state        map[string][]byte
	events       []Event
	eventIndex   map[string]int
	pendingHead  int
	committedTx  uint64
	rolledBackTx uint64
}

// NewStore opens or creates a transactional outbox Store.
// Pass walPath == "" for a fast in-memory store.
func NewStore(walPath string, clk fencing.Clock) (*Store, error) {
	if clk == nil {
		clk = fencing.RealClock{}
	}
	s := &Store{
		clock:      clk,
		walPath:    walPath,
		state:      make(map[string][]byte),
		eventIndex: make(map[string]int),
	}
	if walPath != "" {
		if err := os.MkdirAll(filepath.Dir(walPath), 0o755); err != nil {
			return nil, fmt.Errorf("outbox: create wal dir: %w", err)
		}
		if err := s.replayWAL(walPath); err != nil {
			return nil, err
		}
		f, err := os.OpenFile(walPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			return nil, fmt.Errorf("outbox: open wal file: %w", err)
		}
		s.walFile = f
	}
	return s, nil
}

// Close closes the underlying WAL file if file-backed.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.walFile != nil {
		err := s.walFile.Close()
		s.walFile = nil
		return err
	}
	return nil
}

func (s *Store) replayWAL(path string) error {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("outbox: open wal for replay: %w", err)
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var entry walEntry
		if err := json.Unmarshal(line, &entry); err != nil {
			return fmt.Errorf("outbox: decode wal entry: %w", err)
		}
		s.applyEntryLocked(entry)
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("outbox: scan wal: %w", err)
	}
	return nil
}

func (s *Store) appendWALLocked(entry walEntry) error {
	if s.walFile == nil {
		return nil
	}
	data, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("outbox: marshal wal entry: %w", err)
	}
	data = append(data, '\n')
	if _, err := s.walFile.Write(data); err != nil {
		return fmt.Errorf("outbox: write wal entry: %w", err)
	}
	if err := s.walFile.Sync(); err != nil {
		return fmt.Errorf("outbox: sync wal entry: %w", err)
	}
	return nil
}

func (s *Store) applyEntryLocked(entry walEntry) {
	switch entry.Kind {
	case walCommitTx:
		for k, v := range entry.StatePuts {
			s.state[k] = slices.Clone(v)
		}
		for _, k := range entry.StateDeletes {
			delete(s.state, k)
		}
		for _, ev := range entry.Events {
			ev.Payload = slices.Clone(ev.Payload)
			s.eventIndex[ev.ID] = len(s.events)
			s.events = append(s.events, ev)
		}
		s.committedTx++
	case walMarkPublished:
		if idx, ok := s.eventIndex[entry.EventID]; ok {
			s.events[idx].Status = StatusPublished
			s.events[idx].PublishedAt = entry.PublishedAt
			s.events[idx].LastError = ""
			s.advancePendingHeadLocked()
		}
	case walMarkRetry:
		if idx, ok := s.eventIndex[entry.EventID]; ok {
			s.events[idx].Attempts = entry.Attempts
			s.events[idx].Status = entry.Status
			s.events[idx].NextAttemptAt = entry.NextAttemptAt
			s.events[idx].LastError = entry.LastError
			s.advancePendingHeadLocked()
		}
	}
}

func (s *Store) advancePendingHeadLocked() {
	for s.pendingHead < len(s.events) && s.events[s.pendingHead].Status != StatusPending {
		s.pendingHead++
	}
}

// CommitTx runs fn inside an atomic transaction. Either all state mutations and
// outbox events commit together, or none do (eliminating the dual-write anomaly).
func (s *Store) CommitTx(ctx context.Context, fn func(tx *Tx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	tx := &Tx{
		store:     s,
		puts:      make(map[string][]byte),
		deletes:   make(map[string]struct{}),
		seenEvIDs: make(map[string]struct{}),
	}

	if err := fn(tx); err != nil {
		s.rolledBackTx++
		return err
	}

	deletes := make([]string, 0, len(tx.deletes))
	for k := range tx.deletes {
		deletes = append(deletes, k)
	}

	entry := walEntry{
		Kind:         walCommitTx,
		Timestamp:    s.clock.Now(),
		StatePuts:    tx.puts,
		StateDeletes: deletes,
		Events:       tx.events,
	}
	if err := s.appendWALLocked(entry); err != nil {
		s.rolledBackTx++
		return err
	}
	s.applyEntryLocked(entry)
	return nil
}

// FetchPending returns up to limit pending events whose NextAttemptAt <= now.
func (s *Store) FetchPending(now time.Time, limit int) []Event {
	s.mu.RLock()
	defer s.mu.RUnlock()

	remaining := len(s.events) - s.pendingHead
	if remaining <= 0 {
		return nil
	}
	if limit <= 0 {
		limit = remaining
	}
	out := make([]Event, 0, min(limit, remaining))
	for i := s.pendingHead; i < len(s.events); i++ {
		ev := s.events[i]
		if ev.Status == StatusPending && !ev.NextAttemptAt.After(now) {
			cp := ev
			cp.Payload = slices.Clone(ev.Payload)
			out = append(out, cp)
			if len(out) >= limit {
				break
			}
		}
	}
	return out
}

// MarkPublished records an event as successfully relayed to the broker.
func (s *Store) MarkPublished(eventID string, publishedAt time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.eventIndex[eventID]; !ok {
		return ErrEventNotFound
	}
	ts := publishedAt.UTC()
	entry := walEntry{
		Kind:        walMarkPublished,
		Timestamp:   ts,
		EventID:     eventID,
		Status:      StatusPublished,
		PublishedAt: &ts,
	}
	if err := s.appendWALLocked(entry); err != nil {
		return err
	}
	s.applyEntryLocked(entry)
	return nil
}

// MarkRetry increments the attempt counter and schedules the next retry,
// or transitions the event to StatusDeadLetter once attempts >= maxAttempts.
func (s *Store) MarkRetry(eventID string, nextAttempt time.Time, errMsg string, maxAttempts int) (EventStatus, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	idx, ok := s.eventIndex[eventID]
	if !ok {
		return "", ErrEventNotFound
	}
	attempts := s.events[idx].Attempts + 1
	status := StatusPending
	if maxAttempts > 0 && attempts >= maxAttempts {
		status = StatusDeadLetter
	}
	entry := walEntry{
		Kind:          walMarkRetry,
		Timestamp:     s.clock.Now(),
		EventID:       eventID,
		Status:        status,
		Attempts:      attempts,
		NextAttemptAt: nextAttempt.UTC(),
		LastError:     errMsg,
	}
	if err := s.appendWALLocked(entry); err != nil {
		return "", err
	}
	s.applyEntryLocked(entry)
	return status, nil
}

// GetState returns a defensive copy of a committed domain state value.
func (s *Store) GetState(key string) ([]byte, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	val, ok := s.state[key]
	if !ok {
		return nil, false
	}
	return slices.Clone(val), true
}

// GetEvent returns a copy of an outbox event by ID.
func (s *Store) GetEvent(id string) (Event, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	idx, ok := s.eventIndex[id]
	if !ok {
		return Event{}, false
	}
	ev := s.events[idx]
	ev.Payload = slices.Clone(ev.Payload)
	return ev, true
}

// Stats returns a point-in-time summary of outbox event states.
func (s *Store) Stats() StoreStats {
	s.mu.RLock()
	defer s.mu.RUnlock()

	st := StoreStats{
		TotalEvents:       len(s.events),
		CommittedTxCount:  s.committedTx,
		RolledBackTxCount: s.rolledBackTx,
	}
	for _, ev := range s.events {
		switch ev.Status {
		case StatusPending:
			st.PendingEvents++
		case StatusPublished:
			st.PublishedEvents++
		case StatusDeadLetter:
			st.DeadLetterEvents++
		}
	}
	return st
}
