package saga

import (
	"bufio"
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

// Status represents the lifecycle state of a saga instance.
type Status string

const (
	StatusRunning      Status = "RUNNING"
	StatusCompleted    Status = "COMPLETED"
	StatusCompensating Status = "COMPENSATING"
	StatusCompensated  Status = "COMPENSATED"
	StatusFailed       Status = "FAILED"
)

// RecordKind identifies an append-only saga journal event.
type RecordKind string

const (
	RecordSagaStarted           RecordKind = "SAGA_STARTED"
	RecordStepStarted           RecordKind = "STEP_STARTED"
	RecordStepCompleted         RecordKind = "STEP_COMPLETED"
	RecordStepFailed            RecordKind = "STEP_FAILED"
	RecordCompensationStarted   RecordKind = "COMPENSATION_STARTED"
	RecordCompensationCompleted RecordKind = "COMPENSATION_COMPLETED"
	RecordCompensationFailed    RecordKind = "COMPENSATION_FAILED"
	RecordSagaCompleted         RecordKind = "SAGA_COMPLETED"
	RecordSagaCompensated       RecordKind = "SAGA_COMPENSATED"
	RecordSagaFailed            RecordKind = "SAGA_FAILED"
)

// ErrSagaNotFound is returned when replaying a saga ID absent from the journal.
var ErrSagaNotFound = errors.New("saga: not found in journal")

// JournalRecord is a single durable write-ahead entry for a saga state transition.
type JournalRecord struct {
	Sequence     uint64          `json:"sequence"`
	Timestamp    time.Time       `json:"timestamp"`
	SagaID       string          `json:"saga_id"`
	Kind         RecordKind      `json:"kind"`
	StepName     string          `json:"step_name,omitempty"`
	FencingToken uint64          `json:"fencing_token"`
	Attempt      int             `json:"attempt,omitempty"`
	Payload      json.RawMessage `json:"payload,omitempty"`
	Error        string          `json:"error,omitempty"`
}

// State is the reconstructed state machine view built by replaying a saga's journal.
type State struct {
	SagaID           string
	Status           Status
	Input            json.RawMessage
	CompletedSteps   map[string]json.RawMessage
	CompletedOrder   []string
	CompensatedSteps map[string]bool
	LastFencingToken uint64
	FailedStep       string
	FailureReason    string
	RecordCount      int
}

// Journal provides durable append-only persistence for saga state transitions.
// When path == "", it operates in memory; otherwise every appended record is
// written and fsynced as a JSON line so a crashed orchestrator can resume cleanly.
type Journal struct {
	mu      sync.RWMutex
	clock   fencing.Clock
	path    string
	file    *os.File
	seq     uint64
	records []JournalRecord
	bySaga  map[string][]JournalRecord
}

// OpenJournal opens or creates a saga journal. Pass path == "" for in-memory mode.
func OpenJournal(path string, clk fencing.Clock) (*Journal, error) {
	if clk == nil {
		clk = fencing.RealClock{}
	}
	j := &Journal{
		clock:  clk,
		path:   path,
		bySaga: make(map[string][]JournalRecord),
	}
	if path != "" {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return nil, fmt.Errorf("saga journal: create dir: %w", err)
		}
		if err := j.loadFromDisk(path); err != nil {
			return nil, err
		}
		f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			return nil, fmt.Errorf("saga journal: open file: %w", err)
		}
		j.file = f
	}
	return j, nil
}

// Close flushes and closes the underlying journal file if file-backed.
func (j *Journal) Close() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.file != nil {
		err := j.file.Close()
		j.file = nil
		return err
	}
	return nil
}

func (j *Journal) loadFromDisk(path string) error {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("saga journal: open for replay: %w", err)
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var rec JournalRecord
		if err := json.Unmarshal(line, &rec); err != nil {
			return fmt.Errorf("saga journal: decode record: %w", err)
		}
		j.records = append(j.records, rec)
		j.bySaga[rec.SagaID] = append(j.bySaga[rec.SagaID], rec)
		if rec.Sequence > j.seq {
			j.seq = rec.Sequence
		}
	}
	return scanner.Err()
}

// Append durably records a saga state transition and returns the persisted record.
func (j *Journal) Append(rec JournalRecord) (JournalRecord, error) {
	j.mu.Lock()
	defer j.mu.Unlock()

	j.seq++
	rec.Sequence = j.seq
	if rec.Timestamp.IsZero() {
		rec.Timestamp = j.clock.Now()
	}
	rec.Payload = slices.Clone(rec.Payload)

	if j.file != nil {
		data, err := json.Marshal(rec)
		if err != nil {
			return JournalRecord{}, fmt.Errorf("saga journal: marshal: %w", err)
		}
		data = append(data, '\n')
		if _, err := j.file.Write(data); err != nil {
			return JournalRecord{}, fmt.Errorf("saga journal: write: %w", err)
		}
		if err := j.file.Sync(); err != nil {
			return JournalRecord{}, fmt.Errorf("saga journal: sync: %w", err)
		}
	}

	j.records = append(j.records, rec)
	j.bySaga[rec.SagaID] = append(j.bySaga[rec.SagaID], rec)
	return rec, nil
}

// RecordsFor returns a copy of all journal records belonging to sagaID in sequence order.
func (j *Journal) RecordsFor(sagaID string) []JournalRecord {
	j.mu.RLock()
	defer j.mu.RUnlock()

	src := j.bySaga[sagaID]
	if len(src) == 0 {
		return nil
	}
	out := make([]JournalRecord, len(src))
	for i, r := range src {
		r.Payload = slices.Clone(r.Payload)
		out[i] = r
	}
	return out
}

// Replay reconstructs the exact State of sagaID by folding all journal entries.
func (j *Journal) Replay(sagaID string) (*State, error) {
	recs := j.RecordsFor(sagaID)
	if len(recs) == 0 {
		return nil, fmt.Errorf("%w: %s", ErrSagaNotFound, sagaID)
	}

	st := &State{
		SagaID:           sagaID,
		Status:           StatusRunning,
		CompletedSteps:   make(map[string]json.RawMessage),
		CompensatedSteps: make(map[string]bool),
		RecordCount:      len(recs),
	}

	for _, r := range recs {
		if r.FencingToken > st.LastFencingToken {
			st.LastFencingToken = r.FencingToken
		}
		switch r.Kind {
		case RecordSagaStarted:
			st.Status = StatusRunning
			if len(r.Payload) > 0 {
				st.Input = slices.Clone(r.Payload)
			}
		case RecordStepCompleted:
			if _, exists := st.CompletedSteps[r.StepName]; !exists {
				st.CompletedOrder = append(st.CompletedOrder, r.StepName)
			}
			st.CompletedSteps[r.StepName] = slices.Clone(r.Payload)
		case RecordStepFailed:
			st.Status = StatusCompensating
			st.FailedStep = r.StepName
			st.FailureReason = r.Error
		case RecordCompensationStarted:
			st.Status = StatusCompensating
		case RecordCompensationCompleted:
			st.CompensatedSteps[r.StepName] = true
		case RecordCompensationFailed:
			st.FailureReason = r.Error
		case RecordSagaCompleted:
			st.Status = StatusCompleted
		case RecordSagaCompensated:
			st.Status = StatusCompensated
		case RecordSagaFailed:
			st.Status = StatusFailed
			if r.Error != "" {
				st.FailureReason = r.Error
			}
		}
	}
	return st, nil
}
