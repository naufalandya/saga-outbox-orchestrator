package outbox

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/naufalandya/saga-outbox-orchestrator/internal/fencing"
)

// ProcessedRecord records a deduplicated consumer inbox entry.
type ProcessedRecord struct {
	EventID     string    `json:"event_id"`
	Topic       string    `json:"topic"`
	EventType   string    `json:"event_type"`
	ProcessedAt time.Time `json:"processed_at"`
}

// InboxMetrics tracks deduplication and processing outcomes.
type InboxMetrics struct {
	ProcessedCount    uint64
	DuplicatesSkipped uint64
	FailedCount       uint64
}

// IdempotentInbox enforces exactly-once side-effect semantics under at-least-once
// broker delivery by tracking processed_event_ids.
type IdempotentInbox struct {
	mu        sync.Mutex
	clock     fencing.Clock
	walPath   string
	walFile   *os.File
	processed map[string]ProcessedRecord
	metrics   InboxMetrics
}

// NewIdempotentInbox creates an inbox backed by optional durable JSONL file walPath.
func NewIdempotentInbox(walPath string, clk fencing.Clock) (*IdempotentInbox, error) {
	if clk == nil {
		clk = fencing.RealClock{}
	}
	in := &IdempotentInbox{
		clock:     clk,
		walPath:   walPath,
		processed: make(map[string]ProcessedRecord),
	}
	if walPath != "" {
		if err := os.MkdirAll(filepath.Dir(walPath), 0o755); err != nil {
			return nil, fmt.Errorf("inbox: create dir: %w", err)
		}
		if err := in.replayWAL(walPath); err != nil {
			return nil, err
		}
		f, err := os.OpenFile(walPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			return nil, fmt.Errorf("inbox: open wal: %w", err)
		}
		in.walFile = f
	}
	return in, nil
}

// Close closes the optional WAL file.
func (in *IdempotentInbox) Close() error {
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.walFile != nil {
		err := in.walFile.Close()
		in.walFile = nil
		return err
	}
	return nil
}

func (in *IdempotentInbox) replayWAL(path string) error {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("inbox: open wal for replay: %w", err)
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var rec ProcessedRecord
		if err := json.Unmarshal(line, &rec); err != nil {
			return fmt.Errorf("inbox: decode record: %w", err)
		}
		in.processed[rec.EventID] = rec
	}
	return scanner.Err()
}

// Process executes handler at most once for event.ID.
// Returns applied=true if the event was newly processed, or applied=false if it
// was skipped as a duplicate. If handler returns an error, the event is NOT
// marked processed so a subsequent redelivery can retry safely.
func (in *IdempotentInbox) Process(ctx context.Context, event Event, handler func(ctx context.Context, event Event) error) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}

	in.mu.Lock()
	defer in.mu.Unlock()

	if _, seen := in.processed[event.ID]; seen {
		in.metrics.DuplicatesSkipped++
		return false, nil
	}

	if err := handler(ctx, event); err != nil {
		in.metrics.FailedCount++
		return false, err
	}

	rec := ProcessedRecord{
		EventID:     event.ID,
		Topic:       event.Topic,
		EventType:   event.EventType,
		ProcessedAt: in.clock.Now(),
	}
	if in.walFile != nil {
		data, err := json.Marshal(rec)
		if err != nil {
			return false, fmt.Errorf("inbox: marshal record: %w", err)
		}
		data = append(data, '\n')
		if _, err := in.walFile.Write(data); err != nil {
			return false, fmt.Errorf("inbox: write wal: %w", err)
		}
		if err := in.walFile.Sync(); err != nil {
			return false, fmt.Errorf("inbox: sync wal: %w", err)
		}
	}

	in.processed[event.ID] = rec
	in.metrics.ProcessedCount++
	return true, nil
}

// HasProcessed reports whether eventID is present in processed_event_ids.
func (in *IdempotentInbox) HasProcessed(eventID string) bool {
	in.mu.Lock()
	defer in.mu.Unlock()
	_, ok := in.processed[eventID]
	return ok
}

// Metrics returns a snapshot of inbox counters.
func (in *IdempotentInbox) Metrics() InboxMetrics {
	in.mu.Lock()
	defer in.mu.Unlock()
	return in.metrics
}
