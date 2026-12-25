package outbox

import (
	"context"
	"sync"
	"time"

	"github.com/naufalandya/saga-outbox-orchestrator/internal/fencing"
)

// RelayConfig controls polling, batching, and retry backoff behavior.
type RelayConfig struct {
	PollInterval time.Duration
	BatchSize    int
	BaseBackoff  time.Duration
	MaxBackoff   time.Duration
	MaxAttempts  int
	Clock        fencing.Clock
}

func (c RelayConfig) withDefaults() RelayConfig {
	if c.PollInterval <= 0 {
		c.PollInterval = 25 * time.Millisecond
	}
	if c.BatchSize <= 0 {
		c.BatchSize = 64
	}
	if c.BaseBackoff <= 0 {
		c.BaseBackoff = 50 * time.Millisecond
	}
	if c.MaxBackoff <= 0 {
		c.MaxBackoff = 5 * time.Second
	}
	if c.MaxAttempts <= 0 {
		c.MaxAttempts = 8
	}
	if c.Clock == nil {
		c.Clock = fencing.RealClock{}
	}
	return c
}

// RelayBatchResult summarizes a single RelayOnce pass.
type RelayBatchResult struct {
	Scanned      int
	Published    int
	Failed       int
	DeadLettered int
}

// RelayMetrics tracks cumulative relay worker statistics.
type RelayMetrics struct {
	BatchesProcessed uint64
	EventsPublished  uint64
	PublishFailures  uint64
	DeadLettered     uint64
}

// Relay polls unpublished events from a transactional outbox Store and publishes
// them to a Broker with exponential backoff and dead-letter protection.
type Relay struct {
	store   *Store
	broker  Broker
	cfg     RelayConfig
	trigger chan struct{}

	mu      sync.RWMutex
	metrics RelayMetrics
}

// NewRelay constructs a new outbox Relay worker.
func NewRelay(store *Store, broker Broker, cfg RelayConfig) *Relay {
	return &Relay{
		store:   store,
		broker:  broker,
		cfg:     cfg.withDefaults(),
		trigger: make(chan struct{}, 1),
	}
}

// Trigger signals a running Relay to wake up immediately instead of waiting for PollInterval.
func (r *Relay) Trigger() {
	select {
	case r.trigger <- struct{}{}:
	default:
	}
}

// RelayOnce scans and attempts to publish one batch of due pending events.
func (r *Relay) RelayOnce(ctx context.Context) (RelayBatchResult, error) {
	if err := ctx.Err(); err != nil {
		return RelayBatchResult{}, err
	}

	now := r.cfg.Clock.Now()
	pending := r.store.FetchPending(now, r.cfg.BatchSize)
	res := RelayBatchResult{Scanned: len(pending)}

	for _, ev := range pending {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		if err := r.broker.Publish(ctx, ev); err != nil {
			res.Failed++
			backoff := r.computeBackoff(ev.Attempts)
			status, markErr := r.store.MarkRetry(ev.ID, now.Add(backoff), err.Error(), r.cfg.MaxAttempts)
			if markErr != nil {
				return res, markErr
			}
			if status == StatusDeadLetter {
				res.DeadLettered++
			}
			continue
		}
		if err := r.store.MarkPublished(ev.ID, r.cfg.Clock.Now()); err != nil {
			return res, err
		}
		res.Published++
	}

	r.mu.Lock()
	r.metrics.BatchesProcessed++
	r.metrics.EventsPublished += uint64(res.Published)
	r.metrics.PublishFailures += uint64(res.Failed)
	r.metrics.DeadLettered += uint64(res.DeadLettered)
	r.mu.Unlock()

	return res, nil
}

// Drain repeatedly runs RelayOnce until no due pending events remain or an error occurs.
func (r *Relay) Drain(ctx context.Context) (RelayBatchResult, error) {
	var total RelayBatchResult
	for {
		batch, err := r.RelayOnce(ctx)
		total.Scanned += batch.Scanned
		total.Published += batch.Published
		total.Failed += batch.Failed
		total.DeadLettered += batch.DeadLettered
		if err != nil {
			return total, err
		}
		if batch.Scanned == 0 || (batch.Published == 0 && batch.DeadLettered == 0) {
			return total, nil
		}
	}
}

// Run polls the outbox continuously until ctx is cancelled.
func (r *Relay) Run(ctx context.Context) error {
	ticker := time.NewTicker(r.cfg.PollInterval)
	defer ticker.Stop()

	for {
		if _, err := r.RelayOnce(ctx); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-r.trigger:
		case <-ticker.C:
		}
	}
}

func (r *Relay) computeBackoff(priorAttempts int) time.Duration {
	shift := min(priorAttempts, 30)
	d := r.cfg.BaseBackoff << shift
	if d <= 0 || d > r.cfg.MaxBackoff {
		return r.cfg.MaxBackoff
	}
	return d
}

// Metrics returns a snapshot of cumulative relay counters.
func (r *Relay) Metrics() RelayMetrics {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.metrics
}
