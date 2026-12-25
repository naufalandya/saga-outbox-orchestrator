package outbox

import (
	"context"
	"errors"
	"slices"
	"sync"
)

// ErrBrokerUnavailable is returned when the message broker is experiencing an outage.
var ErrBrokerUnavailable = errors.New("outbox: broker unavailable")

// Broker publishes outbox events to downstream subscribers.
type Broker interface {
	Publish(ctx context.Context, event Event) error
}

// SubscriberFunc handles an event delivered by the broker.
type SubscriberFunc func(ctx context.Context, event Event) error

// BrokerMetrics tracks broker publish and delivery behavior.
type BrokerMetrics struct {
	PublishedCount     uint64
	FailedPublishCount uint64
	DeliveriesCount    uint64
}

// SimulatedBroker is an in-process message broker supporting injectable outages
// and at-least-once duplicate redeliveries for deterministic chaos testing.
type SimulatedBroker struct {
	mu               sync.RWMutex
	down             bool
	failNextN        int
	extraDuplicates  int
	subscribers      map[string][]SubscriberFunc
	publishedHistory []Event
	metrics          BrokerMetrics
}

// NewSimulatedBroker creates a healthy SimulatedBroker.
func NewSimulatedBroker() *SimulatedBroker {
	return &SimulatedBroker{
		subscribers: make(map[string][]SubscriberFunc),
	}
}

// Subscribe registers handler for all events published to topic.
func (b *SimulatedBroker) Subscribe(topic string, handler SubscriberFunc) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.subscribers[topic] = append(b.subscribers[topic], handler)
}

// SetOutage toggles a simulated broker outage.
func (b *SimulatedBroker) SetOutage(down bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.down = down
}

// SetFailNextN configures the next n Publish calls to fail with ErrBrokerUnavailable.
func (b *SimulatedBroker) SetFailNextN(n int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.failNextN = max(0, n)
}

// SetDuplicateDeliveries configures each published event to be delivered
// (1 + extraCopies) times to every subscriber, simulating at-least-once redelivery.
func (b *SimulatedBroker) SetDuplicateDeliveries(extraCopies int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.extraDuplicates = max(0, extraCopies)
}

// Publish sends event to all subscribers of event.Topic (unless experiencing an outage).
func (b *SimulatedBroker) Publish(ctx context.Context, event Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	b.mu.Lock()
	if b.down {
		b.metrics.FailedPublishCount++
		b.mu.Unlock()
		return ErrBrokerUnavailable
	}
	if b.failNextN > 0 {
		b.failNextN--
		b.metrics.FailedPublishCount++
		b.mu.Unlock()
		return ErrBrokerUnavailable
	}
	subs := slices.Clone(b.subscribers[event.Topic])
	deliveries := 1 + b.extraDuplicates
	evCopy := event
	evCopy.Payload = slices.Clone(event.Payload)
	b.publishedHistory = append(b.publishedHistory, evCopy)
	b.metrics.PublishedCount++
	b.mu.Unlock()

	for _, sub := range subs {
		for i := 0; i < deliveries; i++ {
			b.mu.Lock()
			b.metrics.DeliveriesCount++
			b.mu.Unlock()
			if err := sub(ctx, evCopy); err != nil {
				return err
			}
		}
	}
	return nil
}

// Metrics returns a point-in-time snapshot of broker counters.
func (b *SimulatedBroker) Metrics() BrokerMetrics {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.metrics
}

// PublishedEvents returns a copy of all successfully published events in order.
func (b *SimulatedBroker) PublishedEvents() []Event {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return slices.Clone(b.publishedHistory)
}
