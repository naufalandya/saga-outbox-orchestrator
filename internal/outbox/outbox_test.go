package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/naufalandya/saga-outbox-orchestrator/internal/fencing"
)

func TestStore_AtomicCommitAndRollback(t *testing.T) {
	ctx := context.Background()
	walPath := filepath.Join(t.TempDir(), "outbox.wal")
	clk := fencing.NewFakeClock(time.Time{})

	store, err := NewStore(walPath, clk)
	if err != nil {
		t.Fatalf("NewStore failed: %v", err)
	}

	// Failed transaction rolls back BOTH state and outbox event.
	err = store.CommitTx(ctx, func(tx *Tx) error {
		tx.PutState("order:bad", []byte(`{"status":"created"}`))
		if err := tx.AppendEvent(Event{
			ID:        "ev-rollback",
			Topic:     "orders",
			EventType: "order.created",
			Payload:   json.RawMessage(`{"order_id":"bad"}`),
		}); err != nil {
			return err
		}
		return errors.New("db constraint violation")
	})
	if err == nil {
		t.Fatal("expected rollback error")
	}
	if _, ok := store.GetState("order:bad"); ok {
		t.Fatal("rolled-back state leaked into store")
	}
	if _, ok := store.GetEvent("ev-rollback"); ok {
		t.Fatal("rolled-back event leaked into outbox")
	}

	// Successful transaction commits state + event atomically.
	err = store.CommitTx(ctx, func(tx *Tx) error {
		tx.PutState("order:1", []byte(`{"status":"confirmed"}`))
		return tx.AppendEvent(Event{
			ID:            "ev-1",
			AggregateType: "order",
			AggregateID:   "1",
			Topic:         "orders",
			EventType:     "order.confirmed",
			Payload:       json.RawMessage(`{"order_id":"1"}`),
		})
	})
	if err != nil {
		t.Fatalf("CommitTx failed: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Reopen from WAL to prove durability across process restart.
	reloaded, err := NewStore(walPath, clk)
	if err != nil {
		t.Fatalf("reopen NewStore failed: %v", err)
	}
	defer reloaded.Close()

	val, ok := reloaded.GetState("order:1")
	if !ok || string(val) != `{"status":"confirmed"}` {
		t.Fatalf("expected persisted state, got ok=%v val=%q", ok, string(val))
	}
	ev, ok := reloaded.GetEvent("ev-1")
	if !ok || ev.Status != StatusPending {
		t.Fatalf("expected pending persisted event, got ok=%v status=%s", ok, ev.Status)
	}
}

func TestRelay_BrokerOutageRecoveryZeroLoss(t *testing.T) {
	ctx := context.Background()
	clk := fencing.NewFakeClock(time.Time{})
	store, err := NewStore("", clk)
	if err != nil {
		t.Fatalf("NewStore failed: %v", err)
	}
	broker := NewSimulatedBroker()
	inbox, err := NewIdempotentInbox("", clk)
	if err != nil {
		t.Fatalf("NewIdempotentInbox failed: %v", err)
	}

	var applied atomic.Int64
	broker.Subscribe("orders", func(ctx context.Context, ev Event) error {
		ok, err := inbox.Process(ctx, ev, func(ctx context.Context, e Event) error {
			applied.Add(1)
			return nil
		})
		if err != nil {
			return err
		}
		if !ok {
			t.Errorf("unexpected duplicate for %s", ev.ID)
		}
		return nil
	})

	// Inject full broker outage BEFORE committing 25 orders.
	broker.SetOutage(true)

	const totalOrders = 25
	for i := 0; i < totalOrders; i++ {
		id := fmt.Sprintf("ord-%03d", i)
		err := store.CommitTx(ctx, func(tx *Tx) error {
			tx.PutState(id, []byte(`{"status":"paid"}`))
			return tx.AppendEvent(Event{
				ID:        "ev-" + id,
				Topic:     "orders",
				EventType: "order.paid",
				Payload:   json.RawMessage(fmt.Sprintf(`{"id":%q}`, id)),
			})
		})
		if err != nil {
			t.Fatalf("commit %s failed: %v", id, err)
		}
	}

	relay := NewRelay(store, broker, RelayConfig{
		BatchSize:   10,
		BaseBackoff: 100 * time.Millisecond,
		MaxBackoff:  1 * time.Second,
		MaxAttempts: 5,
		Clock:       clk,
	})

	// Attempt relay during outage -> all scanned events fail and schedule backoff retry.
	res, err := relay.RelayOnce(ctx)
	if err != nil {
		t.Fatalf("RelayOnce during outage returned fatal error: %v", err)
	}
	if res.Failed != 10 || res.Published != 0 {
		t.Fatalf("expected 10 failed publishes, got %+v", res)
	}

	// Broker recovers and backoff window elapses -> drain all 25 events with zero loss.
	broker.SetOutage(false)
	clk.Advance(200 * time.Millisecond)

	drainRes, err := relay.Drain(ctx)
	if err != nil {
		t.Fatalf("Drain failed: %v", err)
	}
	if drainRes.Published != totalOrders {
		t.Fatalf("expected %d published after recovery, got %d", totalOrders, drainRes.Published)
	}
	if applied.Load() != totalOrders {
		t.Fatalf("expected %d applied events, got %d", totalOrders, applied.Load())
	}
	stats := store.Stats()
	if stats.PendingEvents != 0 || stats.PublishedEvents != totalOrders || stats.DeadLetterEvents != 0 {
		t.Fatalf("unexpected store stats: %+v", stats)
	}
}

func TestIdempotentInbox_DeduplicatesAtLeastOnceRedelivery(t *testing.T) {
	ctx := context.Background()
	clk := fencing.NewFakeClock(time.Time{})
	store, _ := NewStore("", clk)
	broker := NewSimulatedBroker()
	broker.SetDuplicateDeliveries(2) // 3 total deliveries per published event.

	inboxPath := filepath.Join(t.TempDir(), "inbox.wal")
	inbox, err := NewIdempotentInbox(inboxPath, clk)
	if err != nil {
		t.Fatalf("NewIdempotentInbox failed: %v", err)
	}
	defer inbox.Close()

	var sideEffects atomic.Int64
	broker.Subscribe("payments", func(ctx context.Context, ev Event) error {
		_, err := inbox.Process(ctx, ev, func(ctx context.Context, e Event) error {
			sideEffects.Add(1)
			return nil
		})
		return err
	})

	const numEvents = 40
	for i := 0; i < numEvents; i++ {
		if err := store.CommitTx(ctx, func(tx *Tx) error {
			return tx.AppendEvent(Event{
				ID:        fmt.Sprintf("pay-%d", i),
				Topic:     "payments",
				EventType: "payment.captured",
				Payload:   json.RawMessage(`{"cents":5000}`),
			})
		}); err != nil {
			t.Fatalf("commit failed: %v", err)
		}
	}

	relay := NewRelay(store, broker, RelayConfig{Clock: clk, BatchSize: 64})
	if _, err := relay.Drain(ctx); err != nil {
		t.Fatalf("drain failed: %v", err)
	}

	if sideEffects.Load() != numEvents {
		t.Fatalf("expected exactly %d side effects, got %d", numEvents, sideEffects.Load())
	}
	if bm := broker.Metrics(); bm.DeliveriesCount != numEvents*3 {
		t.Fatalf("expected %d raw deliveries, got %d", numEvents*3, bm.DeliveriesCount)
	}
	if im := inbox.Metrics(); im.ProcessedCount != numEvents || im.DuplicatesSkipped != numEvents*2 {
		t.Fatalf("unexpected inbox metrics: %+v", im)
	}
}

func TestOutboxRelay_ConcurrentCommitAndRun(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store, _ := NewStore("", nil)
	broker := NewSimulatedBroker()
	inbox, _ := NewIdempotentInbox("", nil)

	var processed atomic.Int64
	broker.Subscribe("orders", func(ctx context.Context, ev Event) error {
		_, err := inbox.Process(ctx, ev, func(ctx context.Context, e Event) error {
			processed.Add(1)
			return nil
		})
		return err
	})

	relay := NewRelay(store, broker, RelayConfig{
		PollInterval: 5 * time.Millisecond,
		BatchSize:    32,
	})

	relayDone := make(chan error, 1)
	go func() {
		relayDone <- relay.Run(ctx)
	}()

	const workers = 8
	const perWorker = 25
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				evID := fmt.Sprintf("w%d-e%d", id, i)
				if err := store.CommitTx(ctx, func(tx *Tx) error {
					tx.PutState(evID, []byte("ok"))
					return tx.AppendEvent(Event{
						ID:        evID,
						Topic:     "orders",
						EventType: "order.created",
						Payload:   json.RawMessage(`{}`),
					})
				}); err != nil {
					t.Errorf("CommitTx failed: %v", err)
				}
				relay.Trigger()
			}
		}(w)
	}
	wg.Wait()

	deadline := time.Now().Add(3 * time.Second)
	for processed.Load() < workers*perWorker && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-relayDone

	if processed.Load() != workers*perWorker {
		t.Fatalf("expected %d processed events, got %d", workers*perWorker, processed.Load())
	}
}

func TestRelay_DeadLettersAfterMaxAttempts(t *testing.T) {
	ctx := context.Background()
	clk := fencing.NewFakeClock(time.Time{})
	store, _ := NewStore("", clk)
	broker := NewSimulatedBroker()
	broker.SetOutage(true)

	_ = store.CommitTx(ctx, func(tx *Tx) error {
		return tx.AppendEvent(Event{
			ID:        "ev-dlq",
			Topic:     "orders",
			EventType: "order.failed",
			Payload:   json.RawMessage(`{}`),
		})
	})

	relay := NewRelay(store, broker, RelayConfig{
		BatchSize:   10,
		BaseBackoff: 50 * time.Millisecond,
		MaxBackoff:  500 * time.Millisecond,
		MaxAttempts: 3,
		Clock:       clk,
	})

	for i := 0; i < 3; i++ {
		if i > 0 {
			clk.Advance(time.Second)
		}
		if _, err := relay.RelayOnce(ctx); err != nil {
			t.Fatalf("RelayOnce %d failed: %v", i, err)
		}
	}

	ev, ok := store.GetEvent("ev-dlq")
	if !ok || ev.Status != StatusDeadLetter || ev.Attempts != 3 {
		t.Fatalf("expected DEAD_LETTER after 3 attempts, got ok=%v status=%s attempts=%d", ok, ev.Status, ev.Attempts)
	}
	if st := store.Stats(); st.DeadLetterEvents != 1 || st.PendingEvents != 0 {
		t.Fatalf("unexpected store stats: %+v", st)
	}
}

func BenchmarkOutboxCommitRelayInbox(b *testing.B) {
	ctx := context.Background()
	store, _ := NewStore("", nil)
	broker := NewSimulatedBroker()
	inbox, _ := NewIdempotentInbox("", nil)
	broker.Subscribe("orders", func(ctx context.Context, ev Event) error {
		_, err := inbox.Process(ctx, ev, func(ctx context.Context, e Event) error { return nil })
		return err
	})
	relay := NewRelay(store, broker, RelayConfig{BatchSize: 64})
	payload := json.RawMessage(`{"order_id":"ord-bench","amount_cents":12500}`)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := fmt.Sprintf("ev-%d", i)
		if err := store.CommitTx(ctx, func(tx *Tx) error {
			tx.PutState(id, payload)
			return tx.AppendEvent(Event{
				ID:        id,
				Topic:     "orders",
				EventType: "order.confirmed",
				Payload:   payload,
			})
		}); err != nil {
			b.Fatal(err)
		}
		if _, err := relay.RelayOnce(ctx); err != nil {
			b.Fatal(err)
		}
	}
}
