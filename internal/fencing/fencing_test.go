package fencing

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestLeaseCoordinator_MonotonicTokensAndTakeover(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC))
	coord := NewLeaseCoordinator(clk)

	l1, err := coord.Acquire("order-1", "worker-A", 10*time.Second)
	if err != nil {
		t.Fatalf("acquire l1 failed: %v", err)
	}
	if l1.Token != 1 {
		t.Fatalf("expected token 1, got %d", l1.Token)
	}

	// Active lease blocks competing worker.
	if _, err := coord.Acquire("order-1", "worker-B", 10*time.Second); !errors.Is(err, ErrLeaseHeld) {
		t.Fatalf("expected ErrLeaseHeld, got %v", err)
	}

	// Renew preserves token and extends TTL.
	clk.Advance(5 * time.Second)
	l1Renewed, err := coord.Renew("order-1", "worker-A", l1.Token, 10*time.Second)
	if err != nil {
		t.Fatalf("renew failed: %v", err)
	}
	if l1Renewed.Token != l1.Token {
		t.Fatalf("renew changed token: got %d, want %d", l1Renewed.Token, l1.Token)
	}

	// Advance past renewed expiry -> worker-B takes over with strictly higher token.
	clk.Advance(10 * time.Second)
	l2, err := coord.Acquire("order-1", "worker-B", 10*time.Second)
	if err != nil {
		t.Fatalf("takeover acquire failed: %v", err)
	}
	if l2.Token != 2 {
		t.Fatalf("expected token 2 on takeover, got %d", l2.Token)
	}

	// Worker-A can no longer renew expired/taken-over lease.
	if _, err := coord.Renew("order-1", "worker-A", l1.Token, 10*time.Second); !errors.Is(err, ErrLeaseOwnership) {
		t.Fatalf("expected ErrLeaseOwnership for stale worker, got %v", err)
	}

	// Release allows immediate acquisition with token 3.
	if err := coord.Release("order-1", "worker-B", l2.Token); err != nil {
		t.Fatalf("release failed: %v", err)
	}
	l3, err := coord.Acquire("order-1", "worker-C", 10*time.Second)
	if err != nil {
		t.Fatalf("acquire l3 failed: %v", err)
	}
	if l3.Token != 3 {
		t.Fatalf("expected token 3, got %d", l3.Token)
	}

	stats := coord.Stats()
	if stats.Acquisitions != 3 || stats.Takeovers != 1 || stats.Renewals != 1 || stats.Releases != 1 || stats.ContentionErrors != 1 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}

func TestFencedStore_RejectsGCPausedZombieWorker(t *testing.T) {
	clk := NewFakeClock(time.Time{})
	coord := NewLeaseCoordinator(clk)
	store := NewFencedStore(clk)

	// Worker A acquires lease (token=1) and writes initial value.
	leaseA, err := coord.Acquire("ledger", "worker-A", 5*time.Second)
	if err != nil {
		t.Fatalf("worker-A acquire failed: %v", err)
	}
	if err := store.Put("ledger", "balance", leaseA.Token, []byte("100")); err != nil {
		t.Fatalf("worker-A initial write failed: %v", err)
	}

	// Worker A hits a long GC pause (> 5s TTL). Lease expires.
	clk.Advance(12 * time.Second)

	// Worker B acquires lease (token=2) and commits new authoritative state.
	leaseB, err := coord.Acquire("ledger", "worker-B", 5*time.Second)
	if err != nil {
		t.Fatalf("worker-B acquire failed: %v", err)
	}
	if leaseB.Token <= leaseA.Token {
		t.Fatalf("expected strictly higher token: %d <= %d", leaseB.Token, leaseA.Token)
	}
	if err := store.Put("ledger", "balance", leaseB.Token, []byte("250")); err != nil {
		t.Fatalf("worker-B write failed: %v", err)
	}

	// Worker A wakes up from GC pause unaware its lease expired and tries to write with token=1.
	err = store.Put("ledger", "balance", leaseA.Token, []byte("corrupted-by-zombie"))
	if !errors.Is(err, ErrStaleFencingToken) {
		t.Fatalf("expected ErrStaleFencingToken, got %v", err)
	}

	var staleErr *StaleTokenError
	if !errors.As(err, &staleErr) {
		t.Fatalf("expected *StaleTokenError, got %T", err)
	}
	if staleErr.SuppliedToken != 1 || staleErr.HighestToken != 2 {
		t.Fatalf("unexpected stale error details: %+v", staleErr)
	}

	// Verify state was NOT corrupted.
	rec, ok := store.Get("ledger", "balance")
	if !ok {
		t.Fatal("expected record to exist")
	}
	if string(rec.Value) != "250" || rec.Token != 2 {
		t.Fatalf("state corrupted: got value=%q token=%d", string(rec.Value), rec.Token)
	}

	// Verify zero token is also rejected.
	if err := store.Put("ledger", "balance", 0, []byte("bad")); !errors.Is(err, ErrInvalidFencingToken) {
		t.Fatalf("expected ErrInvalidFencingToken for token 0, got %v", err)
	}
}

func TestFencedStore_ConcurrentLeaseContentionRace(t *testing.T) {
	clk := NewFakeClock(time.Time{})
	coord := NewLeaseCoordinator(clk)
	store := NewFencedStore(clk)

	const (
		workers = 16
		epochs  = 40
		ttl     = 100 * time.Millisecond
	)

	var (
		mu              sync.Mutex
		acceptedTokens  []uint64
		staleRejections atomic.Uint64
		wg              sync.WaitGroup
	)

	// Collect old leases to simulate delayed zombie writes racing with active leaders.
	staleCh := make(chan Lease, workers*epochs)

	for e := 0; e < epochs; e++ {
		if e > 0 {
			clk.Advance(ttl + time.Millisecond)
		}
		var epochWG sync.WaitGroup
		for w := 0; w < workers; w++ {
			epochWG.Add(1)
			go func(workerID, epoch int) {
				defer epochWG.Done()
				holder := fmt.Sprintf("worker-%d", workerID)
				lease, err := coord.Acquire("hot-shard", holder, ttl)
				if err != nil {
					if !errors.Is(err, ErrLeaseHeld) {
						t.Errorf("unexpected acquire error: %v", err)
					}
					return
				}
				payload := []byte(fmt.Sprintf("epoch=%d,holder=%s,token=%d", epoch, holder, lease.Token))
				if err := store.Put("hot-shard", "state", lease.Token, payload); err != nil {
					if errors.Is(err, ErrStaleFencingToken) {
						staleRejections.Add(1)
					} else {
						t.Errorf("unexpected put error: %v", err)
					}
					return
				}
				mu.Lock()
				acceptedTokens = append(acceptedTokens, lease.Token)
				mu.Unlock()
				staleCh <- lease
			}(w, e)
		}
		epochWG.Wait()

		// Fire delayed zombie writes from previous epochs concurrently with next epoch.
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case oldLease := <-staleCh:
					if oldLease.Token < store.HighestToken("hot-shard") {
						err := store.Put("hot-shard", "state", oldLease.Token, []byte("zombie"))
						if errors.Is(err, ErrStaleFencingToken) {
							staleRejections.Add(1)
						} else if err == nil {
							t.Errorf("zombie write with stale token %d succeeded against highest %d",
								oldLease.Token, store.HighestToken("hot-shard"))
						}
					}
				default:
					return
				}
			}
		}()
	}
	wg.Wait()

	if len(acceptedTokens) != epochs {
		t.Fatalf("expected %d accepted epoch writes, got %d", epochs, len(acceptedTokens))
	}
	for i := 1; i < len(acceptedTokens); i++ {
		if acceptedTokens[i] <= acceptedTokens[i-1] {
			t.Fatalf("accepted tokens not strictly monotonic: %v", acceptedTokens)
		}
	}
	if staleRejections.Load() == 0 {
		t.Fatal("expected at least one stale fencing token rejection")
	}
}

func TestFencedStore_UpdateDeleteAndFence(t *testing.T) {
	clk := NewFakeClock(time.Time{})
	store := NewFencedStore(clk)

	if err := store.Update("s1", "counter", 5, func(cur []byte, exists bool) ([]byte, error) {
		if exists {
			t.Fatalf("expected non-existent key, got %q", string(cur))
		}
		return []byte("1"), nil
	}); err != nil {
		t.Fatalf("initial Update failed: %v", err)
	}

	// Fencing with token 10 blocks older token 5 on Update and Delete.
	if err := store.Fence("s1", 10); err != nil {
		t.Fatalf("Fence failed: %v", err)
	}
	if err := store.Update("s1", "counter", 5, func(cur []byte, exists bool) ([]byte, error) {
		return []byte("2"), nil
	}); !errors.Is(err, ErrStaleFencingToken) {
		t.Fatalf("expected ErrStaleFencingToken on Update, got %v", err)
	}
	if err := store.Delete("s1", "counter", 9); !errors.Is(err, ErrStaleFencingToken) {
		t.Fatalf("expected ErrStaleFencingToken on Delete, got %v", err)
	}
	if err := store.Delete("s1", "counter", 10); err != nil {
		t.Fatalf("Delete with valid token failed: %v", err)
	}
	if _, ok := store.Get("s1", "counter"); ok {
		t.Fatal("expected key deleted")
	}
}

func BenchmarkFencedStorePut(b *testing.B) {
	store := NewFencedStore(nil)
	payload := []byte(`{"status":"confirmed","amount":9900}`)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := store.Put("order-bench", "state", uint64(i+1), payload); err != nil {
			b.Fatal(err)
		}
	}
}
