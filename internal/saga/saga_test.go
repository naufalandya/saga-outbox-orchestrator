package saga

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/naufalandya/saga-outbox-orchestrator/internal/fencing"
	"github.com/naufalandya/saga-outbox-orchestrator/internal/outbox"
)

func mustOrderJSON(t testing.TB, id string) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(OrderInput{
		OrderID:     id,
		CustomerID:  "cust-42",
		SKU:         "SKU-LAPTOP-16",
		Quantity:    1,
		AmountCents: 189900,
	})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestSaga_CleanFourStepOrderWorkflow(t *testing.T) {
	ctx := context.Background()
	clk := fencing.NewFakeClock(time.Time{})
	coord := fencing.NewLeaseCoordinator(clk)
	fStore := fencing.NewFencedStore(clk)
	oStore, err := outbox.NewStore("", clk)
	if err != nil {
		t.Fatal(err)
	}
	journal, err := OpenJournal(filepath.Join(t.TempDir(), "saga.jsonl"), clk)
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()

	wf := NewOrderWorkflow(fStore, oStore, OrderFaults{})
	orch := NewOrchestrator("orch-1", journal, coord, fStore, 30*time.Second)

	res, err := orch.Execute(ctx, "ord-100", wf.Definition(), mustOrderJSON(t, "ord-100"), RunOptions{})
	if err != nil {
		t.Fatalf("Execute failed: %v", err)
	}
	if res.Status != StatusCompleted {
		t.Fatalf("expected COMPLETED, got %s", res.Status)
	}
	wantSteps := []string{"ReserveInventory", "AuthorizePayment", "BookShipment", "ConfirmOrder"}
	if !slices.Equal(res.ExecutedSteps, wantSteps) {
		t.Fatalf("executed steps=%v, want %v", res.ExecutedSteps, wantSteps)
	}
	if _, ok := oStore.GetEvent("ev-order-confirmed-ord-100"); !ok {
		t.Fatal("expected order.confirmed event in transactional outbox")
	}
}

func TestSaga_Step3FailureTriggersReverseCompensation(t *testing.T) {
	ctx := context.Background()
	clk := fencing.NewFakeClock(time.Time{})
	coord := fencing.NewLeaseCoordinator(clk)
	fStore := fencing.NewFencedStore(clk)
	oStore, _ := outbox.NewStore("", clk)
	journal, _ := OpenJournal("", clk)

	wf := NewOrderWorkflow(fStore, oStore, OrderFaults{
		FailStep:  "BookShipment",
		FailError: errors.New("carrier API 503: no delivery slots"),
	})
	orch := NewOrchestrator("orch-1", journal, coord, fStore, 30*time.Second)

	res, err := orch.Execute(ctx, "ord-200", wf.Definition(), mustOrderJSON(t, "ord-200"), RunOptions{})
	if err != nil {
		t.Fatalf("Execute returned unexpected error: %v", err)
	}
	if res.Status != StatusCompensated {
		t.Fatalf("expected COMPENSATED, got %s", res.Status)
	}
	wantComp := []string{"AuthorizePayment", "ReserveInventory"}
	if !slices.Equal(res.CompensatedSteps, wantComp) {
		t.Fatalf("compensated order=%v, want reverse %v", res.CompensatedSteps, wantComp)
	}

	// Verify both payment and inventory were reverted in FencedStore.
	payRec, _ := fStore.Get("saga:ord-200", "payment")
	invRec, _ := fStore.Get("saga:ord-200", "inventory")
	if !strings.Contains(string(payRec.Value), "REFUNDED") {
		t.Fatalf("expected payment REFUNDED, got %s", string(payRec.Value))
	}
	if !strings.Contains(string(invRec.Value), "RELEASED") {
		t.Fatalf("expected inventory RELEASED, got %s", string(invRec.Value))
	}
	if _, ok := oStore.GetEvent("ev-order-confirmed-ord-200"); ok {
		t.Fatal("compensated order must NOT emit order.confirmed event")
	}
}

func TestSaga_CrashMidExecutionResumesWithoutDuplicates(t *testing.T) {
	ctx := context.Background()
	clk := fencing.NewFakeClock(time.Time{})
	coord := fencing.NewLeaseCoordinator(clk)
	fStore := fencing.NewFencedStore(clk)
	oStore, _ := outbox.NewStore("", clk)
	journalPath := filepath.Join(t.TempDir(), "crash-resume.jsonl")

	// Instance 1 runs Steps 1 & 2, then crashes (SIGKILL) while holding its lease.
	j1, err := OpenJournal(journalPath, clk)
	if err != nil {
		t.Fatal(err)
	}
	wf := NewOrderWorkflow(fStore, oStore, OrderFaults{})
	orch1 := NewOrchestrator("orch-primary", j1, coord, fStore, 10*time.Second)

	res1, err := orch1.Execute(ctx, "ord-crash", wf.Definition(), mustOrderJSON(t, "ord-crash"), RunOptions{
		CrashAfterStep: "AuthorizePayment",
		KeepLease:      true,
	})
	if !errors.Is(err, ErrSimulatedCrash) {
		t.Fatalf("expected ErrSimulatedCrash, got %v", err)
	}
	if len(res1.ExecutedSteps) != 2 {
		t.Fatalf("expected 2 executed steps before crash, got %v", res1.ExecutedSteps)
	}
	_ = j1.Close()

	// Wait for dead primary's lease to expire, then boot standby orchestrator on same journal.
	clk.Advance(15 * time.Second)
	j2, err := OpenJournal(journalPath, clk)
	if err != nil {
		t.Fatal(err)
	}
	defer j2.Close()

	orch2 := NewOrchestrator("orch-standby", j2, coord, fStore, 10*time.Second)
	res2, err := orch2.Execute(ctx, "ord-crash", wf.Definition(), mustOrderJSON(t, "ord-crash"), RunOptions{})
	if err != nil {
		t.Fatalf("resume Execute failed: %v", err)
	}
	if !res2.ResumedFromCrash || res2.Status != StatusCompleted {
		t.Fatalf("expected resumed COMPLETED, got %+v", res2)
	}
	if res2.FencingToken <= res1.FencingToken {
		t.Fatalf("standby must hold higher fencing token: %d <= %d", res2.FencingToken, res1.FencingToken)
	}
	if !slices.Equal(res2.SkippedSteps, []string{"ReserveInventory", "AuthorizePayment"}) {
		t.Fatalf("expected steps 1-2 skipped on resume, got %v", res2.SkippedSteps)
	}
	if !slices.Equal(res2.ExecutedSteps, []string{"BookShipment", "ConfirmOrder"}) {
		t.Fatalf("expected only steps 3-4 executed on resume, got %v", res2.ExecutedSteps)
	}

	// Prove zero duplicate step executions across the crash boundary.
	for _, name := range []string{"ReserveInventory", "AuthorizePayment", "BookShipment", "ConfirmOrder"} {
		if got := wf.StepExecCount(name); got != 1 {
			t.Fatalf("step %s executed %d times across crash-resume, want exactly 1", name, got)
		}
	}
}

func TestSaga_CrashMidCompensationResumesCleanly(t *testing.T) {
	ctx := context.Background()
	clk := fencing.NewFakeClock(time.Time{})
	coord := fencing.NewLeaseCoordinator(clk)
	fStore := fencing.NewFencedStore(clk)
	oStore, _ := outbox.NewStore("", clk)
	journalPath := filepath.Join(t.TempDir(), "comp-crash.jsonl")

	j1, _ := OpenJournal(journalPath, clk)
	wf := NewOrderWorkflow(fStore, oStore, OrderFaults{FailStep: "BookShipment"})
	orch1 := NewOrchestrator("orch-1", j1, coord, fStore, 10*time.Second)

	_, err := orch1.Execute(ctx, "ord-comp-crash", wf.Definition(), mustOrderJSON(t, "ord-comp-crash"), RunOptions{
		CrashAfterCompensation: "AuthorizePayment",
		KeepLease:              true,
	})
	if !errors.Is(err, ErrSimulatedCrash) {
		t.Fatalf("expected ErrSimulatedCrash mid-compensation, got %v", err)
	}
	_ = j1.Close()

	clk.Advance(15 * time.Second)
	j2, _ := OpenJournal(journalPath, clk)
	defer j2.Close()
	orch2 := NewOrchestrator("orch-2", j2, coord, fStore, 10*time.Second)

	res2, err := orch2.Execute(ctx, "ord-comp-crash", wf.Definition(), mustOrderJSON(t, "ord-comp-crash"), RunOptions{})
	if err != nil {
		t.Fatalf("resume mid-compensation failed: %v", err)
	}
	if res2.Status != StatusCompensated {
		t.Fatalf("expected COMPENSATED after resume, got %s", res2.Status)
	}
	if !slices.Equal(res2.CompensatedSteps, []string{"ReserveInventory"}) {
		t.Fatalf("expected only ReserveInventory remaining to compensate, got %v", res2.CompensatedSteps)
	}
	if wf.CompExecCount("AuthorizePayment") != 1 || wf.CompExecCount("ReserveInventory") != 1 {
		t.Fatalf("duplicate compensation detected: pay=%d inv=%d",
			wf.CompExecCount("AuthorizePayment"), wf.CompExecCount("ReserveInventory"))
	}
}

func TestSaga_ZombieOrchestratorFencedWithoutCompensatingLeader(t *testing.T) {
	ctx := context.Background()
	clk := fencing.NewFakeClock(time.Time{})
	coord := fencing.NewLeaseCoordinator(clk)
	fStore := fencing.NewFencedStore(clk)
	oStore, _ := outbox.NewStore("", clk)
	journal, _ := OpenJournal("", clk)

	wf := NewOrderWorkflow(fStore, oStore, OrderFaults{})
	zombieOrch := NewOrchestrator("orch-zombie", journal, coord, fStore, 5*time.Second)
	leaderOrch := NewOrchestrator("orch-leader", journal, coord, fStore, 5*time.Second)

	// Zombie acquires token 1, then pauses past TTL.
	zombieLease, err := coord.Acquire("saga:ord-split", "orch-zombie", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	clk.Advance(10 * time.Second)

	// Leader acquires token 2 and runs the full saga cleanly.
	leaderRes, err := leaderOrch.Execute(ctx, "ord-split", wf.Definition(), mustOrderJSON(t, "ord-split"), RunOptions{})
	if err != nil {
		t.Fatalf("leader Execute failed: %v", err)
	}
	if leaderRes.Status != StatusCompleted || leaderRes.FencingToken != 2 {
		t.Fatalf("unexpected leader result: %+v", leaderRes)
	}

	// Zombie wakes up with stale token 1 and tries to execute the saga.
	_, err = zombieOrch.ExecuteWithLease(ctx, "ord-split", zombieLease, wf.Definition(), mustOrderJSON(t, "ord-split"), RunOptions{})
	if !errors.Is(err, ErrOrchestratorFenced) || !errors.Is(err, fencing.ErrStaleFencingToken) {
		t.Fatalf("expected ErrOrchestratorFenced wrapping ErrStaleFencingToken, got %v", err)
	}

	// Leader's committed state must be untouched and zero compensations run.
	if wf.CompExecCount("AuthorizePayment") != 0 || wf.CompExecCount("ReserveInventory") != 0 {
		t.Fatal("zombie orchestrator must never compensate leader state")
	}
	orderRec, ok := fStore.Get("saga:ord-split", "order")
	if !ok || !strings.Contains(string(orderRec.Value), "CONFIRMED") {
		t.Fatalf("expected leader CONFIRMED order intact, got ok=%v val=%q", ok, string(orderRec.Value))
	}
}

func TestSaga_TransientFailureRetriesAndCompletes(t *testing.T) {
	ctx := context.Background()
	clk := fencing.NewFakeClock(time.Time{})
	coord := fencing.NewLeaseCoordinator(clk)
	fStore := fencing.NewFencedStore(clk)
	oStore, _ := outbox.NewStore("", clk)
	journal, _ := OpenJournal("", clk)

	wf := NewOrderWorkflow(fStore, oStore, OrderFaults{
		FailStepTransient: map[string]int{
			"AuthorizePayment": 2, // fails twice, succeeds on 3rd attempt (MaxRetries=2)
		},
	})
	orch := NewOrchestrator("orch-retry", journal, coord, fStore, 30*time.Second)

	res, err := orch.Execute(ctx, "ord-retry", wf.Definition(), mustOrderJSON(t, "ord-retry"), RunOptions{})
	if err != nil {
		t.Fatalf("Execute failed: %v", err)
	}
	if res.Status != StatusCompleted {
		t.Fatalf("expected COMPLETED after transient retries, got %s", res.Status)
	}
	if got := wf.StepExecCount("AuthorizePayment"); got != 3 {
		t.Fatalf("expected 3 attempts for AuthorizePayment, got %d", got)
	}
	if wf.CompExecCount("ReserveInventory") != 0 {
		t.Fatal("transient recovery must not trigger compensation")
	}
}

func BenchmarkFourStepOrderSaga(b *testing.B) {
	ctx := context.Background()
	clk := fencing.NewFakeClock(time.Time{})
	coord := fencing.NewLeaseCoordinator(clk)
	fStore := fencing.NewFencedStore(clk)
	oStore, _ := outbox.NewStore("", clk)
	journal, _ := OpenJournal("", clk)
	wf := NewOrderWorkflow(fStore, oStore, OrderFaults{})
	def := wf.Definition()
	orch := NewOrchestrator("orch-bench", journal, coord, fStore, 30*time.Second)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := fmt.Sprintf("ord-bench-%d", i)
		payload := mustOrderJSON(b, id)
		res, err := orch.Execute(ctx, id, def, payload, RunOptions{})
		if err != nil || res.Status != StatusCompleted {
			b.Fatalf("bench saga failed: status=%s err=%v", res.Status, err)
		}
	}
}
