package sim

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/naufalandya/saga-outbox-orchestrator/internal/fencing"
	"github.com/naufalandya/saga-outbox-orchestrator/internal/outbox"
	"github.com/naufalandya/saga-outbox-orchestrator/internal/saga"
)

// ScenarioResult records the verified outcome and metrics of one chaos scenario.
type ScenarioResult struct {
	ID         int            `json:"id"`
	Slug       string         `json:"slug"`
	Name       string         `json:"name"`
	Passed     bool           `json:"passed"`
	DurationMS float64        `json:"duration_ms"`
	Invariant  string         `json:"invariant"`
	Summary    string         `json:"summary"`
	Metrics    map[string]any `json:"metrics"`
	Error      string         `json:"error,omitempty"`
}

// Report aggregates all 8 chaos scenarios and environment metadata.
type Report struct {
	GeneratedAt     time.Time        `json:"generated_at"`
	GoVersion       string           `json:"go_version"`
	GOOS            string           `json:"goos"`
	GOARCH          string           `json:"goarch"`
	NumCPU          int              `json:"num_cpu"`
	TotalScenarios  int              `json:"total_scenarios"`
	PassedCount     int              `json:"passed_count"`
	FailedCount     int              `json:"failed_count"`
	TotalDurationMS float64          `json:"total_duration_ms"`
	Scenarios       []ScenarioResult `json:"scenarios"`
}

// RunAll executes all 8 distributed transaction chaos & throughput scenarios.
func RunAll(ctx context.Context) (*Report, error) {
	suiteStart := time.Now()
	runners := []func(context.Context) ScenarioResult{
		scenario1CleanOrderSaga,
		scenario2ShippingFailureCompensation,
		scenario3BrokerOutageOutboxRecovery,
		scenario4DuplicateRedeliveryInboxDedup,
		scenario5OrchestratorCrashJournalResume,
		scenario6GCPauseZombieFencingRejection,
		scenario7ConcurrentLeaseContentionRace,
		scenario8ThroughputMicrobenchmark,
	}

	rep := &Report{
		GeneratedAt:    time.Now().UTC(),
		GoVersion:      runtime.Version(),
		GOOS:           runtime.GOOS,
		GOARCH:         runtime.GOARCH,
		NumCPU:         runtime.NumCPU(),
		TotalScenarios: len(runners),
		Scenarios:      make([]ScenarioResult, 0, len(runners)),
	}

	for _, run := range runners {
		res := run(ctx)
		if res.Passed {
			rep.PassedCount++
		} else {
			rep.FailedCount++
		}
		rep.Scenarios = append(rep.Scenarios, res)
	}
	rep.TotalDurationMS = float64(time.Since(suiteStart).Microseconds()) / 1000.0
	return rep, nil
}

// WriteReports writes saga_outbox_report.json and saga_outbox_report.md into outDir.
func WriteReports(rep *Report, outDir string) (jsonPath, mdPath string, err error) {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return "", "", fmt.Errorf("sim: mkdir %s: %w", outDir, err)
	}

	jsonPath = filepath.Join(outDir, "saga_outbox_report.json")
	mdPath = filepath.Join(outDir, "saga_outbox_report.md")

	jsonBytes, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return "", "", fmt.Errorf("sim: marshal json report: %w", err)
	}
	jsonBytes = append(jsonBytes, '\n')
	if err := os.WriteFile(jsonPath, jsonBytes, 0o644); err != nil {
		return "", "", fmt.Errorf("sim: write json report: %w", err)
	}

	md := RenderMarkdown(rep)
	if err := os.WriteFile(mdPath, []byte(md), 0o644); err != nil {
		return "", "", fmt.Errorf("sim: write markdown report: %w", err)
	}
	return jsonPath, mdPath, nil
}

// RenderMarkdown formats Report as a clean Markdown summary table and detail log.
func RenderMarkdown(rep *Report) string {
	var b strings.Builder
	b.WriteString("# Saga-Outbox Orchestrator Chaos & Throughput Report\n\n")
	fmt.Fprintf(&b, "- **Generated At**: `%s`\n", rep.GeneratedAt.Format(time.RFC3339))
	fmt.Fprintf(&b, "- **Runtime**: `%s` (`%s/%s`, `%d` CPUs)\n", rep.GoVersion, rep.GOOS, rep.GOARCH, rep.NumCPU)
	fmt.Fprintf(&b, "- **Result**: **%d / %d passed** in `%.2f ms`\n\n", rep.PassedCount, rep.TotalScenarios, rep.TotalDurationMS)

	b.WriteString("## Scenario Matrix\n\n")
	b.WriteString("| # | Scenario | Status | Duration (ms) | Verified Outcome |\n")
	b.WriteString("|---|----------|--------|--------------:|------------------|\n")
	for _, s := range rep.Scenarios {
		status := "PASS"
		if !s.Passed {
			status = "FAIL"
		}
		fmt.Fprintf(&b, "| %d | %s | **%s** | %.2f | %s |\n", s.ID, s.Name, status, s.DurationMS, s.Summary)
	}

	b.WriteString("\n## Scenario Details\n")
	for _, s := range rep.Scenarios {
		fmt.Fprintf(&b, "\n### %d. %s (`%s`)\n\n", s.ID, s.Name, s.Slug)
		fmt.Fprintf(&b, "- **Invariant**: %s\n", s.Invariant)
		fmt.Fprintf(&b, "- **Summary**: %s\n", s.Summary)
		if s.Error != "" {
			fmt.Fprintf(&b, "- **Error**: `%s`\n", s.Error)
		}
		if len(s.Metrics) > 0 {
			keys := make([]string, 0, len(s.Metrics))
			for k := range s.Metrics {
				keys = append(keys, k)
			}
			slices.Sort(keys)
			b.WriteString("- **Metrics**:\n")
			for _, k := range keys {
				fmt.Fprintf(&b, "  - `%s`: `%v`\n", k, s.Metrics[k])
			}
		}
	}
	return b.String()
}

func makeOrderPayload(orderID string, amountCents int64) json.RawMessage {
	b, _ := json.Marshal(saga.OrderInput{
		OrderID:     orderID,
		CustomerID:  "cust-1001",
		SKU:         "SKU-SERVER-RACK",
		Quantity:    2,
		AmountCents: amountCents,
	})
	return b
}

func scenario1CleanOrderSaga(ctx context.Context) ScenarioResult {
	start := time.Now()
	res := ScenarioResult{
		ID:        1,
		Slug:      "clean-4-step-order-saga",
		Name:      "Clean 4-Step Order Saga + Outbox Relay",
		Invariant: "All 4 saga steps commit under a valid fencing token, emit 1 atomic outbox event, and apply exactly 1 consumer side effect.",
		Metrics:   map[string]any{},
	}

	clk := fencing.NewFakeClock(time.Time{})
	coord := fencing.NewLeaseCoordinator(clk)
	fStore := fencing.NewFencedStore(clk)
	oStore, _ := outbox.NewStore("", clk)
	broker := outbox.NewSimulatedBroker()
	inbox, _ := outbox.NewIdempotentInbox("", clk)
	journal, _ := saga.OpenJournal("", clk)

	var consumed int
	broker.Subscribe("orders", func(ctx context.Context, ev outbox.Event) error {
		applied, err := inbox.Process(ctx, ev, func(ctx context.Context, e outbox.Event) error {
			consumed++
			return nil
		})
		if err == nil && !applied {
			return errors.New("unexpected duplicate")
		}
		return err
	})

	wf := saga.NewOrderWorkflow(fStore, oStore, saga.OrderFaults{})
	orch := saga.NewOrchestrator("orch-1", journal, coord, fStore, 30*time.Second)

	sRes, err := orch.Execute(ctx, "ord-s1", wf.Definition(), makeOrderPayload("ord-s1", 249900), saga.RunOptions{})
	if err != nil {
		res.Error = err.Error()
		res.DurationMS = elapsedMS(start)
		return res
	}

	relay := outbox.NewRelay(oStore, broker, outbox.RelayConfig{Clock: clk, BatchSize: 16})
	drainRes, err := relay.Drain(ctx)
	if err != nil {
		res.Error = err.Error()
		res.DurationMS = elapsedMS(start)
		return res
	}

	res.Metrics["saga_status"] = string(sRes.Status)
	res.Metrics["fencing_token"] = sRes.FencingToken
	res.Metrics["executed_steps"] = len(sRes.ExecutedSteps)
	res.Metrics["journal_records"] = sRes.JournalRecordCnt
	res.Metrics["outbox_published"] = drainRes.Published
	res.Metrics["inbox_applied"] = consumed

	if sRes.Status == saga.StatusCompleted && len(sRes.ExecutedSteps) == 4 && drainRes.Published == 1 && consumed == 1 {
		res.Passed = true
		res.Summary = fmt.Sprintf("4/4 steps committed (token=%d), 1 outbox event relayed, 1 inbox side effect applied", sRes.FencingToken)
	} else {
		res.Error = "clean saga assertions failed"
	}
	res.DurationMS = elapsedMS(start)
	return res
}

func scenario2ShippingFailureCompensation(ctx context.Context) ScenarioResult {
	start := time.Now()
	res := ScenarioResult{
		ID:        2,
		Slug:      "step3-shipping-failure-compensation",
		Name:      "Step-3 Shipping Failure & Reverse Compensation",
		Invariant: "Permanent failure in BookShipment triggers strict reverse compensation (AuthorizePayment -> ReserveInventory) with zero confirmed order events.",
		Metrics:   map[string]any{},
	}

	clk := fencing.NewFakeClock(time.Time{})
	coord := fencing.NewLeaseCoordinator(clk)
	fStore := fencing.NewFencedStore(clk)
	oStore, _ := outbox.NewStore("", clk)
	journal, _ := saga.OpenJournal("", clk)

	wf := saga.NewOrderWorkflow(fStore, oStore, saga.OrderFaults{
		FailStep:  "BookShipment",
		FailError: errors.New("carrier API unavailable: capacity exhausted"),
	})
	orch := saga.NewOrchestrator("orch-1", journal, coord, fStore, 30*time.Second)

	sRes, err := orch.Execute(ctx, "ord-s2", wf.Definition(), makeOrderPayload("ord-s2", 89500), saga.RunOptions{})
	if err != nil {
		res.Error = err.Error()
		res.DurationMS = elapsedMS(start)
		return res
	}

	payRec, _ := fStore.Get("saga:ord-s2", "payment")
	invRec, _ := fStore.Get("saga:ord-s2", "inventory")
	outStats := oStore.Stats()

	wantOrder := []string{"AuthorizePayment", "ReserveInventory"}
	res.Metrics["saga_status"] = string(sRes.Status)
	res.Metrics["failed_step"] = sRes.FailedStep
	res.Metrics["compensated_order"] = strings.Join(sRes.CompensatedSteps, " -> ")
	res.Metrics["payment_state"] = string(payRec.Value)
	res.Metrics["inventory_state"] = string(invRec.Value)
	res.Metrics["outbox_events_emitted"] = outStats.TotalEvents

	if sRes.Status == saga.StatusCompensated &&
		slices.Equal(sRes.CompensatedSteps, wantOrder) &&
		strings.Contains(string(payRec.Value), "REFUNDED") &&
		strings.Contains(string(invRec.Value), "RELEASED") &&
		outStats.TotalEvents == 0 {
		res.Passed = true
		res.Summary = "BookShipment failed; reversed RefundPayment -> ReleaseInventory cleanly with 0 leaked events"
	} else {
		res.Error = "reverse compensation invariant violated"
	}
	res.DurationMS = elapsedMS(start)
	return res
}

func scenario3BrokerOutageOutboxRecovery(ctx context.Context) ScenarioResult {
	start := time.Now()
	res := ScenarioResult{
		ID:        3,
		Slug:      "broker-outage-outbox-recovery",
		Name:      "Broker Outage & Transactional Outbox Recovery",
		Invariant: "50 atomic commits during a complete broker outage buffer safely in the outbox and drain with 0 lost events after broker recovery.",
		Metrics:   map[string]any{},
	}

	const totalEvents = 50
	clk := fencing.NewFakeClock(time.Time{})
	oStore, _ := outbox.NewStore("", clk)
	broker := outbox.NewSimulatedBroker()
	inbox, _ := outbox.NewIdempotentInbox("", clk)

	var applied atomic.Int64
	broker.Subscribe("orders", func(ctx context.Context, ev outbox.Event) error {
		_, err := inbox.Process(ctx, ev, func(ctx context.Context, e outbox.Event) error {
			applied.Add(1)
			return nil
		})
		return err
	})

	broker.SetOutage(true)
	for i := 0; i < totalEvents; i++ {
		id := fmt.Sprintf("ord-outage-%03d", i)
		if err := oStore.CommitTx(ctx, func(tx *outbox.Tx) error {
			tx.PutState(id, []byte(`{"status":"confirmed"}`))
			return tx.AppendEvent(outbox.Event{
				ID:        "ev-" + id,
				Topic:     "orders",
				EventType: "order.confirmed",
				Payload:   json.RawMessage(fmt.Sprintf(`{"order_id":%q}`, id)),
			})
		}); err != nil {
			res.Error = err.Error()
			res.DurationMS = elapsedMS(start)
			return res
		}
	}

	relay := outbox.NewRelay(oStore, broker, outbox.RelayConfig{
		BatchSize:   25,
		BaseBackoff: 100 * time.Millisecond,
		MaxBackoff:  1 * time.Second,
		MaxAttempts: 5,
		Clock:       clk,
	})

	// Two failed relay passes during outage.
	outagePass1, _ := relay.RelayOnce(ctx)
	outagePass2, _ := relay.RelayOnce(ctx)

	// Broker recovers and backoff expires.
	broker.SetOutage(false)
	clk.Advance(250 * time.Millisecond)
	drainRes, err := relay.Drain(ctx)
	if err != nil {
		res.Error = err.Error()
		res.DurationMS = elapsedMS(start)
		return res
	}

	st := oStore.Stats()
	res.Metrics["committed_orders"] = totalEvents
	res.Metrics["outage_failed_attempts"] = outagePass1.Failed + outagePass2.Failed
	res.Metrics["recovered_published"] = drainRes.Published
	res.Metrics["inbox_applied"] = applied.Load()
	res.Metrics["pending_remaining"] = st.PendingEvents
	res.Metrics["dead_lettered"] = st.DeadLetterEvents

	if outagePass1.Failed+outagePass2.Failed == totalEvents &&
		drainRes.Published == totalEvents &&
		applied.Load() == totalEvents &&
		st.PendingEvents == 0 &&
		st.DeadLetterEvents == 0 {
		res.Passed = true
		res.Summary = fmt.Sprintf("50/50 events survived broker outage (%d failed retries) and drained with 0 loss", outagePass1.Failed+outagePass2.Failed)
	} else {
		res.Error = "outbox recovery invariant failed"
	}
	res.DurationMS = elapsedMS(start)
	return res
}

func scenario4DuplicateRedeliveryInboxDedup(ctx context.Context) ScenarioResult {
	start := time.Now()
	res := ScenarioResult{
		ID:        4,
		Slug:      "duplicate-redelivery-inbox-dedup",
		Name:      "Duplicate Broker Redelivery & Idempotent Inbox",
		Invariant: "Under 3x at-least-once broker redelivery (300 raw deliveries for 100 events), consumer inbox applies exactly 100 side effects and skips 200 duplicates.",
		Metrics:   map[string]any{},
	}

	const uniqueEvents = 100
	clk := fencing.NewFakeClock(time.Time{})
	oStore, _ := outbox.NewStore("", clk)
	broker := outbox.NewSimulatedBroker()
	broker.SetDuplicateDeliveries(2) // 1 original + 2 duplicates = 3x deliveries.
	inbox, _ := outbox.NewIdempotentInbox("", clk)

	var sideEffects atomic.Int64
	broker.Subscribe("payments", func(ctx context.Context, ev outbox.Event) error {
		_, err := inbox.Process(ctx, ev, func(ctx context.Context, e outbox.Event) error {
			sideEffects.Add(1)
			return nil
		})
		return err
	})

	for i := 0; i < uniqueEvents; i++ {
		_ = oStore.CommitTx(ctx, func(tx *outbox.Tx) error {
			return tx.AppendEvent(outbox.Event{
				ID:        fmt.Sprintf("ev-dup-%03d", i),
				Topic:     "payments",
				EventType: "payment.settled",
				Payload:   json.RawMessage(`{"cents":1000}`),
			})
		})
	}

	relay := outbox.NewRelay(oStore, broker, outbox.RelayConfig{Clock: clk, BatchSize: 64})
	if _, err := relay.Drain(ctx); err != nil {
		res.Error = err.Error()
		res.DurationMS = elapsedMS(start)
		return res
	}

	bm := broker.Metrics()
	im := inbox.Metrics()
	res.Metrics["unique_events"] = uniqueEvents
	res.Metrics["raw_broker_deliveries"] = bm.DeliveriesCount
	res.Metrics["side_effects_applied"] = sideEffects.Load()
	res.Metrics["duplicates_skipped"] = im.DuplicatesSkipped

	if bm.DeliveriesCount == uniqueEvents*3 && sideEffects.Load() == uniqueEvents && im.DuplicatesSkipped == uniqueEvents*2 {
		res.Passed = true
		res.Summary = fmt.Sprintf("300 raw deliveries -> exactly %d side effects applied, %d duplicates skipped", sideEffects.Load(), im.DuplicatesSkipped)
	} else {
		res.Error = "idempotent inbox deduplication invariant failed"
	}
	res.DurationMS = elapsedMS(start)
	return res
}

func scenario5OrchestratorCrashJournalResume(ctx context.Context) ScenarioResult {
	start := time.Now()
	res := ScenarioResult{
		ID:        5,
		Slug:      "orchestrator-crash-journal-resume",
		Name:      "Orchestrator Crash Mid-Saga & Journal Recovery",
		Invariant: "After a SIGKILL mid-saga (after Step 2), a failover orchestrator reloads the durable JSONL journal, acquires a higher fencing token, skips Steps 1-2 with 0 duplicates, and completes Steps 3-4.",
		Metrics:   map[string]any{},
	}

	tmpDir, err := os.MkdirTemp("", "saga-sim-crash-*")
	if err != nil {
		res.Error = err.Error()
		res.DurationMS = elapsedMS(start)
		return res
	}
	defer os.RemoveAll(tmpDir)

	journalPath := filepath.Join(tmpDir, "saga_crash.jsonl")
	clk := fencing.NewFakeClock(time.Time{})
	coord := fencing.NewLeaseCoordinator(clk)
	fStore := fencing.NewFencedStore(clk)
	oStore, _ := outbox.NewStore("", clk)
	wf := saga.NewOrderWorkflow(fStore, oStore, saga.OrderFaults{})
	payload := makeOrderPayload("ord-s5", 325000)

	// Primary crashes after Step 2.
	j1, err := saga.OpenJournal(journalPath, clk)
	if err != nil {
		res.Error = err.Error()
		res.DurationMS = elapsedMS(start)
		return res
	}
	orch1 := saga.NewOrchestrator("orch-primary", j1, coord, fStore, 10*time.Second)
	res1, crashErr := orch1.Execute(ctx, "ord-s5", wf.Definition(), payload, saga.RunOptions{
		CrashAfterStep: "AuthorizePayment",
		KeepLease:      true,
	})
	_ = j1.Close()

	// Lease expires; standby reloads journal from disk and resumes.
	clk.Advance(15 * time.Second)
	j2, err := saga.OpenJournal(journalPath, clk)
	if err != nil {
		res.Error = err.Error()
		res.DurationMS = elapsedMS(start)
		return res
	}
	defer j2.Close()

	orch2 := saga.NewOrchestrator("orch-standby", j2, coord, fStore, 10*time.Second)
	res2, resumeErr := orch2.Execute(ctx, "ord-s5", wf.Definition(), payload, saga.RunOptions{})
	if resumeErr != nil {
		res.Error = resumeErr.Error()
		res.DurationMS = elapsedMS(start)
		return res
	}

	noDuplicates := wf.StepExecCount("ReserveInventory") == 1 &&
		wf.StepExecCount("AuthorizePayment") == 1 &&
		wf.StepExecCount("BookShipment") == 1 &&
		wf.StepExecCount("ConfirmOrder") == 1

	res.Metrics["primary_token"] = res1.FencingToken
	res.Metrics["standby_token"] = res2.FencingToken
	res.Metrics["skipped_on_resume"] = strings.Join(res2.SkippedSteps, ", ")
	res.Metrics["executed_on_resume"] = strings.Join(res2.ExecutedSteps, ", ")
	res.Metrics["zero_duplicate_steps"] = noDuplicates
	res.Metrics["final_status"] = string(res2.Status)

	if errors.Is(crashErr, saga.ErrSimulatedCrash) &&
		res2.ResumedFromCrash &&
		res2.Status == saga.StatusCompleted &&
		res2.FencingToken > res1.FencingToken &&
		noDuplicates {
		res.Passed = true
		res.Summary = fmt.Sprintf("Crashed after Step 2 (token=%d); standby resumed (token=%d), skipped 2 steps, 0 duplicates", res1.FencingToken, res2.FencingToken)
	} else {
		res.Error = "crash-resume invariant failed"
	}
	res.DurationMS = elapsedMS(start)
	return res
}

func scenario6GCPauseZombieFencingRejection(ctx context.Context) ScenarioResult {
	start := time.Now()
	res := ScenarioResult{
		ID:        6,
		Slug:      "gc-pause-zombie-fencing-rejection",
		Name:      "GC-Paused Zombie Worker Split-Brain Rejection",
		Invariant: "When a GC-paused worker wakes up after TTL expiry with stale fencing token 1, FencedStore rejects its write with ErrStaleFencingToken and preserves token 2 state.",
		Metrics:   map[string]any{},
	}

	clk := fencing.NewFakeClock(time.Time{})
	coord := fencing.NewLeaseCoordinator(clk)
	store := fencing.NewFencedStore(clk)

	leaseA, err := coord.Acquire("account:42", "worker-A", 5*time.Second)
	if err != nil {
		res.Error = err.Error()
		res.DurationMS = elapsedMS(start)
		return res
	}
	_ = store.Put("account:42", "balance", leaseA.Token, []byte("1000"))

	// Worker A freezes in a 15-second stop-the-world GC pause.
	clk.Advance(15 * time.Second)

	// Worker B acquires takeover lease (token=2) and writes authoritative balance.
	leaseB, err := coord.Acquire("account:42", "worker-B", 5*time.Second)
	if err != nil {
		res.Error = err.Error()
		res.DurationMS = elapsedMS(start)
		return res
	}
	_ = store.Put("account:42", "balance", leaseB.Token, []byte("2500"))

	// Worker A wakes up and attempts stale write with token=1.
	zombieErr := store.Put("account:42", "balance", leaseA.Token, []byte("999999-CORRUPT"))
	rec, _ := store.Get("account:42", "balance")
	sm := store.Metrics()

	res.Metrics["zombie_token"] = leaseA.Token
	res.Metrics["leader_token"] = leaseB.Token
	res.Metrics["zombie_rejected"] = errors.Is(zombieErr, fencing.ErrStaleFencingToken)
	res.Metrics["final_balance"] = string(rec.Value)
	res.Metrics["store_stale_rejections"] = sm.RejectedStale

	if errors.Is(zombieErr, fencing.ErrStaleFencingToken) && string(rec.Value) == "2500" && rec.Token == leaseB.Token {
		res.Passed = true
		res.Summary = fmt.Sprintf("Zombie write (token=%d) rejected against leader (token=%d); balance intact at %s", leaseA.Token, leaseB.Token, string(rec.Value))
	} else {
		res.Error = "fencing token split-brain defense failed"
	}
	res.DurationMS = elapsedMS(start)
	return res
}

func scenario7ConcurrentLeaseContentionRace(ctx context.Context) ScenarioResult {
	start := time.Now()
	res := ScenarioResult{
		ID:        7,
		Slug:      "concurrent-lease-contention-race",
		Name:      "Concurrent Multi-Worker Lease Contention Race",
		Invariant: "16 concurrent workers racing across 50 lease epochs produce strictly monotonic accepted tokens, 0 split-brain overwrites, and 100% stale-token rejection.",
		Metrics:   map[string]any{},
	}

	const (
		workers = 16
		epochs  = 50
		ttl     = 50 * time.Millisecond
	)
	clk := fencing.NewFakeClock(time.Time{})
	coord := fencing.NewLeaseCoordinator(clk)
	store := fencing.NewFencedStore(clk)

	var (
		mu             sync.Mutex
		acceptedTokens []uint64
		priorLeases    []fencing.Lease
		splitBrainErrs atomic.Uint64
		staleBlocked   atomic.Uint64
		zombieWG       sync.WaitGroup
	)

	for e := 0; e < epochs; e++ {
		if e > 0 {
			clk.Advance(ttl + time.Millisecond)
		}
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(wid, ep int) {
				defer wg.Done()
				l, err := coord.Acquire("partition-0", fmt.Sprintf("w-%d", wid), ttl)
				if err != nil {
					return
				}
				if err := store.Put("partition-0", "leader", l.Token, []byte(fmt.Sprintf("ep=%d,w=%d", ep, wid))); err != nil {
					if errors.Is(err, fencing.ErrStaleFencingToken) {
						staleBlocked.Add(1)
					}
					return
				}
				mu.Lock()
				acceptedTokens = append(acceptedTokens, l.Token)
				priorLeases = append(priorLeases, l)
				mu.Unlock()
			}(w, e)
		}
		wg.Wait()

		// Once epoch e >= 1 has advanced the store's highest token, fire a concurrent
		// zombie write using the immediately superseded epoch's lease.
		if e > 0 {
			mu.Lock()
			stale := priorLeases[e-1]
			mu.Unlock()
			zombieWG.Add(1)
			go func(z fencing.Lease) {
				defer zombieWG.Done()
				err := store.Put("partition-0", "leader", z.Token, []byte("zombie"))
				if errors.Is(err, fencing.ErrStaleFencingToken) {
					staleBlocked.Add(1)
				} else if err == nil {
					splitBrainErrs.Add(1)
				}
			}(stale)
		}
	}
	zombieWG.Wait()

	monotonic := len(acceptedTokens) == epochs
	for i := 1; i < len(acceptedTokens); i++ {
		if acceptedTokens[i] <= acceptedTokens[i-1] {
			monotonic = false
			break
		}
	}

	cStats := coord.Stats()
	res.Metrics["workers"] = workers
	res.Metrics["epochs"] = epochs
	res.Metrics["accepted_epoch_writes"] = len(acceptedTokens)
	res.Metrics["contention_errors"] = cStats.ContentionErrors
	res.Metrics["stale_writes_rejected"] = staleBlocked.Load()
	res.Metrics["split_brain_violations"] = splitBrainErrs.Load()
	res.Metrics["tokens_strictly_monotonic"] = monotonic

	if monotonic && splitBrainErrs.Load() == 0 && staleBlocked.Load() > 0 {
		res.Passed = true
		res.Summary = fmt.Sprintf("%d epochs across %d workers: 0 split-brain violations, %d contention collisions, %d zombie writes blocked",
			epochs, workers, cStats.ContentionErrors, staleBlocked.Load())
	} else {
		res.Error = "concurrent lease contention invariant failed"
	}
	res.DurationMS = elapsedMS(start)
	return res
}

func scenario8ThroughputMicrobenchmark(ctx context.Context) ScenarioResult {
	start := time.Now()
	res := ScenarioResult{
		ID:        8,
		Slug:      "throughput-microbenchmark",
		Name:      "Fenced Outbox & 4-Step Saga Throughput Microbenchmark",
		Invariant: "Measures sustained ops/sec and p50/p95/p99 latency for end-to-end outbox relay+inbox and 4-step fenced sagas.",
		Metrics:   map[string]any{},
	}

	// Benchmark A: 10,000 Transactional Outbox Commit + Relay + Idempotent Inbox ops
	// measured in 50 batches of 200 ops for sub-microsecond timer precision on all OSes.
	const (
		outboxBatches   = 50
		outboxBatchSize = 200
		outboxOps       = outboxBatches * outboxBatchSize
	)
	clk := fencing.NewFakeClock(time.Time{})
	oStore, _ := outbox.NewStore("", clk)
	broker := outbox.NewSimulatedBroker()
	inbox, _ := outbox.NewIdempotentInbox("", clk)
	broker.Subscribe("orders", func(ctx context.Context, ev outbox.Event) error {
		_, err := inbox.Process(ctx, ev, func(ctx context.Context, e outbox.Event) error { return nil })
		return err
	})
	relay := outbox.NewRelay(oStore, broker, outbox.RelayConfig{Clock: clk, BatchSize: 64})
	outboxBatchPerOpLat := make([]time.Duration, outboxBatches)
	payload := json.RawMessage(`{"order_id":"ord-bench","amount_cents":14900}`)

	outboxStart := time.Now()
	opIdx := 0
	for bIdx := 0; bIdx < outboxBatches; bIdx++ {
		bStart := time.Now()
		for j := 0; j < outboxBatchSize; j++ {
			id := fmt.Sprintf("bench-ev-%d", opIdx)
			opIdx++
			if err := oStore.CommitTx(ctx, func(tx *outbox.Tx) error {
				tx.PutState(id, payload)
				return tx.AppendEvent(outbox.Event{
					ID:        id,
					Topic:     "orders",
					EventType: "order.confirmed",
					Payload:   payload,
				})
			}); err != nil {
				res.Error = err.Error()
				res.DurationMS = elapsedMS(start)
				return res
			}
			if _, err := relay.RelayOnce(ctx); err != nil {
				res.Error = err.Error()
				res.DurationMS = elapsedMS(start)
				return res
			}
		}
		outboxBatchPerOpLat[bIdx] = time.Since(bStart) / outboxBatchSize
	}
	outboxElapsed := time.Since(outboxStart)
	outboxOpsPerSec := float64(outboxOps) / outboxElapsed.Seconds()
	outboxAvgUS := float64(outboxElapsed.Nanoseconds()) / float64(outboxOps) / 1000.0

	// Benchmark B: 2,000 Full 4-Step Fenced Order Sagas (including journal + outbox commit)
	// measured in 50 batches of 40 sagas.
	const (
		sagaBatches   = 50
		sagaBatchSize = 40
		sagaOps       = sagaBatches * sagaBatchSize
	)
	coord := fencing.NewLeaseCoordinator(clk)
	fStore := fencing.NewFencedStore(clk)
	sagaOutbox, _ := outbox.NewStore("", clk)
	journal, _ := saga.OpenJournal("", clk)
	wf := saga.NewOrderWorkflow(fStore, sagaOutbox, saga.OrderFaults{})
	def := wf.Definition()
	orch := saga.NewOrchestrator("orch-bench", journal, coord, fStore, 30*time.Second)
	sagaBatchPerOpLat := make([]time.Duration, sagaBatches)

	sagaStart := time.Now()
	sagaIdx := 0
	for bIdx := 0; bIdx < sagaBatches; bIdx++ {
		bStart := time.Now()
		for j := 0; j < sagaBatchSize; j++ {
			id := fmt.Sprintf("bench-saga-%d", sagaIdx)
			sagaIdx++
			sRes, err := orch.Execute(ctx, id, def, makeOrderPayload(id, 9900), saga.RunOptions{})
			if err != nil || sRes.Status != saga.StatusCompleted {
				res.Error = fmt.Sprintf("saga bench failed at %d: %v", sagaIdx, err)
				res.DurationMS = elapsedMS(start)
				return res
			}
		}
		sagaBatchPerOpLat[bIdx] = time.Since(bStart) / sagaBatchSize
	}
	sagaElapsed := time.Since(sagaStart)
	sagaOpsPerSec := float64(sagaOps) / sagaElapsed.Seconds()
	sagaAvgUS := float64(sagaElapsed.Nanoseconds()) / float64(sagaOps) / 1000.0

	oP50, oP95, oP99 := percentilesUS(outboxBatchPerOpLat)
	sP50, sP95, sP99 := percentilesUS(sagaBatchPerOpLat)

	res.Metrics["outbox_pipeline_ops"] = outboxOps
	res.Metrics["outbox_pipeline_ops_per_sec"] = fmt.Sprintf("%.0f", outboxOpsPerSec)
	res.Metrics["outbox_avg_us"] = fmt.Sprintf("%.2f", outboxAvgUS)
	res.Metrics["outbox_p50_us"] = fmt.Sprintf("%.2f", oP50)
	res.Metrics["outbox_p95_us"] = fmt.Sprintf("%.2f", oP95)
	res.Metrics["outbox_p99_us"] = fmt.Sprintf("%.2f", oP99)
	res.Metrics["saga_4step_ops"] = sagaOps
	res.Metrics["saga_4step_ops_per_sec"] = fmt.Sprintf("%.0f", sagaOpsPerSec)
	res.Metrics["saga_avg_us"] = fmt.Sprintf("%.2f", sagaAvgUS)
	res.Metrics["saga_p50_us"] = fmt.Sprintf("%.2f", sP50)
	res.Metrics["saga_p95_us"] = fmt.Sprintf("%.2f", sP95)
	res.Metrics["saga_p99_us"] = fmt.Sprintf("%.2f", sP99)

	res.Passed = true
	res.Summary = fmt.Sprintf("Outbox pipeline: %.0f ops/s (avg %.2f us, p99 %.2f us); 4-step fenced saga: %.0f sagas/s (avg %.2f us, p99 %.2f us)",
		outboxOpsPerSec, outboxAvgUS, oP99, sagaOpsPerSec, sagaAvgUS, sP99)
	res.DurationMS = elapsedMS(start)
	return res
}

func percentilesUS(samples []time.Duration) (p50, p95, p99 float64) {
	if len(samples) == 0 {
		return 0, 0, 0
	}
	sorted := slices.Clone(samples)
	slices.Sort(sorted)
	at := func(pct float64) float64 {
		idx := int(float64(len(sorted)-1) * pct)
		return float64(sorted[idx].Nanoseconds()) / 1000.0
	}
	return at(0.50), at(0.95), at(0.99)
}

func elapsedMS(start time.Time) float64 {
	return float64(time.Since(start).Microseconds()) / 1000.0
}
