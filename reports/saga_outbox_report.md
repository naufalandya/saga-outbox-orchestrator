# Saga-Outbox Orchestrator Chaos & Throughput Report

- **Generated At**: `2026-12-25T20:35:37Z`
- **Runtime**: `go1.25.5` (`windows/amd64`, `12` CPUs)
- **Result**: **8 / 8 passed** in `100.59 ms`

## Scenario Matrix

| # | Scenario | Status | Duration (ms) | Verified Outcome |
|---|----------|--------|--------------:|------------------|
| 1 | Clean 4-Step Order Saga + Outbox Relay | **PASS** | 0.62 | 4/4 steps committed (token=1), 1 outbox event relayed, 1 inbox side effect applied |
| 2 | Step-3 Shipping Failure & Reverse Compensation | **PASS** | 0.00 | BookShipment failed; reversed RefundPayment -> ReleaseInventory cleanly with 0 leaked events |
| 3 | Broker Outage & Transactional Outbox Recovery | **PASS** | 0.00 | 50/50 events survived broker outage (50 failed retries) and drained with 0 loss |
| 4 | Duplicate Broker Redelivery & Idempotent Inbox | **PASS** | 0.55 | 300 raw deliveries -> exactly 100 side effects applied, 200 duplicates skipped |
| 5 | Orchestrator Crash Mid-Saga & Journal Recovery | **PASS** | 8.87 | Crashed after Step 2 (token=1); standby resumed (token=2), skipped 2 steps, 0 duplicates |
| 6 | GC-Paused Zombie Worker Split-Brain Rejection | **PASS** | 0.00 | Zombie write (token=1) rejected against leader (token=2); balance intact at 2500 |
| 7 | Concurrent Multi-Worker Lease Contention Race | **PASS** | 2.08 | 50 epochs across 16 workers: 0 split-brain violations, 750 contention collisions, 49 zombie writes blocked |
| 8 | Fenced Outbox & 4-Step Saga Throughput Microbenchmark | **PASS** | 85.30 | Outbox pipeline: 333444 ops/s (avg 3.00 us, p99 11.64 us); 4-step fenced saga: 36159 sagas/s (avg 27.66 us, p99 70.87 us) |

## Scenario Details

### 1. Clean 4-Step Order Saga + Outbox Relay (`clean-4-step-order-saga`)

- **Invariant**: All 4 saga steps commit under a valid fencing token, emit 1 atomic outbox event, and apply exactly 1 consumer side effect.
- **Summary**: 4/4 steps committed (token=1), 1 outbox event relayed, 1 inbox side effect applied
- **Metrics**:
  - `executed_steps`: `4`
  - `fencing_token`: `1`
  - `inbox_applied`: `1`
  - `journal_records`: `10`
  - `outbox_published`: `1`
  - `saga_status`: `COMPLETED`

### 2. Step-3 Shipping Failure & Reverse Compensation (`step3-shipping-failure-compensation`)

- **Invariant**: Permanent failure in BookShipment triggers strict reverse compensation (AuthorizePayment -> ReserveInventory) with zero confirmed order events.
- **Summary**: BookShipment failed; reversed RefundPayment -> ReleaseInventory cleanly with 0 leaked events
- **Metrics**:
  - `compensated_order`: `AuthorizePayment -> ReserveInventory`
  - `failed_step`: `BookShipment`
  - `inventory_state`: `{"status":"RELEASED"}`
  - `outbox_events_emitted`: `0`
  - `payment_state`: `{"status":"REFUNDED"}`
  - `saga_status`: `COMPENSATED`

### 3. Broker Outage & Transactional Outbox Recovery (`broker-outage-outbox-recovery`)

- **Invariant**: 50 atomic commits during a complete broker outage buffer safely in the outbox and drain with 0 lost events after broker recovery.
- **Summary**: 50/50 events survived broker outage (50 failed retries) and drained with 0 loss
- **Metrics**:
  - `committed_orders`: `50`
  - `dead_lettered`: `0`
  - `inbox_applied`: `50`
  - `outage_failed_attempts`: `50`
  - `pending_remaining`: `0`
  - `recovered_published`: `50`

### 4. Duplicate Broker Redelivery & Idempotent Inbox (`duplicate-redelivery-inbox-dedup`)

- **Invariant**: Under 3x at-least-once broker redelivery (300 raw deliveries for 100 events), consumer inbox applies exactly 100 side effects and skips 200 duplicates.
- **Summary**: 300 raw deliveries -> exactly 100 side effects applied, 200 duplicates skipped
- **Metrics**:
  - `duplicates_skipped`: `200`
  - `raw_broker_deliveries`: `300`
  - `side_effects_applied`: `100`
  - `unique_events`: `100`

### 5. Orchestrator Crash Mid-Saga & Journal Recovery (`orchestrator-crash-journal-resume`)

- **Invariant**: After a SIGKILL mid-saga (after Step 2), a failover orchestrator reloads the durable JSONL journal, acquires a higher fencing token, skips Steps 1-2 with 0 duplicates, and completes Steps 3-4.
- **Summary**: Crashed after Step 2 (token=1); standby resumed (token=2), skipped 2 steps, 0 duplicates
- **Metrics**:
  - `executed_on_resume`: `BookShipment, ConfirmOrder`
  - `final_status`: `COMPLETED`
  - `primary_token`: `1`
  - `skipped_on_resume`: `ReserveInventory, AuthorizePayment`
  - `standby_token`: `2`
  - `zero_duplicate_steps`: `true`

### 6. GC-Paused Zombie Worker Split-Brain Rejection (`gc-pause-zombie-fencing-rejection`)

- **Invariant**: When a GC-paused worker wakes up after TTL expiry with stale fencing token 1, FencedStore rejects its write with ErrStaleFencingToken and preserves token 2 state.
- **Summary**: Zombie write (token=1) rejected against leader (token=2); balance intact at 2500
- **Metrics**:
  - `final_balance`: `2500`
  - `leader_token`: `2`
  - `store_stale_rejections`: `1`
  - `zombie_rejected`: `true`
  - `zombie_token`: `1`

### 7. Concurrent Multi-Worker Lease Contention Race (`concurrent-lease-contention-race`)

- **Invariant**: 16 concurrent workers racing across 50 lease epochs produce strictly monotonic accepted tokens, 0 split-brain overwrites, and 100% stale-token rejection.
- **Summary**: 50 epochs across 16 workers: 0 split-brain violations, 750 contention collisions, 49 zombie writes blocked
- **Metrics**:
  - `accepted_epoch_writes`: `50`
  - `contention_errors`: `750`
  - `epochs`: `50`
  - `split_brain_violations`: `0`
  - `stale_writes_rejected`: `49`
  - `tokens_strictly_monotonic`: `true`
  - `workers`: `16`

### 8. Fenced Outbox & 4-Step Saga Throughput Microbenchmark (`throughput-microbenchmark`)

- **Invariant**: Measures sustained ops/sec and p50/p95/p99 latency for end-to-end outbox relay+inbox and 4-step fenced sagas.
- **Summary**: Outbox pipeline: 333444 ops/s (avg 3.00 us, p99 11.64 us); 4-step fenced saga: 36159 sagas/s (avg 27.66 us, p99 70.87 us)
- **Metrics**:
  - `outbox_avg_us`: `3.00`
  - `outbox_p50_us`: `2.64`
  - `outbox_p95_us`: `9.59`
  - `outbox_p99_us`: `11.64`
  - `outbox_pipeline_ops`: `10000`
  - `outbox_pipeline_ops_per_sec`: `333444`
  - `saga_4step_ops`: `2000`
  - `saga_4step_ops_per_sec`: `36159`
  - `saga_avg_us`: `27.66`
  - `saga_p50_us`: `26.02`
  - `saga_p95_us`: `52.29`
  - `saga_p99_us`: `70.87`
