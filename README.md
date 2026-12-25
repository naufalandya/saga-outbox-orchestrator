# saga-outbox-orchestrator

Zero-dependency Go 1.25 reference engine implementing the **Transactional Outbox Relay**, **Durable Orchestrated Saga Compensator**, and **Kleppmann Fencing-Token Lease Coordinator** with deterministic chaos simulations.

---

## The Problem

Distributed business workflows fail in three recurring ways when services communicate across separate databases and message brokers without two-phase commit (2PC):

1. **Dual-Write Inconsistency**: A service commits an order row to its database and then tries to publish an event to Kafka/RabbitMQ. If the process crashes or the broker is unreachable between those two calls, the database and downstream consumers permanently diverge.
2. **Partial Multi-Service Failures**: A four-step workflow (`ReserveInventory -> AuthorizePayment -> BookShipment -> ConfirmOrder`) succeeds through payment capture and then fails at shipping. Without durable forward/compensation journaling, inventory stays locked, payments are not refunded, or a crashed orchestrator re-executes already-committed steps on restart.
3. **GC-Paused Zombie Split-Brain**: A worker acquires a time-bounded distributed lock, stalls in a stop-the-world GC pause or network partition past its lease TTL, and a failover worker takes over. When the paused zombie wakes up believing it still owns the lock, its delayed write overwrites the new leader's committed state.

`saga-outbox-orchestrator` solves all three failure classes together in pure Go 1.25 standard library code:
- **Atomic Outbox + Idempotent Inbox (`internal/outbox`)**: Commits domain state and outbox events inside a single transaction boundary (with optional fsynced JSONL WAL), relays events with exponential backoff and dead-letter protection, and deduplicates at-least-once broker redeliveries via `processed_event_ids`.
- **Durable Crash-Resumable Saga (`internal/saga`)**: Appends every step transition to a write-ahead step journal, executes reverse compensating transactions on permanent failure, and resumes cleanly after `SIGKILL` without re-running completed forward or compensation steps.
- **Monotonic Fencing Tokens (`internal/fencing`)**: Issues strictly monotonically increasing `uint64` fencing tokens on every lease acquisition/takeover. The storage layer (`FencedStore`) rejects any write with `token < highest_seen_token` (`ErrStaleFencingToken`), and a fenced-off zombie orchestrator aborts immediately without running compensations against the new leader's state.

---

## Architecture & State Diagrams

### 1. Transactional Outbox Relay & Idempotent Inbox

```mermaid
flowchart LR
    Svc["Order Service"] -->|Single Atomic Tx| Store[("Outbox Store\nState + Outbox WAL")]
    Store -->|FetchPending| Relay["Outbox Relay Worker\n(Retry + Backoff + DLQ)"]
    Relay -->|Publish| Broker["Message Broker\n(At-Least-Once)"]
    Broker -->|Deliver 1..N times| Inbox["Idempotent Consumer Inbox\n(processed_event_ids)"]
    Inbox -->|Exactly-Once| Handler["Downstream Side Effect"]
```

### 2. Durable Saga State Machine & Reverse Compensation

```mermaid
stateDiagram-v2
    [*] --> RUNNING : Acquire Lease + Append SAGA_STARTED
    RUNNING --> RUNNING : Step Completed (Journaled)
    RUNNING --> COMPLETED : All Steps Committed + Outbox Event
    RUNNING --> COMPENSATING : Permanent Step Failure
    COMPENSATING --> COMPENSATING : Reverse Compensate Completed Steps
    COMPENSATING --> COMPENSATED : All Compensations Journaled
    COMPENSATING --> FAILED : Compensation Exhausted Retries
    RUNNING --> RUNNING : Process Crash -> Standby Reloads Journal & Skips Done Steps
    COMPLETED --> [*]
    COMPENSATED --> [*]
    FAILED --> [*]
```

### 3. Kleppmann Fencing-Token Lease Guard

```mermaid
sequenceDiagram
    participant A as Worker A (Zombie)
    participant C as Lease Coordinator
    participant B as Worker B (Failover)
    participant S as FencedStore

    A->>C: Acquire("account:42", ttl=5s)
    C-->>A: Lease(token=1)
    A->>S: Put(token=1, balance="1000")
    S-->>A: OK (highest_seen=1)

    Note over A: Stop-the-world GC pause (15s > 5s TTL)

    B->>C: Acquire("account:42", ttl=5s)
    C-->>B: Lease(token=2) [Takeover]
    B->>S: Put(token=2, balance="2500")
    S-->>B: OK (highest_seen=2)

    Note over A: Worker A wakes up unaware lease expired
    A->>S: Put(token=1, balance="CORRUPT")
    S-->>A: ErrStaleFencingToken (1 < 2)
```

---

## Repository Layout

```text
.
├── cmd/saga-outbox-orchestrator/   # CLI entrypoint (`simulate`, `version`)
├── internal/
│   ├── fencing/                    # Monotonic LeaseCoordinator, FencedStore, injectable Clock
│   ├── outbox/                     # Atomic Outbox Store (WAL), Relay Worker, Broker, Idempotent Inbox
│   ├── saga/                       # Append-only Step Journal, Orchestrator, 4-step Order Workflow
│   └── sim/                        # 8 chaos & throughput scenarios + JSON/Markdown report writer
├── reports/
│   ├── saga_outbox_report.md       # Generated chaos & throughput report (Markdown)
│   └── saga_outbox_report.json     # Generated chaos & throughput report (JSON)
└── .github/workflows/ci.yml        # gofmt, go vet, -race tests, benchmarks, CLI smoke run
```

---

## Measured Chaos & Throughput Results

Measured on `go1.25.5` (`windows/amd64`, 13th Gen Intel Core i5-13420H, 12 logical CPUs) via `go run ./cmd/saga-outbox-orchestrator simulate -out-dir ./reports` and `go test -bench=. -benchmem ./...`:

### Chaos Suite (8 / 8 Passed in 100.59 ms)

| # | Scenario | Status | Verified Outcome |
|---|----------|--------|------------------|
| 1 | Clean 4-Step Order Saga + Outbox Relay | **PASS** | 4/4 steps committed (`token=1`), 1 outbox event relayed, 1 inbox side effect applied |
| 2 | Step-3 Shipping Failure & Reverse Compensation | **PASS** | `BookShipment` failed; reversed `RefundPayment -> ReleaseInventory` cleanly with 0 leaked events |
| 3 | Broker Outage & Transactional Outbox Recovery | **PASS** | 50/50 events survived broker outage (50 failed retries) and drained with 0 loss |
| 4 | Duplicate Broker Redelivery & Idempotent Inbox | **PASS** | 300 raw deliveries -> exactly 100 side effects applied, 200 duplicates skipped |
| 5 | Orchestrator Crash Mid-Saga & Journal Recovery | **PASS** | Crashed after Step 2 (`token=1`); standby resumed (`token=2`), skipped 2 steps, 0 duplicates |
| 6 | GC-Paused Zombie Worker Split-Brain Rejection | **PASS** | Zombie write (`token=1`) rejected against leader (`token=2`); balance intact at `2500` |
| 7 | Concurrent Multi-Worker Lease Contention Race | **PASS** | 50 epochs across 16 workers: 0 split-brain violations, 750 contention collisions, 49/49 zombie writes blocked |
| 8 | Fenced Outbox & 4-Step Saga Throughput Microbenchmark | **PASS** | Outbox pipeline: **333,444 ops/s** (avg `3.00 µs`, p99 `11.64 µs`); 4-step fenced saga: **36,159 sagas/s** (avg `27.66 µs`, p99 `70.87 µs`) |

### Go Microbenchmarks (`go test -bench=. -benchmem`)

| Benchmark | Iterations | Latency | Memory / Op | Allocations / Op |
|-----------|-----------:|--------:|------------:|-----------------:|
| `BenchmarkFencedStorePut` | 16,797,547 | `64.78 ns/op` | `48 B/op` | `1 allocs/op` |
| `BenchmarkOutboxCommitRelayInbox` | 573,852 | `2,597 ns/op` | `4,224 B/op` | `18 allocs/op` |
| `BenchmarkFourStepOrderSaga` | 63,006 | `20,175 ns/op` | `28,534 B/op` | `173 allocs/op` |

Full machine-readable and Markdown reports are checked into [`reports/saga_outbox_report.json`](reports/saga_outbox_report.json) and [`reports/saga_outbox_report.md`](reports/saga_outbox_report.md).

---

## Quickstart

Requires **Go 1.25+** (zero external dependencies).

```bash
# Static analysis
go vet ./...

# Run unit, chaos, crash-recovery, and concurrency tests with the race detector
go test -v -race -count=1 ./...

# Run Go microbenchmarks
go test -run='^$' -bench='.' -benchmem ./...

# Build CLI binary and execute all 8 chaos scenarios
go build -o ./bin/saga-outbox-orchestrator ./cmd/saga-outbox-orchestrator
./bin/saga-outbox-orchestrator version
./bin/saga-outbox-orchestrator simulate -out-dir ./reports
```

## Documentation

- [Architecture](docs/ARCHITECTURE.md) — package layer boundaries (verified via AST boundary tests), execution and recovery flow, invariants, and design trade-offs.
- [Security Policy](SECURITY.md) — supported versions, threat model scope, and vulnerability reporting.

## License

MIT — see [LICENSE](LICENSE).
