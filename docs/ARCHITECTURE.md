# Architecture

`saga-outbox-orchestrator` implements three cooperating distributed-transaction primitives—monotonic fencing tokens, a transactional outbox with an idempotent inbox, and a durable crash-resumable saga orchestrator—arranged in a strict acyclic package hierarchy.

## Layer Boundaries

Dependencies flow strictly downward from outer orchestration and simulation layers into lower-level foundational primitives. These boundaries are verified automatically on every test run by [`internal/arch_test.go`](../internal/arch_test.go) using Go's `go/parser` and `go/token` AST packages.

```mermaid
flowchart TD
    CMD["cmd/saga-outbox-orchestrator (CLI: simulate, version)"] --> SIM["internal/sim (8 Chaos & Throughput Scenarios, Reports)"]
    SIM --> SAGA["internal/saga (Journal, Orchestrator, OrderWorkflow)"]
    SIM --> OUTBOX["internal/outbox (Atomic Store/WAL, Relay, Broker, IdempotentInbox)"]
    SIM --> FENCING["internal/fencing (LeaseCoordinator, FencedStore, Clock)"]
    SAGA --> OUTBOX
    SAGA --> FENCING
    OUTBOX --> FENCING
```

| Layer | Package | Responsibilities | Allowed Internal Imports |
|---|---|---|---|
| Fencing & Time | `internal/fencing` | `Clock` (`RealClock`/`FakeClock`), monotonic `LeaseCoordinator`, token-enforcing `FencedStore` | None (stdlib only) |
| Reliable Messaging | `internal/outbox` | Atomic state+event `Store` (optional fsynced JSONL WAL), backoff `Relay`, `Broker` interface, `IdempotentInbox` | `internal/fencing` |
| Durable Workflows | `internal/saga` | Append-only crash-resumable `Journal`, fencing-aware `Orchestrator`, 4-step `OrderWorkflow` | `internal/fencing`, `internal/outbox` |
| Chaos Harness | `internal/sim` | 8 deterministic fault-injection & throughput scenarios, Markdown/JSON report rendering | `internal/fencing`, `internal/outbox`, `internal/saga` |
| CLI | `cmd/saga-outbox-orchestrator` | `simulate` and `version` subcommands | `internal/sim` |

None of the `internal/` packages import `cmd/` or `net/http`. Lower layers never depend on higher layers (`fencing` knows nothing about `outbox` or `saga`; `outbox` knows nothing about `saga`).

## End-to-End Execution and Recovery Flow

```mermaid
flowchart LR
    Orch["saga.Orchestrator"] -->|"1. Acquire(saga:ID, ttl)"| Coord["fencing.LeaseCoordinator"]
    Coord -->|"Lease(monotonic token)"| Orch
    Orch -->|"2. Fence(scope, token)"| FStore["fencing.FencedStore"]
    Orch <-->|"3. Replay / Append Transitions"| Journal[("saga.Journal (JSONL WAL)")]
    Orch -->|"4. Execute Steps / Reverse Compensate"| FStore
    Orch -->|"5. ConfirmOrder CommitTx"| OStore[("outbox.Store (State + Events WAL)")]
    OStore -->|"6. FetchPending"| Relay["outbox.Relay (Exp Backoff + DLQ)"]
    Relay -->|"7. Publish"| Broker["outbox.Broker (At-Least-Once)"]
    Broker -->|"8. Deliver 1..N"| Inbox["outbox.IdempotentInbox"]
    Inbox -->|"9. Exactly-Once Handler"| Downstream["Downstream Consumer"]
```

## Key Invariants

1. **Strict Monotonic Fencing**: `LeaseCoordinator.Acquire` increments a global `uint64` token on every new acquisition or expired-lease takeover (renewals preserve the existing token). `FencedStore` persists the highest seen token per scope and rejects any mutation with `token < highestSeenToken` via `ErrStaleFencingToken`, preventing GC-paused zombie workers from overwriting a failover leader's state.
2. **No Zombie Compensation**: Upon receiving `ErrStaleFencingToken` during `Fence`, forward execution, or compensation, `saga.Orchestrator` aborts immediately with `ErrOrchestratorFenced` **without** running compensating actions, ensuring a deposed worker never rolls back work owned by the active leader.
3. **Atomic State + Event Persistence**: `outbox.Store.CommitTx` buffers state writes, deletions, and outbox events inside a single critical section and commits them as one fsynced JSONL `COMMIT_TX` WAL record. Either both state and events become visible together or both roll back, eliminating dual-write divergence.
4. **Exactly-Once Consumer Effects**: `outbox.IdempotentInbox` checks `processed_event_ids` before invoking the consumer handler and records `EventID` (with optional WAL fsync) only after the handler succeeds. Duplicate broker redeliveries are skipped; failed handler calls remain retryable.
5. **Crash-Resumable Replay Without Duplicate Steps**: Every forward step completion and compensation completion is durably appended to `saga.Journal`. When a standby orchestrator reloads the journal after a crash, `Replay` reconstructs `CompletedSteps` and `CompensatedSteps` so previously committed steps are skipped and unfinished compensations resume in strict reverse order.

## Failure Modes and Design Trade-Offs

| Failure Mode / Choice | Design Decision | Trade-Off |
|---|---|---|
| **Process crash between step side effect and journal append** | Steps write through `FencedStore` and the journal appends `STEP_COMPLETED` immediately after `step.Execute` returns. | If a crash occurs in the narrow window between an external side effect and the journal write, a resuming orchestrator may re-run that step once; downstream step handlers should therefore be idempotent (e.g., keyed by `SagaID`). |
| **JSONL WAL without log compaction** | `outbox.Store`, `IdempotentInbox`, and `saga.Journal` append JSON lines and call `fsync` per entry when file-backed. | Simple, crash-safe, human-inspectable durability with zero external dependencies; long-running production deployments would add periodic snapshotting/compaction or back these interfaces with PostgreSQL/SQLite. |
| **Single-process lease coordinator** | `LeaseCoordinator` is an in-process mutex-protected service with an injectable `Clock`. | Allows deterministic sub-millisecond testing of TTL expiration and 16-worker races; multi-node production deployments would back lease issuance with a Raft/Paxos store (etcd, ZooKeeper, Consul). |
| **Consumer inbox handler + WAL crash window** | `IdempotentInbox.Process` executes `handler` before appending to its WAL so failed handlers are retried. | Guarantees at-least-once execution of the handler; true exactly-once requires executing the consumer's state mutation and `processed_event_ids` insert within the same database transaction. |
| **Synchronous relay drain vs. background ticker** | `outbox.Relay` supports both deterministic `RelayOnce`/`Drain` calls and an asynchronous `Run(ctx)` polling loop with `Trigger()` wakeups. | Enables exact deterministic failure/recovery simulation while preserving an ergonomic background worker API. |
