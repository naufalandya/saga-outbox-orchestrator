# Security Policy

## Supported Versions

Security fixes are maintained on the latest `main` branch targeting Go 1.25+.

| Version | Supported |
|---|---|
| `main` (latest) | Yes |
| Older snapshots | No |

## Threat Model Scope

`saga-outbox-orchestrator` is a zero-dependency Go reference engine for transactional outbox relaying, durable saga orchestration, and monotonic fencing-token lease coordination.

- **In scope**: Safety invariant violations (split-brain writes bypassing `FencedStore`, stale-token zombie compensation, dual-write atomicity failures, duplicate inbox execution under redelivery), concurrency/data races, unbounded memory growth or panics during WAL replay (`bufio.Scanner` / JSON decoding), and unsafe filesystem path handling when writing WAL or report files.
- **Out of scope**: Network transport security, authentication, encryption at rest, and multi-tenant authorization. The repository exposes no network servers and stores WAL JSONL files locally with standard filesystem permissions (`0644` files / `0755` directories); production integrations should protect WAL/journal directories with strict OS permissions and encrypt sensitive payloads before persistence.

## Reporting a Vulnerability

If you discover a security or distributed-transaction safety vulnerability:

1. **Do not** open a public issue with exploit details before a fix is coordinated.
2. Report it via GitHub Security Advisories (private vulnerability reporting) on this repository, or contact the repository maintainer privately with:
   - Affected package/component and version.
   - Minimal reproduction steps or Go test case demonstrating the flaw.
   - Impact assessment (e.g., split-brain write, WAL corruption, race condition).
3. You can expect an initial acknowledgment within 72 hours and a coordinated resolution timeline once verified.
