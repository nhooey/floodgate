---
state: implemented
needs:
  - split-core-modules
  - job-provenance-and-opaque-worker-health
  - single-threaded-tokio-daemon-and-paused-time-tests
  - event-log-and-cel-query-subscriptions
  - leased-cap-pause-and-queue-controls
---

# Supervisable daemon and events

Evolve `floodgate` with modular pure core files, a single-threaded async daemon, rich job provenance on `status`, server-side CEL-filtered event subscriptions, and minimal TTL-leased runtime controls.
A supervising agent sleeps silently on granular event queries, wakes only when stalls, deadlocks, starvation, or misclassified shims fire, inspects exactly what is blocked and where it lives, and adjusts gating live without duplicating per-project build-performance databases.

| Before | After |
| --- | --- |
| Single 4,136-line `src/core.rs` | Focused `#![forbid(unsafe_code)]` submodules under `src/core/` inside the existing single crate |
| Thread-per-client Unix listener (`2` OS threads per waiter + `20ms` accept sleep) | Single-threaded `tokio` (`current_thread`) daemon with `LinesCodec`, `broadcast` ring buffer, `Notify` GCD wakeups, and paused-time tests |
| Holders expose only `pid` and `command`, hiding which repo is blocked and why | `status --json` exposes `cwd`, `repo_root`, `tool`, `subcommand`, `initiator`, `blocked_by`, `wait_ms`, and `OpaqueWorker`-aware local subtree health |
| Agents poll `status.json` and runtime control is limited to permanent `cap` | `floodgate subscribe --where <cel>` streams only matching daemon events, paired with TTL-leased `cap`, `pause <class>`, and `queue reprioritize\|cancel` |

**Scope:** Architecture & protocol · Target `floodgate` (single crate, CLI, and daemon) · Hard constraints: sub-millisecond synchronous shim passthrough, zero weakening of `pressured`/`critical` safety holds, zero false-positive `0%`-CPU stall alerts on daemon-backed tools (`nix`, `docker`, `bazel`, `sccache`), and zero duplication of per-project build-history databases.

## Desired state

- Pure domain logic lives in focused `#![forbid(unsafe_code)]` submodules under `src/core/` with zero behavioral drift and no premature workspace or Nix module churn.
- The daemon runs slot admission, FIFO jobservers, telemetry, and event fan-out on a single-threaded `tokio` runtime with bounded channels and zero per-client OS threads, while the synchronous `argv[0]` shim hot path never initializes an async runtime.
- Every active holder and queued waiter in `status.json` and `floodgate status [--json]` carries concrete identity (`cwd`, `repo_root`, `tool`, `subcommand`, `initiator`, optional `label`, `blocked_by`), `wait_ms`, and infrequent (`5–10s`) advisory local-subtree CPU/RSS telemetry with explicit `OpaqueWorker` handling for daemon-backed tools.
- `floodgate subscribe` compiles and validates CEL + glob `--where` expressions server-side against a compact 9-event monotonic stream with daemon-configured thresholds, `since_seq` replay, and lag isolation so subscribers wake strictly on matching events.
- Supervising agents adjust gating live through TTL-leased `cap --ttl`, `pause <class> --ttl` / `resume`, and `queue reprioritize|cancel` operations that auto-expire safely, emit audit events, and preserve safety holds.

### Check

- `nix flake check` passes across Rust tests, Clippy, `treefmt`, `plans`, `mk-shim-dir-check`, and exported Darwin/NixOS/Home Manager module evaluations.
- Deterministic `#[tokio::test(start_paused = true)]` daemon tests verify single-threaded framing, GCD `Notify` wakeups, `OpaqueWorker` stall suppression on `nix`, `slot.released` anomaly queries, `since_seq` replay, `RecvError::Lagged` slow-subscriber isolation, and TTL override expiry without real sleeps.
- End-to-end CLI tests prove `floodgate subscribe --once --jsonl --where '...'` receives zero non-matching events and exits immediately on its first match, while shim passthrough benchmarks confirm sub-millisecond startup without a workspace split.

## Scope boundaries

### Non-Goals

- **Per-project build and test history storage:** individual repositories record their own build, Nix, and test timings; `floodgate` stores only bounded in-memory live overlap metrics and a 256-event replay ring.
- **Built-in agent LLM logic or harness coupling:** `floodgate` exposes neutral NDJSON events and CLI/socket controls so any supervising agent, broker bridge, or shell watcher can drive it.
- **Root-job arrival stamping (`FLOODGATE_ROOT_TS` / `FLOODGATE_ROOT_ID`):** owned by [Hierarchical scheduling](../Hierarchical%20scheduling/_0-overview.md).
- **Three-crate Cargo workspace and `floodgate-daemon` binary split:** deferred unless passthrough benchmarks show single-crate linking meaningfully regresses shim latency.
- **`cli-plugin-config` shipped-defaults migration:** independent config-hygiene work outside this plan's critical path.
- **Live `overrides.json` shim patching, QoS floor overrides, emergency stalled-holder extra slots, `inspect` alias, and `holder signal` RPC:** operators edit `config.yaml` (or set `FLOODGATE_DISABLE=1`), inspect jobs via `status --json`, and signal same-UID PIDs directly with `kill`.

### Rabbit Holes

> [!WARNING]
> Do not classify `0%` client-subtree CPU as stalled for daemon-backed tools (`nix`, `docker`, `bazel`, `sccache`), because real compilation executes under external daemons (`nix-daemon` and `_nixbldN`) outside the client PID subtree.
> Do not mix per-subscriber synthetic thresholds into a single global `EventRingBuffer`; keep thresholds daemon-configured so every emitted event has one canonical `seq` and deterministic `since_seq` replay.
> Do not block the admission loop on slow subscribers or frequent full-host `libproc` sweeps; enforce bounded broadcast channels with `ServerMessage::Lagged` and sample active subtrees every `5–10s` only while slots are held.
> Do not construct a `tokio` runtime on the synchronous shim hot path or hand-roll a filter expression parser when `cel` + `glob-match` provides safe bounded predicates.

## Architecture and leaves

```mermaid
flowchart LR
  split["01 Split core modules"] --> provenance["02 Provenance & opaque-worker health"]
  split --> runtime["03 Single-threaded Tokio daemon"]
  provenance --> events["04 Event log & CEL subscriptions"]
  runtime --> events
  events --> controls["05 Leased cap, pause & queue controls"]
```

| Leaf | Owns | File |
| --- | --- | --- |
| Split core modules | Pure `#![forbid(unsafe_code)]` submodules under `src/core/` inside the existing crate | [01 Split core modules](01%20Split%20core%20modules.md) |
| Job provenance and opaque-worker health | `cwd`/`repo_root`/`tool`/`subcommand`/`initiator`/`blocked_by` on `status` plus `OpaqueWorker`-aware local subtree telemetry | [02 Job provenance and opaque-worker health](02%20Job%20provenance%20and%20opaque-worker%20health.md) |
| Single-threaded Tokio daemon and paused-time tests | `current_thread` Tokio actor loop, `LinesCodec`, GCD `Notify`, cancellation-safe shutdown, paused-time tests, and shim latency check | [03 Single-threaded Tokio daemon and paused-time tests](03%20Single-threaded%20Tokio%20daemon%20and%20paused-time%20tests.md) |
| Event log and CEL query subscriptions | 9-event monotonic log, 256-event ring buffer, daemon-configured thresholds, CEL + glob `--where`, and `subscribe` CLI | [04 Event log and CEL query subscriptions](04%20Event%20log%20and%20CEL%20query%20subscriptions.md) |
| Leased cap pause and queue controls | TTL-leased `cap --ttl`, `pause <class> --ttl` / `resume`, `queue reprioritize\|cancel`, and audit events | [05 Leased cap pause and queue controls](05%20Leased%20cap%20pause%20and%20queue%20controls.md) |

- **Whole-tool prior art, reuse-ladder table, and settled ADRs:** [`_1-decisions.md`](_1-decisions.md)
