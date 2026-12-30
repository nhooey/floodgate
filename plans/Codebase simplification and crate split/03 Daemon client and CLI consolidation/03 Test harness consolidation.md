---
state: approved
needs:
  - actor-and-connection-helper-consolidation
  - client-cli-error-derives-and-idle-io-cleanup
touches:
  - tests/integration/support.rs
  - tests/integration/async_daemon.rs
  - tests/integration/supervisor.rs
  - tests/integration/events.rs
  - tests/integration/admission.rs
  - tests/integration/shims.rs
  - tests/maintenance.rs
  - tests/sim/snapshots.rs
  - src/format.rs
  - src/core/scheduler.rs
observed-commit: ec2f27c
---

# Test harness consolidation

## Observed state

`AdvancingTelemetry`, `NoopSampler`, and `advance_ticks` are copy-pasted across `tests/integration/async_daemon.rs`, `tests/integration/supervisor.rs`, and `tests/integration/events.rs`, while `tests/maintenance.rs` duplicates `NominalTelemetry`, `fast_policy`, and `wait_for_status` and `src/format.rs` duplicates `StatusSnapshot` fixture construction against `tests/sim/snapshots.rs`.
Identical headroom, cooldown, fast-lane, and shim-corpus trajectories are also re-verified redundantly across unit tests, `tests/sim/`, and `tests/integration/`, inflating test code to `16,918` LOC.

## Desired state

- `tests/integration/support.rs` is the single home for shared integration test harnesses (`AdvancingTelemetry`, `NoopSampler`, `advance_ticks`, `NominalTelemetry`, `fast_policy`, and `wait_for_status`), imported by `async_daemon.rs`, `supervisor.rs`, `events.rs`, and `admission.rs`.
- `StatusSnapshot` test fixtures build from compact base helpers without duplicating 100-line struct literals across `src/format.rs` and `tests/sim/snapshots.rs`.
- Redundant vertical scenario duplicates across `src/core/scheduler.rs` and `tests/integration/` are trimmed by `800–1,400` test LOC while preserving every distinct Layer 1 DES benchmark, `proptest` invariant, `58/58` shim corpus case, and Layer 2 socket/process integration assertion.

### Check

- `cargo test` passes with zero regression in invariant, corpus, snapshot, or integration coverage, and `cargo-nextest` runtime stays flat or faster.
- `rg` finds a single definition each for `AdvancingTelemetry`, `NoopSampler`, and `advance_ticks` under `tests/integration/`.

## Transition

1. Move `AdvancingTelemetry`, `NoopSampler`, and `advance_ticks` into `tests/integration/support.rs` and replace copies in `async_daemon.rs`, `supervisor.rs`, and `events.rs`.
2. Deduplicate `StatusSnapshot` test builders in `src/format.rs` and `tests/sim/snapshots.rs` via compact helper constructors.
3. Audit overlapping tests between `src/core/scheduler.rs`, `tests/sim/scenarios.rs`, `tests/integration/shims.rs`, and `src/core/shim_classify.rs`: keep pure algorithmic sweeps in Layer 1 (`src/core/` + `tests/sim/`), keep real-socket/process/CLI contract checks in Layer 2 (`tests/integration/`), and remove only strict duplicates covering the same seam twice.
4. Keep `tests/maintenance.rs` self-contained enough for the upcoming extraction into `crates/idle-maintenance` (avoid creating deep reverse couplings into `tests/integration/support.rs`).
