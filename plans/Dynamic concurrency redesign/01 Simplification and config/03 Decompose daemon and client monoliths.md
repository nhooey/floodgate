---
state: implemented
needs:
  - shipped-defaults-yaml-and-xdg-paths
touches:
  - src/daemon.rs
  - src/daemon/
  - src/client.rs
  - src/format.rs
  - src/core/types.rs
  - src/core/idle_gate.rs
  - src/core/scheduler.rs
  - src/jobserver.rs
  - src/idle.rs
  - src/maintenance.rs
  - src/lib.rs
observed-commit: 2882b3c
---

# Decompose daemon and client monoliths

## Observed state

`src/daemon.rs` (`2,294` prod LOC) couples actor state, connection framing, and status persistence with three separate clocks (`TokioInstant`, wall `now_ms()`, `StdInstant`) and executes synchronous `idle_telemetry.sample_idle()` (three `busctl` spawns per second on Linux) plus unconditional `count_active_build_processes()` scans on the single-threaded Tokio tick.
`src/client.rs` (`1,690` LOC) interleaves socket I/O with CLI formatting, `src/core/{idle_gate,scheduler}.rs` import `IdleTelemetrySnapshot` upward from `crate::idle`, `GateState` duplicates `enqueue`/`release`/`on_budget_update` three ways with synthetic clock fallbacks, and `src/maintenance.rs` performs disk reads inside `compute_status` and `plan_due_work`.

## Desired state

- `src/daemon/` is organized into `mod.rs` (lifecycle and socket bind), `actor.rs` (`DaemonActor` command and tick transitions), `connection.rs` (framed client handlers), and `status.rs` (snapshot assembly and atomic persistence), with all pure CLI rendering extracted from `src/client.rs` into `src/format.rs`.
- `DaemonActor` and `FifoJobserver::check_and_recover_leaks` share one injected monotonic `u64` millisecond clock; `count_active_build_processes()` runs only when `readable_tokens < pool_size`; `sample_idle()` runs off the hot 1s tick (on-demand for `--class idle` requests or asynchronously via `spawn_blocking`).
- `HumanIdleReading`, `IdleTelemetrySnapshot`, and `PowerSource` live in `src/core/types.rs`, `GateState` exposes single explicit-`now_ms` transition methods with policy passed as data (zero synthetic clock fallbacks or hardcoded `default_opaque_worker_tools()`), and `src/maintenance.rs` planners (`compute_status`, `plan_due_work`) accept preloaded stamps and queue tickets without filesystem I/O.

### Check

- `cargo test` and `cargo clippy --all-targets -- -D warnings` pass with zero behavioral regressions across all unit and integration suites.
- `rg -n 'crate::idle' src/core/` returns zero matches, and `src/daemon/actor.rs` uses zero `StdInstant::now()` or wall-clock `SystemTime::now()` calls for scheduling or leak-recovery intervals.
- A unit test verifies `count_active_build_processes()` is not invoked during idle ticks when all jobserver tokens are readable.

## Transition

1. Move `HumanIdleReading`, `IdleTelemetrySnapshot`, and `PowerSource` from `src/idle.rs` into `src/core/types.rs`, collapse `GateState`'s triple-overload wrappers in `src/core/scheduler.rs`, and pass preloaded stamps and tickets into `compute_status` and `plan_due_work` in `src/maintenance.rs`.
2. Replace `src/daemon.rs` with `src/daemon/{mod,actor,connection,status}.rs` and thread a single injected monotonic `u64` ms clock through `DaemonActor` and `src/jobserver.rs`.
3. Gate `count_active_build_processes()` on `readable_tokens < pool_size` and move `sample_idle()` off the synchronous 1s Tokio tick loop.
4. Extract pure human-readable and status/event formatters from `src/client.rs` into `src/format.rs`.
