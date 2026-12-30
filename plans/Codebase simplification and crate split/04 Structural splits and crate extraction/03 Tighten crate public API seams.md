---
state: approved
needs:
  - telemetry-platform-module-split
  - scheduler-decomposition-and-in-place-transitions
touches:
  - src/lib.rs
  - src/core/mod.rs
  - src/client.rs
  - src/config.rs
  - src/shim.rs
  - src/idle.rs
  - src/daemon/mod.rs
  - src/format.rs
  - src/main.rs
  - tests/
observed-commit: ec2f27c
---

# Tighten crate public API seams

## Observed state

`src/lib.rs` exports all `14` modules as `pub`, `src/core/mod.rs` re-exports `76+` items (including internal machinery such as `CounterSnapshot`, `SignalLevels`, `RateEwma`, `ParsedFlag`, `EventEpisodeTracker`, `SubscriberCooldown`, `validate_override_safety`, `compute_jobserver_delta`, and `compute_leaked_tokens`), and four shell modules (`client.rs`, `config.rs`, `shim.rs`, `idle.rs`) re-export another `21` symbols from `core` and `format`, forcing callers and tests to navigate shallow pass-through surfaces.

## Desired state

- Duplicate cross-module re-exports are removed from `src/client.rs`, `src/config.rs`, `src/shim.rs`, and `src/idle.rs` so every public symbol has one canonical module home (`core::health`, `format`, `core::shim_classify`, `core::types`).
- Internal implementation helpers across `src/core/`, `src/daemon/`, `src/epoch.rs`, `src/jobserver.rs`, and `src/process_tree.rs` have `pub(crate)` visibility rather than `pub`.
- `floodgate`'s public library surface clearly separates the thin runtime/CLI seam used by `src/main.rs` and `crates/idle-maintenance` (`GatePaths`, `xdg_state_dir`, `xdg_config_path`, `read_status`, `DaemonStatusRead`, `EX_TEMPFAIL`, `IdleAdmissionRequest`, `IdleTelemetrySnapshot`, `evaluate_idle_admission`, `format_duration_short`) from crate-internal details.

### Check

- `cargo test` and `cargo clippy --all-targets -- -D warnings` pass across `src/main.rs`, `src/bin/idle-maintenance.rs`, `tests/integration/`, `tests/sim/`, and `tests/maintenance.rs`.
- `src/client.rs`, `src/config.rs`, `src/shim.rs`, and `src/idle.rs` contain zero duplicate `pub use` re-exports of symbols already owned by `core` or `format`.

## Transition

1. Audit every external import in `src/main.rs`, `src/bin/idle-maintenance.rs`, `tests/integration/`, `tests/sim/`, and `tests/maintenance.rs` so only truly external contracts stay `pub`.
2. Remove duplicate `pub use` blocks from `src/client.rs` (moving callers of `DaemonStatusRead`, `evaluate_health`, `format_status*`, and `OutputFormat` to `core::health` / `format`), `src/config.rs`, `src/shim.rs`, and `src/idle.rs`.
3. Narrow internal symbols in `src/core/mod.rs` and submodules (`CounterSnapshot`, `SignalLevels`, `RateEwma`, `ParsedFlag`, `EventEpisodeTracker`, `SubscriberCooldown`, `validate_override_safety`, `compute_jobserver_delta`, `compute_leaked_tokens`, and similar internal helpers) to `pub(crate)` and move any unit tests relying on private internals inside the owning module's `#[cfg(test)] mod tests`.
4. Verify the minimal public surface required by `src/maintenance.rs` is clean and documented ahead of `extract-idle-maintenance-workspace-crate`.
