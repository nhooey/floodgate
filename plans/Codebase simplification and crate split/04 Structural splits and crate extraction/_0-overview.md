---
state: approved
needs:
  - telemetry-platform-module-split
  - scheduler-decomposition-and-in-place-transitions
  - tighten-crate-public-api-seams
  - extract-idle-maintenance-workspace-crate
---

# Structural splits and crate extraction

Splits oversized telemetry and scheduler files into deep platform and domain submodules, eliminates per-tick `GateState` deep cloning, narrows crate visibility to intentional external seams, and extracts `idle-maintenance` into sibling Cargo workspace crate `crates/idle-maintenance`.

## Desired state

- `src/telemetry/` isolates shared pure parsers in `mod.rs`, Darwin Mach/GCD/sysctl in `macos.rs`, and Linux `procfs`/cgroup v2/PSI in `linux.rs` with zero interleaved `#[cfg(test)]` helpers.
- `src/core/scheduler/` splits DRR fairness, fast-lane admission/demotion, and holder health into focused submodules executing in-place `&mut self` transitions with zero per-tick `GateState` deep clones and zero duplicated static `ConcurrencyConfig` fields inside `ResourceBudget`.
- `floodgate` exposes a narrow public library interface (`pub(crate)` for internal helpers, zero duplicate cross-module re-exports).
- `idle-maintenance` builds, tests, and packages as an independent Cargo workspace member at `crates/idle-maintenance` with shipped `defaults.yaml`, canonical `kebab-case` YAML (plus `snake_case` read aliases), `config show --defaults`, `O_EXCL` atomic stamp writes, and direct Crane packaging.

### Check

- `nix flake check` passes across the full workspace (`cargo clippy --workspace --all-targets -- -D warnings`, workspace `cargo-nextest`, `nix-modules-eval`, `idle-maintenance-modules-eval`, `mk-shim-dir-check`, and `nix fmt`).
- `packages.floodgate` installs only `bin/floodgate` and `packages.idle-maintenance` builds `-p idle-maintenance` directly producing `bin/idle-maintenance`.
- Core `floodgate` production code under `src/` drops by `~1,600+` LOC from the Tier A subtotal (`~13,300–13,900` prod LOC before Tier C).

## Scope boundaries

### Non-Goals

- Removing dead pre-redesign config keys, `task_epoch_ms`, or `floodgate sample` (owned by `schema-v2-and-scope-cleanup-goal`).
- Splitting `idle-maintenance` into a separate Git repository.

## Leaf split

- `01 Telemetry platform module split.md`: split `src/telemetry.rs` into `src/telemetry/{mod,macos,linux}.rs`.
- `02 Scheduler decomposition and in-place transitions.md`: split `src/core/scheduler.rs` into submodules, switch `GateState` to `&mut self` transitions, and drop static config copies from `ResourceBudget`.
- `03 Tighten crate public API seams.md`: demote crate-internal helpers to `pub(crate)` and eliminate duplicate cross-module re-exports.
- `04 Extract idle-maintenance workspace crate.md`: convert to a 2-member Cargo workspace (`crates/idle-maintenance`), align config/CLI/stamp hygiene, and update Crane and Nix module packaging.
