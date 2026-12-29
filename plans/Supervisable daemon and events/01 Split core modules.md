---
state: implemented
touches:
  - src/core.rs
  - src/core/
  - src/lib.rs
observed-commit: a0c2068
---

# Split core modules

## Observed state

`src/core.rs` spans 4,136 lines combining telemetry EWMA math, Schmitt-trigger hysteresis, budgeting, priority scheduling, and idle admission inside a single source file.

## Desired state

- Pure domain logic under `src/core/` is split into focused `#![forbid(unsafe_code)]` submodules (`types.rs`, `pressure.rs`, `budget.rs`, `scheduler.rs`, `idle_gate.rs`) re-exported through `src/core/mod.rs` inside the existing single crate.
- All public symbols, scheduling decisions, and unit/integration test behaviors remain identical with zero packaging, Nix module, or configuration-loader churn.

### Check

- `cargo test`, `cargo clippy --all-targets -- -D warnings`, and `nix flake check` pass unchanged after the split.
- `src/core/mod.rs` declares `#![forbid(unsafe_code)]` and every submodule stays free of filesystem, socket, or process side effects.

## Transition

1. Move cohesive sections of `src/core.rs` into `src/core/{mod,types,pressure,budget,scheduler,idle_gate}.rs` and re-export existing types from `src/core/mod.rs` so callers need zero import rewrites.
2. Co-locate each unit test module beside the domain logic it verifies inside `src/core/`.
3. Run `nix flake check` to verify zero behavioral drift before adding provenance or async daemon changes.
