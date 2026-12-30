---
state: approved
needs:
  - actor-and-connection-helper-consolidation
  - client-cli-error-derives-and-idle-io-cleanup
  - test-harness-consolidation
---

# Daemon client and CLI consolidation

Collapses repeated actor, connection, Unix-socket client, and CLI dispatch boilerplate, adopts `thiserror` for typed errors, eliminates client signal polling and redundant Linux `busctl` spawns, and consolidates duplicated test harnesses.

## Desired state

- `src/daemon/` routes budget recomputation, actor-string normalization, oneshot client RPC forwarding, subscriber replay/live emission, and actor/snapshot initialization through focused helpers rather than repeated inline blocks.
- `src/client.rs` shares one JSON-line Unix-socket request helper, eliminates raw `unsafe { libc::kill }` and `10ms` `thread::sleep` polling via `nix::sys::signal::kill` and `signal_hook::iterator::Signals`, and carries inline unit tests.
- `ConfigError`, `MaintenanceError`, and `QueryCompileError` derive `thiserror::Error`, unit enums in `src/core/types.rs` share a declarative `Display` macro, `src/main.rs` removes duplicate path/duration/class glue, and Linux `src/idle.rs` batches `IdleHint` + `IdleSinceHint` into one `busctl get-property` call.
- Integration, simulation, and maintenance tests share common telemetry/daemon/snapshot test helpers with reduced vertical scenario overlap.

### Check

- `cargo test` and `cargo clippy --all-targets -- -D warnings` pass with unchanged daemon IPC, signal forwarding, CLI behavior, and `src/client.rs` inline unit tests green.
- `rg` finds zero `libc::kill` or `thread::sleep(Duration::from_millis(10))` calls in `src/client.rs` and zero duplicated `AdvancingTelemetry` or `NoopSampler` definitions across `tests/integration/`.

## Scope boundaries

### Non-Goals

- Decomposing `src/core/scheduler.rs` or narrowing `pub` crate exports (owned by `structural-splits-and-crate-extraction-goal`).
- Removing `floodgate sample` or `--task-epoch` (owned by `retire-task-epoch-and-sample-subcommand`).

## Leaf split

- `01 Actor and connection helper consolidation.md`: factor `ActorInit`, `recompute_budget_and_resize`, `normalize_actor`, `forward_oneshot_cmd`, shared subscriber delivery, and compact status snapshot context.
- `02 Client CLI error derives and idle IO cleanup.md`: unify sync socket client, adopt `thiserror` `2` and enum `Display` macro, replace `10ms` signal polling with `signal_hook::iterator::Signals`, add `src/client.rs` inline unit tests, tidy `src/main.rs`, and batch Linux `busctl get-property`.
- `03 Test harness consolidation.md`: merge duplicated `AdvancingTelemetry`, `NoopSampler`, `advance_ticks`, `NominalTelemetry`, and `StatusSnapshot` builders into shared test support and trim redundant vertical overlap.
