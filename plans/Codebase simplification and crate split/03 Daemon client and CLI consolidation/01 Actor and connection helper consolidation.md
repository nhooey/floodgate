---
state: approved
needs:
  - generic-cel-event-binder
  - core-health-extraction-and-unified-status-views
touches:
  - src/daemon/actor.rs
  - src/daemon/connection.rs
  - src/daemon/mod.rs
  - src/daemon/status.rs
observed-commit: ec2f27c
---

# Actor and connection helper consolidation

## Observed state

`DaemonActor::new` accepts `14` positional arguments, `handle_stateful_command` (`552` LOC) repeats the `compute_budget → on_budget_update → jobserver.resize → resize_active_slot_fifos` sequence and actor-string normalization four times each, and `handle_telemetry_tick` calls `compute_budget` twice every tick even when no fast-lane holders exist.
In `src/daemon/connection.rs`, the `535`-line `handle_client_connection_async` repeats oneshot RPC forwarding four times and duplicates subscriber event/lag emission between replay and live broadcast, while `src/daemon/status.rs` takes `12` positional arguments in `build_status_snapshot` and `src/daemon/mod.rs` keeps a 3-step `spawn_daemon*` wrapper ladder.

## Desired state

- `DaemonActor::new` accepts a structured `ActorInit` parameter, `recompute_budget_and_resize` and `normalize_actor` replace all four repeated blocks inside `src/daemon/actor.rs`, and `handle_telemetry_tick` runs the extra `compute_budget` pass only when fast-lane holders actually exist or demote.
- `src/daemon/connection.rs` routes oneshot actor RPCs through one `forward_oneshot_cmd` helper and handles replay plus live subscriber delivery and lag accounting through one shared emit helper.
- `src/daemon/status.rs` builds snapshots from a grouped context struct instead of `12` positional arguments, and `src/daemon/mod.rs` exposes a minimal non-redundant daemon spawn interface.

### Check

- `cargo test` passes all daemon, async daemon, supervisor, FIFO jobserver, and event subscription integration tests with identical wire messages and status snapshots.
- `src/daemon/actor.rs` and `src/daemon/connection.rs` carry zero `#[allow(clippy::too_many_arguments)]` suppressions on `DaemonActor::new` or `build_status_snapshot`.

## Transition

1. Introduce `ActorInit` in `src/daemon/actor.rs` and a snapshot input struct in `src/daemon/status.rs` to eliminate positional argument sprawl before extracting inner helpers.
2. Extract `recompute_budget_and_resize` and `normalize_actor` in `src/daemon/actor.rs`, and guard the fast-lane demotion re-budget path so ticks with zero fast-lane holders compute `compute_budget` once.
3. Extract `forward_oneshot_cmd` (preserving the exact `5s` timeout and error response format) and a shared subscriber event/lag delivery helper in `src/daemon/connection.rs`.
4. Collapse redundant `spawn_daemon*` wrappers in `src/daemon/mod.rs` while keeping existing integration-test entry points compiling cleanly until `test-harness-consolidation`.
