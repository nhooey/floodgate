---
state: implemented
touches:
  - src/core/types.rs
  - src/core/pressure.rs
  - src/core/budget.rs
  - src/core/scheduler.rs
  - src/core/events.rs
  - src/core/query.rs
  - src/config.rs
  - src/daemon.rs
  - src/client.rs
  - src/shim.rs
  - src/process_tree.rs
  - src/protocol.rs
  - src/main.rs
  - nix/modules/darwin.nix
  - nix/modules/home-manager.nix
  - nix/modules/launchd-agent.nix
  - dev/flake-module.nix
  - tests/integration/main.rs
  - tests/integration/backfill.rs
  - tests/integration/admission.rs
  - tests/integration/async_daemon.rs
  - tests/integration/fifo.rs
  - tests/integration/supervisor.rs
  - tests/integration/support.rs
  - tests/fixtures/
observed-commit: 2882b3c
---

# Remove backfill QoS and legacy layers

## Observed state

Two-role `primary`/`backfill` scheduling and live `PRIO_DARWIN_BG` QoS sweeps span 15 files in `src/` and `tests/integration/backfill.rs` (~`2,230` LOC) even though `backfill.qos` already defaults to `QosTier::Default` on Apple Silicon and `allow_backfill: false` on `nix` stalls queued builds.
Legacy compatibility code (`memory.legacy_static`, wire `ClientRequest::SetCap` / `ServerMessage::CapUpdated`, and deprecated `interactive_pcore_reserve` flags across `src/` and `nix/modules/`) adds another ~`300` LOC of dead surface.

## Desired state

- `floodgate` schedules heavy commands from a single slot pool with zero `SlotRole::Backfill`, `GateEvent::{Promote, SetBackgroundQos}`, `BackfillSection`, `BackfillBlockReason`, or `QueueBlockReason::PrimaryFullBackfillDisallowed` types.
- `src/process_tree.rs` retains cross-platform subtree CPU and RSS sampling (`ProcessTreeSampler`) with `ProcessTreeController`, `sweep_tree_top_down`, `set_darwin_bg`, and `is_process_darwin_bg` removed.
- `ShimToolConfig` configures flat per-tool `env` and `args` rather than `env_by_role`, `args_by_role`, and `allow_backfill`.
- `memory.legacy_static`, `ClientRequest::SetCap`, `ServerMessage::CapUpdated`, `send_cap_update`, `--allow-backfill`, `--primary-slots`, `--backfill-slots`, and `interactive_pcore_reserve` / `interactivePcoreReserve` are absent from Rust code, CLI flags, protocol types, Nix modules, and test fixtures.

### Check

- `cargo test` and `cargo clippy --all-targets -- -D warnings` pass after removing `tests/integration/backfill.rs` and updating `tests/integration/{admission,fifo}.rs` and `tests/fixtures/` to use `SetOverride`.
- `nix flake check` passes `nix-modules-eval` with `interactivePcoreReserve` and `backfill.qos` absent from `nix/modules/` and `dev/flake-module.nix`.
- `rg -n 'PRIO_DARWIN_BG|BackfillSection|legacy_static|SetCap|interactive_pcore_reserve' src/ nix/ tests/` returns zero matches.

## Transition

1. Strip `BackfillPolicyConfig`, `BackfillBlockReason`, `SlotRole::Backfill`, `memory.legacy_static`, and `SetCap` from `src/core/` and `src/protocol.rs`, updating `compute_budget` and `GateState` to operate on a single heavy slot limit and unified FIFO jobserver token count.
2. Delete `ProcessTreeController` and `PRIO_DARWIN_BG` sweep functions from `src/process_tree.rs`, remove `Promote`/`SetBackgroundQos` and `SetCap` handlers from `src/daemon.rs`, and flatten `RoleOverrides` in `src/client.rs`, `src/shim.rs`, and `src/config.rs`.
3. Remove deprecated CLI flags (`--allow-backfill`, `--primary-slots`, `--backfill-slots`, `--interactive-pcore-reserve`) from `src/main.rs` and `nix/modules/{darwin,home-manager,launchd-agent}.nix`, and remove `backfill.qos` from `dev/flake-module.nix`.
4. Delete `tests/integration/backfill.rs` and its module declaration in `tests/integration/main.rs`, remove backfill helper plumbing in `tests/integration/support.rs`, update `tests/integration/{admission,async_daemon,fifo,supervisor}.rs` to use `SetOverride` and the single-pool interface, and remove backfill keys from `tests/fixtures/`.
