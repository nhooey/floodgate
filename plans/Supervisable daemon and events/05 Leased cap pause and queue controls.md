---
state: implemented
needs:
  - event-log-and-cel-query-subscriptions
touches:
  - src/core/budget.rs
  - src/core/scheduler.rs
  - src/protocol.rs
  - src/config.rs
  - src/daemon.rs
  - src/client.rs
  - src/main.rs
  - README.md
observed-commit: a0c2068
---

# Leased cap pause and queue controls

## Observed state

`CapOverride` holds permanent `heavy_slots` and `jobserver_tokens` overrides with no TTL expiry, no per-class admission pause, and no way to reprioritize or cancel queued waiters without killing clients externally.

## Desired state

- `PolicyOverrideSet` in `src/core/budget.rs` replaces bare `CapOverride` with TTL-leased entries (`actor`, `reason`, `expires_at_ms`, capped by `supervisor.max_override_ttl`) covering slot/token caps (`heavy_slots`, `primary_slots`, `backfill_slots`, `jobserver_tokens`) and per-class admission holds (`pause_classes: BTreeSet<PriorityClass>`), never weakening `pressured` or `critical` safety holds.
- Expired leases prune automatically on daemon ticks, restore baseline policy, update `status.json`, and emit `supervisor.changed` audit events; legacy `SetCap` wire messages remain compatible and receive the default override TTL.
- `GateState` supports pure targeted queue mutations: `reprioritize(request_id, priority_class, allow_backfill)` immediately re-sorts the queue and retries admission, and `cancel_queued(request_id, reason)` removes the waiter and sends `ServerMessage::Denied { reason }` so the client exits cleanly without executing, both emitting `supervisor.changed`.
- `floodgate cap --ttl <dur>`, `floodgate pause <class> --ttl <dur> --reason <msg>`, `floodgate resume <class>`, and `floodgate queue reprioritize|cancel` expose these controls with mandatory `--reason` strings on pause and queue mutations.

### Check

- Unit tests prove TTL expiry restores baseline caps and clears paused classes under paused async time, `pause_classes: [Batch]` blocks `Batch` with `QueueBlockReason::ClassPaused` while admitting `Interactive`/`Normal`, and `Pressured`/`Critical` holds reject any cap above baseline safety limits.
- Integration test reproduces a 10-job `.direnv` backlog behind an active holder, wakes a subscriber on `queue.depth_crossed`, pauses `batch` with a TTL, promotes an interactive check, cancels duplicate queued entries via CLI, and asserts all `supervisor.changed` audit events emit in order.

## Transition

1. Replace `CapOverride` with `PolicyOverrideSet` (`prune_expired`, `apply_overrides`) in `src/core/budget.rs` and add pure `reprioritize` and `cancel_queued` methods to `GateState` in `src/core/scheduler.rs`.
2. Add `ClientRequest::{SetOverride,ClearOverride,Reprioritize,CancelQueued}` (preserving `SetCap`) and `ServerMessage::Denied` in `src/protocol.rs`, wiring expiry pruning and audit events in `src/daemon.rs`.
3. Add `--ttl` to `floodgate cap` plus `pause`, `resume`, and `queue reprioritize|cancel` CLI subcommands in `src/main.rs` and `README.md`, then add closed-loop paused-time and integration tests.
