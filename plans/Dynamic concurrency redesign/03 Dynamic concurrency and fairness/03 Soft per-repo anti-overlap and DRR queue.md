---
state: implemented
needs:
  - per-key-duration-memory-and-bounded-fast-lane
touches:
  - src/core/scheduler.rs
  - src/core/types.rs
  - src/daemon/actor.rs
  - src/daemon/status.rs
  - src/protocol.rs
  - src/config.rs
  - config/defaults.yaml
  - tests/integration/priority.rs
  - tests/integration/support.rs
observed-commit: 2882b3c
---

# Soft per-repo anti-overlap and DRR queue

## Observed state

`GateState::queue_sort_key` orders waiting requests strictly by `(effective_priority_rank, task_epoch_ms, enqueued_at_ms, id)`, allowing an older agent's burst in one repository to starve younger repositories (`71.2s–118.5s` average waits in `S5`).
In addition, `tests/integration/support.rs:297` strips `FLOODGATE_TASK_EPOCH_MS` instead of `FLOODGATE_TASK_EPOCH`.

## Desired state

- Within each aged priority tier (`Interactive > Normal > Batch` with aging promotions), `GateState` selects waiting heavy requests by preferring repositories (`repo_root`) with zero active heavy holders, breaking ties across eligible repositories via Deficit Round-Robin (`DRR`, least-recently-served repository first, then FIFO within a repository).
- Per-repo anti-overlap is strictly soft: when every repository with waiting requests already holds an active heavy slot and dynamic headroom allows another admission, `GateState` remains work-conserving and admits the next DRR-selected waiter rather than leaving host capacity idle.
- `src/epoch.rs` keeps `collect_ancestors` for re-entrancy (`ancestor_pids`) and `initiator` provenance while retiring `task_epoch_ms` as the primary multi-repo queue ordering key.
- `tests/integration/support.rs` strips `FLOODGATE_TASK_EPOCH` so integration test subprocesses never inherit ambient caller epochs.

### Check

- Pure unit tests in `src/core/scheduler.rs` assert four-repository interleaving (`repo-a` burst followed by `repo-b`/`repo-c`/`repo-d` arrivals) serves idle repositories ahead of overlapping `repo-a` builds, rotates fairly via DRR, and stays work-conserving when only `repo-a` remains queued.
- `tests/integration/priority.rs` verifies priority tiers, starvation aging, soft per-repo DRR fairness, and re-entrant ancestor bypass under `FLOODGATE_ACTIVE=1` and `ancestor_pids`.

## Transition

1. Add per-repository DRR service-sequence tracking (`last_served_seq` / deficit quantum) to `GateState` in `src/core/scheduler.rs`, selecting non-overlapping repositories first within each aged priority tier and falling back to work-conserving DRR across active repositories when headroom remains.
2. Expose queue selection metadata (`repo_root`, active per-repo counts) cleanly in `StatusSnapshot` (`src/protocol.rs`, `src/daemon/status.rs`) and add DRR configuration parameters to `src/config.rs` and `config/defaults.yaml`.
3. Fix `FLOODGATE_TASK_EPOCH_MS` → `FLOODGATE_TASK_EPOCH` in `tests/integration/support.rs` and update `tests/integration/priority.rs` to verify multi-repo DRR fairness alongside priority aging and ancestor re-entrancy.
