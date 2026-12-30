---
state: approved
needs:
  - test-harness-consolidation
touches:
  - src/core/scheduler.rs
  - src/core/scheduler/mod.rs
  - src/core/scheduler/drr.rs
  - src/core/scheduler/fast_lane.rs
  - src/core/scheduler/health.rs
  - src/core/budget.rs
  - src/core/pressure.rs
  - src/core/events.rs
  - src/core/mod.rs
  - src/daemon/actor.rs
  - src/daemon/status.rs
  - tests/sim/engine.rs
  - tests/sim/invariants.rs
observed-commit: ec2f27c
---

# Scheduler decomposition and in-place transitions

## Observed state

`src/core/scheduler.rs` (`1,213` prod LOC + `1,729` test LOC) combines heavy pool admission, bounded fast lane + demotion/denylisting, per-repo DRR fairness, ETA estimation, holder stall tracking, idle lease management, and supervisor mutations in one `2,942`-LOC file.
Every `GateState` transition deep-clones the entire struct (including `DurationEstimator`'s `BTreeMap<String, VecDeque<u64>>` and `repo_fairness`), `drain_admissible` clones `self.queue` purely to count waiters, and `ResourceBudget` copies six static `ConcurrencyConfig` fields on every tick.

## Desired state

- `src/core/scheduler/` splits scheduling responsibilities into focused internal submodules (`mod.rs` core pool/queue state machine, `drr.rs` soft per-repo anti-overlap and Deficit Round-Robin, `fast_lane.rs` fast-lane admission/demotion/denylist, `health.rs` holder stall state transitions) while keeping `#![forbid(unsafe_code)]` and a single deep external seam on `GateState`.
- `GateState` transitions operate in place (`&mut self -> Vec<GateEvent>`) with zero per-tick `GateState` or `self.queue` deep clones.
- `ResourceBudget` holds only dynamic per-tick budget outputs (no duplicated static `ConcurrencyConfig` fields), and `PolicyOverrideSet` deduplicates `heavy_slots` and `jobserver_tokens` lease expiry/application.

### Check

- All Layer 1 DES benchmarks (`S1`–`S8`), `proptest` invariants, and Layer 2 admission/priority/supervisor integration tests pass with identical admission ordering, fast-lane demotion, and DRR fairness outcomes.
- `rg` confirms zero `self.clone()` calls inside `src/core/scheduler/` transitions and zero static `ConcurrencyConfig` field copies inside `ResourceBudget`.

## Transition

1. Remove the six static `ConcurrencyConfig` fields from `ResourceBudget` in `src/core/budget.rs` (passing `&ConcurrencyConfig` into `GateState`, `src/daemon/status.rs`, and `src/core/events.rs` where needed), and unify `PolicyOverrideSet`'s duplicated lease pruning helper.
2. Convert `GateState` transitions (`enqueue`, `release`, `on_budget_update`, `update_holder_health`, `set_holder_child_pid`, `set_holder_fifo_path`, `with_overrides`, `demote_expired_fast_lane`) to `&mut self` returning `Vec<GateEvent>`, removing `self.queue.clone()` in `drain_admissible`, and update call sites in `src/daemon/actor.rs`, `src/daemon/status.rs`, `src/core/pressure.rs`, `src/core/events.rs`, `tests/sim/engine.rs`, and `tests/sim/invariants.rs`.
3. Split `src/core/scheduler.rs` into `src/core/scheduler/{mod,drr,fast_lane,health}.rs` keeping internal helpers private to `scheduler` and re-exporting only the public scheduler types from `scheduler/mod.rs`.
