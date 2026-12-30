---
state: implemented
needs:
  - headroom-concurrency-controller-and-cooldown
  - single-pass-argv-scanner-and-decision-table
touches:
  - src/core/types.rs
  - src/core/scheduler.rs
  - src/core/events.rs
  - src/core/query.rs
  - src/daemon/actor.rs
  - src/daemon/connection.rs
  - src/daemon/status.rs
  - src/client.rs
  - src/shim.rs
  - src/protocol.rs
  - src/config.rs
  - config/defaults.yaml
  - tests/integration/admission.rs
  - tests/integration/events.rs
observed-commit: 2882b3c
---

# Per-key duration memory and bounded fast lane

## Observed state

`GateState` computes wait estimates from one global duration ring buffer (`140.27s` MAE and `427,172.7%` p95 relative error in `S8`) and has no fast lane, leaving short commands such as `cargo check` queued for `950.75s` behind CPU-saturated heavy builds in `S6`.

## Desired state

- A pure `#![forbid(unsafe_code)]` `DurationEstimator` in `src/core/` stores bounded per-`(tool, subcommand)` ring buffers (`N = 16` default, exponential recency `decay = 0.7`, `Serialize`/`Deserialize`) and computes weighted `p50` for queue ETAs and weighted `p80` for conservative fast-lane admission.
- `GateState` maintains a bounded fast lane (`max_fast_slots = 2` default) separate from heavy slots; a request enters the fast lane when the shim marks `ShimDecision::FastLane` or when its `(tool, subcommand)` key has weighted `p80 < 5s` and is not denylisted.
- Any fast-lane holder running longer than `fast_lane_demote_after` (`10s` default) automatically demotes into heavy slot accounting (blocking further heavy admissions while over limit), frees its fast-lane slot for short jobs, emits a `fast_lane.demoted` domain event, and denylists `(tool, subcommand)` from fast-lane eligibility until recent weighted `p80` drops below `5s`.
- An anti-starvation guard pauses fast-lane bypass whenever the oldest heavy waiter exceeds `fast_lane_starvation_ceiling` or host memory/thermal pressure is `Critical`.

### Check

- Pure unit tests verify `DurationEstimator` weighted `p50`/`p80` math, cold→warm regime adaptation within two samples, and outlier resilience (`<= 5s` post-outlier error).
- Unit and `tests/integration/{admission,events}.rs` tests verify short jobs admit immediately while heavy slots are saturated, a `> 10s` rogue fast-lane job demotes cleanly into heavy accounting, emits `fast_lane.demoted`, denylists its key, and pauses fast-lane bypass under `Critical` pressure or heavy starvation.

## Transition

1. Implement `DurationEstimator` in `src/core/` and replace `GateState::median_slot_duration_ms` with per-`(tool, subcommand)` decayed `p50` wait estimates (falling back to a configured default duration for unseen keys).
2. Add fast-lane lane hints to `ClientRequest::Acquire` (`src/protocol.rs`, `src/client.rs`, `src/shim.rs`) and fast-lane slot tracking, `10s` demotion timers, key denylisting, and anti-starvation checks to `GateState` and `src/daemon/actor.rs`.
3. Add `fast_lane.demoted` to `src/core/events.rs` (and `src/core/query.rs` CEL context) plus fast-lane counts and denylist entries to `StatusSnapshot`.
4. Add the Rust config struct fields (`eta_window`, `eta_decay`, `fast_lane_max_slots`, `fast_lane_threshold`, `fast_lane_demote_after`, `fast_lane_starvation_ceiling`) to `src/config.rs`, serialized in `config/defaults.yaml` according to [`_1-decisions.md#config-key-casing-in-shipped-defaults`](../_1-decisions.md#config-key-casing-in-shipped-defaults) (`kebab-case` recommended default), and cover demotion and ETA updates in `tests/integration/{admission,events}.rs`.
