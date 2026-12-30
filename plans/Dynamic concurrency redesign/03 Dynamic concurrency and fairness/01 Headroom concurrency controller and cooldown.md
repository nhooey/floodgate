---
state: implemented
needs:
  - decompose-daemon-and-client-monoliths
touches:
  - src/core/types.rs
  - src/core/pressure.rs
  - src/core/budget.rs
  - src/core/scheduler.rs
  - src/daemon/actor.rs
  - src/daemon/status.rs
  - src/protocol.rs
  - src/config.rs
  - config/defaults.yaml
  - tests/integration/async_daemon.rs
observed-commit: 2882b3c
---

# Headroom concurrency controller and cooldown

## Observed state

`src/core/pressure.rs` and `src/core/budget.rs` drive a static slot cap with 60s and 30s post-spike recovery dwell timers that leave `54.1%` of `S3` makespan wasted idle.
Without a post-grant launch cooldown, concurrent arrivals overcommit during a 3s local build ramp-up (`185%` peak CPU and `756`/`498` overload ticks in `S2`/`S4`).

## Desired state

- A pure `#![forbid(unsafe_code)]` headroom concurrency controller in `src/core/pressure.rs` and `src/core/budget.rs` adjusts `target_limit` across `min_slots..=max_slots` (defaults `1..=4`) from live telemetry and active holder CPU visibility.
- Every heavy grant starts a `launch_cooldown` (`5s` default) during which further heavy admissions pause so CPU and memory telemetry reflect the just-started workload's ramp-up.
- `target_limit` expands by `+1` after `expand_dwell` (`5s` default) when `cpu <= 60%`, `avail_mem >= 35%`, `pressure == Normal`, `thermal <= Fair`, and cooldown has elapsed (including when active holders are `opaque_worker` or stay below `15%` local CPU), and shrinks by `-1` after `shrink_dwell` (`3s` default) when `cpu > 90%`.
- Memory pressure `Warning`/`Critical`, `avail_mem < 20%`, swapout surge, or thermal `Serious`/`Critical` trigger an immediate `0s` admission hold and clamp, clearing after `5s` of sustained clean dwell.
- All thresholds live in `config/defaults.yaml`, operator TTL overrides (`SetOverride`) cap or pin `target_limit` within validated bounds, and `StatusSnapshot` reports `target_limit`, active cooldown remaining, and hold reason.

### Check

- Pure unit tests verify zero overshoot on 10-client simultaneous arrival (`PeakHeavy == 1` when holder saturates CPU), `+1` expansion to `max_slots` when an `opaque_worker` holds CPU `< 15%`, zero oscillation for a steady `30%`-CPU multi-job workload across the `60%/90%` deadband, immediate `0s` hold on `Warning` memory pressure, and `5s` clean recovery.
- `tests/integration/async_daemon.rs` verifies paused-time cooldown gating, pressure hold/recovery, and `StatusSnapshot` fields end to end.

## Transition

1. Define `ConcurrencyConfig` and `ConcurrencyState` in `src/core/types.rs` with empirically calibrated Rust struct field defaults (`min_slots = 1`, `max_slots = 4`, `launch_cooldown = 5s`, `expand_cpu_max = 60`, `shrink_cpu_min = 90`, `expand_avail_mem_min = 35`, `hold_avail_mem_max = 20`, `expand_dwell = 5s`, `shrink_dwell = 3s`, `recovery_dwell = 5s`), serialized in `config/defaults.yaml` according to [`_1-decisions.md#config-key-casing-in-shipped-defaults`](../_1-decisions.md#config-key-casing-in-shipped-defaults) (`kebab-case` recommended default).
2. Replace the legacy 4-state `60s`/`30s` recovery ladder in `src/core/pressure.rs` and `src/core/budget.rs` with the headroom controller and immediate `0s` hold/clamp rules.
3. Enforce `launch_cooldown` on heavy grants inside `GateState` (`src/core/scheduler.rs`) and expose `target_limit` and cooldown fields through `src/protocol.rs`, `src/daemon/actor.rs`, and `src/daemon/status.rs`.
4. Update `tests/integration/async_daemon.rs` to assert cooldown timing, deadband stability, and `0s` hold / `5s` recovery transitions.
