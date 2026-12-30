---
state: implemented
needs:
  - headroom-concurrency-controller-and-cooldown
  - per-key-duration-memory-and-bounded-fast-lane
  - soft-per-repo-anti-overlap-and-drr-queue
---

# 03 Dynamic concurrency and fairness

Owns the pure `#![forbid(unsafe_code)]` headroom concurrency controller, `5s` launch cooldown, per-`(tool, subcommand)` recency-decayed duration estimator, bounded fast lane with `10s` demotion, and soft per-repo Deficit Round-Robin (`DRR`) queue selection.

## Desired state

- Heavy admission scales smoothly across `1..=max_slots` from live host CPU, available memory, memory pressure, swapout rate, and thermal headroom with a `5s` launch cooldown, wide CPU deadband (`60%/90%`), and immediate `0s` memory/thermal hold.
- Short builds and checks bypass saturated heavy queues through a bounded fast lane (`max_fast_slots = 2`) backed by per-`(tool, subcommand)` recency-decayed duration memory (`N = 16`, `decay = 0.7`), with automatic `10s` demotion and key denylisting for misclassified long jobs.
- Waiting heavy jobs select across repositories via soft per-repo anti-overlap and Deficit Round-Robin (`DRR`) inside each aged priority tier without ever stalling work-conserving throughput when only one repository remains queued.

### Check

- Pure unit tests in `src/core/` verify headroom expansion/shrink dwell, `5s` cooldown gating, `0s` memory/thermal hold and `5s` recovery, `10s` fast-lane demotion + denylisting, fast-lane anti-starvation pausing, recency-decayed `p50`/`p80` quantiles, and soft per-repo DRR ordering.
- Integration suites (`tests/integration/{async_daemon,admission,priority,events}.rs`) confirm end-to-end daemon scheduling, demotion events, ETA reporting, and zero regressions under paused Tokio time.

## Scope boundaries

### Non-Goals

- **Argv parsing and realized store-path passthrough:** owned by `shim-classification-goal`.
- **Linux kernel/cgroup telemetry sampling:** owned by `linux-telemetry-and-operational-ergonomics-goal`.
- **Large-scale DES sweeps and `proptest` suites:** owned by `verification-and-nspawn-harness-goal`.

## Leaf split

- [`01 Headroom concurrency controller and cooldown.md`](01%20Headroom%20concurrency%20controller%20and%20cooldown.md): implement the `1..=max_slots` headroom controller, `5s` launch cooldown, `60%/90%` CPU deadband, `0s` memory/thermal hold, and `5s` recovery dwell.
- [`02 Per-key duration memory and bounded fast lane.md`](02%20Per-key%20duration%20memory%20and%20bounded%20fast%20lane.md): implement per-`(tool, subcommand)` recency-decayed duration estimation (`p50`/`p80`) and the bounded fast lane with `10s` demotion, denylisting, and anti-starvation guard.
- [`03 Soft per-repo anti-overlap and DRR queue.md`](03%20Soft%20per-repo%20anti-overlap%20and%20DRR%20queue.md): replace oldest-ancestor-only queue ordering with soft per-repo anti-overlap and Deficit Round-Robin (`DRR`) within each aged priority class.
