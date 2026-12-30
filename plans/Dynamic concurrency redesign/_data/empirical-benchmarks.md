# Empirical benchmarks — Dynamic concurrency redesign

Sanitized empirical baseline collected against `floodgate` at `2882b3c` across deterministic discrete-event simulation (`E4`), a 58-case real-filesystem shim argv corpus (`E5`), and Linux cgroup v2 response calibration (`E6`).

## Experiment E4 — Discrete-event scheduler simulation

### Simulation parameters

- **Simulated host:** 12-core Apple Silicon (`8P + 4E`), `32.0 GiB` unified memory, `5.0%` baseline OS CPU, `8.0 GiB` baseline OS memory (`75.0%` idle `avail_mem_pct`).
- **Cadence:** `BinaryHeap<Reverse<SimEvent>>` with `250ms` continuous physics ticks and `1000ms` telemetry ticks averaging CPU utilization over the prior 1s window.
- **Workload ramps:** local heavy builds ramp CPU linearly over `3s` and memory over `4s`; remote `opaque_worker` holds stay at `2.0%` local CPU and `200 MiB` local RAM; short fast-lane jobs ramp over `0.5s`; `nix-direnv` GC-root links run `40ms` at `5%` CPU and `50 MiB` RAM.
- **Contention and spike model:** total CPU demand `D > 100%` scales CPU-bound progress by `(100 / D) / (1 + 0.20 * ((D - 100) / 100)^1.35)`; `S3` injects an external `12.16 GiB` spike (`t = 20s..50s`) driving `avail_mem_pct` to `12.0%`, `swapout = 150 MiB/s`, and `MemoryPressure::Warning` (`Critical` below `8%`); `S5` applies a `35%` same-repo lock/eval penalty (`rate /= 1.35`).
- **Baseline driver:** `P0_baseline` invokes `floodgate::core::pressure::step`, `floodgate::core::budget::compute_budget`, and `floodgate::core::scheduler::GateState` directly.
- **Metric columns:** `OOM/Ovld` counts `250ms` ticks with `avail_mem_pct < 10%` / `cpu_demand > 110%`; `IdleWaste%` reports the fraction of `250ms` ticks where heavy work waits while `cpu_demand <= 50%`, `avail_mem_pct >= 30%`, and `swapout < 16 MiB/s`; `LimChg(Rev)` reports `target_limit` transitions and direction reversals.

### Core policy comparison (`S1`–`S7`)

| Scenario | Policy | Makespan (s) | Wait p50/p95/max (s) | Direnv max (s) | Fast p95/max (s) | Heavy p50/p95/max (s) | PeakHeavy | PeakCPU% | MinMem% | OOM/Ovld | SpikeAdm | RepoOvlp | IdleWaste% | LimChg(Rev) | Demotes |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `S1_idle_opaque_worker` | `P0_baseline` | 894.5 | 607.0/820.5/820.5 | — | — | 607.0/820.5/820.5 | 1 | 30.0 | 68.8 | 0/0 | 0 | 0 | 92.0 | 0(0) | 0 |
| `S1_idle_opaque_worker` | `P1_dyn_cd0s` | 504.5 | 0.0/74.0/74.0 | — | — | 0.0/74.0/74.0 | 4 | 82.0 | 55.6 | 0/0 | 0 | 379 | 0.1 | 2(0) | 0 |
| `S1_idle_opaque_worker` | `P2_dyn_cd5s` | 504.5 | 14.5/89.0/89.0 | — | — | 14.5/89.0/89.0 | 4 | 82.0 | 55.6 | 0/0 | 0 | 378 | 2.3 | 2(0) | 0 |
| `S1_idle_opaque_worker` | `P3_fast_cd5s` | 504.5 | 14.5/89.0/89.0 | — | — | 14.5/89.0/89.0 | 4 | 82.0 | 55.6 | 0/0 | 0 | 378 | 2.3 | 2(0) | 0 |
| `S1_idle_opaque_worker` | `P4a_drr_cd5s` | 504.5 | 14.0/104.5/104.5 | — | — | 14.0/104.5/104.5 | 4 | 82.0 | 55.6 | 0/0 | 0 | 283 | 2.3 | 2(0) | 0 |
| `S1_idle_opaque_worker` | `P4b_epoch_cd5s` | 504.5 | 14.5/89.0/89.0 | — | — | 14.5/89.0/89.0 | 4 | 82.0 | 55.6 | 0/0 | 0 | 378 | 2.3 | 2(0) | 0 |
| `S2_cpu_saturated_local` | `P0_baseline` | 371.8 | 190.8/280.5/280.5 | — | — | 190.8/280.5/280.5 | 2 | 185.0 | 50.0 | 0/756 | 0 | 0 | 0.6 | 0(0) | 0 |
| `S2_cpu_saturated_local` | `P1_dyn_cd0s` | 566.8 | 0.0/0.0/0.0 | — | — | 0.0/0.0/0.0 | 4 | 365.0 | 25.0 | 0/2258 | 0 | 0 | 0.0 | 5(1) | 0 |
| `S2_cpu_saturated_local` | `P2_dyn_cd5s` | 360.5 | 179.5/269.2/269.2 | — | — | 179.5/269.2/269.2 | 1 | 95.0 | 62.5 | 0/0 | 0 | 0 | 1.5 | 1(0) | 0 |
| `S2_cpu_saturated_local` | `P3_fast_cd5s` | 360.5 | 179.5/269.2/269.2 | — | — | 179.5/269.2/269.2 | 1 | 95.0 | 62.5 | 0/0 | 0 | 0 | 1.5 | 1(0) | 0 |
| `S2_cpu_saturated_local` | `P4a_drr_cd5s` | 360.5 | 179.5/269.2/269.2 | — | — | 179.5/269.2/269.2 | 1 | 95.0 | 62.5 | 0/0 | 0 | 0 | 1.5 | 1(0) | 0 |
| `S2_cpu_saturated_local` | `P4b_epoch_cd5s` | 360.5 | 179.5/269.2/269.2 | — | — | 179.5/269.2/269.2 | 1 | 95.0 | 62.5 | 0/0 | 0 | 0 | 1.5 | 1(0) | 0 |
| `S3_memory_pressure_spike` | `P0_baseline` | 230.0 | 140.0/166.0/166.0 | — | — | 140.0/166.0/166.0 | 2 | 85.0 | 12.0 | 0/0 | 0 | 0 | 54.1 | 4(1) | 0 |
| `S3_memory_pressure_spike` | `P1_dyn_cd0s` | 109.2 | 26.0/34.0/34.0 | — | — | 26.0/34.0/34.0 | 4 | 165.0 | 12.0 | 0/205 | 0 | 0 | 5.5 | 8(2) | 0 |
| `S3_memory_pressure_spike` | `P2_dyn_cd5s` | 123.0 | 36.0/59.0/59.0 | — | — | 36.0/59.0/59.0 | 2 | 85.0 | 12.0 | 0/0 | 0 | 0 | 12.2 | 3(1) | 0 |
| `S3_memory_pressure_spike` | `P3_fast_cd5s` | 123.0 | 36.0/59.0/59.0 | — | — | 36.0/59.0/59.0 | 2 | 85.0 | 12.0 | 0/0 | 0 | 0 | 12.2 | 3(1) | 0 |
| `S3_memory_pressure_spike` | `P4a_drr_cd5s` | 123.0 | 28.0/67.0/67.0 | — | — | 28.0/67.0/67.0 | 2 | 85.0 | 12.0 | 0/0 | 0 | 0 | 12.2 | 3(1) | 0 |
| `S3_memory_pressure_spike` | `P4b_epoch_cd5s` | 123.0 | 36.0/59.0/59.0 | — | — | 36.0/59.0/59.0 | 2 | 85.0 | 12.0 | 0/0 | 0 | 0 | 12.2 | 3(1) | 0 |
| `S4_thundering_herd_10` | `P0_baseline` | 607.2 | 306.7/546.7/546.7 | — | — | 306.7/546.7/546.7 | 2 | 185.0 | 50.0 | 0/498 | 0 | 0 | 2.1 | 0(0) | 0 |
| `S4_thundering_herd_10` | `P1_dyn_cd0s` | 878.0 | 375.5/751.5/751.5 | — | — | 375.5/751.5/751.5 | 4 | 365.0 | 25.0 | 0/3487 | 0 | 0 | 0.3 | 13(5) | 0 |
| `S4_thundering_herd_10` | `P2_dyn_cd5s` | 600.5 | 300.0/540.0/540.0 | — | — | 300.0/540.0/540.0 | 1 | 95.0 | 62.5 | 0/0 | 0 | 0 | 2.6 | 1(0) | 0 |
| `S4_thundering_herd_10` | `P3_fast_cd5s` | 600.5 | 300.0/540.0/540.0 | — | — | 300.0/540.0/540.0 | 1 | 95.0 | 62.5 | 0/0 | 0 | 0 | 2.6 | 1(0) | 0 |
| `S4_thundering_herd_10` | `P4a_drr_cd5s` | 600.5 | 300.0/540.0/540.0 | — | — | 300.0/540.0/540.0 | 1 | 95.0 | 62.5 | 0/0 | 0 | 0 | 2.6 | 1(0) | 0 |
| `S4_thundering_herd_10` | `P4b_epoch_cd5s` | 600.5 | 300.0/540.0/540.0 | — | — | 300.0/540.0/540.0 | 1 | 95.0 | 62.5 | 0/0 | 0 | 0 | 2.6 | 1(0) | 0 |
| `S5_same_repo_race` | `P0_baseline` | 315.5 | 135.0/270.0/270.0 | — | — | 135.0/270.0/270.0 | 1 | 35.0 | 68.8 | 0/0 | 0 | 0 | 85.6 | 0(0) | 0 |
| `S5_same_repo_race` | `P1_dyn_cd0s` | 124.0 | 0.0/78.5/78.5 | — | — | 0.0/78.5/78.5 | 4 | 125.0 | 50.0 | 0/300 | 0 | 310 | 1.6 | 9(3) | 0 |
| `S5_same_repo_race` | `P2_dyn_cd5s` | 164.0 | 65.7/118.5/118.5 | — | — | 65.7/118.5/118.5 | 3 | 95.0 | 56.2 | 0/0 | 0 | 263 | 7.6 | 8(4) | 0 |
| `S5_same_repo_race` | `P3_fast_cd5s` | 164.0 | 65.7/118.5/118.5 | — | — | 65.7/118.5/118.5 | 3 | 95.0 | 56.2 | 0/0 | 0 | 263 | 7.6 | 8(4) | 0 |
| `S5_same_repo_race` | `P4a_drr_cd5s` | 157.0 | 51.5/107.5/107.5 | — | — | 51.5/107.5/107.5 | 3 | 95.0 | 56.2 | 0/0 | 0 | 242 | 8.0 | 10(5) | 0 |
| `S5_same_repo_race` | `P4b_epoch_cd5s` | 164.0 | 65.7/118.5/118.5 | — | — | 65.7/118.5/118.5 | 3 | 95.0 | 56.2 | 0/0 | 0 | 263 | 7.6 | 8(4) | 0 |
| `S6_direnv_and_fast_lane` | `P0_baseline` | 977.2 | 825.0/950.8/955.5 | 955.50 | 950.75/950.75 | 479.0/718.5/718.5 | 2 | 85.0 | 64.1 | 0/0 | 0 | 0 | 1.9 | 0(0) | 0 |
| `S6_direnv_and_fast_lane` | `P1_dyn_cd0s` | 1247.5 | 1104.0/1231.0/1235.8 | 1235.75 | 1231.00/1231.00 | 0.0/0.0/0.0 | 4 | 325.0 | 31.2 | 0/4952 | 0 | 0 | 0.1 | 8(2) | 0 |
| `S6_direnv_and_fast_lane` | `P2_dyn_cd5s` | 980.2 | 829.8/950.8/955.5 | 955.50 | 950.75/950.75 | 479.0/718.5/718.5 | 1 | 85.0 | 64.1 | 0/0 | 0 | 0 | 2.4 | 0(0) | 0 |
| `S6_direnv_and_fast_lane` | `P3_fast_cd5s` | 962.5 | 0.0/481.0/720.5 | 0.00 | 0.00/0.00 | 481.0/720.5/720.5 | 1 | 110.0 | 62.5 | 0/0 | 0 | 0 | 0.5 | 1(0) | 0 |
| `S6_direnv_and_fast_lane` | `P4a_drr_cd5s` | 962.5 | 0.0/481.0/720.5 | 0.00 | 0.00/0.00 | 481.0/720.5/720.5 | 1 | 110.0 | 62.5 | 0/0 | 0 | 0 | 0.5 | 1(0) | 0 |
| `S6_direnv_and_fast_lane` | `P4b_epoch_cd5s` | 962.5 | 0.0/481.0/720.5 | 0.00 | 0.00/0.00 | 481.0/720.5/720.5 | 1 | 110.0 | 62.5 | 0/0 | 0 | 0 | 0.5 | 1(0) | 0 |
| `S7_misclassified_fast_lane_abuse` | `P0_baseline` | 376.0 | 304.2/362.8/362.8 | — | 362.75/362.75 | 245.2/304.2/304.2 | 2 | 185.0 | 50.0 | 0/503 | 0 | 0 | 2.6 | 0(0) | 0 |
| `S7_misclassified_fast_lane_abuse` | `P1_dyn_cd0s` | 416.0 | 338.0/368.0/368.0 | — | 368.00/368.00 | 0.0/348.8/348.8 | 4 | 275.0 | 37.5 | 0/933 | 0 | 0 | 0.5 | 11(4) | 0 |
| `S7_misclassified_fast_lane_abuse` | `P2_dyn_cd5s` | 372.5 | 297.0/355.5/355.5 | — | 355.50/355.50 | 238.0/297.0/297.0 | 1 | 95.0 | 62.5 | 0/0 | 0 | 0 | 4.4 | 1(0) | 0 |
| `S7_misclassified_fast_lane_abuse` | `P3_fast_cd5s` | 371.8 | 0.0/308.2/308.2 | — | 0.00/0.00 | 249.2/308.2/308.2 | 2 | 205.0 | 48.8 | 0/519 | 0 | 0 | 0.5 | 1(0) | 1 |
| `S7_misclassified_fast_lane_abuse` | `P4a_drr_cd5s` | 371.8 | 0.0/308.2/308.2 | — | 0.00/0.00 | 249.2/308.2/308.2 | 2 | 205.0 | 48.8 | 0/519 | 0 | 0 | 0.5 | 1(0) | 1 |
| `S7_misclassified_fast_lane_abuse` | `P4b_epoch_cd5s` | 371.8 | 0.0/308.2/308.2 | — | 0.00/0.00 | 249.2/308.2/308.2 | 2 | 205.0 | 48.8 | 0/519 | 0 | 0 | 0.5 | 1(0) | 1 |
| `S7_misclassified_fast_lane_abuse` | `P3_fast_nodemote_cd5s` | 386.8 | 0.0/256.8/256.8 | — | 0.00/0.00 | 130.2/256.8/256.8 | 1 | 205.0 | 48.8 | 0/1524 | 0 | 0 | 0.0 | 1(0) | 0 |

### Launch cooldown sweep (`0s`, `3s`, `5s`, `8s`, `10s`)

| Scenario | Cooldown | Makespan (s) | Wait p50/p95/max (s) | PeakHeavy | PeakCPU% | MinMem% | IdleWaste% | LimChg(Rev) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `S1_idle_opaque_worker` | `0s` | 504.5 | 0.0/74.0/74.0 | 4 | 82.0 | 55.6 | 0.1 | 2(0) |
| `S1_idle_opaque_worker` | `3s` | 504.5 | 12.5/87.0/87.0 | 4 | 82.0 | 55.6 | 1.9 | 2(0) |
| `S1_idle_opaque_worker` | `5s` | 504.5 | 14.5/89.0/89.0 | 4 | 82.0 | 55.6 | 2.3 | 2(0) |
| `S1_idle_opaque_worker` | `8s` | 504.5 | 22.5/97.0/97.0 | 4 | 82.0 | 55.6 | 3.5 | 2(0) |
| `S1_idle_opaque_worker` | `10s` | 504.5 | 28.5/103.0/103.0 | 4 | 82.0 | 55.6 | 4.3 | 2(0) |
| `S2_cpu_saturated_local` | `0s` | 566.8 | 0.0/0.0/0.0 | 4 | 365.0 | 25.0 | 0.0 | 5(1) |
| `S2_cpu_saturated_local` | `3s` | 372.0 | 191.0/280.8/280.8 | 2 | 185.0 | 50.0 | 0.9 | 1(0) |
| `S2_cpu_saturated_local` | `5s` | 360.5 | 179.5/269.2/269.2 | 1 | 95.0 | 62.5 | 1.5 | 1(0) |
| `S2_cpu_saturated_local` | `8s` | 360.5 | 179.5/269.2/269.2 | 1 | 95.0 | 62.5 | 1.5 | 1(0) |
| `S2_cpu_saturated_local` | `10s` | 360.5 | 179.5/269.2/269.2 | 1 | 95.0 | 62.5 | 1.5 | 1(0) |
| `S4_thundering_herd_10` | `0s` | 878.0 | 375.5/751.5/751.5 | 4 | 365.0 | 25.0 | 0.3 | 13(5) |
| `S4_thundering_herd_10` | `3s` | 607.8 | 307.2/547.2/547.2 | 2 | 185.0 | 50.0 | 2.3 | 1(0) |
| `S4_thundering_herd_10` | `5s` | 600.5 | 300.0/540.0/540.0 | 1 | 95.0 | 62.5 | 2.6 | 1(0) |
| `S4_thundering_herd_10` | `8s` | 600.5 | 300.0/540.0/540.0 | 1 | 95.0 | 62.5 | 2.6 | 1(0) |
| `S4_thundering_herd_10` | `10s` | 600.5 | 300.0/540.0/540.0 | 1 | 95.0 | 62.5 | 2.6 | 1(0) |

### `S5_same_repo_race` per-repo fairness breakdown

| Policy | `repo-a` avg (s) | `repo-b` avg (s) | `repo-c` avg (s) | `repo-d` avg (s) | Makespan (s) | `RepoOvlpTicks` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `P0_baseline` | 67.5 | 180.0 | 225.0 | 270.0 | 315.5 | 0 |
| `P4b_epoch_cd5s` | 20.3 | 71.2 | 76.5 | 118.5 | 164.0 | 263 |
| `P4a_drr_cd5s` (soft anti-overlap) | 56.4 | 5.0 | 10.5 | 51.5 | 157.0 | 242 |
| `P4a_drr_strict_cd5s` (hard cap=1) | 76.1 | 5.0 | 10.5 | 51.5 | 192.0 | 0 |

### `S8_eta_accuracy_mixed` (60 mixed completions + cold→warm shift + 2 outliers)

| Estimator | Overall MAE (s) | p95 AbsErr (s) | p95 RelErr (%) | Shift-Window MAE (s) | Post-Outlier Err (s) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `global_median_N16 (P0)` | 140.27 | 482.90 | 427,172.7% | 41.20 | 2.50 |
| `per_key_ewma (alpha=0.3)` | 53.26 | 230.37 | 594.3% | 184.16 | 131.01 |
| `per_key_ring_N16_p50` | 85.95 | 458.00 | 1,224.3% | 329.80 | 324.00 |
| `per_key_ring_N16_p80` | 88.24 | 468.00 | 1,264.9% | 340.00 | 334.00 |
| `per_key_ring_N8_p50` | 74.49 | 460.00 | 1,210.5% | 329.60 | 3.00 |
| `per_key_ring_N8_p80` | 87.78 | 467.00 | 1,245.9% | 339.80 | 333.00 |
| `per_key_decayed_N16_p50 (d=0.7)` | 39.67 | 205.00 | 533.3% | 133.30 | 3.00 |
| `per_key_decayed_N16_p80 (d=0.7)` | 90.81 | 462.00 | 1,210.5% | 332.30 | 334.00 |

## Experiment E5 — Shim argv classification corpus

Evaluated across 58 real-world invocations spanning 7 tools (`nix`, `cargo`, `npm`, `pnpm`, `nix-build`, `make`, `pytest`) with real temporary filesystem symlinks.

| Classifier | Exact Match | False-Heavy (of 28 pass/fast) | False-Passthrough (of 30 gate) | `nix-direnv` Batch Stalls |
| --- | ---: | ---: | ---: | ---: |
| Baseline `src/shim.rs` (5 loops, ~550 LOC) | 48/58 (82.8%) | 6/28 (21.4%) | 4/30 (13.3%) | 5 |
| Single-pass `ParsedToolArgs` (1 loop, 162 LOC engine + 112 LOC table) | 58/58 (100.0%) | 0/28 (0.0%) | 0/30 (0.0%) | 0 |

Baseline misclassifications eliminated by `ParsedToolArgs` and realized store-path passthrough:

- **Five `nix-direnv` / realized store-path GC-root stalls:** previously gated as heavy and demoted to `PriorityClass::Batch`.
- **Four heavy-build false passthroughs (`13.3%` leak):** `nix --log-format bar --max-jobs 4 build .#pkg`, `nix --eval-store auto build .#pkg`, `npm --prefix web run build`, and `pnpm --filter app build`.
- **One fast-lane false heavy:** `cargo +nightly -p foo check`.

## Experiment E6 — Linux cgroup v2 response calibration

Measured inside unprivileged transient `systemd-run --user --scope` units on an `aarch64-linux` cgroup v2 host with zram swap enabled and `CONFIG_PSI` disabled, sampled every `500ms` from outside the scope.

### Probe 1 — Controlled CPU saturation (`CPUQuota=100%`, 2 busy workers)

| Metric | First busy sample (`+490.5ms`) | Saturated steady state (`7` samples) | Calibration guidance |
| --- | ---: | ---: | --- |
| Raw `cgroup_cpu_util_pct` | 104.3% | 95.0%–110.6% (`100.88%` mean) | Clamp `(delta_usage_usec / (delta_wall_usec * quota_cores)) * 100.0` to `[0.0, 100.0]` to smooth `100ms` CFS period quantization |
| `delta_nr_throttled / delta_nr_periods` | 0.800 (`4/5`) | 1.000 (`41/42 = 0.976` overall) | Primary binary saturation signal; flag sustained throttling at `>= 0.5` across dwell ticks |
| `delta_throttled_usec / delta_wall_usec` | 0.659 | 0.664–1.002 (`0.813` mean) | Clamp to `[0.0, 1.0]` if used for severity scaling |

### Probe 2 — Controlled memory reclaim and zram spill (`MemoryHigh=16M`, `MemoryMax=64M`, `28 MiB` incremental allocation)

| Phase | `cur / high` | `cur / max` | `memory.swap.current` (MiB) | `(cur + swap) / max` | `Δmemory.events.high` | `Δpswpout` (4 KiB pages) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Idle baseline | 9.8% | 2.5% | 0.00 | 2.5% | +0 | 0 |
| Below `MemoryHigh` (`4–12 MiB` alloc) | 40.5%–78.2% | 10.1%–19.5% | 0.00 | 10.1%–19.5% | +0 | 0 |
| Active reclaim above `MemoryHigh` (`5` samples) | 98.6%–99.6% | 24.6%–24.9% | 1.12 → 15.02 | 26.5% → 48.3% | +4 to +19 | 326 to 1,043 |
| Quiescent hold (`3` samples, `28 MiB` retained) | 99.3%–99.4% | 24.8%–24.9% | 15.02 | 48.3% | +0 | 0 |

### Calibrated Linux cgroup v2 telemetry rules

- **Effective memory limit:** compute `effective_mem_limit = min(memory.high, memory.max)` whenever `memory.high` is finite, never `memory.max` alone.
- **Swap accounting parity:** cgroup `memory.swap.current` (`3,846` 4 KiB pages) matched host `/proc/vmstat` net `(Δpswpout - Δpswpin)` (`3,836` pages) within `0.3%` (`99.7%` agreement); prefer cgroup `memory.swap.current` deltas when bounded to isolate sibling host activity.
- **Pressure classification (works with or without `CONFIG_PSI`):**
  - **`Critical`:** `Δmemory.events.oom > 0`, `Δmemory.events.max > 0`, or sustained `cur >= 0.95 * effective_mem_limit` with both `Δswap > 0` and `Δmemory.events.high > 0`.
  - **`Warning`:** `Δmemory.events.high > 0`, `cur / effective_mem_limit >= 0.90`, or `Δswap` actively rising.
  - **`Normal`:** `Δmemory.events.high == 0`, `Δswap == 0`, and `cur / effective_mem_limit < 0.85`.
- **Sampling cadence:** `500ms` detects both CFS quota saturation and `MemoryHigh` zram reclaim on the first sample (`< 500ms` latency); pair with `>= 2`-tick dwell hysteresis to filter `100ms` CFS period jitter.
