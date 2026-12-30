---
state: implemented
needs:
  - decompose-daemon-and-client-monoliths
  - headroom-concurrency-controller-and-cooldown
touches:
  - Cargo.toml
  - Cargo.lock
  - src/telemetry.rs
  - src/core/pressure.rs
  - src/core/types.rs
  - src/epoch.rs
  - src/daemon/actor.rs
observed-commit: 2882b3c
---

# Cgroup v2 and procfs Linux telemetry

## Observed state

Linux `NativeTelemetry` (`src/telemetry.rs:595-720`) hardcodes `16 GiB` total RAM, reports `MemoryPressure::Normal` unconditionally, leaves `available_memory_pct` and swap rates at `None`/`0.0`, and returns `0` from `count_active_build_processes()` (causing false jobserver leak recovery on Linux).
`src/epoch.rs` also re-reads `/proc/stat` on every ancestor hop on Linux.

## Desired state

- `[target.'cfg(target_os = "linux")'.dependencies]` includes `procfs = "0.18"`, and `src/telemetry.rs` reads host `/proc/meminfo`, `/proc/vmstat`, `/proc/stat`, `/proc/loadavg`, and `/proc/*/comm` (matching configured `build_process_names`) via `procfs`.
- A pure, fixture-testable cgroup v2 parser resolves `/proc/self/cgroup` to `/sys/fs/cgroup/<rel>/{memory.current,memory.high,memory.max,memory.events,memory.swap.current,cpu.stat,cpu.max}` and computes `effective_mem_limit = min(memory.high, memory.max)` whenever `memory.high` is finite, clamping available memory against the cgroup ceiling rather than host RAM.
- Cgroup v2 CPU utilization computes `clamp((delta_usage_usec / (delta_wall_usec * quota_cores)) * 100.0, 0.0, 100.0)` and computes CFS throttle saturation from `delta_nr_throttled / delta_nr_periods` (`>= 0.5` across dwell ticks flags throttling).
- Linux memory pressure classifies `Critical` (`Δmemory.events.oom > 0`, `Δmemory.events.max > 0`, or sustained `cur >= 0.95 * effective_mem_limit` with `Δswap > 0` and `Δmemory.events.high > 0`), `Warning` (`Δmemory.events.high > 0`, `cur / effective_mem_limit >= 0.90`, or actively rising `Δswap`), and `Normal` (`Δmemory.events.high == 0`, `Δswap == 0`, `cur / effective_mem_limit < 0.85`), layering `/proc/pressure/*` and cgroup `*.pressure` (PSI) strictly as an optional signal when present.
- `src/epoch.rs` caches `/proc/stat` `btime` once via `OnceLock` instead of re-reading `/proc/stat` per ancestor hop.

### Check

- Cross-platform unit tests feed recorded `E6` cgroup v2 fixture strings (`CPUQuota=100%` overshoot clamping, `MemoryHigh=16M`/`MemoryMax=64M` zram spill where `cur / max = 24.9%` while `cur / high = 99.6%`, quiescent hold where `Δhigh == 0`, and missing `/proc/pressure/*`) into the pure parser and assert exact `cgroup_cpu_util_pct`, `available_memory_pct`, and `MemoryPressure` classifications.
- Linux compilation (`cargo check --tests` / `nix build .#packages.aarch64-linux.floodgate` when a Linux builder is available) succeeds cleanly with zero warnings and real `/proc/*/comm` build process counting.

## Transition

1. Add `procfs = "0.18"` under `[target.'cfg(target_os = "linux")'.dependencies]` in `Cargo.toml` and update `Cargo.lock`.
2. Extract pure, OS-agnostic cgroup v2 and `/proc` parsing helpers (`parse_cgroup_v2_path`, `parse_cpu_max`, `parse_cpu_stat`, `parse_memory_events`, `classify_cgroup_memory_pressure`) so unit tests run on both macOS and Linux.
3. Replace the Linux stub in `src/telemetry.rs` with `procfs` + cgroup v2 readers, optional `MemoryPressure::from_file` / `CpuPressure::current` PSI checks, and `/proc/*/comm` build process counting, and wire cgroup throttle saturation into `src/core/pressure.rs`.
4. Cache `/proc/stat` `btime` in `src/epoch.rs` with `OnceLock`.
