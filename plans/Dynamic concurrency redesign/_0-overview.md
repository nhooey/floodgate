---
state: implemented
needs:
  - simplification-and-config-goal
  - shim-classification-goal
  - dynamic-concurrency-and-fairness-goal
  - linux-telemetry-and-operational-ergonomics-goal
  - verification-and-nspawn-harness-goal
---

# Dynamic concurrency redesign

Replace two-role static `primary`/`backfill` scheduling with a single headroom-driven dynamic concurrency pool (`1..=max_slots`), a bounded fast lane with automatic demotion, soft per-repo Deficit Round-Robin (`DRR`) fairness, a single-pass shim classifier, cgroup v2 Linux telemetry, and a 3-tier verification suite.
Clean-break simplification cuts `~3,300` LOC of backfill QoS, legacy compatibility, Rust default duplication, and duplicated argv loops before adding closed-loop dynamic scheduling.

| Before | After |
| --- | --- |
| Two-role `primary`/`backfill` pool with live `PRIO_DARWIN_BG` QoS sweeps and ramp-up overcommit (`185%` peak CPU in `S2`/`S4`) | Single headroom-driven pool (`1..=max_slots`) with `5s` launch cooldown, wide CPU deadband (`60%/90%`), and immediate `0s` memory/thermal hold |
| `nix-direnv` GC-root links demoted to `Batch` behind heavy builds (`955.5s` wait) and `13.3%` shim false-passthrough leak across 5 loops | Single-pass `ParsedToolArgs` scanner, realized store-path passthrough, and bounded fast lane (`max_fast_slots = 2`, `10s` demotion) cutting short-job waits to `0.00s` |
| Oldest-ancestor `task_epoch_ms` ordering starving younger repos and global median ETA (`140.27s` MAE) | Soft per-repo anti-overlap with DRR (`57%–93%` lower younger-repo waits) and per-`(tool, subcommand)` recency-decayed median (`39.67s` MAE) |
| Triple-duplicated Rust config defaults (`load_xdg` passed `"{}"`), monolithic `daemon.rs` (`2,294` LOC) with 3 clocks, and unmasked socket mode | Shipped `config/defaults.yaml` with provenance, decomposed `daemon/` + `format.rs` on one monotonic clock, `0o600` socket, `health`, and `--markdown` |
| Linux `telemetry.rs` stub (`16 GiB` hardcoded RAM, `Normal` forever, `0` build processes) with no `nixosModules.default` | Cgroup v2 (`min(memory.high, memory.max)`, `Δmemory.events.high`, `Δmemory.swap.current`, `Δnr_throttled / Δnr_periods`), `procfs`, optional PSI, `sd-notify`, and `nixosModules.default` |
| Host-only tests with no fast scheduler sweep harness or isolated Linux pressure verification | 3-tier verification: deterministic DES + `proptest`/`rstest`/`insta` (`< 1s`), cross-platform/macOS integration, and opt-in `systemd-run` / `systemd-nspawn` NixOS tests |

**Scope:** Refactor / consolidation · Targets `floodgate` (`src/`, `config/defaults.yaml`, `nix/modules/`, `tests/`, `flake.nix`, `dev/flake-module.nix`) · Clean-break greenfield redesign with `#![forbid(unsafe_code)]` pure `src/core/` and zero regression to stock `nix flake check`.

## Desired state

- `floodgate` admits heavy commands from a single headroom-driven concurrency pool (`1..=max_slots`) governed by a `5s` launch cooldown, wide CPU hysteresis (`<= 60%` expand / `> 90%` shrink), immediate `0s` memory/thermal hold with `5s` clean-dwell recovery, and zero legacy backfill or `PRIO_DARWIN_BG` QoS sweep code.
- Short builds and checks bypass saturated heavy queues through a bounded fast lane (`max_fast_slots = 2`) with `10s` automatic demotion into heavy accounting and per-`(tool, subcommand)` denylisting, while realized local `/nix/store/` GC-root `nix build` invocations pass through directly without gating.
- Waiting heavy jobs select across repositories using soft per-repo anti-overlap and Deficit Round-Robin (`DRR`) within each priority class, and queue wait estimates use a per-`(tool, subcommand)` recency-decayed median (`N = 16`, `decay = 0.7`).
- Configuration loads from a single embedded `config/defaults.yaml` merged via `cli-plugin-config`, runtime paths resolve through `etcetera::base_strategy::Xdg`, the daemon binds a `0o600` Unix socket inside a `0o700` directory with `updated_at_ms` freshness checking, and operators have `floodgate health`, `floodgate status --markdown`, and `floodgate shim <tool> --dry-run -- <args...>`.
- Linux telemetry reads cgroup v2 `effective_mem_limit = min(memory.high, memory.max)`, `Δmemory.events.high`, `Δmemory.swap.current`, clamped `cgroup_cpu_util_pct`, `Δnr_throttled / Δnr_periods`, `/proc/meminfo`, `/proc/vmstat`, `/proc/*/comm`, and optional PSI, paired with `sd-notify` readiness/watchdog reporting and NixOS/Home Manager Linux `services.floodgate` modules.
- Verification spans deterministic Layer 1 discrete-event simulation + `proptest`/`rstest`/`insta`, Layer 2 cross-platform and macOS process integration tests, and opt-in Layer 3 Linux cgroup v2 chaos and `pkgs.testers.runNixOSTest` `containers.<name>` tests under `legacyPackages.<linux-system>.tests.*`.

### Check

- `nix flake check` passes on `aarch64-darwin` and `aarch64-linux` / `x86_64-linux` with zero Clippy warnings, clean `nix fmt`, passing Crane nextest suites, and green `nix-modules-eval`, `idle-maintenance-modules-eval`, `mk-shim-dir-check`, and `plansCheck`.
- Layer 1 DES and `proptest` suites reproduce the `S1`–`S8` benchmark envelopes in [`_data/empirical-benchmarks.md`](_data/empirical-benchmarks.md) (`0` CPU overload ticks in `S2`/`S4`, `0` OOM/spike admissions in `S3`, `0.00s` `nix-direnv` and fast-lane wait in `S6`, and `58/58` shim corpus accuracy with `0.0%` false-heavy and `0.0%` false-passthrough).
- Opt-in `nix build .#legacyPackages.<linux-system>.tests.<name>` boots `services.floodgate` and `services.idle-maintenance` inside sandboxed `systemd-nspawn` containers on a Linux builder with `nixos-test`, `uid-range`, and `devnet` without KVM or root privileges.

## Scope boundaries

### Non-Goals

- **Cross-host or distributed scheduling:** concurrency limits and telemetry remain scoped to a single local host or container cgroup.
- **Preempting or pausing running builds:** active slot holders run to completion and are never `SIGSTOP`ed or evicted mid-execution.
- **Persistent cross-project build-history storage:** per-project build timing histories stay in each project's own records; `floodgate` keeps only bounded in-memory per-`(tool, subcommand)` duration samples (`N = 16`).
- **QEMU VM tests (`nodes.<name>`):** full-VM NixOS tests requiring `/dev/kvm` are out of scope because Apple Silicon Linux builders run without KVM.
- **Changing `idle-maintenance` Cleanup IR semantics:** `src/maintenance.rs` keeps its Cleanup IR contract intact aside from pure-planner I/O extraction and XDG path consolidation.

### Rabbit Holes

> [!WARNING]
> Do not lower `launch_cooldown` below `5s`: `0s` triggers `365%` CPU thundering herds and `3s` aliases with 1s telemetry averaging across 3s build ramps, admitting a second heavy build prematurely.
> Do not compute cgroup v2 memory pressure from `memory.current / memory.max` when `memory.high` is finite: under zram swap reclaim, `memory.current / memory.max` stays flat near `25%` while spilling megabytes to swap.
> Do not make Linux PSI (`/proc/pressure/*`) a hard requirement: container and VM kernels with `CONFIG_PSI` disabled expose rich cgroup v2 counters (`memory.events.high`, `memory.swap.current`, `cpu.stat`) without `/proc/pressure/*`.
> Do not enforce a strict `max_active_per_repo = 1` hard cap: it regresses makespan by `22%` when one repo remains with work and host headroom is idle; keep anti-overlap soft and work-conserving.
> Do not place `systemd-nspawn` `containers.<name>` tests into default flake `checks.*`: they require `uid-range`, `devnet`, and `use-cgroups` on the builder and belong strictly under opt-in `legacyPackages.<linux-system>.tests.*`.

## Architecture and domains

```mermaid
flowchart LR
  D1["01 Simplification and config"] --> D2["02 Shim classification"]
  D1 --> D3["03 Dynamic concurrency and fairness"]
  D1 --> D4["04 Linux telemetry and operational ergonomics"]
  D2 --> D3
  D2 --> D4
  D3 --> D4
  D2 --> D5["05 Verification and nspawn harness"]
  D3 --> D5
  D4 --> D5
```

| Domain | Owns | Overview |
| --- | --- | --- |
| 01 Simplification and config | Backfill/QoS/legacy removal, embedded `config/defaults.yaml` via `cli-plugin-config`, XDG path consolidation, `daemon/` and `format.rs` decomposition | [01 Simplification and config](01%20Simplification%20and%20config/_0-overview.md) |
| 02 Shim classification | Single-pass `ParsedToolArgs` scanner, pure `Passthrough \| FastLane \| Gate` table, realized store-path passthrough, `shim --dry-run` | [02 Shim classification](02%20Shim%20classification/_0-overview.md) |
| 03 Dynamic concurrency and fairness | Single headroom pool (`1..=max_slots`), `5s` cooldown, per-key recency-decayed duration memory, bounded fast lane (`10s` demotion), soft per-repo DRR | [03 Dynamic concurrency and fairness](03%20Dynamic%20concurrency%20and%20fairness/_0-overview.md) |
| 04 Linux telemetry and operational ergonomics | Cgroup v2 + `procfs` Linux telemetry, optional PSI, `0o600` socket, `health` + `status --markdown`, `sd-notify`, NixOS/Home Manager modules | [04 Linux telemetry and operational ergonomics](04%20Linux%20telemetry%20and%20operational%20ergonomics/_0-overview.md) |
| 05 Verification and nspawn harness | Layer 1 DES + `proptest`/`rstest`/`insta`, Layer 2 cross-platform/macOS integration tests, Layer 3 opt-in cgroup chaos and `systemd-nspawn` NixOS tests | [05 Verification and nspawn harness](05%20Verification%20and%20nspawn%20harness/_0-overview.md) |

- **Settled ADRs and reuse-ladder verification:** [`_1-decisions.md`](_1-decisions.md)
- **Empirical simulation, shim corpus, and cgroup v2 calibration data:** [`_data/empirical-benchmarks.md`](_data/empirical-benchmarks.md)
