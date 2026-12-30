# Decisions — Dynamic concurrency redesign

## Reuse and dependency verification

Every non-trivial sub-capability was researched down the five-tier reuse ladder (`1` Native/built-in → `2` Existing local/estate → `3` Shared helper → `4` Third-party → `5` Bespoke last resort) with live API verification.

| Sub-capability | Tier | Pinned library / tool | Verified public API entry point |
| --- | --- | --- | --- |
| Dynamic closed-loop concurrency controller | 5 | Pure Rust in `src/core/` (`#![forbid(unsafe_code)]`) | Pure headroom state machine (AIMD + dwell + `5s` launch cooldown); HTTP RTT load-shedders (`tower-resilience-adaptive`, `tower-acc`, `flow-guard`, `congestion-limiter`) and GCRA rate limiters (`governor`) reject/shed instead of queueing on host headroom |
| Per-key duration estimation (ETA and fast lane) | 5 | Pure Rust in `src/core/` (`VecDeque<u64>` ring buffer, ~22 LOC) | `DurationEstimator` (`record`, `decayed_median_ms`, `decayed_quantile_ms`) with `serde::Serialize`/`Deserialize`; `hdrhistogram 7.6.0` and `sketches-ddsketch` lack recency decay and carry KiB-scale state per key |
| Foreign-tool argv scanning | 5 | Pure Rust in `src/core/shim_classify.rs` (~162 LOC) | Single-pass `parse_tool_args` over `&[OsString]` with `(flag, arity)` tables and `Passthrough \| FastLane \| Gate` decision table; `lexopt 0.3.2`, `clap`, and `pico-args` fail on unconsumed `--unknown=val`, arity-2 foreign flags, and `+toolchain` prefixes |
| Shipped-defaults YAML config and provenance | 2 | `cli-plugin-config` (`cli-plugins` flake input, wrapping `figment 0.10`, `serde_yaml_ng 0.10`) | `LoadSpec::new`, `LoadSpec::with_env_key_case`, `load_from`, `load_xdg`, `Loaded::provenance`, `Loaded::render_annotated_yaml`, `xdg_config_path` with `include_str!("../config/defaults.yaml")` |
| XDG and platform path resolution | 2 / 4 | `etcetera 0.8` (transitive via `cli-plugin-config`; `0.11.0` upstream) | `etcetera::base_strategy::{BaseStrategy, Xdg}` (`Xdg::new()`, `config_dir()`, `state_dir()`, `runtime_dir()`) |
| Race-free `0o600` Unix socket creation | 1 | Rust stdlib (`std::fs::DirBuilder`, `std::os::unix::fs`) | `DirBuilderExt::mode(0o700)` + `UnixListener::bind` + `PermissionsExt::from_mode(0o600)` |
| Linux telemetry, `/proc` process tree, and cgroup v2 | 4 + 1 | `procfs 0.18.0` (Linux target dep) + stdlib cgroup v2 file parser | `Meminfo::current()`, `KernelStats::current()`, `LoadAverage::current()`, `vmstat()`, `MemoryPressure::current()`, `MemoryPressure::from_file(...)`, `process::all_processes()`, plus ~25 LOC parser for `/sys/fs/cgroup/<rel>/{memory.current,memory.high,memory.max,memory.events,memory.swap.current,cpu.stat,cpu.max}` |
| macOS telemetry and process tree | 4 | Pinned Darwin stack (`dispatch2 0.3`, `objc2-foundation 0.3`, `mach2 0.4`, `sysctl 0.6`, `libproc 0.14`) | `DISPATCH_SOURCE_TYPE_MEMORYPRESSURE`, `NSProcessInfo::thermalState`, `host_statistics64`, `Ctl::new`, `libproc::processes::pids_by_type` (`sysinfo` lacks thermal state, GCD pressure, and Mach compressor rates) |
| Property testing, parameterized cases, snapshots, and virtual time | 1 + 4 + 5 | `tokio` (`test-util`), `proptest 1`, `rstest 0.25`, `insta 1` (`features = ["yaml"]`), plus ~120 LOC DES loop | `#[tokio::test(start_paused = true)]`, `proptest!`, `#[rstest]`/`#[case]`, `assert_snapshot!`/`assert_yaml_snapshot!`, and `BinaryHeap<Reverse<SimEvent>>` DES harness |
| Event stream filtering | 4 | `cel 0.16` (`features = ["chrono"]`) | `Env::stdlib()`, `Env::compile`, `Program::references`, `Context::with_env`, `Program::execute` |
| CLI Markdown tables (`--markdown`) | 3 / 4 | ~25 LOC pure Markdown table helper in `src/format.rs` (optional `comfy-table 8.x`) | Pure formatter emitting GFM pipe tables (`comfy-table 8.x` `Table::load_style(ASCII_MARKDOWN)` available if rich terminal wrapping is later needed) |
| Zero-token daemon readiness and health supervision | 4 + 1 | `sd-notify 0.5.0` (Linux target dep, zero transitive deps) + `launchd` `KeepAlive` + `floodgate health` | `sd_notify::booted()`, `sd_notify::notify(&[NotifyState::Ready \| Watchdog \| Status(...)])` plus `Ping`/`Pong` and `updated_at_ms` freshness probe |

## Drop two-role backfill, live PRIO_DARWIN_BG QoS, and legacy compatibility

- **Decision:** Remove the two-role `primary`/`backfill` pool split, live `PRIO_DARWIN_BG` process-tree QoS sweeps (`ProcessTreeController` and `sweep_tree_top_down`), `memory.legacy_static`, wire `ClientRequest::SetCap` / `ServerMessage::CapUpdated`, and `interactive_pcore_reserve`, replacing per-role `env_by_role`/`args_by_role` with flat per-tool `env`/`args`.
- **Drivers:** On Apple Silicon, `backfill.qos` already defaults to `Default`, leaving `~2,230` LOC of two-role and live-promotion machinery dormant while `allow_backfill: false` on `nix` causes severe queue starvation behind remote-waiting `opaque_worker` builds; legacy compatibility adds another `~300` LOC with zero consumers under the greenfield mandate.

### Alternatives Considered

- **Keep two-role `primary`/`backfill` and set `allow_backfill: true` on `nix`:** Rejected because `E4` (`S2`/`S4` in [`_data/empirical-benchmarks.md`](_data/empirical-benchmarks.md)) proved `backfill_eligible()` stays true during a 3s build ramp-up and overcommits two 90%-CPU builds within 1s (`185%` peak CPU, `756`/`498` overload ticks) while retaining `~2,230` LOC of unnecessary complexity.
- **Keep `SetCap` and `legacy_static` behind deprecation warnings:** Rejected because no external consumers depend on v2 wire compatibility and maintaining dual override paths bloats `daemon/actor.rs`, `protocol.rs`, and `config.rs`.

## Retire Hierarchical scheduling in favor of soft per-repo anti-overlap and DRR

- **Decision:** Remove `plans/Hierarchical scheduling/`, retain `src/epoch.rs` `collect_ancestors` for re-entrancy (`ancestor_pids`) and `initiator` provenance, and replace `task_epoch_ms`-only queue ordering with soft per-repo anti-overlap and Deficit Round-Robin (`DRR`) within each priority class (`Interactive > Normal > Batch` with aging).
- **Drivers:** Approximately `90%` of `Hierarchical scheduling` already shipped after its `328de46` anchor (`src/epoch.rs`, `FLOODGATE_TASK_EPOCH`, `queue_sort_key`), nested sub-tasks already bypass the queue via `FLOODGATE_ACTIVE=1` and `find_ancestor_holder`, and `S5` showed oldest-ancestor ordering starves younger repositories (`71.2s–118.5s` average waits) while soft per-repo DRR cuts younger-repo waits `57%–93%` and achieves the fastest makespan (`157.0s` vs `164.0s`).

### Alternatives Considered

- **Enforce a strict `max_active_per_repo = 1` hard cap:** Rejected because `S5` proved strict serialization regresses makespan by `+22%` (`192.0s` vs `157.0s`) once only one repository still has queued work and host headroom is idle.
- **Keep `plans/Hierarchical scheduling/` and add `FLOODGATE_ROOT_ID`:** Rejected because `FLOODGATE_LABEL` and `JobProvenance` already identify root tasks and oldest-ancestor-only ordering harms multi-repo concurrency.

## Single headroom dynamic pool with 5s launch cooldown and wide CPU deadband

- **Decision:** Manage heavy admission with a single dynamic target limit (`1..=max_slots`, default `max_slots = 4`) using a `5s` `launch_cooldown`, additive expansion (`+1`) after `5s` dwell when `cpu <= 60%`, `avail_mem >= 35%`, `pressure == Normal`, and `thermal <= Fair`, contraction (`-1`) after `3s` dwell when `cpu > 90%`, and immediate `0s` hold/clamp on memory `Warning`/`Critical`, `avail_mem < 20%`, swapout surge, or thermal `Serious`/`Critical` with `5s` clean-dwell recovery.
- **Drivers:** Empirical sweeps (`S1`–`S5`) establish `5s` as the unique Pareto-optimal cooldown exceeding `3s` CPU ramp + `4s` memory ramp + `1s` telemetry lag (`0` overload ticks in `S2`/`S4`, `1.77×` faster makespan in `S1`, `1.87×` faster makespan in `S3`), while raising the shrink ceiling from `85%` to `90%` eliminates `30%`-CPU deadband oscillation.

### Alternatives Considered

- **`launch_cooldown = 0s` or `3s`:** Rejected because `0s` admits 4 heavy builds into a `365%` CPU stampede (`+57.2%` worse makespan in `S2`) and `3s` aliases with 1s telemetry averaging to admit slot #2 prematurely (`185%` peak CPU).
- **`launch_cooldown = 8s` or `10s`:** Rejected because both match `5s` on saturation (`0` overload ticks) while nearly doubling idle-worker ramp wait in `S1` (`p50 = 28.5s` at `10s` vs `14.5s` at `5s`).
- **Keep the 60s + 30s post-spike pressure dwell timers:** Rejected because `S3` showed long recovery lockups waste `54.1%` of makespan idle after a transient memory spike clears; `5s` clean-dwell recovery cuts makespan `230.0s → 123.0s` with `0` spike admissions.

## Bounded fast lane with 10s automatic demotion and key denylisting

- **Decision:** Provide a bounded fast lane (`max_fast_slots = 2`) eligible when the shim returns `FastLane` or when per-`(tool, subcommand)` recency-weighted `p80 < 5s` (and the key is not denylisted), automatically demoting any fast-lane holder that exceeds `10s` into heavy slot accounting, freeing the fast-lane slot, and denylisting `(tool, subcommand)` until recent samples fall below `5s`, with an anti-starvation pause when the oldest heavy waiter exceeds its ceiling or host pressure is `Critical`.
- **Drivers:** `S6` proved dynamic concurrency alone still leaves short `cargo check` and `nix eval` commands waiting `950.75s` behind saturated heavy builds; the bounded fast lane drops their max wait to `0.00s`, and `S7` proved `10s` demotion cuts rogue `180s` fast-lane CPU overload ticks by `66%` (`1,524 → 519`) while preserving `0.00s` wait for genuinely short commands.

### Alternatives Considered

- **Rely solely on dynamic concurrency expansion for short commands:** Rejected because saturated local builds hold CPU above `90%`, keeping the dynamic heavy cap at `1` and stalling short checks for the entire queue duration (`950.75s` in `S6`).
- **Allow fast-lane jobs to finish without runtime demotion:** Rejected because `S7` proved a single misclassified `180s` build running in the fast lane creates `1,524` CPU-overload ticks (`+2.9×` worse than `10s` demotion) and permits a second heavy build to overlap it.

## Per-(tool, subcommand) recency-decayed median for ETA and p80 for fast lane

- **Decision:** Track a bounded per-`(tool, subcommand)` ring buffer (`N = 16`, ~22 LOC pure Rust, `Serialize`/`Deserialize`) using exponential recency weights (`decay = 0.7`), exposing weighted `p50` for queue wait ETAs and weighted `p80` for conservative fast-lane admission.
- **Drivers:** In `S8` (60 mixed completions with a cold→warm regime shift and 2 outliers), `per_key_decayed_N16_p50` cuts overall MAE `140.27s → 39.67s`, adapts within 2 samples after cache warming, and limits post-outlier error to `3.00s`.

### Alternatives Considered

- **Global median ring buffer (`P0`):** Rejected because mixing 2s checks with 300s builds produces `140.27s` MAE and `427,172.7%` p95 relative error.
- **Per-key EWMA (`alpha = 0.3`):** Rejected because a single long outlier spikes post-outlier error to `131.01s` (vs `3.00s` for decayed median) and raises shift-window MAE to `184.16s`.
- **Unweighted per-key ring buffer (`N = 16` or `N = 8`):** Rejected because stale pre-shift samples linger until half the window flushes, inflating shift-window MAE to `329.8s`.

## Single-pass ParsedToolArgs scanner and realized store-path passthrough

- **Decision:** Replace the five duplicated flag loops in `src/shim.rs` with one pure `#![forbid(unsafe_code)]` single-pass `parse_tool_args` scanner in `src/core/shim_classify.rs` driven by `(flag, arity)` tables feeding a `Passthrough | FastLane | Gate(spec)` decision table, and pass through `nix build` when positionals are non-empty, no build-forcing flags (`--rebuild`, `--expr`, `-e`, `-f`, `--file`, `--arg`, `--argstr`, `--override-input`) are present, and every positional resolves (bounded 8-hop symlink walk) to a realized on-disk `/nix/store/<32-nixbase32>-<name>` path that does not end in `.drv` or carry a `.drv^` output selector.
- **Drivers:** On the 58-case `E5` corpus, the single-pass scanner raises accuracy from `48/58` (`82.8%`) to `58/58` (`100.0%`), eliminating all `5` `nix-direnv` GC-root stalls (`21.4% → 0.0%` false-heavy) and all `4` leaked heavy builds (`13.3% → 0.0%` false-passthrough) while cutting `~300` LOC.

### Alternatives Considered

- **Match `/.direnv/` substrings for unconditional passthrough:** Rejected because `nix-direnv` also invokes real `nix build` / `nix print-dev-env` evaluations that must still be gated when targets are unbuilt derivations; verifying realized `/nix/store/` targets via bounded symlink + nixbase32 inspection is exact and safe.
- **Use `lexopt`, `clap`, or `pico-args` to parse foreign tool argv:** Rejected because live API checks proved none support arity-2 foreign flags (`--option k v`, `--arg k v`), unknown `--flag=value` passthrough without error, and Cargo `+toolchain` prefixes simultaneously.

## Linux cgroup v2 effective memory limit with optional PSI

- **Decision:** Implement Linux telemetry in `src/telemetry.rs` with `procfs 0.18` plus a pure cgroup v2 reader that computes `effective_mem_limit = min(memory.high, memory.max)` when finite, classifies pressure from `Δmemory.events.high`, `Δmemory.events.max`/`oom`, `cur / effective_mem_limit`, and `Δmemory.swap.current` (falling back to `/proc/vmstat`), clamps `cgroup_cpu_util_pct` to `[0.0, 100.0]`, uses `Δnr_throttled / Δnr_periods` for CFS throttling, scans `/proc/*/comm` for active build processes, and layers `/proc/pressure/*` or cgroup `*.pressure` (PSI) strictly as an optional enhancement when present.
- **Drivers:** `E6` proved `memory.current / memory.max` stays flat at `24.6%–24.9%` during `15.02 MiB` of zram swap reclaim under `MemoryHigh < MemoryMax`, while `cur / memory.high` pins at `98.6%–99.6%`, `Δmemory.events.high` tracks active reclaim cleanly, and `memory.swap.current` matches net `/proc/vmstat` swap pages to `99.7%`; meanwhile container/VM kernels with `CONFIG_PSI` disabled still run every Linux cgroup v2 signal cleanly.

### Alternatives Considered

- **Require Linux PSI (`/proc/pressure/*`) as the sole Linux memory pressure source:** Rejected because `E2` proved Linux kernels with `CONFIG_PSI` disabled omit `/proc/pressure/*` entirely, leaving Linux admission blind to memory pressure.
- **Use `memory.current / memory.max` for cgroup v2 headroom:** Rejected because `E6` demonstrated it reports `75%` free memory throughout active zram swap spilling when `MemoryHigh < MemoryMax`.
- **Use `delta_throttled_usec / delta_wall_usec` without clamping:** Rejected because `100ms` CFS periods straddling `500ms` sampling windows cause noisy `0.664–1.002` jitter, whereas `delta_nr_throttled / delta_nr_periods` locks cleanly at `1.000` in `[0.0, 1.0]`.

## Three-tier verification strategy with opt-in nspawn NixOS tests

- **Decision:** Structure verification into three distinct layers: Layer 1 deterministic in-process DES + `proptest`/`rstest`/`insta` (`< 1s`, default `cargo test` and `nix flake check`), Layer 2 host-native cross-platform and macOS integration tests (`~5s`, default `cargo test` and `nix flake check`), and Layer 3 opt-in Linux `systemd-run --user --scope` cgroup chaos scripts plus declarative `pkgs.testers.runNixOSTest` `containers.<name>` (`systemd-nspawn`, `~5–6s`, exposed under `legacyPackages.<linux-system>.tests.*`).
- **Drivers:** Each layer covers a distinct failure class without cross-layer bloat: Layer 1 sweeps thousands of scheduler trajectories deterministically, Layer 2 exercises Darwin Mach/GCD/IOKit/`libproc`/`launchd` and real Unix sockets, and Layer 3 proves real kernel CFS/zram pressure response and PID 1 `systemd` service readiness without risking the developer's desktop or breaking stock `nix flake check`.

### Alternatives Considered

- **Use QEMU `pkgs.testers.runNixOSTest` (`nodes.<name>`):** Rejected because Apple Silicon Linux builders lack `/dev/kvm`, making TCG-emulated VMs take `30–120s+` per run and unsuitable for fast iteration.
- **Put `containers.<name>` tests into default `checks.<linux-system>.*`:** Rejected because sandboxed `systemd-nspawn` requires `nixos-test`, `uid-range`, `devnet`, and `use-cgroups` builder features absent on stock Linux hosts.

## Config key casing in shipped defaults

- **Decision:** Use `kebab-case` keys in the greenfield `config/defaults.yaml` with `#[serde(rename_all = "kebab-case")]` so `cli-plugin-config::load_xdg` works out of the box with zero wrapper glue and matches sibling CLI plugins.
- **Drivers:** `cli-plugin-config::load_xdg` defaults to `EnvKeyCase::KebabCase` (mapping `FLOODGATE_*` environment variables to hyphenated keys automatically), and the greenfield redesign has zero backwards-compatibility constraints.

### Alternatives Considered

- **Keep `snake_case` keys in `config/defaults.yaml`:** Rejected because it requires custom `load_from` wrapper plumbing in `floodgate` or an upstream helper in `cli-plugins` solely to preserve underscores.

## Event stream filtering engine

- **Decision:** Keep `cel 0.16` in `src/core/query.rs` (`#![forbid(unsafe_code)]`, compile-time field validation, `duration("5m")` literals, compound boolean predicates) for `floodgate subscribe --where`.
- **Drivers:** Expressive server-side CEL predicates enable zero-token event automation and precise incident wakeups without waking supervisors on benign waits.

### Alternatives Considered

- **Replace CEL with typed CLI filter flags (`--kind`, `--tool`, `--repo`, `--min-wait`):** Rejected because trimming `~650` prod LOC and three dependencies (`cel`, `chrono`, `glob-match`) is not worth losing compound boolean predicates and duration expressions.

## Idle-maintenance crate layout

- **Decision:** Keep `floodgate` and `idle-maintenance` in the single Cargo crate during this redesign, and split `idle-maintenance` into a sibling Cargo workspace crate (`crates/idle-maintenance`) in a dedicated follow-on refactor once this redesign lands.
- **Drivers:** Avoiding Cargo workspace conversion and `nix/crane.nix` multi-crate packaging churn during the scheduler redesign keeps blast radius low, while `src/maintenance.rs` is already cleanly isolated behind `read_status`, `evaluate_idle_admission`, and `GatePaths` for a straightforward subsequent split.

### Alternatives Considered

- **Split `idle-maintenance` into a sibling Cargo workspace member (`crates/idle-maintenance`) immediately:** Rejected for this plan to keep `Cargo.toml` and `nix/crane.nix` changes off the critical path; scheduled explicitly as a follow-on refactor.
