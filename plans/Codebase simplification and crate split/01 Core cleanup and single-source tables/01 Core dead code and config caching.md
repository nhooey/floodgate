---
state: approved
touches:
  - src/core/types.rs
  - src/core/pressure.rs
  - src/core/idle_gate.rs
  - src/core/mod.rs
  - src/epoch.rs
  - src/config.rs
  - src/telemetry.rs
observed-commit: ec2f27c
---

# Core dead code and config caching

## Observed state

Core modules retain strictly zero-caller items (`AdmissionClass`, `PressureState::relax_one_step`, `HysteresisDurations::for_state_ms`, `TelemetrySnapshot::compressor_ratio`, `epoch::resolve_task_epoch`, `RateEwma.{compress,pagein}_mib_per_s`, and `ControllerState.raw_since_ms`), four copy-pasted Schmitt-trigger band evaluators, nine 8-field `ConcurrencyState` literals, and `15` one-line `*_ms()` getters.
`Config::from_defaults()` re-parses and re-validates the 441-line embedded YAML through `figment` on every `Default::default()` call, `Config::policy()` / `into_policy()` manually copy `11` fields, and `validate_shims` repeats the same `SubcommandPattern` loop four times.
In `src/telemetry.rs`, Linux and fallback backends carry a dead `NativeSysctlReader` and six macOS sysctl lookups solely so a macOS-specific test compiles cross-platform, while `read_optional_cpu_psi` duplicates cgroup and host parsing branches.

## Desired state

- Strictly zero-caller symbols and unread rate fields are removed from `src/core/`, `src/epoch.rs`, and `src/core/mod.rs` without altering any active config key, wire field, or scheduler transition.
- `src/core/pressure.rs` evaluates all upper and lower hysteresis bands through one table-driven `eval_bands` helper and constructs steady concurrency transitions via `ConcurrencyState::steady`.
- `Config::from_defaults()` caches the parsed default `Config` once in a `std::sync::OnceLock<Config>`, `Config` retains explicit top-level section fields so `#[serde(deny_unknown_fields)]` stays strictly enforced on both `Config` and `PolicyConfig` (projecting `policy()` / `into_policy()` cleanly without `#[serde(flatten)]`), and `validate_shims` checks all subcommand lists through one shared helper.
- `SysctlReader` and `sample_rereads_sysctl_when_cached_warning` compile exclusively under `#[cfg(target_os = "macos")]`, and Linux CPU PSI reading uses one shared file-or-procfs helper.

### Check

- `cargo test` and `cargo clippy --all-targets -- -D warnings` pass on macOS and Linux with unchanged config validation, pressure state trajectories, and `insta` snapshots.
- `rg` finds zero occurrences of `AdmissionClass`, `relax_one_step`, `for_state_ms`, `compressor_ratio`, `resolve_task_epoch`, `compress_mib_per_s`, `pagein_mib_per_s`, or `raw_since_ms` in `src/`.
- `src/telemetry.rs` contains zero `SysctlReader` definitions or references outside `#[cfg(target_os = "macos")]` blocks.

## Transition

1. Remove the zero-caller symbols and unread `RateEwma` / `ControllerState` fields first so dead code does not propagate into the band-evaluator and config cleanups.
2. Replace `eval_upper_three_band`, `eval_upper_two_band`, `eval_headroom_band`, and `eval_decompress_band` in `src/core/pressure.rs` with one table-driven `eval_bands` helper, keeping exact boundary inequalities (`>=` / `<=`) for ascending and descending bands, and add `ConcurrencyState::steady` to collapse repeated struct literals.
3. Cache `Config::from_defaults()` in `OnceLock<Config>`, keep explicit top-level section fields on `Config` (avoid `#[serde(flatten)]`, which breaks `#[serde(deny_unknown_fields)]` in `serde`) while optionally reducing `policy()` / `into_policy()` repetition with a small local helper, and fold the four `validate_shims` loops into one helper.
4. Gate `SysctlReader`, `NativeSysctlReader`, and `sample_rereads_sysctl_when_cached_warning` behind `#[cfg(target_os = "macos")]` in `src/telemetry.rs` and deduplicate `read_optional_cpu_psi`.
