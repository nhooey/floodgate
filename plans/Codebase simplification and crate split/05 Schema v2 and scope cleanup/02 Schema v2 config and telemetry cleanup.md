---
state: approved
needs:
  - schema-v2-cutover-gate
touches:
  - config/defaults.yaml
  - src/config.rs
  - src/core/types.rs
  - src/core/pressure.rs
  - src/core/budget.rs
  - src/core/mod.rs
  - src/protocol.rs
  - src/telemetry/macos.rs
  - src/telemetry/linux.rs
  - src/telemetry/mod.rs
  - src/format.rs
  - tests/chaos/daemon-config.yaml
  - tests/fixtures/config/env-override-base.yaml
  - tests/sim/
  - tests/integration/
  - tests/snapshots/
  - README.md
observed-commit: ec2f27c
---

# Schema v2 config and telemetry cleanup

## Observed state

`config/defaults.yaml` and `src/core/types.rs` still carry `~18` dead or control-disconnected pre-redesign config knobs (`hysteresis`, `memory.kernel-level`, `memory.swapout-mib-per-s`, `memory.decompress-mib-per-s`, `budget.*.heavy-slots`, disconnected `thermal.{fair,serious,critical}` mapping, and unreachable upper bands on `swapin-mib-per-s` and `swap-headroom-gib`), `30` fields on `TelemetrySnapshot` (including `7` zero-reader raw counters plus `10` platform-raw page/swapfile/override inputs), and coupled dead `decompress`/`swapout` fields on `CounterSnapshot`, `RateEwma`, `SignalLevels`, and `PressureSignals`.
`tests/chaos/daemon-config.yaml`, `tests/fixtures/config/env-override-base.yaml`, and seven Rust test modules still populate `hysteresis` purely by inertia.

## Desired state

- `CONFIG_SCHEMA_VERSION` is `2` (`schema-version: 2` in `config/defaults.yaml`), removing `hysteresis`, `memory.kernel-level`, `memory.swapout-mib-per-s`, `memory.decompress-mib-per-s`, `budget.*.heavy-slots`, disconnected `thermal.*` control mapping, and unreachable upper pressure bands while retaining `floodgate daemon --heavy-slots` mapped cleanly onto `concurrency.max_slots`.
- `TelemetrySnapshot` contains exactly `15` platform-neutral decision and display fields (`timestamp_ms`, `memory_pressure`, `thermal_state`, `compressor_bytes`, `swap_used_bytes`, `swap_total_bytes`, `load_avg_1m`, `cpu_utilization`, `page_size_bytes`, `raw_pressure_level`, `swapins`, `swapouts`, pre-computed `available_memory_pct`, pre-computed `swap_headroom_gib`, and `cgroup_cpu_throttle_ratio`), `STATUS_SCHEMA_VERSION` is `3`, coupled dead `decompress`/`swapout` pressure fields are pruned from `src/core/pressure.rs`, and macOS/Linux telemetry adapters populate only those `15` fields.
- All config fixtures, `tests/chaos/daemon-config.yaml`, `insta` snapshots (`config_show_provenance.snap`, `status_json_online.snap`), `nix-modules-eval`, and `README.md` reflect schema v2/v3 cleanly.

### Check

- `nix flake check` passes across the workspace with schema-v2 `config_show_provenance.snap` and schema-v3 `status_json_online.snap` snapshots and green `nix-modules-eval` and `idle-maintenance-modules-eval`.
- Config validation unit tests assert that v1 dead keys (`hysteresis`, `memory.kernel-level`, `budget.normal.heavy-slots`) fail with clear unknown-field errors and that `schema-version: 1` fails with an unsupported-version error.
- Layer 1 DES (`S1`–`S8`) and `proptest` suites produce identical concurrency and pressure transitions.

## Transition

1. Remove dead pre-redesign config structs (`HysteresisConfig`, `HysteresisDurations`, `KernelLevelConfig`, `SwapoutBands`, `DecompressBands`, `ThermalPolicyConfig`, `StateBudgetPolicy::heavy_slots`, and unused upper band fields) from `src/core/types.rs`, `src/core/pressure.rs`, `src/core/budget.rs`, `src/config.rs`, and `config/defaults.yaml`, bumping `CONFIG_SCHEMA_VERSION` to `2` and deleting the dead `self.budget.normal.heavy_slots = slots;` assignment from `Config::apply_cli_overrides` (which already maps `--heavy-slots` onto `concurrency.max_slots`).
2. Trim `TelemetrySnapshot` in `src/core/types.rs` from `30` to `15` fields by dropping the `7` unread counters (`internal_bytes`, `purgeable_bytes`, `compressions`, `pageins`, `total_uncompressed_pages_in_compressor`, `wire_count`, `decompressions`), keeping `raw_pressure_level` (displayed in `src/format.rs`), replacing the `10` raw page/swapfile/override inputs (`memorystatus_level`, `active_count`, `inactive_count`, `free_count`, `speculative_count`, `available_memory_pct_override`, `swapfile_cnt`, `swapfile_limit`, `swapfile_size_max`, `vm_volume_free_bytes`) with pre-computed `available_memory_pct: Option<f64>` and `swap_headroom_gib: Option<f64>` populated at sample time in `src/telemetry/{macos,linux}.rs` (retaining pure calculation helpers for unit tests), and bumping `STATUS_SCHEMA_VERSION` to `3`.
3. Prune coupled dead observability fields in `src/core/pressure.rs` (`CounterSnapshot::decompressions`, `RateEwma::decompress_mib_per_s`, `SignalLevels::{swapout, decompress}`, and `PressureSignals::decompress_mib_per_s`), verify `src/format.rs` renders every displayed telemetry field cleanly, and refresh `tests/chaos/daemon-config.yaml`, `tests/fixtures/config/env-override-base.yaml`, `tests/sim/`, `tests/integration/`, `tests/snapshots/`, and `README.md`.
