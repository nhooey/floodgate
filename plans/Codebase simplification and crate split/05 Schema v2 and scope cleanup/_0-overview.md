---
state: approved
needs:
  - schema-v2-cutover-gate
  - schema-v2-config-and-telemetry-cleanup
  - retire-task-epoch-and-sample-subcommand
---

# Schema v2 and scope cleanup

Retires dead pre-redesign configuration keys, unread raw telemetry counters, retired `task_epoch_ms` plumbing, and the `floodgate sample` subcommand behind an explicit human sign-off gate after all behavior-preserving refactorings land.

## Schema and CLI contract delta

| Surface | Before | After |
| --- | --- | --- |
| Config schema (`config/defaults.yaml`) | `schema-version: 1` with dead `hysteresis`, `memory.kernel-level`, `memory.swapout-mib-per-s`, `memory.decompress-mib-per-s`, `budget.*.heavy-slots`, disconnected `thermal.*` mapping, and unused upper bands | `schema-version: 2` containing only active concurrency, memory, budget, starvation, priority, health, events, supervisor, and shim keys (`deny_unknown_fields`) |
| Status snapshot (`status.json`) | `STATUS_SCHEMA_VERSION = 2` with `30`-field `TelemetrySnapshot` (`15` raw Mach/page/swapfile counters), dead `decompress`/`swapout` pressure signals, and `task_epoch_ms` on `holders[]`/`queue[]` | `STATUS_SCHEMA_VERSION = 3` with `15`-field platform-neutral `TelemetrySnapshot` (preserving `raw_pressure_level` + pre-computed `available_memory_pct` / `swap_headroom_gib`), pruned `PressureSignals`, and `task_epoch_ms` omitted |
| Wire protocol (`ClientRequest::Acquire`) | Carries retired `task_epoch_ms: Option<u64>` | Omits `task_epoch_ms`; keeps `ancestor_pids`, `provenance`, `priority_class`, and `fast_lane_hint` |
| CLI surface (`floodgate`) | Exposes `--task-epoch` / `FLOODGATE_TASK_EPOCH` and `floodgate sample`; `--heavy-slots` mutates dead `budget.normal.heavy_slots` + `concurrency.max_slots` | Removes `--task-epoch`, `FLOODGATE_TASK_EPOCH`, and `floodgate sample`; keeps `floodgate daemon --heavy-slots` mapped cleanly to `concurrency.max_slots` |

## Desired state

- Config schema v2 (`CONFIG_SCHEMA_VERSION = 2`) and status schema v3 (`STATUS_SCHEMA_VERSION = 3`) expose zero dead pre-redesign knobs or unread telemetry counters.
- Retired `task_epoch_ms` plumbing and Linux `btime` / macOS ancestor `start_time_ms` lookups are removed across all `10` affected files while keeping `ancestor_pids` re-entrancy detection and `initiator` provenance intact.
- `floodgate sample` is removed from `src/main.rs`, decoupling the CLI entrypoint from direct `NativeTelemetry` sampling.
- Core `floodgate` production LOC reaches the target `~12,300–13,100` band (`-27%` to `-31%` vs. `17,877`).

### Check

- `nix flake check` passes across the full workspace with schema-v2 `config_show_provenance.snap`, schema-v3 `status_json_online.snap`, `nix-modules-eval`, `idle-maintenance-modules-eval`, and `mk-shim-dir-check`.
- `floodgate config check` rejects retired v1 keys (`hysteresis`, `memory.kernel-level`, `budget.normal.heavy-slots`) and accepts clean v2 configs.
- `floodgate --help` omits `sample` and `--task-epoch`, and `floodgate run` preserves process-tree re-entrancy detection and `initiator` provenance.

## Scope boundaries

### Non-Goals

- Removing `cel 0.16` event subscriptions or `--markdown` output.
- Changing active closed-loop concurrency thresholds, DRR fairness, or fast-lane rules.

## Leaf split

- `01 Schema v2 cutover gate.md`: human sign-off gate verifying Tiers A and B landed cleanly and confirming breaking schema-v2 and CLI removals before editing public contracts.
- `02 Schema v2 config and telemetry cleanup.md`: remove dead pre-redesign config keys (`CONFIG_SCHEMA_VERSION = 2`), trim `TelemetrySnapshot` (`STATUS_SCHEMA_VERSION = 3`), and refresh fixtures and snapshots.
- `03 Retire task epoch and sample subcommand.md`: remove retired `task_epoch_ms` plumbing and `floodgate sample`.
