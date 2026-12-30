---
state: approved
needs:
  - core-dead-code-and-config-caching
  - single-source-shim-tables-and-runner
---

# Core cleanup and single-source tables

Eliminates strictly zero-caller symbols, duplicated hysteresis ladders, repeated `DEFAULTS_YAML` re-parsing, duplicated shim flag/passthrough tables, and leaked macOS sysctl scaffolding with zero change to runtime behavior.

## Desired state

- Zero-caller core symbols, unread EWMA fields, duplicated Schmitt-trigger ladders, repeated `validate_shims` loops, and uncached `Config::from_defaults()` parsing are replaced by compact single-source implementations.
- `config/defaults.yaml` is the single source of truth for per-tool shim passthroughs and flag arities, and `src/shim.rs` avoids redundant `status.json` reads and repeated dry-run report assembly.
- `SysctlReader` and its unit test compile only under `#[cfg(target_os = "macos")]`, removing dead no-op sysctl code from Linux and fallback telemetry backends.

### Check

- `cargo test` and `cargo clippy --all-targets -- -D warnings` pass with unchanged scheduling, config provenance, and `58/58` shim corpus behavior.
- `rg` confirms zero remaining definitions or references to `AdmissionClass`, `relax_one_step`, `for_state_ms`, `compressor_ratio`, `resolve_task_epoch`, `raw_since_ms`, `GateSpec`, or `BUILTIN_TOOL_PASSTHROUGHS`.

## Scope boundaries

### Non-Goals

- Removing live config schema keys such as `hysteresis` or `budget.*.heavy-slots` (owned by `schema-v2-and-scope-cleanup-goal`).
- Splitting `src/telemetry.rs` into multiple files (owned by `telemetry-platform-module-split`).

## Leaf split

- `01 Core dead code and config caching.md`: delete zero-caller symbols, fold Schmitt-trigger ladders, cache `Config::from_defaults()` in `OnceLock` while keeping `deny_unknown_fields` intact, and gate `SysctlReader` to macOS.
- `02 Single-source shim tables and runner.md`: strip arity-`0` table noise, make `config/defaults.yaml` the single shim source of truth, move `normalize_process_name` into `src/core/types.rs` and reuse `PriorityClass::from_str`, and tighten `src/shim.rs`.
