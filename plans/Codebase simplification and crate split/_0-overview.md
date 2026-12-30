---
state: approved
needs:
  - core-cleanup-and-single-source-tables-goal
  - query-health-and-view-projection-goal
  - daemon-client-and-cli-consolidation-goal
  - structural-splits-and-crate-extraction-goal
  - schema-v2-and-scope-cleanup-goal
---

# Codebase simplification and crate split

Eliminate accidental complexity across `floodgate` by collapsing duplicated shim, CEL, formatting, IPC, and test-harness boilerplate, splitting oversized platform and scheduler modules into deep seams, extracting `idle-maintenance` into a sibling Cargo workspace crate, and retiring dead pre-redesign configuration and CLI surface.
Preparatory behavior-preserving cleanups and structural splits land ahead of an explicit human sign-off gate before any config or status schema changes take effect.

| Before | After |
| --- | --- |
| `17,877` production Rust LOC across a single crate bundling `floodgate` and `idle-maintenance` (`1,474` prod LOC) | `~12,300–13,100` core `floodgate` production LOC (`-27%` to `-31%`) plus a standalone `crates/idle-maintenance` workspace crate |
| Dual-source shim tables (`402` static LOC duplicating `config/defaults.yaml`), `470` LOC of manual 65-field CEL mirroring, and drifting Text/Markdown status formatters | Single-source `config/defaults.yaml` shim definitions, generic JSON-to-CEL event binding, extracted `src/core/health.rs`, and one shared `StatusView` projection |
| Concatenated `2,070`-LOC `src/telemetry.rs`, cloning `2,942`-LOC `src/core/scheduler.rs`, `95+` public re-exports, `10ms` polling signal loop, and `4×` duplicated test harnesses | OS-split `src/telemetry/{mod,macos,linux}.rs`, in-place `src/core/scheduler/` submodules, narrow `pub(crate)` seams, event-driven `signal-hook` forwarding, and `-800–1,400` test LOC |
| Dead pre-redesign config keys (`hysteresis`, `memory.kernel-level`, `budget.*.heavy-slots`), `15` raw Mach/page/swapfile counters, retired `task_epoch_ms`, and `floodgate sample` | Honest `schema-version: 2` config and trimmed `15`-field `TelemetrySnapshot` (`status.json` v3) containing only active decision and display fields, with `task_epoch_ms` and `floodgate sample` removed |

**Scope:** Refactor / consolidation · Targets `floodgate` (`src/`, `crates/idle-maintenance/`, `config/defaults.yaml`, `tests/`, `nix/`, `Cargo.toml`, `flake.nix`, `dev/flake-module.nix`) · Preserves `#![forbid(unsafe_code)]` in `src/core/`, `cel` event subscriptions, `--markdown` output, closed-loop scheduler behavior, and stock `nix flake check`.

## Desired state

- Core `floodgate` production code under `src/` stays within `~12,300–13,100` LOC with zero dead pre-redesign config keys, zero unread EWMA or Mach telemetry counters, and zero cross-module helper duplication.
- `config/defaults.yaml` is the single source of truth for shimmed tool passthroughs and flag arities, `src/core/query.rs` binds `GateDomainEvent` payloads generically via JSON-to-CEL mapping while keeping `cel 0.16` expressions intact, and `src/format.rs` renders both Text and `--markdown` output from one shared `StatusView` projection while health evaluation lives in `src/core/health.rs`.
- `src/telemetry/` is cleanly split by OS (`mod.rs`, `macos.rs`, `linux.rs`), `src/core/scheduler/` executes in-place `&mut self` transitions without per-tick `GateState` deep clones, and `floodgate`'s library exports expose only intentional public seams.
- `idle-maintenance` lives in sibling workspace crate `crates/idle-maintenance` with tracked `defaults.yaml`, `O_EXCL` atomic stamp writes, and direct Crane packaging (`packages.idle-maintenance`) without a symlink wrapper.
- Config schema v2 (`CONFIG_SCHEMA_VERSION = 2`) and status schema v3 (`STATUS_SCHEMA_VERSION = 3`) carry only active decision and display fields, retired `task_epoch_ms` plumbing is gone, and `floodgate sample` is removed from the production CLI.

### Check

- `nix flake check` passes on `aarch64-darwin` and Linux with zero Clippy warnings (`cargo clippy --workspace --all-targets -- -D warnings`), clean `nix fmt`, passing workspace `cargo-nextest` suites, and green `nix-modules-eval`, `idle-maintenance-modules-eval`, `mk-shim-dir-check`, and `plansCheck`.
- `floodgate` library crate production code under `src/` measures between `12,300` and `13,100` LOC (excluding `#[cfg(test)]` modules), and `crates/idle-maintenance` compiles and passes tests as an independent Cargo workspace member.
- Every Layer 1 DES benchmark (`S1`–`S8`), `proptest` invariant, `58/58` shim corpus case, CEL subscription test, and `--markdown` snapshot test passes with identical scheduling, filtering, and admission behavior.
- `floodgate config check` accepts v2 configs without dead keys and rejects retired keys (`hysteresis`, `memory.kernel-level`, `budget.*.heavy-slots`), and `floodgate --help` omits `sample` and `--task-epoch`.

## Scope boundaries

### Non-Goals

- **Removing `cel` event subscriptions or `--markdown` CLI output:** both features are settled user preferences and remain fully supported.
- **Retiring `idle-maintenance` or changing Cleanup IR scheduling semantics:** recurring task priority, cooldown stamps, low-disk acceleration, and `queue.d/` tickets keep their behavior inside `crates/idle-maintenance`.
- **Changing closed-loop scheduler thresholds or algorithms:** headroom AIMD, `5s` launch cooldown, fast-lane `10s` demotion, soft per-repo DRR fairness, and recency-decayed duration estimation keep identical behavior.
- **Adding cross-host coordination or external telemetry backends:** `floodgate` stays a single-host resource coordination daemon.

### Rabbit Holes

> [!WARNING]
> Do not mix behavior or schema changes into Tier A or Tier B PRs: every preparatory refactoring must remain behavior-preserving so regressions isolate cleanly before the Tier C cutover gate.
> Never trade away `#[serde(deny_unknown_fields)]` on `Config`, pure-core dependency direction in `src/core/`, or existing `cel` and `--markdown` contracts for syntactic shortcuts.

- **Premature third contract crate:** `StatusSnapshot` spans most of `src/core/`, so creating a `crates/floodgate-contract` crate for one consumer introduces shallow re-export sprawl.
- **CEL provenance and duration drift:** replacing manual field bindings in `src/core/query.rs` must preserve top-level `provenance` shortcuts (`cwd`, `repo_root`, `tool`, `subcommand`, `initiator`, `label`) and native `duration("5m")` companion fields.
- **Nix module CLI flag coupling:** `nix/modules/floodgate-common.nix` passes `floodgate daemon --heavy-slots`, which maps onto `concurrency.max_slots` and must remain intact when `budget.*.heavy-slots` is removed.
- **Cross-crate `CARGO_BIN_EXE_*` assumption:** Cargo only populates `env!("CARGO_BIN_EXE_<bin>")` for binaries declared in the same package, so `crates/idle-maintenance/tests/` cannot rely on `env!("CARGO_BIN_EXE_floodgate")`.

## Architecture and domains

```mermaid
flowchart LR
  D1["01 Core cleanup and single-source tables"] --> D2["02 Query health and view projection"]
  D1 --> D4["04 Structural splits and crate extraction"]
  D2 --> D3["03 Daemon client and CLI consolidation"]
  D3 --> D4
  D4 --> D5["05 Schema v2 and scope cleanup"]
```

| Domain | Owns |
| --- | --- |
| [01 Core cleanup and single-source tables](01%20Core%20cleanup%20and%20single-source%20tables/_0-overview.md) | Zero-caller dead-code sweep, `eval_bands` table, `OnceLock` config cache, single-source shim tables, macOS-gated `SysctlReader` |
| [02 Query health and view projection](02%20Query%20health%20and%20view%20projection/_0-overview.md) | Generic JSON-to-CEL event binder, `src/core/health.rs` extraction, shared Text/Markdown `StatusView` projection |
| [03 Daemon client and CLI consolidation](03%20Daemon%20client%20and%20CLI%20consolidation/_0-overview.md) | Shared daemon/client/CLI helpers, `thiserror` error derives, non-polling `signal-hook` forwarding, `busctl` batching, consolidated test harnesses |
| [04 Structural splits and crate extraction](04%20Structural%20splits%20and%20crate%20extraction/_0-overview.md) | OS-split `src/telemetry/`, in-place `src/core/scheduler/`, tightened `pub(crate)` seams, sibling `crates/idle-maintenance` Cargo workspace crate |
| [05 Schema v2 and scope cleanup](05%20Schema%20v2%20and%20scope%20cleanup/_0-overview.md) | Human cutover gate, dead pre-redesign config key removal (`schema-version: 2`), trimmed `TelemetrySnapshot` (`status.json` v3), retired `task_epoch_ms`, and `floodgate sample` removal |

- **Settled ADRs, alternatives, and reuse-ladder verification:** [`_1-decisions.md`](_1-decisions.md)
