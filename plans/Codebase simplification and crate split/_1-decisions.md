# Decisions — Codebase simplification and crate split

## Reuse and dependency verification

Every non-trivial sub-capability was researched down the five-tier reuse ladder (`1` Native/built-in → `2` Existing local/estate → `3` Shared helper → `4` Third-party → `5` Bespoke last resort) against the locked dependency graph and live crate documentation.

| Sub-capability | Tier | Pinned library / tool | Verified public API entry point |
| --- | --- | --- | --- |
| Typed error derives (`ConfigError`, `MaintenanceError`, `QueryCompileError`) | 4 | `thiserror` `2` (already locked at `2.0.21` in `Cargo.lock` via `cel`; zero transitive additions) | `#[derive(thiserror::Error)]`, `#[error(...)]`, `#[error(transparent)]`, `#[from]`, `#[source]` |
| Mechanical `snake_case` unit-enum `Display` impls | 3 | Declarative `macro_rules!` (~15 LOC) in `src/core/types.rs` | Local macro expanding `std::fmt::Display` across unit enums without adding `strum` / `strum_macros` / `heck` proc-macro dependencies |
| Cached embedded config defaults (`Config::from_defaults`) | 1 | Rust stdlib `std::sync::OnceLock` | `OnceLock::<Config>::get_or_init` |
| Generic CEL event context binding | 1 + 4 | Existing `serde_json` `1` + existing `cel` `0.16` (`0.16.1`) | `serde_json::to_value`, `cel::Context::add_variable_from_value`, `cel::Value`, `cel::objects::Key`, plus ~35-LOC `json_to_cel` mapper and 6-entry `(ms_field, dur_field)` table |
| Non-polling signal forwarding during `floodgate run` | 4 + 1 | Existing `signal-hook` `0.3` (`0.3.18`) + existing `nix` `0.29` + stdlib | `signal_hook::iterator::Signals::new`, `Signals::handle`, `Handle::close`, `Signals::forever`, `nix::sys::signal::kill`, `std::process::Child::wait` |
| Linux `systemd-logind` multi-property query | 1 | Existing system `busctl` CLI | `busctl get-property org.freedesktop.login1 /org/freedesktop/login1 org.freedesktop.login1.Manager IdleHint IdleSinceHint` (paired with `ListSessions`) |
| Multi-crate workspace and Nix Crane builds | 1 + 2 | Native Cargo `[workspace]` (`resolver = "2"`) + existing `crane` and `cli-plugins` | `[workspace.package]`, `[workspace.dependencies]`, `craneLib.buildDepsOnly`, `craneLib.buildPackage` (`cargoExtraArgs = "-p floodgate"` / `"-p idle-maintenance"`) |
| Atomic symlink-safe stamp writes in `idle-maintenance` | 1 + 3 | Rust stdlib `std::fs::OpenOptions` | `OpenOptions::new().write(true).create_new(true)` (`O_CREAT \| O_EXCL`) followed by `std::fs::rename` (matching `src/daemon/status.rs`) |

## Workspace layout for idle-maintenance

- **Decision:** Convert the root `Cargo.toml` into a 2-member Cargo workspace (`members = [".", "crates/idle-maintenance"]`, `resolver = "2"`, shared `[workspace.package]` and `[workspace.dependencies]`) keeping `floodgate` as the root package and moving `idle-maintenance` into `crates/idle-maintenance` depending on `floodgate`'s narrow public idle-status and XDG seam (`GatePaths`, `xdg_state_dir`, `xdg_config_path`, `read_status`, `DaemonStatusRead`, `EX_TEMPFAIL`, `IdleAdmissionRequest`, `IdleTelemetrySnapshot`, `evaluate_idle_admission`, `format_duration_short`).
- **Drivers:** Preserves `git` history and file paths for core `floodgate` (`src/`, `tests/`, `config/`), removes `1,474` prod LOC and `438` test LOC of unrelated cron/ticket runner code from `floodgate`, lets Crane build `packages.floodgate` and `packages.idle-maintenance` directly from shared `cargoArtifacts` without a symlink wrapper, and avoids duplicating `StatusSnapshot` types across crates.

### Alternatives Considered

- **Virtual workspace with three crates (`crates/floodgate-contract`, `crates/floodgate`, `crates/idle-maintenance`):** Rejected as default because `StatusSnapshot` embeds nearly every pure type across `src/core/{types,budget,scheduler,idle_gate}.rs` and `src/protocol.rs`, so extracting a contract crate for one consumer introduces shallow re-export sprawl and renames every file in `src/`.
- **Separate Git repository for `idle-maintenance`:** Rejected as default because `idle-maintenance` shares `nix/modules/*idle-maintenance*`, `nix/tests/idle-maintenance-service.nix`, and `StatusSnapshot` schema evolution with `floodgate`, and splitting repos now adds cross-repo lockfile churn without an independent release cadence.

## Idle-maintenance config alignment

- **Decision:** Ship a tracked `crates/idle-maintenance/config/defaults.yaml` embedded via `include_str!`, flip `MaintenanceConfig` and `RecurringTask` canonical serialization to `#[serde(rename_all = "kebab-case")]` while retaining `snake_case` `#[serde(alias = "...")]` attributes for backwards-compatible reads, update `nix/modules/idle-maintenance-common.nix` to emit `kebab-case`, and replace `idle-maintenance config print-default` with `idle-maintenance config show --defaults` (with provenance annotations on `config show`).
- **Drivers:** Eliminates the inline `"{}"` defaults violation in `src/maintenance.rs`, makes `cli-plugin-config::load_xdg`'s default `EnvKeyCase::KebabCase` match serialized keys automatically, and gives both binaries identical `config show [--defaults]` and `config check` UX.

### Alternatives Considered

- **Preserve `snake_case` canonical YAML and `config print-default`:** Rejected as default because it leaves `idle-maintenance` permanently inconsistent with `floodgate`'s shipped-defaults and `kebab-case` conventions and keeps the `"{}"` inline default workaround.
- **Drop `snake_case` read aliases immediately:** Rejected as default because keeping `#[serde(alias = "...")]` costs one line per field and prevents breaking any hand-written `idle-maintenance/config.yaml` or `queue.d/` ticket during the workspace split.

## Tier C schema v2 cutover policy

- **Decision:** Gate Tier C (`schema-version: 2` config removing dead pre-redesign keys, `status.json` v3 trimming `TelemetrySnapshot` from `30` to `15` platform-neutral fields and pruning dead `decompress`/`swapout` pressure signals, retiring `task_epoch_ms` / `--task-epoch` / `FLOODGATE_TASK_EPOCH`, and removing `floodgate sample`) behind an explicit human sign-off node (`schema-v2-cutover-gate`) executed only after Tiers A and B land, making a clean break via `deny_unknown_fields` rather than carrying silent no-op compatibility shims.
- **Drivers:** Every key removed in Tier C already has zero effect on `ControllerState.state` or admission, so keeping silent aliases preserves the exact misleading-knob hazard that Tier C exists to eliminate, while staging Tier C behind a human gate lets operators inspect local configs before flipping `CONFIG_SCHEMA_VERSION` `1 → 2`.

### Alternatives Considered

- **Bundle dead config removal into Tier A:** Rejected because mixing schema-breaking edits with behavior-preserving refactorings obscures diff review and prevents independent rollback.
- **Accept and warn on retired keys during a deprecation window:** Rejected as default because `floodgate` has zero external v1 API consumers beyond local Nix modules and personal dotfiles, and maintaining ignored serde fields adds parsing complexity for dead behavior.

## Declarative macro over strum for unit-enum Display

- **Decision:** Replace repetitive manual `fmt::Display` impls on `snake_case` unit enums in `src/core/types.rs` with a small local declarative `macro_rules!` helper rather than adding `strum` / `strum_macros`.
- **Drivers:** Live inspection of `Cargo.lock` confirmed `thiserror 2.0.21` is already locked transitively while `strum` (`strum_macros` + `heck`) is absent; a ~15-LOC declarative macro removes ~100 LOC of boilerplate across unit enums with zero new crates and zero proc-macro build-time penalty.

### Alternatives Considered

- **Add `strum 0.27` with `features = ["derive"]`:** Rejected because pulling `strum_macros` and `heck` solely for seven simple `snake_case` unit enums adds compile-time overhead for work a 15-line declarative macro expresses directly.

## Keep cel event subscriptions and Markdown output

- **Decision:** Retain `cel 0.16` in `src/core/query.rs` (simplifying only its field binding via generic JSON-to-CEL conversion) and retain `--markdown` on `floodgate status` and `floodgate health` (unifying field extraction with Text output through a shared `StatusView` IR).
- **Drivers:** Both capabilities are settled operational preferences; replacing manual field mirroring and diverging formatters captures most of the maintainability win (`~580–720` prod LOC) with zero feature regression.

### Alternatives Considered

- **Replace `cel 0.16` with typed CLI filter flags (`--kind`, `--tool`, `--repo`, `--min-wait`) and drop `--markdown`:** Rejected because compound CEL predicates (`duration("5m")`, `glob(...)`) and built-in Markdown status tables are actively wanted features.

## Multi-property busctl over zbus for Linux idle telemetry

- **Decision:** Collapse `IdleHint` and `IdleSinceHint` queries in `src/idle.rs` into one `busctl get-property ... IdleHint IdleSinceHint` invocation following `ListSessions`, reducing per-refresh subprocesses from `3` to `2` (and `1` on headless hosts) without adding `zbus`.
- **Drivers:** `ListSessions` is a D-Bus method while `IdleHint` and `IdleSinceHint` are manager properties; batching the property read via `busctl`'s native multi-property syntax cuts subprocess overhead with zero new crates, avoiding `zbus`'s large async dependency graph for a 5-second idle poll.

### Alternatives Considered

- **Replace `busctl` with `zbus` blocking D-Bus client:** Rejected because pulling `zbus` and its transitive stack for a single low-frequency `5s` poll adds significant build time and dependency surface for negligible runtime gain.
