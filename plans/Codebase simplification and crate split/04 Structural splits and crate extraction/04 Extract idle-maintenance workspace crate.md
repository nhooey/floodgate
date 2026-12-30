---
state: approved
needs:
  - tighten-crate-public-api-seams
touches:
  - Cargo.toml
  - Cargo.lock
  - src/lib.rs
  - src/maintenance.rs
  - src/bin/idle-maintenance.rs
  - tests/maintenance.rs
  - tests/fixtures/maintenance/
  - crates/idle-maintenance/
  - nix/crane.nix
  - nix/modules/idle-maintenance-common.nix
  - flake.nix
  - dev/flake-module.nix
  - AGENTS.md
  - README.md
observed-commit: ec2f27c
---

# Extract idle-maintenance workspace crate

## Observed state

`src/maintenance.rs` (`1,185` prod LOC), `src/bin/idle-maintenance.rs` (`289` prod LOC), and `tests/maintenance.rs` (`438` test LOC) bundle a standalone idle-gated cron/ticket runner inside the `floodgate` crate, using inline `"{}"` defaults, `snake_case` canonical YAML keys, `config print-default`, non-`O_EXCL` stamp writes, and a `flake.nix` symlink wrapper around `floodgate/bin/idle-maintenance`.

## Desired state

- Root `Cargo.toml` defines a 2-member Cargo workspace (`members = [".", "crates/idle-maintenance"]`, `resolver = "2"`, shared `[workspace.package]` and `[workspace.dependencies]`) with `floodgate` as the root package and zero maintenance modules inside `src/`.
- `crates/idle-maintenance` owns its `Cargo.toml`, `src/lib.rs`, `src/main.rs`, tracked `config/defaults.yaml` (embedded via `include_str!`), `tests/maintenance.rs`, and `tests/fixtures/`, depending on `floodgate` strictly through its narrow public idle-status and XDG seam (`GatePaths`, `xdg_state_dir`, `xdg_config_path`, `read_status`, `DaemonStatusRead`, `EX_TEMPFAIL`, `IdleAdmissionRequest`, `IdleTelemetrySnapshot`, `evaluate_idle_admission`, `format_duration_short`).
- `idle-maintenance` serializes Cleanup IR YAML canonically in `kebab-case` while preserving `snake_case` read aliases, exposes `config show [--defaults]` (replacing `config print-default`) with provenance annotations, writes cooldown stamps atomically via `OpenOptions::create_new(true)` (`O_CREAT \| O_EXCL`) plus rename, and `nix/modules/idle-maintenance-common.nix` emits `kebab-case` YAML.
- `nix/crane.nix`, `flake.nix`, and `dev/flake-module.nix` build shared workspace `cargoArtifacts` once, package `packages.floodgate` (`-p floodgate`) and `packages.idle-maintenance` (`-p idle-maintenance`) directly, and run Clippy and `cargo-nextest` across `--workspace`.

### Check

- `cargo check --workspace --all-targets`, `cargo test --workspace`, and `cargo clippy --workspace --all-targets -- -D warnings` pass with zero duplicate dependency versions (`cargo tree -d` clean for workspace-managed deps).
- `nix flake check` passes including `floodgate`, `idle-maintenance`, `nix-modules-eval`, `idle-maintenance-modules-eval`, `mk-shim-dir-check`, and `nix fmt`.
- `packages.floodgate/bin/` contains only `floodgate`, and `packages.idle-maintenance/bin/` contains the directly compiled `idle-maintenance` binary (no symlink derivation to `floodgate`).
- `idle-maintenance config show --defaults` emits the tracked `crates/idle-maintenance/config/defaults.yaml`, and `idle-maintenance config check` accepts both `kebab-case` and legacy `snake_case` Cleanup IR fixtures.

## Transition

1. Convert root `Cargo.toml` to a workspace with `members = [".", "crates/idle-maintenance"]`, `resolver = "2"`, `[workspace.package]`, and `[workspace.dependencies]` (inheriting shared versions cleanly), and scaffold `crates/idle-maintenance/` with `src/lib.rs`, `src/main.rs`, tracked `config/defaults.yaml`, and `tests/fixtures/`.
2. Move `src/maintenance.rs` and `src/bin/idle-maintenance.rs` into `crates/idle-maintenance/`, remove `pub mod maintenance;` from `src/lib.rs`, switch canonical serde casing to `kebab-case` with `snake_case` `#[serde(alias = "...")]`, replace `"{}"` with `include_str!("../config/defaults.yaml")`, replace `config print-default` with `config show [--defaults]`, and harden stamp writes with `OpenOptions::create_new(true)` + rename.
3. Move `tests/maintenance.rs` into `crates/idle-maintenance/tests/maintenance.rs` using only the narrow idle-status seam (never relying on `env!("CARGO_BIN_EXE_floodgate")` or exposing `floodgate::daemon::*` / `MockIdleTelemetry` / `TelemetrySource` solely for maintenance tests): drive `InsideGateExecutor` against atomic `status.json` fixtures stamped with `std::process::id()`, drive `FloodgateExecutor` against a tracked fake-gate script fixture, and keep real daemon + two-binary integration coverage in `nix/tests/idle-maintenance-service.nix` (and optionally a root workspace smoke test).
4. Update `nix/modules/idle-maintenance-common.nix` to emit `kebab-case` YAML, update `nix/crane.nix` / `flake.nix` / `dev/flake-module.nix` (adding `crates/idle-maintenance/config` and test fixtures to Crane filesets and building `-p floodgate` and `-p idle-maintenance` from shared `cargoArtifacts`), and update `AGENTS.md` and `README.md` layout notes.
