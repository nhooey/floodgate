---
state: implemented
needs:
  - remove-backfill-qos-and-legacy-layers
touches:
  - Cargo.toml
  - Cargo.lock
  - config/defaults.yaml
  - src/config.rs
  - src/core/types.rs
  - src/paths.rs
  - src/maintenance.rs
  - src/main.rs
  - nix/crane.nix
  - tests/integration/cli.rs
  - tests/fixtures/
observed-commit: 2882b3c
---

# Shipped defaults YAML and XDG paths

## Observed state

`src/config.rs` and `src/maintenance.rs` pass `"{}"` as `defaults_yaml` to `cli_plugin_config::load_xdg`, triplicating defaults across ~45 `default_*()` helpers in `src/config.rs`, mirrored `Default` impls on `PolicyConfig` in `src/core/types.rs`, and a 106-line `Config::to_policy_config` copy.
`Cargo.toml` pins an older `cli-plugin-config` revision behind `flake.lock`, and three separate modules (`src/config.rs`, `src/paths.rs`, `src/maintenance.rs`) duplicate XDG directory discovery.

## Desired state

- A standalone tracked `config/defaults.yaml` is the single source of truth for default `floodgate` settings, embedded via `include_str!("../config/defaults.yaml")` and loaded through `cli-plugin-config` (`LoadSpec` / `load_xdg`) with `#[serde(deny_unknown_fields)]` and zero Rust `default_*()` default-value helpers.
- `Config` deserializes directly into unified policy structs without a mirrored `to_policy_config` translation layer, while `floodgate config show` emits `Loaded::render_annotated_yaml()` provenance and `floodgate config show --defaults` emits the tracked `config/defaults.yaml` verbatim (with the redundant `floodgate config print-default` subcommand absent).
- `Cargo.toml` pins the synced `cli-plugin-config` revision and direct `etcetera` dependency, and `src/paths.rs` resolves config, state, and runtime directories through `etcetera::base_strategy::Xdg` (`FLOODGATE_RUNTIME_DIR → XDG_RUNTIME_DIR → Xdg::state_dir`) shared by `src/config.rs` and `src/maintenance.rs`.
- `nix/crane.nix` includes `../config` in `extraFilesets` so Crane builds always see `config/defaults.yaml`.

### Check

- `floodgate config check` and `floodgate config show` succeed with no user config file, displaying `defaults` provenance for every field and `user` / `env` provenance when overridden.
- `tests/integration/cli.rs` verifies sparse YAML override merging, unknown-field rejection, `config show --defaults` fidelity, and XDG path precedence across `FLOODGATE_RUNTIME_DIR`, `XDG_RUNTIME_DIR`, and `XDG_STATE_HOME`.
- `nix flake check` builds `floodgate` cleanly via Crane with `config/defaults.yaml` staged.

## Transition

1. Confirm the open [Config key casing in shipped defaults](../_1-decisions.md#config-key-casing-in-shipped-defaults) decision (`kebab-case` recommended default) and sync the `cli-plugin-config` revision in `Cargo.toml` and `Cargo.lock` while promoting `etcetera` to a direct dependency.
2. Author `config/defaults.yaml` with commented defaults for all post-backfill sections and add `../config` to `extraFilesets` in `nix/crane.nix`.
3. Replace `"{}"` in `src/config.rs` with `include_str!("../config/defaults.yaml")`, delete duplicate `default_*()` helpers and `PolicyConfig` mirroring in `src/core/types.rs`, wire `floodgate config show` / `--defaults` in `src/main.rs`, and retire `floodgate config print-default`.
4. Consolidate XDG config, state, and runtime lookups in `src/paths.rs` onto `etcetera::base_strategy::Xdg` and route `src/config.rs` and `src/maintenance.rs` through `src/paths.rs`.
