---
state: approved
needs:
  - core-dead-code-and-config-caching
touches:
  - src/core/shim_classify.rs
  - src/core/types.rs
  - src/core/mod.rs
  - src/epoch.rs
  - src/shim.rs
  - config/defaults.yaml
  - tests/integration/shims.rs
  - tests/snapshots/config_show_provenance.snap
observed-commit: ec2f27c
---

# Single-source shim tables and runner

## Observed state

`src/core/shim_classify.rs` embeds `402` LOC of static `*_FLAG_ARITIES` arrays (including `157` redundant arity-`0` entries even though `lookup_flag_arity` already defaults unlisted flags to `0`) and `BUILTIN_TOOL_PASSTHROUGHS` duplicating the seven default tools declared in `config/defaults.yaml`.
It also defines a 1-field `GateSpec` wrapper and duplicates `PriorityClass::from_str` (`parse_env_priority_class_opt`) and `normalize_process_name` (which currently lives in the OS shell module `src/epoch.rs`).
In `src/shim.rs`, `run_shim_dry_run` builds `ShimDryRunReport` identically across three bypass branches, and `compute_effective_slots` reads and parses `status.json` on every gated shim call even when `rule.env` and `rule.args` are empty.

## Desired state

- `config/defaults.yaml` is the single source of truth for per-tool shim passthrough flags, passthrough subcommands, and non-zero flag arities, and static Rust fallback tables keep only minimal non-zero value-flag arities needed when a tool runs outside defaults (zero redundant arity-`0` entries and zero `BUILTIN_TOOL_PASSTHROUGHS` duplication).
- `ShimDecision::Gate` carries `PriorityClass` directly without the 1-field `GateSpec` wrapper, pure `normalize_process_name` lives in `src/core/types.rs` (`#![forbid(unsafe_code)]`) for reuse by both `src/core/shim_classify.rs` and `src/epoch.rs`, and `PriorityClass::from_str` replaces `parse_env_priority_class_opt`.
- `run_shim_dry_run` constructs bypass reports through one shared helper, and `src/shim.rs` skips reading `status.json` in `compute_effective_slots` when both `rule.env` and `rule.args` are empty.

### Check

- All `58/58` E5 shim corpus cases in `src/core/shim_classify.rs` and `tests/integration/shims.rs` pass with `0.0%` false-heavy and `0.0%` false-passthrough rates.
- `floodgate shim <tool> --dry-run -- <args...>` produces identical JSON and text output across bypass, passthrough, fast-lane, and gated invocations.
- `cargo test` and `mk-shim-dir-check` pass, and `rg` confirms zero arity-`0` table entries and zero `BUILTIN_TOOL_PASSTHROUGHS` or `GateSpec` definitions.

## Transition

1. Strip all `(_, 0)` entries from `*_FLAG_ARITIES` in `src/core/shim_classify.rs` and move any missing default tool passthroughs or value-flag arities into `config/defaults.yaml` before deleting `BUILTIN_TOOL_PASSTHROUGHS`.
2. Verify whether unconfigured shims invoked solely via `ShimToolConfig::default()` rely on fallback arities (such as legacy `nix-build` / `nix-shell`) and preserve only their non-zero arity map while driving the seven standard tools strictly from `ShimToolConfig` loaded via `config/defaults.yaml`.
3. Move pure `normalize_process_name` (and `matches_stop_list` if convenient) from `src/epoch.rs` into `src/core/types.rs` so both `src/core/shim_classify.rs` and `src/epoch.rs` import `crate::core::normalize_process_name` without inverting pure-core → thin-shell direction; inline `PriorityClass` into `ShimDecision::Gate`, replace `parse_env_priority_class_opt` with `PriorityClass::from_str`, and drop the manual 21-line `Default` impl on `ShimToolConfig` where serde defaults or a compact constructor suffice.
4. Extract a single bypass-report helper in `src/shim.rs::run_shim_dry_run`, short-circuit `compute_effective_slots` when `rule.env.is_empty() && rule.args.is_empty()`, and refresh `tests/snapshots/config_show_provenance.snap` if `config/defaults.yaml` keys moved.
