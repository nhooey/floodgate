---
state: implemented
needs:
  - shipped-defaults-yaml-and-xdg-paths
touches:
  - src/core/mod.rs
  - src/core/shim_classify.rs
  - src/shim.rs
  - src/config.rs
  - config/defaults.yaml
  - tests/integration/shims.rs
observed-commit: 2882b3c
---

# Single-pass argv scanner and decision table

## Observed state

`src/shim.rs` scans argv across five duplicated loops (`extract_tool_and_subcommand`, `scan_leading_tokens`, `scan_flags_before_ddash`, `pattern_matches_at`, `args_before_ddash`) and rebuilds `effective_value_flags` three times per invocation.
On the 58-case `E5` corpus, baseline `src/shim.rs` scores `48/58` (`82.8%`), leaking `13.3%` of heavy builds (`nix --log-format/--max-jobs`, `nix --eval-store`, `npm --prefix`, `pnpm --filter`) as passthroughs and gating `cargo +nightly -p foo check` as heavy.

## Desired state

- `src/core/shim_classify.rs` (`#![forbid(unsafe_code)]`) scans `&[OsString]` once via declarative `(flag, arity)` tables supporting arity `0`/`1`/`2` flags, `--flag=value`, `--` stop sentinels, and Cargo `+toolchain` prefixes to produce a structured `ParsedToolArgs`.
- A pure decision table maps `ParsedToolArgs` plus configured tool rules to `ShimDecision::{Passthrough, FastLane, Gate(GateSpec)}` together with normalized `(tool, subcommand)` provenance and a human-readable match reason.
- Built-in flag tables cover `nix` (`--log-format`, `--max-jobs`, `--eval-store`, `--option`, `--arg`, `--argstr`, `--override-input`, `--out-link`, `-o`), `cargo` (`+toolchain`, `-p`/`--package`, `--manifest-path`, `--target-dir`), `npm` (`--prefix`, `-C`), `pnpm` (`--filter`, `-F`, `--dir`, `-C`), `nix-build`, `make`, and `pytest`, while `config/defaults.yaml` declares default fast-lane subcommands (such as `cargo check`) alongside gated and passthrough subcommands.
- `src/shim.rs` delegates all parsing and classification to `src/core/shim_classify.rs`, retaining only `PATH` binary resolution, environment expansion, and `exec` / daemon dispatch.

### Check

- Unit tests in `src/core/shim_classify.rs` verify arity-0/1/2 flags, `--flag=value`, `--` stops, `+toolchain` skipping, `OsString` preservation, and zero false passthroughs on `nix --log-format bar --max-jobs 4 build .#pkg`, `nix --eval-store auto build .#pkg`, `npm --prefix web run build`, and `pnpm --filter app build`.
- Unit tests verify `cargo +nightly -p foo check` classifies as `ShimDecision::FastLane` and multi-word passthroughs (`nix develop --command`, `nix flake metadata`) classify as `ShimDecision::Passthrough`.

## Transition

1. Create `src/core/shim_classify.rs` with `ParsedToolArgs`, `(flag, arity)` lookup tables, `parse_tool_args`, and the `ShimDecision` decision table, exporting it from `src/core/mod.rs`.
2. Add the `fast_lane_subcommands` and flag-arity Rust struct fields to `src/config.rs` and serialize them in `config/defaults.yaml` using the key casing resolved in [`_1-decisions.md#config-key-casing-in-shipped-defaults`](../_1-decisions.md#config-key-casing-in-shipped-defaults) (`kebab-case` recommended default).
3. Replace the five scanning loops and `effective_value_flags` rebuilds in `src/shim.rs` with a single call into `src/core/shim_classify.rs`.
4. Update `tests/integration/shims.rs` to assert exact `Passthrough`, `FastLane`, and `Gate` behavior across all seven default tools.
