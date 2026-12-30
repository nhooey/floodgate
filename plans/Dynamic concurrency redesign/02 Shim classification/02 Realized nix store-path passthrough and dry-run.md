---
state: implemented
needs:
  - single-pass-argv-scanner-and-decision-table
touches:
  - src/core/shim_classify.rs
  - src/shim.rs
  - src/main.rs
  - tests/integration/shims.rs
  - tests/integration/cli.rs
observed-commit: 2882b3c
---

# Realized nix store-path passthrough and dry-run

## Observed state

`src/shim.rs` has no realized store-path exemption for `nix build` and matches `/.direnv/`, `DIRENV_IN_ENVRC`, and `direnv`/`nix-direnv` ancestors to demote invocations to `PriorityClass::Batch`, causing `< 50ms` `nix-direnv` GC-root registrations to stall behind heavy builds.
Operators also have no dry-run CLI command to inspect how `floodgate` classifies a given tool invocation without executing it.

## Desired state

- `nix build` classifies as `ShimDecision::Passthrough` (reason `realized-store-path`) when positionals are non-empty, no build-forcing flags (`--rebuild`, `--expr`, `-e`, `-f`, `--file`, `--arg`, `--argstr`, `--override-input`) are present, and every positional resolves through a bounded 8-hop symlink walk to a realized on-disk `/nix/store/<32-nixbase32>-<name>` path that neither ends in `.drv` nor contains a `.drv^` output selector.
- Any `nix build` invocation with an unrealized path, `.drv` path, flake reference, build-forcing flag, symlink cycle exceeding 8 hops, or empty positional list continues to classify as `ShimDecision::Gate`.
- `floodgate shim <tool> --dry-run [--json] -- <args...>` evaluates the exact shim classifier against active config and environment and prints the decision (`passthrough`, `fast-lane`, or `gate`), `(tool, subcommand)` key, priority class, and match reason without executing the wrapped tool or contacting the daemon.

### Check

- Tests using temporary directories and real symlinks verify realized `/nix/store/<32-nixbase32>-<name>` targets and symlinked GC roots pass through (`0` `nix-direnv` stalls across all five corpus cases) while `.drv`, `.drv^out`, `--rebuild`, `--expr`, flake refs, dangling symlinks, and 9-hop symlink loops remain gated.
- `tests/integration/cli.rs` asserts `floodgate shim nix --dry-run --json -- build .#pkg` outputs structured JSON with `decision = "gate"`, `tool = "nix"`, and `subcommand = "build"` while never spawning `nix`.

## Transition

1. Implement a pure `is_nixbase32_store_path` validator in `src/core/shim_classify.rs` alongside a thin bounded 8-hop symlink resolver callback injected from `src/shim.rs` so `src/core/` stays free of filesystem I/O.
2. Wire realized store-path evaluation into `nix build` classification and keep `.direnv/` `Batch` demotion scoped strictly to gated unbuilt evaluations rather than realized GC-root links.
3. Add `floodgate shim <tool> --dry-run [--json] -- <args...>` to `src/main.rs` and cover all realized, `.drv`, flag-override, symlink-loop, and JSON output paths in `tests/integration/{shims,cli}.rs`.
