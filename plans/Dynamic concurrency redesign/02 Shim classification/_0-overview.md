---
state: implemented
needs:
  - single-pass-argv-scanner-and-decision-table
  - realized-nix-store-path-passthrough-and-dry-run
---

# 02 Shim classification

Owns the pure single-pass foreign-tool argv scanner, declarative `(flag, arity)` and decision tables, realized `/nix/store/` GC-root passthrough for `nix build`, and the `floodgate shim --dry-run` diagnostic interface.

## Desired state

- Foreign-tool argv classification runs in one `#![forbid(unsafe_code)]` pass in `src/core/shim_classify.rs`, classifying every shimmed invocation into `Passthrough`, `FastLane`, or `Gate(GateSpec)` with zero false-heavy `nix-direnv` stalls and zero heavy-build false passthroughs.
- Realized local `/nix/store/` `nix build` GC-root invocations bypass gating cleanly without disabling heavy gating for unbuilt derivations or build-forcing flags.
- Operators inspect shim classification directly via `floodgate shim <tool> --dry-run [--json] -- <args...>` without executing the wrapped command.

### Check

- The 58-case real-filesystem corpus in `tests/integration/shims.rs` achieves `58/58` (`100.0%`) exact match (`0.0%` false-heavy, `0.0%` false-passthrough, `0` `nix-direnv` batch stalls).
- `floodgate shim nix --dry-run -- --log-format bar --max-jobs 4 build .#pkg` reports `Gate` with `(nix, build)` provenance and exits `0` without spawning `nix`.

## Scope boundaries

### Non-Goals

- **Fast-lane runtime accounting, `10s` demotion, and duration memory:** owned by `dynamic-concurrency-and-fairness-goal`.
- **Parameterized `rstest` corpus expansion beyond core shim tests:** coordinated with `verification-and-nspawn-harness-goal`.

## Leaf split

- [`01 Single-pass argv scanner and decision table.md`](01%20Single-pass%20argv%20scanner%20and%20decision%20table.md): unify five duplicated argv loops into `src/core/shim_classify.rs` with `(flag, arity)` tables and `Passthrough | FastLane | Gate(GateSpec)` output.
- [`02 Realized nix store-path passthrough and dry-run.md`](02%20Realized%20nix%20store-path%20passthrough%20and%20dry-run.md): add bounded 8-hop symlink + nixbase32 realized store-path passthrough for `nix build` and `floodgate shim --dry-run`.
