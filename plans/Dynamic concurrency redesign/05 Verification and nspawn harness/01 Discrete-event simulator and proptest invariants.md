---
state: implemented
needs:
  - dynamic-concurrency-and-fairness-goal
  - shim-classification-goal
  - socket-hardening-healthcheck-and-markdown-cli
touches:
  - Cargo.toml
  - Cargo.lock
  - nix/crane.nix
  - tests/sim/
  - tests/snapshots/
  - tests/integration/shims.rs
observed-commit: 2882b3c
---

# Discrete-event simulator and proptest invariants

## Observed state

`Cargo.toml` lists only `tempfile` and `tokio` (`test-util`) under `[dev-dependencies]`, leaving `floodgate` without a permanent deterministic discrete-event scheduler simulator, `proptest` state-machine invariants, `rstest` corpus parametrization, or `insta` output snapshots.

## Desired state

- `[dev-dependencies]` in `Cargo.toml` pins `proptest = "1"`, `rstest = "0.25"`, and `insta = { version = "1", features = ["yaml"] }`, and `nix/crane.nix` registers `../tests/snapshots` in `extraFilesets` so Crane builds see staged `.snap` files.
- `tests/sim/` provides a deterministic `BinaryHeap<Reverse<SimEvent>>` discrete-event simulator stepping `floodgate::core` directly across scenarios `S1`–`S8` in `< 1s` and asserting the regression floors from [`_data/empirical-benchmarks.md`](../_data/empirical-benchmarks.md) (`0` CPU overload ticks in `S2`/`S4`, `0` OOM/spike admissions in `S3`, `0.00s` `nix-direnv` and fast-lane wait in `S6`, `1` demotion with reduced overload ticks in `S7`, faster makespan and younger-repo waits in `S5`, and `<= 45s` overall MAE with `<= 5s` post-outlier error in `S8`).
- `proptest!` suites in `tests/sim/` assert scheduler invariants across randomized arrival/telemetry traces: active heavy holders never exceed `max_slots` (plus at most demoted overtime fast-lane holders), fast-lane holders never exceed `max_fast_slots`, cooldown prevents consecutive heavy grants inside `launch_cooldown`, memory `Critical` blocks further admissions immediately, no waiter starves indefinitely under finite work, and `DurationEstimator` stays bounded within observed sample extrema.
- `#[rstest]` parameterizes the 58-case real-filesystem shim argv corpus (`tests/integration/shims.rs`), and `insta` snapshots lock `status --json`, `status --markdown`, `health --json`, and `config show` provenance formatting.

### Check

- `cargo test` and `nix flake check` pass all `tests/sim/`, `proptest`, `rstest`, and `insta` suites cleanly with zero skipped assertions and `< 1s` runtime for Layer 1.
- Deliberately lowering `launch_cooldown` to `0s` or `3s` in a local test assertion causes the `S2`/`S4` DES regression tests to fail immediately.

## Transition

1. Add `proptest`, `rstest`, and `insta` (`features = ["yaml"]`) to `[dev-dependencies]` in `Cargo.toml`, update `Cargo.lock`, and add `../tests/snapshots` to `extraFilesets` in `nix/crane.nix`.
2. Build the deterministic DES engine and `S1`–`S8` regression suites plus randomized `proptest!` invariant tests under `tests/sim/`.
3. Parametrize the 58-case shim corpus in `tests/integration/shims.rs` with `#[rstest]` and stage golden `insta` snapshots under `tests/snapshots/`.
