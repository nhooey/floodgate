---
state: implemented
needs:
  - dynamic-concurrency-and-fairness-goal
  - shim-classification-goal
  - socket-hardening-healthcheck-and-markdown-cli
  - cgroup-v2-and-procfs-linux-telemetry
touches:
  - tests/integration/admission.rs
  - tests/integration/async_daemon.rs
  - tests/integration/cli.rs
  - tests/integration/events.rs
  - tests/integration/fifo.rs
  - tests/integration/idle.rs
  - tests/integration/priority.rs
  - tests/integration/shims.rs
  - tests/integration/supervisor.rs
  - tests/integration/support.rs
observed-commit: 2882b3c
---

# Cross-platform process integration and macOS tests

## Observed state

`tests/integration/admission.rs:479` restricts `provenance_and_live_holder_health_reported_in_status_json` with `#[cfg(target_os = "macos")]` even though `NativeProcessTreeSampler` already runs on Linux, and the process integration suite does not yet verify the redesigned dynamic concurrency loop, fast-lane demotion, `nix-direnv` realized store-path passthrough, or `floodgate health` end to end over real Unix sockets.

## Desired state

- `tests/integration/` exercises the complete daemon and client surface over real isolated temporary Unix sockets: dynamic headroom expansion/contraction with `5s` cooldown, immediate `0s` memory hold and `5s` recovery, fast-lane bypass + `10s` demotion + key denylisting, soft per-repo DRR ordering, re-entrant ancestor bypass, `SIGKILL` slot release, unified FIFO jobserver token recovery, realized store-path passthrough, `shim --dry-run`, `health` (`0`/`1`/`2`), and `status --markdown`.
- `provenance_and_live_holder_health_reported_in_status_json` runs on both macOS and Linux (removing the Darwin-only `cfg` gate) so `NativeProcessTreeSampler` is verified on both OSes.
- Darwin-specific integration tests remain scoped strictly to macOS-only interfaces (Mach VM telemetry, GCD memory pressure, IOKit idle/thermal APIs, `libproc`, and `taskpolicy`) without blocking Linux `cargo test`.

### Check

- `cargo test --test integration` and `nix flake check` pass cleanly on `aarch64-darwin` and Linux with every test using isolated temporary directories and zero access to host runtime sockets or user configs.
- `rg -n 'target_os = "macos"' tests/integration/` matches only genuinely Darwin-only API tests.

## Transition

1. Remove the `#[cfg(target_os = "macos")]` gate from `provenance_and_live_holder_health_reported_in_status_json` in `tests/integration/admission.rs` and verify live subtree CPU/RSS sampling passes on Linux and macOS.
2. Add end-to-end integration tests across `tests/integration/{admission,async_daemon,cli,events,priority,shims,supervisor}.rs` covering dynamic headroom limits, fast-lane demotion and denylisting, soft per-repo DRR, realized store-path passthrough, `0o600` socket/status permissions, and `floodgate health` staleness exit codes.
3. Audit `tests/integration/support.rs` to ensure clean env isolation (`FLOODGATE_TASK_EPOCH`, `FLOODGATE_ACTIVE`, `FLOODGATE_RUNTIME_DIR`, `XDG_CONFIG_HOME`) across all subprocess helpers.
