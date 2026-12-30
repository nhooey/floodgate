---
state: implemented
needs:
  - remove-backfill-qos-and-legacy-layers
  - shipped-defaults-yaml-and-xdg-paths
  - decompose-daemon-and-client-monoliths
---

# 01 Simplification and config

Owns clean-break deletion of two-role backfill and legacy compatibility code, migration to an embedded `config/defaults.yaml` with consolidated XDG path resolution, and structural decomposition of `src/daemon.rs`, `src/client.rs`, and minor `src/core/` purity leaks.

## Desired state

- All two-role `primary`/`backfill` scheduling, live `PRIO_DARWIN_BG` process-tree QoS sweeps, `memory.legacy_static`, wire `SetCap`/`CapUpdated`, and `interactive_pcore_reserve` code paths are absent from `src/`, `tests/`, and `nix/modules/`.
- Configuration loads from a single embedded `config/defaults.yaml` merged via `cli-plugin-config` with full provenance rendering, and all XDG directories resolve through `etcetera::base_strategy::Xdg`.
- The daemon runs inside `src/daemon/{mod,actor,connection,status}.rs` on one injected monotonic `u64` millisecond clock without blocking OS scans on the 1s Tokio loop, client formatting lives in pure `src/format.rs`, and `src/core/` holds zero upward imports into effect modules.

### Check

- `cargo test` and `cargo clippy --all-targets -- -D warnings` pass with zero references to `BackfillSection`, `ProcessTreeController`, `SetCap`, `legacy_static`, or `interactive_pcore_reserve`.
- `floodgate config show` renders annotated YAML provenance sourced from `config/defaults.yaml`, and `floodgate config show --defaults` emits the tracked defaults file byte-for-byte.
- `rg -n 'std::fs|std::env|SystemTime|Instant|std::process|libc::|unsafe|crate::idle' src/core/` reports zero matches in production code (excluding `#![forbid(unsafe_code)]`).

## Scope boundaries

### Non-Goals

- **Dynamic headroom concurrency or fast-lane scheduling:** owned by `dynamic-concurrency-and-fairness-goal`.
- **Single-pass shim argv scanning:** owned by `shim-classification-goal`.
- **Linux telemetry implementation and NixOS service modules:** owned by `linux-telemetry-and-operational-ergonomics-goal`.

## Leaf split

- [`01 Remove backfill QoS and legacy layers.md`](01%20Remove%20backfill%20QoS%20and%20legacy%20layers.md): delete two-role `primary`/`backfill`, live `PRIO_DARWIN_BG` QoS sweep, `legacy_static`, `SetCap`, and `interactive_pcore_reserve`.
- [`02 Shipped defaults YAML and XDG paths.md`](02%20Shipped%20defaults%20YAML%20and%20XDG%20paths.md): move defaults into embedded `config/defaults.yaml` via `cli-plugin-config` and consolidate XDG path discovery onto `etcetera`.
- [`03 Decompose daemon and client monoliths.md`](03%20Decompose%20daemon%20and%20client%20monoliths.md): split `src/daemon.rs` and `src/client.rs`, unify the daemon monotonic clock, stop blocking the 1s tick loop, and close minor `src/core/` and `src/maintenance.rs` purity leaks.
