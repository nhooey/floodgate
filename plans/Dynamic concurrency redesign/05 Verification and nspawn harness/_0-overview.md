---
state: implemented
needs:
  - discrete-event-simulator-and-proptest-invariants
  - cross-platform-process-integration-and-macos-tests
  - opt-in-cgroup-chaos-runner-and-nspawn-nixos-tests
---

# 05 Verification and nspawn harness

Owns the 3-tier verification architecture: Layer 1 deterministic in-process discrete-event simulation (`DES`) and `proptest`/`rstest`/`insta` suites, Layer 2 host-native cross-platform and macOS process integration tests, and Layer 3 opt-in Linux `systemd-run --user --scope` cgroup chaos scripts plus `pkgs.testers.runNixOSTest` `containers.<name>` (`systemd-nspawn`) tests.

## Desired state

- Layer 1 (`cargo test` / `nix flake check` on all platforms) executes `S1`–`S8` DES sweeps, `proptest` invariants, 58+ `rstest` shim corpus cases, and `insta` snapshots in `< 1s` with zero OS flake.
- Layer 2 (`cargo test` / `nix flake check`) verifies real Unix sockets, shim `exec`, FIFO jobserver recovery, `SIGKILL` release, process-tree holder health on both macOS and Linux, and Darwin-specific Mach/GCD/IOKit/`libproc`/`taskpolicy` paths on macOS.
- Layer 3 (opt-in on Linux builders with `nixos-test`, `uid-range`, and `devnet`, never in default `checks.*`) verifies real cgroup v2 `CPUQuota`/`MemoryHigh`/`MemoryMax` zram reclaim response and PID 1 `systemd` NixOS service tests via `containers.<name>` (`systemd-nspawn`) without KVM or root privileges.

### Check

- `nix flake check` runs Layer 1 and Layer 2 cleanly on stock `aarch64-darwin` and `aarch64-linux` / `x86_64-linux` hosts with zero special builder features required.
- Opt-in `nix build .#legacyPackages.<linux-system>.tests.<name>` passes on a Linux builder provisioned with `nixos-test`, `uid-range`, and `devnet` (such as `nix-nspawnery`), and the standalone cgroup chaos runner under `tests/chaos/` completes cleanly with zero lingering user scopes.

## Scope boundaries

### Non-Goals

- **QEMU `nodes.<name>` NixOS VM tests:** excluded because Apple Silicon Linux builders lack `/dev/kvm`.
- **Requiring Layer 3 in default `checks.*`:** stock Nix hosts without `uid-range` and `devnet` must remain green on `nix flake check`.

## Leaf split

- [`01 Discrete-event simulator and proptest invariants.md`](01%20Discrete-event%20simulator%20and%20proptest%20invariants.md): add `proptest`, `rstest`, `insta`, and the deterministic `S1`–`S8` DES harness over `floodgate::core`.
- [`02 Cross-platform process integration and macOS tests.md`](02%20Cross-platform%20process%20integration%20and%20macOS%20tests.md): expand `tests/integration/` for the redesigned daemon/shim/health surface and ungate portable holder-health tests for Linux.
- [`03 Opt-in cgroup chaos runner and nspawn NixOS tests.md`](03%20Opt-in%20cgroup%20chaos%20runner%20and%20nspawn%20NixOS%20tests.md): add standalone `tests/chaos/` `systemd-run` scripts and opt-in `legacyPackages.<linux-system>.tests.*` `containers.<name>` NixOS tests.
