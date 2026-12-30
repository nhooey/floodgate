---
state: implemented
needs:
  - nixos-and-home-manager-service-modules
  - cross-platform-process-integration-and-macos-tests
touches:
  - flake.nix
  - dev/flake-module.nix
  - nix/tests/
  - tests/chaos/
observed-commit: 2882b3c
---

# Opt-in cgroup chaos runner and nspawn NixOS tests

## Observed state

`flake.nix` and `dev/flake-module.nix` evaluate NixOS and Home Manager module configs statically (`nix-modules-eval`, `idle-maintenance-modules-eval`) but include neither a Linux cgroup v2 stress runner nor declarative `pkgs.testers.runNixOSTest` `containers.<name>` tests verifying `services.floodgate` and `services.idle-maintenance` under real PID 1 `systemd`.

## Desired state

- Standalone tracked scripts under `tests/chaos/` wrap `floodgate daemon` and synthetic CPU, memory, and sleep worker clients inside unprivileged self-cleaning `systemd-run --user --scope --collect` units (`CPUQuota`, `MemoryHigh`, `MemoryMax`) to verify live CFS throttle clamping (`delta_nr_throttled / delta_nr_periods`), `min(memory.high, memory.max)` reclaim admission holds under zram swap spill, zero OOM kills, and clean scope teardown without root privileges or desktop risk.
- Declarative NixOS container tests under `nix/tests/` use `pkgs.testers.runNixOSTest` with `containers.<name>` (`systemd-nspawn`, container names `<= 10` characters to respect `IFNAMSIZ`, zero KVM, and standalone test scripts rather than inline heredocs) to verify `nixosModules.default` (`Type=notify` startup, `WatchdogSec=`, `floodgate health`, and multi-client admission) and `nixosModules.idle-maintenance` (`systemd` service and timer activation).
- `flake.nix` exposes the container tests strictly under opt-in `legacyPackages.<linux-system>.tests.*` (wired directly in `flake.nix`'s `perSystem`, or by adding `legacyPackages = "dev"` to `partitionedAttrs` in `flake.nix` before defining them in `dev/flake-module.nix`, and never under default `checks.*`) so stock Linux and macOS hosts pass `nix flake check` while `aarch64-linux` / `x86_64-linux` Nix builders with `nixos-test`, `uid-range`, and `devnet` (such as `nix-nspawnery`) build them in `~5–6s` warm.

### Check

- On a Linux host or remote Nix builder with `nixos-test`, `uid-range`, and `devnet`, `nix build .#legacyPackages.<linux-system>.tests.floodgate-service` and `nix build .#legacyPackages.<linux-system>.tests.idle-maintenance-service` succeed cleanly in sandboxed `systemd-nspawn` containers without `/dev/kvm` or `sudo`.
- Running the `tests/chaos/` cgroup runner inside a delegated cgroup v2 user slice triggers a real `MemoryHigh` hold and a real `CPUQuota` clamp, exits `0`, and leaves zero lingering user scopes.
- `nix flake check` remains green on stock macOS and Linux hosts without `uid-range` or `devnet`.

## Transition

1. Author standalone tracked cgroup v2 chaos scripts under `tests/chaos/` (CPU quota saturation, `MemoryHigh`/`MemoryMax` zram reclaim hold, and mixed idle-worker + saturated-worker validation) using self-cleaning `systemd-run --user --scope --collect`.
2. Author declarative `pkgs.testers.runNixOSTest` modules using `containers.<name>` under `nix/tests/` (keeping container names `<= 10` characters and test scripts in standalone tracked files) for `nixosModules.default` and `nixosModules.idle-maintenance`.
3. Export those tests under `legacyPackages.<linux-system>.tests.*` (guarded by `pkgs.stdenv.hostPlatform.isLinux`) directly in `flake.nix`'s `perSystem` — or add `legacyPackages = "dev"` to `flake.nix`'s `partitionedAttrs` and define them in `dev/flake-module.nix` — without adding them to default `checks.*`, and verify both `nix flake check` and opt-in `nix build` execution.
