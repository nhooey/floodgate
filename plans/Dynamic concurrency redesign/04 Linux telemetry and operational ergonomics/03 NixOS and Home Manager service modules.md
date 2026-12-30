---
state: implemented
needs:
  - shim-classification-goal
  - dynamic-concurrency-and-fairness-goal
  - cgroup-v2-and-procfs-linux-telemetry
  - socket-hardening-healthcheck-and-markdown-cli
touches:
  - flake.nix
  - dev/flake-module.nix
  - nix/modules/floodgate-common.nix
  - nix/modules/nixos.nix
  - nix/modules/home-manager.nix
  - nix/modules/darwin.nix
  - nix/modules/launchd-agent.nix
  - README.md
observed-commit: 2882b3c
---

# NixOS and Home Manager service modules

## Observed state

`flake.nix` exports `darwinModules.{default,idle-maintenance}`, `nixosModules.idle-maintenance`, and `homeManagerModules.{default,idle-maintenance}`, but has no `nixosModules.default` (`services.floodgate`) module and restricts `homeManagerModules.default` (`nix/modules/home-manager.nix`) to Darwin `launchd`.

## Desired state

- `nix/modules/nixos.nix` is exported as `nixosModules.default` in `flake.nix`, configuring `services.floodgate` as a hardened `systemd.services.floodgate` unit with `Type = "notify"`, `WatchdogSec`, `Restart = "on-failure"`, `RuntimeDirectory = "floodgate"`, `RuntimeDirectoryMode = "0700"`, and a YAML settings file validated by `floodgate config check`.
- `nix/modules/home-manager.nix` (`homeManagerModules.default`) configures `launchd.agents.floodgate` on Darwin and `systemd.user.services.floodgate` (`Type = "notify"`, `WatchdogSec`, `Restart = "on-failure"`) on Linux using shared `services.floodgate` options.
- `nix/modules/darwin.nix` and `nix/modules/launchd-agent.nix` generate config matching the embedded `config/defaults.yaml` schema with zero deprecated flags or backfill keys.
- `dev/flake-module.nix` evaluates Darwin, NixOS, Home Manager Darwin, and Home Manager Linux `services.floodgate` configurations in `nix-modules-eval` and validates every generated YAML file with `floodgate config check`, and `README.md` documents the exported modules and full CLI subcommand surface (`health`, `status --markdown`, `shim --dry-run`, `config show --defaults`).

### Check

- `nix flake check` passes `nix-modules-eval` across all four `services.floodgate` module targets (Darwin, NixOS, Home Manager Darwin, and Home Manager Linux) and `idle-maintenance-modules-eval`.
- `nix fmt` reports zero formatting diffs across `flake.nix`, `dev/flake-module.nix`, and `nix/modules/`.

## Transition

1. Factor shared `services.floodgate` option definitions (`enable`, `package`, `socketPath`, `settings`, `extraArgs`) and YAML generation into `nix/modules/floodgate-common.nix`, consumed by `nix/modules/darwin.nix`, `nix/modules/nixos.nix`, and `nix/modules/home-manager.nix` (avoiding inline scripts or heredocs).
2. Add `nix/modules/nixos.nix`, export `nixosModules.default` from `flake.nix`, and extend `nix/modules/home-manager.nix` with Linux `systemd.user.services.floodgate` support.
3. Update `dev/flake-module.nix` `nix-modules-eval` to evaluate all four module targets and validate each generated config via `floodgate config check`, then update `README.md` to document `nixosModules.default`, `floodgate health`, `status --markdown`, and `shim --dry-run`.
