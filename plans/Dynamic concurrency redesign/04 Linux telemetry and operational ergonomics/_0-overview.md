---
state: implemented
needs:
  - cgroup-v2-and-procfs-linux-telemetry
  - socket-hardening-healthcheck-and-markdown-cli
  - nixos-and-home-manager-service-modules
---

# 04 Linux telemetry and operational ergonomics

Owns real Linux cgroup v2 and `procfs` telemetry (calibrated for zram reclaim and kernels with `CONFIG_PSI` disabled), race-free `0o600` socket hardening, `floodgate health` and `status --markdown`, `sd-notify` readiness/watchdog integration, and NixOS/Home Manager Linux `services.floodgate` modules.

## Desired state

- Linux telemetry reports real cgroup-aware and host-aware CPU utilization, CFS throttling, effective memory headroom (`min(memory.high, memory.max)`), memory pressure (`Normal | Warning | Critical` with optional PSI), swap delta rates, and active build process counts without hardcoded stubs.
- `floodgate` creates `0o600` Unix sockets safely inside `0o700` directories, checks `updated_at_ms` status freshness, exposes deterministic `floodgate health` exit codes and `floodgate status --markdown`, and emits `sd-notify` readiness/watchdog signals on Linux.
- NixOS and Linux Home Manager users configure `services.floodgate` via `nixosModules.default` and `homeManagerModules.default` with `Type = "notify"` systemd units validated by `nix-modules-eval`.

### Check

- Pure unit tests validate cgroup v2 CPU clamping, `Δnr_throttled / Δnr_periods`, `min(memory.high, memory.max)` reclaim classification, optional PSI layering, socket mode `0o600`, `health` exit codes `0`/`1`/`2`, and `--markdown` output on both macOS and Linux.
- `nix flake check` passes `nix-modules-eval` across Darwin, NixOS, Home Manager Darwin, and Home Manager Linux `services.floodgate` configurations.

## Scope boundaries

### Non-Goals

- **macOS Mach/GCD/IOKit telemetry replacement:** the Darwin stack (`dispatch2`, `objc2-foundation`, `mach2`, `sysctl`, `libproc`) stays intact in `src/telemetry.rs`.
- **Sandboxed `systemd-nspawn` runtime execution tests:** owned by `verification-and-nspawn-harness-goal`.

## Leaf split

- [`01 Cgroup v2 and procfs Linux telemetry.md`](01%20Cgroup%20v2%20and%20procfs%20Linux%20telemetry.md): replace the Linux telemetry stub with `procfs 0.18`, cgroup v2 `min(memory.high, memory.max)` / `memory.events.high` / `memory.swap.current` / `cpu.stat`, `/proc/*/comm`, and optional PSI.
- [`02 Socket hardening healthcheck and Markdown CLI.md`](02%20Socket%20hardening%20healthcheck%20and%20Markdown%20CLI.md): enforce `0o600` sockets and status files, add `updated_at_ms` staleness checks, `floodgate health`, `status --markdown`, and Linux `sd-notify`.
- [`03 NixOS and Home Manager service modules.md`](03%20NixOS%20and%20Home%20Manager%20service%20modules.md): add `nixosModules.default` and Linux systemd support in `homeManagerModules.default`, update Darwin modules, and extend `nix-modules-eval`.
