---
state: approved
needs:
  - core-dead-code-and-config-caching
touches:
  - src/telemetry.rs
  - src/telemetry/mod.rs
  - src/telemetry/macos.rs
  - src/telemetry/linux.rs
observed-commit: ec2f27c
---

# Telemetry platform module split

## Observed state

`src/telemetry.rs` (`2,070` total LOC, `1,599` true prod LOC) concatenates shared pure cgroup/PSI parsers, macOS Mach/GCD/sysctl telemetry, Linux `procfs`/cgroup v2/PSI telemetry, a fallback backend, and three interleaved `#[cfg(test)]` helper methods in one file.

## Desired state

- `src/telemetry/mod.rs` holds `TelemetrySource`, `now_ms`, pure cross-platform cgroup v2 and PSI parsers, the compact non-macOS/non-Linux fallback backend, and platform module dispatch.
- `src/telemetry/macos.rs` (`#[cfg(target_os = "macos")]`) isolates Darwin Mach, GCD, `NSProcessInfo`, `sysctl`, and `statfs` code together with macOS-only unit tests.
- `src/telemetry/linux.rs` (`#[cfg(target_os = "linux")]`) isolates Linux `procfs`, cgroup v2, and optional PSI sampling together with Linux-only unit tests.
- Every file in `src/telemetry/` keeps test code strictly inside a single trailing `#[cfg(test)] mod tests` block (zero interleaved `#[cfg(test)]` methods mid-file).

### Check

- `cargo test` and `cargo clippy --all-targets -- -D warnings` pass on both `aarch64-darwin` and Linux with identical `NativeTelemetry` behavior and pure parser unit coverage.
- `src/telemetry.rs` is removed and replaced cleanly by `src/telemetry/{mod,macos,linux}.rs`.

## Transition

1. Create `src/telemetry/` and move the shared trait, `now_ms`, `PsiSample` / cgroup v2 pure parsers, and fallback `NativeTelemetry` into `src/telemetry/mod.rs`.
2. Move the macOS backend and its `SysctlReader` + pressure-cache tests into `src/telemetry/macos.rs`, replacing inline `#[cfg(test)]` methods with test-only helpers scoped inside `#[cfg(test)] mod tests`.
3. Move the Linux `procfs`/cgroup v2 backend and Linux tests into `src/telemetry/linux.rs`, then remove the old `src/telemetry.rs`.
