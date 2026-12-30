---
state: approved
needs:
  - generic-cel-event-binder
  - core-health-extraction-and-unified-status-views
touches:
  - Cargo.toml
  - Cargo.lock
  - src/client.rs
  - src/main.rs
  - src/config.rs
  - src/core/query.rs
  - src/core/types.rs
  - src/maintenance.rs
  - src/idle.rs
observed-commit: ec2f27c
---

# Client CLI error derives and idle IO cleanup

## Observed state

`src/client.rs` (`1,081` prod LOC, `0` inline unit tests) repeats JSON-line Unix-socket framing across six functions and control-RPC wrappers across four functions, polls `child.try_wait()` every `10ms` during signal forwarding, and calls `unsafe { libc::kill }` despite already importing `nix::sys::signal::kill`.
`src/main.rs` (`483`-line `main()`) repeats config+path resolution nine times, duration validation five times, and duplicates `PriorityClass` as `CliRunClass`; `ConfigError`, `MaintenanceError`, `QueryCompileError`, and unit enums in `src/core/types.rs` carry `~180` LOC of manual `Display`/`Error`/`From` boilerplate; Linux `src/idle.rs` spawns three sequential `busctl` commands every `5s`.

## Desired state

- `thiserror = "2"` (already locked at `2.0.21` in `Cargo.lock`) derives `Display`, `Error`, and `From` for `ConfigError`, `MaintenanceError`, and `QueryCompileError`, and a small declarative macro in `src/core/types.rs` generates `snake_case` `Display` impls for unit enums with zero extra dependencies.
- `src/client.rs` consolidates Unix-socket JSON-line request/response I/O and control-RPC senders, replaces `unsafe { libc::kill }` with `nix::sys::signal::kill`, replaces the `10ms` `thread::sleep` loop with `signal_hook::iterator::Signals` + `Handle::close` + blocking `child.wait()`, and includes inline unit tests covering framing, exit codes, and `taskpolicy` fallback parsing.
- `src/main.rs` resolves paths through `Cli::resolve_paths`, validates non-zero durations through `parse_nonzero_duration_ms`, and uses `PriorityClass` directly without `CliRunClass`.
- Linux `src/idle.rs` batches `IdleHint` and `IdleSinceHint` into one `busctl get-property` invocation after `ListSessions`, reducing per-refresh subprocess spawns from `3` to `2` (or `1` when headless).

### Check

- `cargo test` passes all CLI, client, signal-forwarding, idle, and maintenance tests, including inline unit tests in `src/client.rs` and Linux `busctl` parser tests in `src/idle.rs`.
- `cargo clippy --all-targets -- -D warnings` passes with zero `unsafe` blocks in `src/client.rs`.
- `Cargo.lock` introduces zero additional crates beyond promoting the already-locked `thiserror 2.0.21` to direct dependency.

## Transition

1. Add `thiserror = "2"` to `Cargo.toml` and convert `ConfigError`, `MaintenanceError`, and `QueryCompileError` to `#[derive(thiserror::Error)]`, preserving exact error message wording and `source()` chains; add the small `macro_rules!` `Display` helper for unit enums in `src/core/types.rs`.
2. Factor a single JSON-line Unix-socket request helper and two generic control senders in `src/client.rs`, replace `unsafe { libc::kill }` with `nix::sys::signal::kill`, and refactor `spawn_and_forward_signals` to forward `SIGINT`/`SIGTERM` on a scoped thread using `signal_hook::iterator::Signals` while the main thread blocks in `child.wait()` and closes `Signals::handle()` on exit.
3. Add inline `#[cfg(test)]` unit tests in `src/client.rs`, extract `Cli::resolve_paths` and `parse_nonzero_duration_ms` in `src/main.rs`, and remove `CliRunClass` (confirming `clap` aliases `heavy`, `bulk`, `low` stay intact via `ValueEnum` or value parser on `PriorityClass`).
4. Update `read_logind_idle` and its pure output parser in `src/idle.rs` to issue one `busctl get-property ... IdleHint IdleSinceHint` call and parse both lines deterministically.
