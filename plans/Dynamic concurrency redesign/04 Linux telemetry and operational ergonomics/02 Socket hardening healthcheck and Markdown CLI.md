---
state: implemented
needs:
  - decompose-daemon-and-client-monoliths
  - headroom-concurrency-controller-and-cooldown
touches:
  - Cargo.toml
  - Cargo.lock
  - src/daemon/mod.rs
  - src/daemon/actor.rs
  - src/daemon/connection.rs
  - src/daemon/status.rs
  - src/client.rs
  - src/format.rs
  - src/main.rs
  - src/paths.rs
  - src/protocol.rs
  - tests/integration/cli.rs
observed-commit: 2882b3c
---

# Socket hardening healthcheck and Markdown CLI

## Observed state

`UnixListener::bind` (`src/daemon.rs:1397`) and `write_status_atomic` (`src/daemon.rs:2273-2294`) inherit process umask rather than enforcing `0o600`, `read_status()` (`src/client.rs:1244-1262`) checks only `kill(pid, 0)` while ignoring stale `updated_at_ms`, wire `Ping`/`Pong` has no `floodgate health` subcommand, `floodgate status` lacks `--markdown`, and Linux daemons emit no `sd_notify` signals.

## Desired state

- `src/daemon/mod.rs` creates the runtime directory via `DirBuilderExt::mode(0o700)` before binding `daemon.sock`, sets `0o600` on `daemon.sock` (using a sibling `0o700` temporary directory plus atomic `fs::rename` whenever `--socket` points into a shared directory), and writes `status.json` with mode `0o600`.
- `read_status()` checks both process liveness and `updated_at_ms` freshness against `max(3 * sampling_tick, 10s)`, marking wedged daemons stale rather than `online`.
- `floodgate health [--json | --markdown]` verifies daemon `Ping`/`Pong` reachability and status freshness and exits `0` (healthy), `1` (degraded: active pressure hold or starved queue), or `2` (unreachable or stale).
- `floodgate status --markdown` (and `floodgate health --markdown`) render clean GFM pipe tables from pure `src/format.rs` without empty cells or unescaped pipes.
- Linux builds include `sd-notify = "0.5"` under `[target.'cfg(target_os = "linux")'.dependencies]` and emit `NotifyState::Ready`, periodic `NotifyState::Watchdog`, and concise `NotifyState::Status(...)` updates whenever `sd_notify::booted()` is true.

### Check

- `tests/integration/cli.rs` verifies `0o700` runtime directory mode, `0o600` `daemon.sock` and `status.json` permissions, stale `updated_at_ms` detection, `floodgate health` exit codes `0`/`1`/`2` (plain, `--json`, and `--markdown`), and `floodgate status --markdown` table validity.
- Unit tests in `src/format.rs` verify GFM table formatting for empty, active-holder, fast-lane, and queued states.

## Transition

1. Add `sd-notify = "0.5"` under `[target.'cfg(target_os = "linux")'.dependencies]` in `Cargo.toml` and update `Cargo.lock`.
2. Harden runtime directory (`0o700`), `daemon.sock` (`0o600`, atomic rename fallback for shared dirs), and `status.json` (`0o600`) in `src/paths.rs`, `src/daemon/mod.rs`, and `src/daemon/status.rs`, and emit `sd-notify` `Ready`/`Watchdog`/`Status` notifications from `src/daemon/actor.rs` on Linux.
3. Add `updated_at_ms` freshness validation to `read_status()` in `src/client.rs` and add `floodgate health [--json | --markdown]` and `floodgate status --markdown` to `src/main.rs` and `src/format.rs`.
4. Add permission, staleness, health exit-code, and Markdown formatting tests in `tests/integration/cli.rs` and `src/format.rs`.
