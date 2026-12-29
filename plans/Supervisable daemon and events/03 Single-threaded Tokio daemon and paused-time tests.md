---
state: implemented
needs:
  - split-core-modules
touches:
  - Cargo.toml
  - Cargo.lock
  - src/daemon.rs
  - src/telemetry.rs
  - tests/
observed-commit: a0c2068
---

# Single-threaded Tokio daemon and paused-time tests

## Observed state

`src/daemon.rs` spawns two OS threads per connected client, polls `UnixListener::accept` in a `20ms` `thread::sleep` loop, polls an `AtomicBool` every `100ms` for shutdown, uses an unbounded `std::sync::mpsc::channel`, and tests timing behavior with real wall-clock sleeps.

## Desired state

- The daemon runs on `tokio::runtime::Builder::new_current_thread` (constructed strictly inside the `daemon` entrypoint so synchronous `argv[0]` shim and client commands never initialize an async runtime), multiplexing `tokio::net::UnixListener::accept`, per-connection tasks tracked in a `JoinSet`, `tokio::time::interval`, `Arc<tokio::sync::Notify>` GCD memory-pressure wakeups, and `tokio_util::sync::CancellationToken` shutdown on one OS thread.
- Each connection uses `tokio_util::codec::Framed` with `LinesCodec::new_with_max_length(65_536)` and a bounded `tokio::sync::mpsc::channel` so oversized frames fail fast with `ServerMessage::Error`, socket EOF releases held slots immediately, and every `tokio::select!` branch is cancellation-safe.
- Daemon timing tests use `#[tokio::test(start_paused = true)]` and `tokio::time::advance()` to verify hysteresis, starvation trickle, backfill CPU dwell, and clean shutdown teardown deterministically without wall-clock sleeps.

### Check

- Integration test connects 64 concurrent queued clients over UDS, drops waiters mid-queue and via `SIGKILL`, rejects a `> 64 KiB` line with `ServerMessage::Error`, and verifies instant slot release with bounded daemon thread count.
- `#[tokio::test(start_paused = true)]` tests verify `60s` relaxation, `10m` starvation trickle, `4s` backfill dwell, and `SIGTERM` teardown leaving zero orphaned socket or `slot-*.fifo` files.
- A passthrough latency measurement (`nix eval` / no-op shim passthrough) confirms single-crate startup stays sub-millisecond before deciding whether a future workspace split is ever needed.

## Transition

1. Add `tokio` (`rt`, `net`, `io-util`, `sync`, `time`, `signal`) and `tokio-util` (`codec`, `sync`) to `Cargo.toml` and build the `current_thread` runtime exclusively inside the daemon runner.
2. Port `src/daemon.rs` onto `UnixListener`, `Framed<UnixStream, LinesCodec>`, bounded `mpsc`, `JoinSet`, `CancellationToken`, and `Arc<Notify>` wired from the macOS GCD callback in `src/telemetry.rs`, removing the `20ms` accept sleep and `100ms` shutdown poll.
3. Add deterministic paused-time daemon tests and measure synchronous shim passthrough overhead.
