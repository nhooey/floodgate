---
state: implemented
needs:
  - job-provenance-and-opaque-worker-health
  - single-threaded-tokio-daemon-and-paused-time-tests
touches:
  - Cargo.toml
  - Cargo.lock
  - src/core/events.rs
  - src/core/query.rs
  - src/core/scheduler.rs
  - src/protocol.rs
  - src/config.rs
  - src/daemon.rs
  - src/client.rs
  - src/main.rs
  - README.md
observed-commit: a0c2068
---

# Event log and CEL query subscriptions

## Observed state

The daemon emits only connection-local `GateEvent` messages and overwrites `status.json` in place, forcing external observers to poll instead of subscribing to targeted server-filtered alerts.

## Desired state

- `src/core/events.rs` defines a compact, versioned 9-event `GateDomainEvent` schema with monotonic `seq: u64`, `timestamp_ms: u64`, and structured payloads: `pressure.changed`, `slot.granted`, `slot.released` (carrying `wait_ms`, `duration_ms`, `peak_rss_bytes`, `cpu_ms`, and provenance), `slot.reentrant`, `holder.stalled`, `queue.wait_exceeded`, `queue.depth_crossed`, `jobserver.leaks_recovered`, and `supervisor.changed`.
- Threshold-crossing events (`holder.stalled`, `queue.wait_exceeded`, `queue.depth_crossed`) use daemon-configured thresholds and edge-trigger once per episode in pure core state so one canonical `EventRingBuffer` (`VecDeque`, default `256`) and `tokio::sync::broadcast::channel(256)` serve every subscriber with exact `since_seq` replay and `ServerMessage::Lagged { dropped }` slow-subscriber isolation.
- `src/core/query.rs` compiles subscriber `--where` predicates via `cel::Program::compile` (`cel` `0.16` with `chrono`) plus a registered `glob(text, pattern)` helper backed by `glob-match`, validating referenced top-level identifiers against the documented event schema via `cel_parser::ExpressionReferences` before accepting the subscription.
- `ClientRequest::Subscribe` and one CLI subcommand `floodgate subscribe` support `--where <cel>`, `--since-seq <n>`, `--once`, `--max-events <n>`, `--cooldown <dur>`, and `--jsonl`, bounded by `max_subscribers`.
- `status.json` and `floodgate status --json` include active subscriber summaries (`id`, `where_expr`, `connected_at_ms`, `events_delivered`, `last_event_seq`, `lagged_events`) so periodic watchdog checks can verify the supervising agent is connected with the intended query and did not miss events silently.

### Check

- Unit tests compile and evaluate realistic supervisor queries (`kind == "holder.stalled" && elapsed >= duration("5m")`, `kind == "slot.released" && duration < duration("500ms") && wait > duration("5s")`, `glob(kind, "pressure.*") && to in ["pressured", "critical"]`), reject unknown identifiers (`elapsd > duration("1s")`) and non-boolean expressions at subscribe time, and verify `EventRingBuffer::replay_since` plus `dropped` counts.
- End-to-end test runs `floodgate subscribe --once --jsonl --where 'kind == "slot.released" && duration < duration("500ms") && wait > duration("100ms")'`, executes non-matching and matching commands, and asserts stdout contains exclusively the single matching NDJSON event before exiting `0`.
- Flood test emits 300 events past a paused subscriber and asserts admission latency stays unaffected while the subscriber observes `ServerMessage::Lagged`.

## Transition

1. Add `cel` (`features = ["chrono"]`), `cel-parser`, and `glob-match` to `Cargo.toml`, then implement `GateDomainEvent`, `EventRingBuffer`, and `CompiledEventQuery` in `src/core/events.rs` and `src/core/query.rs`.
2. Emit the 9 canonical events from pure scheduler, health, and pressure transitions using daemon-configured thresholds, and wire `EventRingBuffer` + `tokio::sync::broadcast` plus bounded subscriber tasks in `src/daemon.rs`.
3. Add `ClientRequest::Subscribe`, `ServerMessage::{Subscribed,Event,Lagged}`, and `floodgate subscribe` in `src/protocol.rs`, `src/client.rs`, `src/main.rs`, and `README.md`.
