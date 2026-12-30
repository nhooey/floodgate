---
state: approved
needs:
  - core-dead-code-and-config-caching
touches:
  - src/core/query.rs
  - src/core/events.rs
observed-commit: ec2f27c
---

# Generic CEL event binder

## Observed state

`470` of `731` production lines in `src/core/query.rs` mirror `65+` `GateDomainEvent` fields four separate times across `KNOWN_EVENT_IDENTIFIERS`, a 63-line zero-default block, a 217-line 10-arm payload binder, and 115 lines of hand-constructed `probe_events()`.
In `src/core/events.rs`, `EventEpisodeTracker` duplicates priority-class queue counting across branches.

## Desired state

- `src/core/query.rs` defines the event schema defaults once in a compact table, derives `KNOWN_EVENT_IDENTIFIERS` from that table (or validates both from one source), and binds any `GateDomainEvent` via `serde_json::to_value` plus a recursive `json_to_cel` converter and a 6-entry `(ms_field, duration_field)` table.
- Top-level `provenance` shortcut identifiers (`cwd`, `repo_root`, `tool`, `subcommand`, `initiator`, `label`), the nested `provenance` map, native CEL `duration("5m")` comparisons, `glob(...)`, unknown-identifier rejection, and compile-time boolean type checking remain intact, with `swap_headroom_gib` consistently defaulting to sentinel `-1.0` whenever absent (matching `exit_code: -1` and avoiding false `swap_headroom_gib < N` matches on non-pressure events).
- `EventEpisodeTracker` counts queued requests per priority class through one shared helper.

### Check

- Every unit and integration test in `src/core/query.rs`, `src/core/events.rs`, and `tests/integration/events.rs` passes without weakening any predicate, duration, provenance, or invalid-field assertion.
- `src/core/query.rs` production LOC drops by at least `300` lines with zero 10-arm `match &event.payload` variable-binding block.

## Transition

1. Define one schema-defaults table in `src/core/query.rs` pairing each top-level identifier with its default `cel::Value` (normalizing absent `swap_headroom_gib` to sentinel `-1.0` alongside `exit_code: -1`), plus the 6-entry `DURATION_MS_PAIRS` table (`elapsed`, `idle_for`, `wait`, `duration`, `cpu`, `demote_after`).
2. Implement `json_to_cel(&serde_json::Value) -> cel::Value` mapping JSON integers to signed `Value::Int(i64)` (clamping `u64` via `i64::try_from` / `as i64` parity), floats to `Value::Float`, strings/bools/arrays/objects recursively, and skipping `Null` values so schema defaults remain typed rather than becoming `Value::Null`.
3. Serialize `GateDomainEvent` with `serde_json::to_value`, overlay present top-level fields onto the default context, flatten `provenance` keys to top-level string shortcuts alongside the nested `provenance` map, and synthesize the six `Value::Duration(chrono::Duration::milliseconds(...))` companions whenever their `*_ms` counterparts are present.
4. Keep compile-time dry-run validation over compact minimal event prototypes (or schema-typed probe context) so mismatched field types and non-boolean expressions still fail fast at `CompiledEventQuery::compile`, and collapse queue-class counting in `src/core/events.rs`.
