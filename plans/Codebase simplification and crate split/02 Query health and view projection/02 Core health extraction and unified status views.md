---
state: approved
needs:
  - single-source-shim-tables-and-runner
touches:
  - src/core/health.rs
  - src/core/mod.rs
  - src/format.rs
  - src/client.rs
  - src/main.rs
  - src/maintenance.rs
  - tests/sim/snapshots.rs
  - tests/snapshots/status_markdown_online.snap
observed-commit: ec2f27c
---

# Core health extraction and unified status views

## Observed state

`src/format.rs` mixes `295` LOC of pure domain logic (`DaemonStatusRead`, `classify_status_freshness`, `HealthState`, `HealthReport`, `evaluate_health`) with text, JSON, and Markdown rendering, writes out all `15` `HealthReport` fields five separate times, and duplicates `StatusSnapshot` field extraction across `format_status_text` (`241` LOC) and `format_status_markdown` (`205` LOC) with visible field drift between the two outputs.
`src/maintenance.rs` also carries a copy-pasted variant of `format_duration_short`.

## Desired state

- `src/core/health.rs` (under `#![forbid(unsafe_code)]` `src/core/`) owns `MIN_STATUS_STALE_MS`, `DaemonStatusRead`, `status_stale_threshold_ms`, `classify_status_freshness`, `HealthState`, `HealthReport`, and `evaluate_health`, with `HealthReport::with_state` eliminating repeated 15-field struct literals.
- `src/format.rs` projects `StatusSnapshot` once into a pure `StatusView` intermediate representation (`HolderRow`, `QueueRow`, summary fields) rendered by both `format_status_text` and `format_status_markdown`, closing Text/Markdown field drift (`idle`, `overrides`, `subscribers`, `fast_lane.holders`, `initiator`, and `rss`).
- One shared `format_duration_short` helper (supporting days, hours, minutes, and seconds cleanly) serves both `src/format.rs` and `src/maintenance.rs`.

### Check

- `cargo test` passes all health, status text, JSON, and `--markdown` unit and snapshot tests, with `tests/snapshots/status_markdown_online.snap` reflecting the reconciled fields.
- Pure unit tests assert that `StatusView::from_snapshot` populates every holder, fast-lane holder, queue, idle, override, and subscriber field used by both Text and Markdown renderers.
- `src/format.rs` contains zero health-evaluation or freshness-classification logic and `src/maintenance.rs` contains no duplicate `format_duration_short` implementation.

## Transition

1. Create `src/core/health.rs` and move `MIN_STATUS_STALE_MS`, `DaemonStatusRead`, `status_stale_threshold_ms`, `classify_status_freshness`, `HealthState`, `HealthReport`, and `evaluate_health` out of `src/format.rs`; introduce `HealthReport::with_state` to collapse the five 15-field struct literals.
2. Re-export the moved health types temporarily through `src/core/mod.rs` (leaving final visibility narrowing to `tighten-crate-public-api-seams`) and update imports in `src/format.rs`, `src/client.rs`, `src/main.rs`, and `tests/sim/snapshots.rs`.
3. Extract `StatusView`, `HolderRow`, and `QueueRow` in `src/format.rs` so GiB conversions, CPU/memory/hold formatting, holder tags, and wait durations compute once before branching into Text vs. GFM Markdown table rendering.
4. Promote the day-aware `format_duration_short` into one shared pure helper imported by `src/format.rs` and `src/maintenance.rs`, and review the updated `tests/snapshots/status_markdown_online.snap` diff carefully.
