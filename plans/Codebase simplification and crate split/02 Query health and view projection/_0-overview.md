---
state: approved
needs:
  - generic-cel-event-binder
  - core-health-extraction-and-unified-status-views
---

# Query health and view projection

Replaces hand-mirrored CEL schema binding with a generic JSON-to-CEL mapper, separates pure daemon health logic from formatting into `src/core/health.rs`, and unifies Text and Markdown status rendering over one view model.

## Desired state

- `src/core/query.rs` derives CEL event variable bindings from `GateDomainEvent`'s flat serde representation plus a single schema-defaults table and 6-entry duration-pair table, keeping full `cel 0.16` query compatibility.
- `src/core/health.rs` owns `DaemonStatusRead`, status freshness classification, `HealthState`, `HealthReport`, and `evaluate_health` inside `#![forbid(unsafe_code)]` `src/core/`.
- `src/format.rs` projects `StatusSnapshot` once into shared `StatusView` / `HolderRow` / `QueueRow` view rows rendered identically by Text and `--markdown` formatters, with one shared `format_duration_short` helper.

### Check

- `cargo test` passes all CEL query, subscriber event, health evaluation, and `insta` status/health snapshot tests.
- Text and `--markdown` status renderers emit consistent fields (`idle`, `overrides`, `subscribers`, `fast_lane.holders`, holder `initiator`, and `rss`) from the shared view projection.

## Scope boundaries

### Non-Goals

- Replacing `cel 0.16` with typed CLI filter flags or removing `--markdown` output.
- Narrowing visibility across the rest of `src/lib.rs` (owned by `tighten-crate-public-api-seams`).

## Leaf split

- `01 Generic CEL event binder.md`: replace manual 65-field CEL binding and 10 hand-built probe events with a generic `serde_json::Value → cel::Value` binder and duration-pair table.
- `02 Core health extraction and unified status views.md`: move health domain types into `src/core/health.rs`, add `HealthReport::with_state`, unify Text and Markdown rendering via `StatusView`, and deduplicate `format_duration_short`.
