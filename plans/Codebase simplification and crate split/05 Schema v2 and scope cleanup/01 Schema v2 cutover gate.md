---
state: proposed
needs:
  - extract-idle-maintenance-workspace-crate
---

# Schema v2 cutover gate

## Desired state

- Domains `01` through `04` (all Tier A cleanups, structural splits, visibility tightening, and `crates/idle-maintenance` workspace extraction) are `implemented` and green under `nix flake check`.
- The operator has reviewed any local host `floodgate/config.yaml` overrides and Nix module `services.floodgate.settings` blocks and approved the clean-break Tier C cuts (`schema-version: 2`, `STATUS_SCHEMA_VERSION = 3`, removal of retired `task_epoch_ms` / `--task-epoch` / `FLOODGATE_TASK_EPOCH`, and removal of `floodgate sample`).

### Check

- `plans status` shows `core-cleanup-and-single-source-tables-goal`, `query-health-and-view-projection-goal`, `daemon-client-and-cli-consolidation-goal`, and `structural-splits-and-crate-extraction-goal` all `implemented`.
- Explicit operator approval is recorded before setting this gate to `implemented` and starting `schema-v2-config-and-telemetry-cleanup`.
