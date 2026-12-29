# Plans

Active multi-step engineering plans for `floodgate` live under `plans/` as domain-first Markdown DAGs.
Run `plans status` for rollups, `plans ready` for unblocked work waves, and `plans check --strict` to validate structure.

## Active plans

| Plan | Kind | Essence |
| --- | --- | --- |
| [Hierarchical scheduling](Hierarchical%20scheduling/_0-overview.md) | Scheduling refinement | Propagate root-job identity (`FLOODGATE_ROOT_TS`, `FLOODGATE_ROOT_ID`) across build trees for oldest-ancestor-first slot ordering. |

## Boundaries & cross-plan order

- **Hierarchical scheduling scope:** owns root-job arrival stamping and oldest-ancestor queue tie-breaking on top of the existing provenance fields (`src/protocol.rs`, `src/core/scheduler.rs`, `src/client.rs`).
- **No build-history duplication:** per-project build and test performance histories stay in each project's own records; `floodgate` records only the minimal live overlap stats (`wait_ms`, `duration_ms`, advisory local-subtree CPU/RSS) needed to detect stalls, deadlocks, and misclassified shims.
