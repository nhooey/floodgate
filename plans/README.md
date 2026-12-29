# Plans

Active multi-step engineering plans for `floodgate` live under `plans/` as domain-first Markdown DAGs.
Run `plans status` for rollups, `plans ready` for unblocked work waves, and `plans check --strict` to validate structure.

## Active plans

| Plan | Kind | Essence |
| --- | --- | --- |
| [Hierarchical scheduling](Hierarchical%20scheduling/_0-overview.md) | Scheduling refinement | Propagate root-job identity (`FLOODGATE_ROOT_TS`, `FLOODGATE_ROOT_ID`) across build trees for oldest-ancestor-first slot ordering. |
| [Supervisable daemon and events](Supervisable%20daemon%20and%20events/_0-overview.md) | Architecture & protocol | Split pure core modules, move the daemon onto a single-threaded Tokio loop, expose job provenance and opaque-worker health on `status`, and add server-side CEL event subscriptions plus TTL-leased cap, pause, and queue controls. |

## Boundaries & cross-plan order

- **Hierarchical scheduling vs. Supervisable daemon and events:** Hierarchical scheduling owns root-job arrival stamping and oldest-ancestor queue tie-breaking, while Supervisable daemon and events owns core module modularity, async daemon I/O, provenance metadata, query-filtered event subscriptions, and leased runtime controls.
  Both plans modify `src/protocol.rs`, `src/core/scheduler.rs`, and `src/client.rs`, so land Hierarchical scheduling first or fold its root-job fields into `job-provenance-and-opaque-worker-health` to avoid protocol churn.
- **No build-history duplication:** per-project build and test performance histories stay in each project's own records; `floodgate` records only the minimal live overlap stats (`wait_ms`, `duration_ms`, advisory local-subtree CPU/RSS) needed to detect stalls, deadlocks, and misclassified shims.
