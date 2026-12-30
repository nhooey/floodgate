# Plans

Active multi-step engineering plans for `floodgate` live under `plans/` as domain-first Markdown DAGs.
Run `plans status` for rollups, `plans ready` for unblocked work waves, and `plans check --strict` to validate structure.

## Active plans

| Plan | Kind | Essence |
| --- | --- | --- |
| [Dynamic concurrency redesign](Dynamic%20concurrency%20redesign/_0-overview.md) | Refactor / consolidation | Replace two-role static backfill scheduling with a headroom-driven dynamic concurrency pool, bounded fast lane, single-pass shim classifier, Linux cgroup v2 telemetry, and 3-tier verification. |

## Boundaries & cross-plan order

- **Dynamic concurrency redesign scope:** owns the headroom-driven dynamic concurrency pool, fast lane, single-pass shim classifier, Linux cgroup v2 telemetry, service modules, and 3-tier verification across `src/`, `config/defaults.yaml`, `nix/modules/`, `tests/`, and opt-in Linux container tests under `legacyPackages.<linux-system>.tests.*`.
- **No build-history duplication:** per-project build and test performance histories stay in each project's own records; `floodgate` keeps only bounded in-memory per-`(tool, subcommand)` duration samples (`N = 16`) and live overlap stats (`wait_ms`, `duration_ms`, advisory local-subtree CPU/RSS) needed for queue ETAs, fast-lane admission, and stall detection.
