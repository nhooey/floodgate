# Plans

Active multi-step engineering plans for `floodgate` live under `plans/` as domain-first Markdown DAGs.
Run `plans status` for rollups, `plans ready` for unblocked work waves, and `plans check --strict` to validate structure.

## Active plans

No active plans.

## Boundaries & cross-plan order

- **No build-history duplication:** per-project build and test performance histories stay in each project's own records; `floodgate` keeps only bounded in-memory per-`(tool, subcommand)` duration samples (`N = 16`) and live overlap stats (`wait_ms`, `duration_ms`, advisory local-subtree CPU/RSS) needed for queue ETAs, fast-lane admission, and stall detection.
