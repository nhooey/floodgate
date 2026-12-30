# Plans

Active multi-step engineering plans for `floodgate` live under `plans/` as domain-first Markdown DAGs.
Run `plans status` for rollups, `plans ready` for unblocked work waves, and `plans check --strict` to validate structure.

## Active plans

| Plan | Kind | Essence |
| --- | --- | --- |
| [Codebase simplification and crate split](Codebase%20simplification%20and%20crate%20split/_0-overview.md) | Refactor / consolidation | Reduce accidental complexity in core `floodgate` by `27%–31%`, extract `idle-maintenance` into a sibling Cargo workspace crate, split telemetry and scheduler modules, and retire dead pre-redesign config and CLI fields. |

## Boundaries & cross-plan order

- **Codebase simplification and crate split:** Scoped strictly to internal simplification, workspace packaging, visibility seams, and retirement of dead pre-redesign config and CLI fields inside `floodgate`; `cel` event subscriptions, `--markdown` output, and closed-loop scheduler thresholds remain unchanged.
- **No build-history duplication:** per-project build and test performance histories stay in each project's own records; `floodgate` keeps only bounded in-memory per-`(tool, subcommand)` duration samples (`N = 16`) and live overlap stats (`wait_ms`, `duration_ms`, advisory local-subtree CPU/RSS) needed for queue ETAs, fast-lane admission, and stall detection.
