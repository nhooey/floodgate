# Plans

Declarative plan graphs for `floodgate` live under `plans/`.

## Active plans

| Plan                                                               | Owns                                                                                            |
| ------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------- |
| [Hierarchical scheduling](Hierarchical%20scheduling/_0-overview.md) | Oldest-ancestor-first priority queuing, root-job identity propagation, and work-conserving backfilling for `floodgate` heavy slots. |

## CLI

Inspect and validate plans with the standalone `plans` CLI (`github:nhooey/declarative-plans`):

```bash
plans check
plans status
plans ready
plans graph --format mermaid
```
