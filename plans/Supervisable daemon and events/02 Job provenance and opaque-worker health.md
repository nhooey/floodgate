---
state: implemented
needs:
  - split-core-modules
touches:
  - src/protocol.rs
  - src/core/scheduler.rs
  - src/shim.rs
  - src/client.rs
  - src/process_tree.rs
  - src/daemon.rs
  - src/config.rs
  - src/main.rs
observed-commit: a0c2068
---

# Job provenance and opaque-worker health

## Observed state

`ClientRequest::Acquire`, `Holder`, and `QueuedRequest` record only `pid`, flattened `command`, `priority_class`, and `task_epoch_ms`, hiding which repository or initiator owns a slot, why a waiter is blocked, and whether a local process subtree is busy or wedged.

## Desired state

- `ClientRequest::Acquire`, `Holder`, `QueuedRequest`, and `status.json` carry backward-compatible (`#[serde(default)]`) provenance fields (`cwd`, upward-walked `repo_root`, `tool`, `subcommand`, `initiator`, optional `label`) and per-waiter `QueueBlockReason` (`SlotsFull`, `PrimaryFullBackfillDisallowed`, `PressureHold`, `Warmup`, `SupervisorCap`, `ClassPaused`).
- Each active `Holder` tracks `wait_ms` and classifies `WorkerVisibility` as `LocalSubtree` or `OpaqueWorker` (defaulting `nix`, `docker`, `bazel`, and `sccache` to `OpaqueWorker` via config) so external-daemon builds never false-alarm at `0%` client-subtree CPU.
- A trait-abstracted `ProcessTreeSampler` samples active holder subtrees every `5–10s` (only while active slots are nonzero) for advisory `cpu_pct`, `cpu_idle_since_ms`, `rss_bytes`, and `peak_rss_bytes` via `libproc::libproc::proc_pid::pidinfo::<TaskInfo>` on macOS and `/proc` on Linux, and pure stall evaluation in `src/core/scheduler.rs` flags `LocalSubtree` CPU-idle stalls plus same-`repo_root` contention without storing on-disk build history.
- `floodgate status [--json]` renders provenance, `QueueBlockReason`, `WorkerVisibility`, and `HolderHealth` directly without adding a duplicate subcommand.

### Check

- Unit tests cover `.git` directory and linked-worktree `.git` file resolution (without spawning `git`), legacy wire deserialization without provenance fields, `PrimaryFullBackfillDisallowed` reporting, `OpaqueWorker` stall suppression on `nix`, and scripted CPU/RSS delta and counter-wrap math.
- macOS integration test runs a sleeping child versus a CPU-busy child in gated slots and verifies `status --json` reports `cwd`, `repo_root`, `tool`, `wait_ms`, near-`0%` CPU with rising `cpu_idle_since_ms` for the sleeper, and positive `cpu_pct` plus nonzero `rss_bytes` for the busy child.

## Transition

1. Add `JobProvenance`, `QueueBlockReason`, `WorkerVisibility`, and `HolderHealth` types with `#[serde(default)]` wire fields in `src/protocol.rs` and pure stall/block-reason helpers in `src/core/scheduler.rs`.
2. Populate `cwd`, pure upward `.git` `repo_root`, `tool`, `subcommand`, `initiator` (from the existing ancestor walk), and optional `FLOODGATE_LABEL` in `src/shim.rs` and `src/client.rs`.
3. Implement `ProcessTreeSampler` in `src/process_tree.rs`, invoke it on a `5–10s` cadence inside `src/daemon.rs` only while slots are held, and expose the enriched fields in `status.json` and `floodgate status`.
