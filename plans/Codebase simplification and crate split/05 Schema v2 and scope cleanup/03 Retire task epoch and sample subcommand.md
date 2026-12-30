---
state: approved
needs:
  - schema-v2-config-and-telemetry-cleanup
touches:
  - src/epoch.rs
  - src/protocol.rs
  - src/core/scheduler/mod.rs
  - src/client.rs
  - src/shim.rs
  - src/daemon/actor.rs
  - src/daemon/connection.rs
  - src/main.rs
  - tests/integration/
  - tests/sim/
  - tests/snapshots/status_json_online.snap
  - README.md
observed-commit: ec2f27c
---

# Retire task epoch and sample subcommand

## Observed state

`task_epoch_ms` is retired from queue ordering, omitted from Text/Markdown rendering, and absent from CEL events, yet `--task-epoch`, `FLOODGATE_TASK_EPOCH`, `resolve_task_epoch_from_ancestors`, and Linux `btime` / macOS ancestor `start_time_ms` lookups remain threaded across `10` production files and `status.json` `holders[]`/`queue[]`.
`src/main.rs` also embeds a `floodgate sample` calibration subcommand (`~100` LOC) that couples the CLI entrypoint directly to `NativeTelemetry`.

## Desired state

- `task_epoch_ms`, `--task-epoch`, `FLOODGATE_TASK_EPOCH`, `resolve_task_epoch_from_ancestors`, and ancestor `start_time_ms` / Linux `btime` queries are removed across the CLI, wire protocol, scheduler, daemon, and `status.json`.
- `src/epoch.rs` (or a renamed process-ancestry helper) retains lean `collect_ancestors` and `resolve_initiator_from_ancestors` (calling pure `crate::core::normalize_process_name`) for deadlock-free `ancestor_pids` re-entrancy detection and `initiator` provenance.
- `floodgate sample` and `run_sample` are removed from `src/main.rs`, removing direct `NativeTelemetry` imports from the CLI entrypoint.

### Check

- `nix flake check` passes with `tests/snapshots/status_json_online.snap` free of `task_epoch_ms`, green re-entrancy and initiator-provenance integration tests, and clean `nix-modules-eval` / `idle-maintenance-modules-eval`.
- `rg` finds zero occurrences of `task_epoch_ms`, `FLOODGATE_TASK_EPOCH`, `resolve_task_epoch`, or `run_sample` across `src/`, `crates/`, and `tests/`.
- Core `floodgate` production code under `src/` lands within the target `~12,300–13,100` LOC range (`-27%` to `-31%` vs. the `17,877` baseline).

## Transition

1. Remove `task_epoch_ms` from `ClientRequest::Acquire`, `Holder`, `QueuedRequest`, `RunOptions`, `ShimInvocationOptions`, `ActorCommand`, and `Commands::Run` (`--task-epoch` / `FLOODGATE_TASK_EPOCH`).
2. Strip `start_time_ms`, `resolve_task_epoch_from_ancestors`, and Linux `/proc/stat` `btime` / clock-tick parsing from `src/epoch.rs` while preserving `ProcessAncestor { pid, ppid, comm }`, `collect_ancestors`, and `resolve_initiator_from_ancestors` (using `crate::core::normalize_process_name`, and verifying `/proc/<pid>/stat` parsing still handles process names containing spaces or parentheses).
3. Remove `Commands::Sample` and `run_sample` from `src/main.rs` along with unused `NativeTelemetry` / `TelemetrySource` / `step` imports, refresh `tests/snapshots/status_json_online.snap` and `README.md`, and measure final core `src/` production LOC.
