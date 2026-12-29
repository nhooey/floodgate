# Decisions — Supervisable daemon and events

Whole-tool prior-art verification, reuse-ladder crate verification, and settled architectural decisions for the lean supervisable daemon, event subscription stream, and TTL-leased controls.

## Whole-tool prior art

Live research ruled out replacing `floodgate` wholesale or via a multi-tool glue stack on macOS, while identifying Linux OS-native containment and `idle-maintenance` separability.

| Candidate | macOS | Pressure / thermal | FIFO jobserver | Sync shim + TTY | Events / live control | Why it does not replace the whole tool |
| --- | --- | --- | --- | --- | --- | --- |
| `pr0d1r2/congestimancer` (`cgmr`) | Yes | Yes (load/RAM/thermal) | No | Partial (`exec`, no shim) | No (daemonless) | Stateless `flock` + `exec` design omits centralized queue visibility, FIFO jobserver resizing, QoS sweeps, events, and live overrides. |
| `Nukesor/pueue` v4 (`pueued`) | Yes | No (static slots) | No | No (detached daemon) | Partial (finish callback) | Detached background executor breaks transparent `PATH` shims, interactive TTY/signal passthrough, instant `SIGKILL` release, and macOS pressure gating. |
| `task-spooler` / `nq` | Yes | No (static slots) | No | No (detached FIFO) | No | Static FIFO spoolers with no telemetry, priority aging, jobserver, or event stream. |
| GNU Parallel `sem` | Partial | Poor (no `/proc`) | No | No (`SIGKILL` lock leak) | No | Inaccurate macOS memory checks, Perl startup latency on shims, and orphaned semaphore locks on `SIGKILL`/Jetsam. |
| `mgorny/steve` / `amonakov/guildmaster` | Linux only | Load only | Yes (CUSE) | No | No | Linux-only CUSE character-device jobservers without macOS pressure/thermal admission, shims, or event supervision. |
| HashiCorp Nomad (`raw_exec`) | Yes | No (no cgroups) | No | No (HCL allocs) | Yes (`/v1/event/stream`) | Zero resource enforcement on macOS `raw_exec`, asynchronous HCL job model incompatible with `argv[0]` CLI shims, heavy Go agent under BSL. |
| `Slurm` / `HTCondor` / `Flux` | No (VM) | Linux cgroups | No | No | Partial (cluster) | Require a Linux VM on macOS and cannot gate native Apple Silicon host builds. |
| `process-compose` / `supervisord` | Yes | No (static/health) | No | No (service stack) | Yes (monitor / listeners) | Manage long-lived declarative service stacks rather than ad-hoc synchronous CLI invocations across coding agents. |
| `MacCoolDown` / `App Tamer` | Yes | Reactive CPU/thermal | No | No (post-hoc cap/kill) | No | React after spikes instead of queueing builds, managing jobserver tokens, or preventing stampedes. |
| `systemd` + cgroups v2 + `oomd` | Linux only | Yes (PSI + `MemoryHigh`) | No | Partial (`systemd-run`) | Partial (D-Bus / journal) | Strong Tier 1 containment on Linux/NixOS hosts, but unavailable on macOS and lacks cross-tool FIFO jobserver and `argv[0]` shim exemptions. |
| `launchd` + `xpc_activity` | Yes | OS heuristics (DAS) | No | No (background daemons) | No | Useful OS-native fallback for basic periodic maintenance, but offers no synchronous build gate, CLI `xpc_activity` wrapper, or jobserver. |

- **Linux/NixOS containment offloading:** rely on native `systemd` slices (`MemoryHigh`, `CPUWeight`), `systemd-oomd`, and Nix per-derivation cgroups for hard RAM/OOM containment on Linux rather than emulating cgroups inside `floodgate`.
- **`idle-maintenance` separability:** `idle-maintenance` remains an independent binary so deployments that only need periodic low-priority cleanup can substitute `launchd` (`ProcessType=Background`, `LowPriorityIO`) and `systemd` timers (`ConditionACPower=true`), keeping `idle-maintenance` only where `HIDIdleTime` gating, heavy-slot mutual exclusion, and YAML Cleanup IR are valued.

## Reuse and dependency verification

| Sub-capability | Tier | Pinned library / tool | Verified public API entry point |
| --- | --- | --- | --- |
| Single-threaded async UDS server, timers, signals, and wakeups | 4 | `tokio` `1` (`rt`, `net`, `io-util`, `sync`, `time`, `signal`) | `tokio::runtime::Builder::new_current_thread`, `tokio::net::UnixListener::accept`, `tokio::sync::Notify::notify_one`, `tokio::time::interval` |
| Bounded line-delimited JSON socket framing and shutdown token | 4 | `tokio-util` `0.7` (`codec`, `sync`) | `tokio_util::codec::LinesCodec::new_with_max_length`, `tokio_util::codec::Framed`, `tokio_util::sync::CancellationToken` |
| Bounded event fan-out with lag detection | 4 | `tokio` `1` (`sync`) | `tokio::sync::broadcast::channel`, `tokio::sync::broadcast::error::RecvError::Lagged` |
| Safe, duration-aware subscriber query compilation and evaluation | 4 | `cel` `0.16` (`chrono`) + `cel-parser` | `cel::Program::compile`, `cel::Context::add_variable`, `cel::Program::execute`, `cel_parser::ExpressionReferences` |
| Zero-allocation glob matching for paths and strings | 4 | `glob-match` `0.2` | `glob_match::glob_match` |
| Infrequent per-holder local subtree CPU and RSS sampling on macOS | 4 | `libproc` `0.14` (already in `Cargo.toml`) | `libproc::libproc::proc_pid::pidinfo::<TaskInfo>` (`pti_total_user`, `pti_total_system`, `pti_resident_size`), `libproc::processes::pids_by_type` |
| Event replay ring buffer and rolling duration window | 1 | Rust `std::collections::VecDeque` | `VecDeque::push_back`, `VecDeque::pop_front` |
| Dynamic-aging admission priority queue | 1 | Rust `std::vec::Vec` + `sort_by_key` | `Vec::sort_by_key` |
| Resizable GNU Make 4.4 FIFO jobserver with leak recovery | 5 | Bespoke `jobserver` module over `nix` `0.29` + `libc` `0.2` | `nix::unistd::mkfifo`, `nix::fcntl::open`, `libc::ioctl(FIONREAD)` |

## Single crate with `src/core/` submodules over immediate 3-crate workspace

- **Decision:** Split `src/core.rs` into `#![forbid(unsafe_code)]` submodules under `src/core/` inside the existing single Cargo package, construct `tokio`'s runtime exclusively inside the `daemon` entrypoint, and defer any 3-crate workspace or `floodgate-daemon` binary rename unless passthrough benchmarks show a measurable shim latency regression.
- **Drivers:** On macOS, Darwin system frameworks reside in the dyld shared cache and `tokio` incurs zero runtime startup cost when uninitialized; keeping a single package avoids rewriting `nix/crane.nix`, `flake.nix`, and `nix/modules/launchd-agent.nix` before delivering provenance, async multiplexing, and event subscriptions.

### Alternatives Considered

- **Immediate 3-crate workspace (`core` / `daemon` / `client`) + `floodgate-daemon` binary:** Rejected for the critical path because it adds Nix/Crane packaging churn, binary-delegation compatibility shims, and cross-crate boilerplate before measuring whether single-crate shim startup actually exceeds sub-millisecond targets.
- **Bundle `cli-plugin-config` shipped-defaults migration into this plan:** Rejected because refactoring configuration loading is an orthogonal hygiene improvement that should land independently without blocking daemon observability.

## Opaque-worker classification over universal `cpu_pct < 2%` stall detection

- **Decision:** Classify each holder's `WorkerVisibility` as `LocalSubtree` or `OpaqueWorker` (defaulting `nix`, `docker`, `bazel`, and `sccache` to `OpaqueWorker` in config), sample local subtrees via `libproc` at a relaxed `5–10s` cadence only while active slots exist, and emit CPU-idle `holder.stalled` alerts only for `LocalSubtree` holders while exposing wall-clock `elapsed_ms`, `wait_ms`, and same-`repo_root` contention for all holders.
- **Drivers:** A shimmed `nix build` or `nix flake check` PID is a thin user-UID RPC client talking to `nix-daemon` (root) and `_nixbldN` workers outside its process subtree, so every healthy multi-minute Nix build sits near `0%` local-subtree CPU; naive CPU-based stall detection would false-alarm constantly on the tool `floodgate` gates most often.

### Alternatives Considered

- **Universal `cpu_pct < 2%` stall rule for all tools:** Rejected because it misclassifies healthy `nix`, `docker`, `bazel`, and `sccache` runs as wedged holders.
- **Scan root-owned `_nixbldN` processes to attribute Nix CPU:** Rejected because unprivileged user daemons receive `EPERM` from `proc_pidinfo` on foreign UIDs and cannot reliably attribute shared `nix-daemon` workers to a single client PID.

## Daemon-configured thresholds and compact 9-event taxonomy over per-subscriber threshold synthesis

- **Decision:** Emit a compact set of 9 canonical domain events (`pressure.changed`, `slot.granted`, `slot.released`, `slot.reentrant`, `holder.stalled`, `queue.wait_exceeded`, `queue.depth_crossed`, `jobserver.leaks_recovered`, `supervisor.changed`) driven by daemon-configured thresholds in `config.yaml`, stored in one monotonic `EventRingBuffer(256)` and fanned out via `tokio::sync::broadcast`.
- **Drivers:** Keeping threshold crossing in the daemon preserves a single monotonic `seq` timeline and deterministic `since_seq` replay across disconnects, while letting subscribers narrow events further with CEL `--where` predicates and optional `--cooldown`.

### Alternatives Considered

- **Per-subscriber `SubscriberThresholds` synthesis (6 threshold flags + private edge-trigger state machines):** Rejected because private per-subscriber thresholds contradict a single shared `seq`/`EventRingBuffer` replay log and require evaluating every active holder and waiter against every subscriber on every tick.
- **24 event kinds across 5 families (`backfill.opened`, `power.changed`, `idle.became_eligible`, `queue.storm`, `holder.slow`, etc.):** Rejected because speculative low-signal events bloat the wire schema without improving agent supervision.

## CEL + `glob-match` over custom DSL, `jaq`, or redundant CLI filter flags

- **Decision:** Compile subscriber `--where` filters with `cel` (`chrono` feature for `duration("5m")` literals) plus a registered `glob(text, pattern)` helper backed by `glob-match`, validate top-level identifiers at subscribe time via `cel_parser::ExpressionReferences`, and expose one `floodgate subscribe` subcommand (`--where`, `--since-seq`, `--once`, `--max-events`, `--cooldown`, `--jsonl`).
- **Drivers:** CEL is non-Turing-complete (safe bounded execution inside the daemon), maps cleanly onto serialized event structs, and eliminates redundant `--kind`, `--query-file`, and `watch` alias surfaces.

### Alternatives Considered

- **Hand-rolled filter AST and parser:** Rejected because parsing durations, boolean precedence, and diagnostics duplicates maintained expression-language machinery.
- **`jaq` (Rust jq engine):** Rejected because jq is a transformation language rather than a typed boolean predicate language, complicating static field validation and bounded execution guarantees.
- **Keeping `--kind`, `--query-file`, and `watch` alias alongside `--where`:** Rejected because `kind == "..."` and `glob(kind, "...")` already live in `--where`, shells supply file reads cleanly, and `watch` implies polling rather than event streaming.

## Single-threaded `tokio` daemon over stdlib threads or raw `mio`

- **Decision:** Run the daemon actor loop on `tokio::runtime::Builder::new_current_thread` with `tokio-util` `LinesCodec`, `CancellationToken`, `JoinSet`, and `tokio::sync::broadcast`, while keeping client and shim code synchronous (`std::os::unix::net::UnixStream`).
- **Drivers:** Eliminates the 2-OS-threads-per-waiter scaling bottleneck and `20ms` accept sleep loop, provides bounded framing and lag-aware event fan-out out of the box, and unlocks deterministic `tokio::time::pause()` daemon tests.

### Alternatives Considered

- **Thread-per-client stdlib `UnixListener`:** Rejected because long-lived subscribers plus 50+ `.direnv` waiters spawn over 100 OS threads and require bespoke non-blocking write buffering and lag tracking.
- **Raw `mio` or `polling` loop:** Rejected because manual partial-frame buffers, timer wheels, and broadcast ring fan-out duplicate battle-tested `tokio` primitives.

## Minimal daemon-only leased controls over `overrides.json`, QoS overrides, and `holder signal`

- **Decision:** Limit live supervisor mutations to TTL-leased `cap --ttl`, per-class `pause <class> --ttl` / `resume`, and `queue reprioritize|cancel` (bounded by `supervisor.max_override_ttl`, respecting `pressured`/`critical` safety holds, and emitting `supervisor.changed` audit events).
- **Drivers:** Only the daemon owns slot caps, class admission holds, and queued waiter ordering; omitting hot-path shim override files, live QoS floor overrides, emergency extra-slot math, and process-signaling RPCs keeps the safety-critical path small and auditable.

### Alternatives Considered

- **Atomic `<runtime_dir>/overrides.json` read by the shim:** Rejected because it adds filesystem I/O, JSON parsing, expiry races, and silent drift from `config.yaml` on the shim hot path when `FLOODGATE_DISABLE=1` or editing `shims:` solves misclassified shims cleanly.
- **`holder signal` (`SIGTERM`/`SIGKILL`) daemon RPC:** Rejected because the supervising agent runs under the same user UID and already receives holder `pid` values from `status --json`, making a daemon-side process-killing RPC unnecessary surface area.
- **Live QoS floor overrides and stalled-holder extra-slot math:** Rejected as rare edge cases that complicate invariants directly adjacent to OOM safety holds.

## Enriched `status --json` over separate `inspect` command and 16-key metadata bag

- **Decision:** Surface `cwd`, `repo_root`, `tool`, `subcommand`, `initiator`, optional single `label` string, `blocked_by`, `wait_ms`, and `HolderHealth` directly in `status.json` and `floodgate status [--json]`, without adding a second `inspect` subcommand or an arbitrary 16-key `FLOODGATE_META` map.
- **Drivers:** Keeps one canonical inspection surface for humans and supervising agents and avoids speculative wire/CEL map complexity while still giving agents every locator needed to inspect external per-project build histories.

### Alternatives Considered

- **Separate `floodgate inspect [--json]` subcommand:** Rejected because it duplicates `floodgate status --json` with nearly identical fields.
- **Generic 16-key `FLOODGATE_META` bag:** Rejected as YAGNI until concrete producers require structured multi-key tags beyond one optional `label` string.
- **SQLite build-history database inside `floodgate`:** Rejected because each repository already records its own build and test performance histories.
