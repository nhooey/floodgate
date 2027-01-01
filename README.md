# floodgate

Cross-platform macOS- and Linux-aware Rust resource coordination daemon, heavy-command gate CLI (`floodgate`), and idle-gated maintenance runner (`idle-maintenance`).

## Subcommands

- `floodgate daemon [--heavy-slots <n>] [--interactive-reserve <n>] [--tick-ms <ms>]`: runs the background daemon serving:
  - GNU Make 4.4 FIFO jobserver (`--jobserver-auth=fifo:<path>`) with dynamic token sizing and dead-holder token recovery (`libproc` on macOS, `/proc/*/comm` on Linux).
  - Hardened Unix domain socket (`0o600` inside `0o700` runtime directories, with atomic rename staging in shared directories) for FIFO/DRR heavy-command admission, bounded fast lane, instant slot release on `SIGKILL` via socket EOF, and dynamic TTL-leased overrides.
  - Platform telemetry: macOS memory pressure (`dispatch2`), Mach compressor/swap (`mach2`, `sysctl`), and thermal state (`objc2-foundation`), or Linux cgroup v2 (`min(memory.high, memory.max)`, `memory.events`, `memory.swap.current`, `cpu.stat`) and `procfs` with optional PSI.
  - Atomic `0o600` JSON status snapshot (`$XDG_STATE_HOME/floodgate/status.json`) and Linux `sd-notify` readiness, watchdog, and status updates when booted under `systemd`.
- `floodgate run [--class interactive|normal|batch|bulk|idle] [--try] [--min-human-idle <dur>] [--require-ac] [--headless-is-idle[=bool]] [--skip-exit-zero] [--no-taskpolicy] [--] <command> [<args>...]`: acquires a heavy-command or fast-lane slot (default) or evaluates non-blocking single-flight idle admission (`--class idle --try`, exiting with `75` / `EX_TEMPFAIL` or `0` with `--skip-exit-zero` when busy).
- `floodgate shim <tool> [--dry-run [--json]] -- [<args>...]`: classifies and dispatches a shimmed tool using `shims:` configuration, passing through lightweight commands (including realized `/nix/store/` `nix build` targets and built-in read-only subcommands), routing fast-lane commands separately, demoting headless `.direnv`/`direnv` automation to `batch`, and promoting interactive TTY runs (including TTY-attached `direnv`) to `interactive`; `--dry-run` reports the classification decision without spawning the tool or contacting the daemon.
- `floodgate status [--json | --markdown]`: reads the daemon's atomic status snapshot, verifies both PID liveness and `updated_at_ms` freshness (`max(3 * sampling.tick, 10s)`), and renders plain text, JSON, or GFM pipe tables.
- `floodgate health [--json | --markdown]`: probes daemon `Ping`/`Pong` reachability and `status.json` freshness, exiting `0` (healthy), `1` (degraded: active pressure/admission hold or starved queue), or `2` (unreachable or stale).
- `floodgate subscribe [--where <cel>] [--since-seq <n>] [--once] [--max-events <n>] [--cooldown <dur>] [--jsonl]`: streams server-filtered daemon domain events matching a validated CEL predicate (with native `duration(...)` comparisons and `glob(text, pattern)` matching).
- `floodgate cap [--heavy-slots <n>] [--jobserver-tokens <n>] [--ttl <dur>] [--reason <msg>] [--actor <name>] [--reset]`: dynamically adjusts daemon slot or jobserver token caps with a bounded TTL lease (never weakening `pressured`/`critical` safety holds).
- `floodgate pause <class> --ttl <dur> --reason <msg>` / `floodgate resume <class>`: pauses admission for a priority class (`interactive`, `normal`, `batch`/`bulk`, `idle`) with automatic TTL expiry or resumes it immediately.
- `floodgate queue reprioritize <id> --class <class> --reason <msg>` / `floodgate queue cancel <id> --reason <msg>`: changes a queued waiter's priority class or cancels it cleanly without executing its command.
- `floodgate config show [--defaults]` / `floodgate config check`: inspects effective YAML configuration with layer provenance annotations (or prints embedded `config/defaults.yaml` verbatim with `--defaults`) and validates configuration files.
- `floodgate sample [--interval <dur>] [--duration <dur>] [--jsonl]`: runs the read-only host telemetry recorder for threshold calibration.
- `idle-maintenance <status|drain|enqueue|config>`: companion runner evaluating a typed YAML Cleanup IR with per-task cooldown stamps, optional `low_disk_interval` acceleration, dynamic `queue.d/*.yaml` tickets, and between-task idle re-checks.

## Nix modules

This flake exports `services.floodgate` daemon modules backed by shared options in `nix/modules/floodgate-common.nix`:

- `darwinModules.default`: configures `launchd.user.agents.floodgate` on macOS.
- `nixosModules.default`: configures a hardened `systemd.services.floodgate` unit (`Type = "notify"`, `WatchdogSec = "30s"`, `Restart = "on-failure"`, `RuntimeDirectory = "floodgate"`, `RuntimeDirectoryMode = "0700"`).
- `homeManagerModules.default`: configures `launchd.agents.floodgate` on Darwin and `systemd.user.services.floodgate` (`Type = "notify"`, `WatchdogSec = "30s"`, `Restart = "on-failure"`) on Linux.

It also exports companion modules under `services.idle-maintenance`:

- `darwinModules.idle-maintenance` (`launchd.user.agents` or `launchd.daemons` with `StartInterval = 1800`, `ProcessType = "Background"`, `LowPriorityIO = true`, `LowPriorityBackgroundIO = true`, `Nice = 20`).
- `nixosModules.idle-maintenance` (`systemd.services` + `systemd.timers` with `OnUnitActiveSec = "30m"`, `OnBootSec = "15m"`, `Persistent = false`, `CPUSchedulingPolicy = "idle"`, `IOSchedulingClass = "idle"`, `Nice = 19`).
- `homeManagerModules.idle-maintenance` (`launchd.agents` on Darwin, `systemd.user.{services,timers}` on Linux).

Example configuration:

```nix
{
  imports = [
    inputs.floodgate.nixosModules.default
    inputs.floodgate.nixosModules.idle-maintenance
  ];

  services.floodgate = {
    enable = true;
    settings = {
      sampling.tick = "1s";
      concurrency.max-slots = 4;
    };
  };

  services.idle-maintenance = {
    enable = true;
    minHumanIdle = "10m";
    requireAcPower = true;
    lowDiskThresholdGib = 40;
    tasks = {
      prune-cache = {
        priority = 10;
        minInterval = "24h";
        lowDiskInterval = "4h";
        command = [ "/usr/bin/env" "sh" "-c" "echo pruning" ];
      };
    };
  };
}
```

## Development

```bash
nix develop
cargo test
cargo clippy --all-targets -- -D warnings
nix fmt
nix flake check
```

For structural analysis (`ast-grep`, `cargo-machete`, `cargo-modules`, `nix-tree`), enter the opt-in analysis shell:

```bash
nix develop .#analysis
```
