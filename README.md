# floodgate

Native macOS-aware Rust resource coordination daemon and heavy-command gate CLI.

## Subcommands

- `floodgate daemon`: runs the background daemon serving:
  - GNU Make 4.4 FIFO jobserver (`--jobserver-auth=fifo:<path>`) with dynamic token sizing and dead-holder token recovery (`libproc`).
  - Unix domain socket FIFO heavy-command admission queue with memory-pressure (`dispatch2`), Mach unified-memory compressor/swap (`mach2`, `sysctl`), and Apple Silicon thermal (`objc2-foundation`) admission gates, instant slot release on `SIGKILL` via socket EOF, and dynamic cap overrides.
  - Atomic JSON status snapshot (`$XDG_STATE_HOME/floodgate/status.json`).
- `floodgate run [--class interactive|normal|batch|bulk|idle] [--try] [--min-human-idle <dur>] [--require-ac] [--headless-is-idle[=bool]] [--skip-exit-zero] [--] <command> [<args>...]`: acquires a heavy-command slot (default) or evaluates non-blocking single-flight idle admission (`--class idle --try`, exiting with `75` / `EX_TEMPFAIL` or `0` with `--skip-exit-zero` when busy).
- `floodgate shim <tool> -- [<args>...]`: dispatches a shimmed tool using `shims:` configuration, passing through lightweight commands (including built-in `nix` exemptions for `eval`, `fmt`, `flake metadata|show|info`, `path-info`, `run`, `develop --command|-c`, `shell --command|-c`, and `--dry-run`) without waiting on heavy slots, demoting `.direnv`/`direnv` automation to `batch`, and promoting interactive TTY runs to `interactive`.
- `floodgate status [--json]`: reads and displays the daemon's atomic status snapshot including pressure state, active slot holders with provenance and health metrics, queue breakdown by priority class with median duration, human-idle duration, power source, active idle lease, and active event subscribers.
- `floodgate subscribe [--where <cel>] [--since-seq <n>] [--once] [--max-events <n>] [--cooldown <dur>] [--jsonl]`: streams server-filtered daemon domain events (`pressure.changed`, `slot.granted`, `slot.released`, `slot.reentrant`, `holder.stalled`, `queue.wait_exceeded`, `queue.depth_crossed`, `jobserver.leaks_recovered`, `supervisor.changed`) matching a validated CEL predicate (with native `duration(...)` comparisons and `glob(text, pattern)` matching).
- `floodgate cap [--heavy-slots <n>] [--primary-slots <n>] [--backfill-slots <n>] [--jobserver-tokens <n>] [--ttl <dur>] [--reason <msg>] [--reset]`: dynamically adjusts daemon slot/token caps with a bounded TTL lease (never weakening `pressured`/`critical` safety holds).
- `floodgate pause <class> --ttl <dur> --reason <msg>` / `floodgate resume <class>`: pauses admission for a priority class (`interactive`, `normal`, `batch`/`bulk`, `idle`) with automatic TTL expiry or resumes it immediately.
- `floodgate queue reprioritize <id> [--class <class>] [--allow-backfill[=bool]] --reason <msg>` / `floodgate queue cancel <id> --reason <msg>`: re-sorts/promotes a queued request or cancels it cleanly without executing its command.
- `idle-maintenance <status|drain|enqueue|config>`: companion runner evaluating a typed YAML Cleanup IR with per-task cooldown stamps, optional `low_disk_interval` acceleration, dynamic `queue.d/*.yaml` tickets, and between-task idle re-checks.

## Nix modules

This flake exports shareable companion modules under `services.idle-maintenance`:

- `darwinModules.idle-maintenance` (`launchd.user.agents` or `launchd.daemons` with `StartInterval = 1800`, `ProcessType = "Background"`, `LowPriorityIO = true`, `LowPriorityBackgroundIO = true`, `Nice = 20`)
- `nixosModules.idle-maintenance` (`systemd.services` + `systemd.timers` with `OnUnitActiveSec = "30m"`, `OnBootSec = "15m"`, `Persistent = false`, `CPUSchedulingPolicy = "idle"`, `IOSchedulingClass = "idle"`, `Nice = 19`)
- `homeManagerModules.idle-maintenance` (`launchd.agents` on Darwin, `systemd.user.{services,timers}` on Linux)

Example configuration:

```nix
{
  imports = [ inputs.floodgate.darwinModules.idle-maintenance ];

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
