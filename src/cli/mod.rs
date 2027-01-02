pub(crate) mod sample;

use clap::{Parser, Subcommand, ValueEnum};
use floodgate::core::PriorityClass;
use std::ffi::OsString;
use std::path::PathBuf;

#[derive(Parser, Debug)]
#[command(
    name = "floodgate",
    version,
    about = "macOS-aware resource coordination daemon (GNU Make 4.4 FIFO jobserver + Unix-socket heavy-command admission queue) and CLI wrapper"
)]
pub(crate) struct Cli {
    /// Path to YAML configuration file (defaults to $XDG_CONFIG_HOME/floodgate/config.yaml).
    #[arg(long, global = true)]
    pub(crate) config: Option<PathBuf>,

    /// Override the daemon Unix domain socket path.
    #[arg(long, global = true)]
    pub(crate) socket: Option<PathBuf>,

    /// Override the atomic JSON status snapshot path.
    #[arg(long, global = true)]
    pub(crate) status_file: Option<PathBuf>,

    /// Override the GNU Make 4.4 FIFO jobserver path.
    #[arg(long, global = true)]
    pub(crate) jobserver_fifo: Option<PathBuf>,

    #[command(subcommand)]
    pub(crate) command: Commands,
}

#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CliRunClass {
    Interactive,
    #[value(alias = "heavy")]
    Normal,
    #[value(alias = "bulk", alias = "low")]
    Batch,
    Idle,
}

impl From<CliRunClass> for PriorityClass {
    fn from(value: CliRunClass) -> Self {
        match value {
            CliRunClass::Interactive => PriorityClass::Interactive,
            CliRunClass::Normal => PriorityClass::Normal,
            CliRunClass::Batch => PriorityClass::Batch,
            CliRunClass::Idle => PriorityClass::Idle,
        }
    }
}

#[derive(Subcommand, Debug)]
pub(crate) enum ConfigCommands {
    /// Print the effective YAML configuration with provenance annotations (or embedded defaults with `--defaults`).
    Show {
        /// Emit the embedded `config/defaults.yaml` verbatim without merging user or env layers.
        #[arg(long)]
        defaults: bool,
    },

    /// Load and validate the YAML configuration file.
    Check,
}

#[derive(Subcommand, Debug)]
pub(crate) enum QueueCommands {
    /// Change a queued waiter's priority class.
    Reprioritize {
        /// Request ID shown in `floodgate status --json`.
        request_id: u64,

        /// New priority class (`interactive`, `normal`, `batch`, `idle`).
        #[arg(long, value_enum)]
        class: CliRunClass,

        /// Mandatory audit reason recorded in `supervisor.changed`.
        #[arg(long)]
        reason: String,

        /// Actor label recorded in audit events (defaults to `cli`).
        #[arg(long, default_value = "cli")]
        actor: String,
    },

    /// Cancel a queued waiter cleanly without executing its command.
    Cancel {
        /// Request ID shown in `floodgate status --json`.
        request_id: u64,

        /// Mandatory audit reason delivered to the waiting client and recorded in `supervisor.changed`.
        #[arg(long)]
        reason: String,

        /// Actor label recorded in audit events (defaults to `cli`).
        #[arg(long, default_value = "cli")]
        actor: String,
    },
}

#[derive(Subcommand, Debug)]
pub(crate) enum Commands {
    /// Run the long-lived macOS floodgate daemon.
    Daemon {
        /// Override maximum concurrent heavy-command slots in normal state.
        #[arg(long)]
        heavy_slots: Option<usize>,

        /// Override cores reserved for interactive responsiveness.
        #[arg(long)]
        interactive_reserve: Option<usize>,

        /// Override telemetry polling interval in milliseconds.
        #[arg(long)]
        tick_ms: Option<u64>,
    },

    /// Acquire an admission slot and run a command with priority scheduling and QoS wrapping.
    Run {
        /// Priority class: `interactive`, `normal` (default, alias `heavy`), `batch` (aliases `bulk`, `low`), or `idle`.
        #[arg(
            long,
            value_enum,
            env = "FLOODGATE_CLASS",
            default_value_t = CliRunClass::Normal
        )]
        class: CliRunClass,

        /// Explicit task start epoch in milliseconds since Unix epoch (oldest-first within class).
        #[arg(long, env = "FLOODGATE_TASK_EPOCH")]
        task_epoch: Option<u64>,

        /// Non-blocking admission check: exit immediately when denied instead of waiting (`--class idle` only).
        #[arg(long = "try")]
        try_only: bool,

        /// Minimum continuous human-idle duration required for `--class idle` (e.g. 10m, 30s).
        #[arg(long)]
        min_human_idle: Option<String>,

        /// Require AC power for `--class idle`.
        #[arg(long)]
        require_ac: bool,

        /// Treat hosts with no interactive/graphical/TTY session as idle (default: true).
        #[arg(
            long,
            num_args = 0..=1,
            default_value_t = true,
            default_missing_value = "true"
        )]
        headless_is_idle: bool,

        /// Exit with code 0 instead of 75 (EX_TEMPFAIL) when `--try` is denied.
        #[arg(long)]
        skip_exit_zero: bool,

        /// Skip `taskpolicy` QoS wrapping on macOS.
        #[arg(long)]
        no_taskpolicy: bool,

        /// Command and arguments to execute once admitted.
        #[arg(required = true, trailing_var_arg = true, allow_hyphen_values = true)]
        command: Vec<String>,
    },

    /// Read and display the daemon's atomic JSON status snapshot.
    Status {
        /// Emit machine-readable JSON output.
        #[arg(long, conflicts_with = "markdown")]
        json: bool,

        /// Emit GitHub Flavored Markdown tables.
        #[arg(long, conflicts_with = "json")]
        markdown: bool,
    },

    /// Verify daemon reachability (Ping/Pong) and status freshness (exit 0 healthy, 1 degraded, 2 unreachable/stale).
    Health {
        /// Emit machine-readable JSON output.
        #[arg(long, conflicts_with = "markdown")]
        json: bool,

        /// Emit GitHub Flavored Markdown table output.
        #[arg(long, conflicts_with = "json")]
        markdown: bool,
    },

    /// Dynamically adjust daemon slot or jobserver token caps with a bounded TTL lease.
    Cap {
        /// Override maximum heavy-command slots (0 holds new admissions).
        #[arg(long)]
        heavy_slots: Option<usize>,

        /// Override maximum jobserver tokens.
        #[arg(long)]
        jobserver_tokens: Option<usize>,

        /// Lease TTL before automatically restoring baseline policy (e.g. 5m, 15m).
        #[arg(long)]
        ttl: Option<String>,

        /// Audit reason recorded on the override lease and `supervisor.changed` event.
        #[arg(long, default_value = "")]
        reason: String,

        /// Actor label recorded in audit events (defaults to `cli`).
        #[arg(long, default_value = "cli")]
        actor: String,

        /// Clear all dynamic overrides (caps and paused classes) and restore policy defaults.
        #[arg(long)]
        reset: bool,
    },

    /// Pause admission for a priority class with a mandatory TTL lease and audit reason.
    Pause {
        /// Priority class to pause (`interactive`, `normal`, `batch`/`bulk`, `idle`).
        #[arg(value_enum)]
        class: CliRunClass,

        /// Mandatory lease TTL before automatically resuming admission (e.g. 5m, 15m).
        #[arg(long)]
        ttl: String,

        /// Mandatory audit reason recorded in `status.json` and `supervisor.changed`.
        #[arg(long)]
        reason: String,

        /// Actor label recorded in audit events (defaults to `cli`).
        #[arg(long, default_value = "cli")]
        actor: String,
    },

    /// Resume a paused priority class immediately.
    Resume {
        /// Priority class to resume (`interactive`, `normal`, `batch`/`bulk`, `idle`).
        #[arg(value_enum)]
        class: CliRunClass,

        /// Optional audit reason recorded in `supervisor.changed`.
        #[arg(long, default_value = "")]
        reason: String,

        /// Actor label recorded in audit events (defaults to `cli`).
        #[arg(long, default_value = "cli")]
        actor: String,
    },

    /// Reprioritize or cancel queued admission requests.
    Queue {
        #[command(subcommand)]
        action: QueueCommands,
    },

    /// Inspect or validate YAML configuration.
    Config {
        #[command(subcommand)]
        action: ConfigCommands,
    },

    /// Run in shim mode for a named tool (or inspect classification with `--dry-run`).
    Shim {
        /// Tool name to look up in `shims:` configuration and resolve on `PATH`.
        tool: String,

        /// Classify the invocation against active config and environment without executing the tool or contacting the daemon.
        #[arg(long)]
        dry_run: bool,

        /// Emit machine-readable JSON output (requires `--dry-run`).
        #[arg(long, requires = "dry_run")]
        json: bool,

        /// Arguments passed through to the target tool.
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<OsString>,
    },

    /// Stream server-filtered daemon domain events matching a CEL predicate.
    Subscribe {
        /// CEL boolean filter expression (defaults to matching all events).
        #[arg(long = "where")]
        where_expr: Option<String>,

        /// Replay buffered events with sequence number strictly greater than this cursor.
        #[arg(long)]
        since_seq: Option<u64>,

        /// Exit cleanly with status 0 after receiving the first matching event.
        #[arg(long)]
        once: bool,

        /// Exit cleanly with status 0 after receiving this many matching events.
        #[arg(long)]
        max_events: Option<usize>,

        /// Minimum per-event-kind interval between delivered alerts (e.g. 30s, 5m).
        #[arg(long)]
        cooldown: Option<String>,

        /// Emit one compact JSON event object per line (NDJSON).
        #[arg(long)]
        jsonl: bool,
    },

    /// Read-only telemetry recorder for host calibration.
    Sample {
        /// Sampling interval (e.g. 1s, 500ms).
        #[arg(long, default_value = "1s")]
        interval: String,

        /// Total recording duration (e.g. 10m, 24h).
        #[arg(long, default_value = "10m")]
        duration: String,

        /// Emit one JSON object per line (JSONL).
        #[arg(long)]
        jsonl: bool,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn cli_parses_idle_run_flags_and_headless_variants() {
        let parsed = Cli::try_parse_from([
            "floodgate",
            "run",
            "--class",
            "idle",
            "--try",
            "--min-human-idle",
            "10m",
            "--require-ac",
            "--skip-exit-zero",
            "--",
            "echo",
            "hi",
        ])
        .expect("should parse default headless_is_idle");
        match parsed.command {
            Commands::Run {
                class,
                try_only,
                min_human_idle,
                require_ac,
                headless_is_idle,
                skip_exit_zero,
                command,
                ..
            } => {
                assert_eq!(class, CliRunClass::Idle);
                assert!(try_only);
                assert_eq!(min_human_idle.as_deref(), Some("10m"));
                assert_eq!(
                    humantime::parse_duration(min_human_idle.as_deref().unwrap()).unwrap(),
                    Duration::from_secs(600)
                );
                assert!(require_ac);
                assert!(headless_is_idle);
                assert!(skip_exit_zero);
                assert_eq!(command, vec!["echo", "hi"]);
            }
            other => panic!("expected Run command, got {other:?}"),
        }

        let bare_headless = Cli::try_parse_from([
            "floodgate",
            "run",
            "--class",
            "idle",
            "--try",
            "--headless-is-idle",
            "--",
            "true",
        ])
        .expect("bare --headless-is-idle should parse");
        assert!(matches!(
            bare_headless.command,
            Commands::Run {
                headless_is_idle: true,
                ..
            }
        ));

        let false_headless = Cli::try_parse_from([
            "floodgate",
            "run",
            "--class",
            "idle",
            "--try",
            "--headless-is-idle=false",
            "--",
            "true",
        ])
        .expect("--headless-is-idle=false should parse");
        assert!(matches!(
            false_headless.command,
            Commands::Run {
                headless_is_idle: false,
                ..
            }
        ));
    }

    #[test]
    fn cli_parses_priority_classes_heavy_alias_and_task_epoch() {
        for (raw, expected) in [
            ("interactive", CliRunClass::Interactive),
            ("normal", CliRunClass::Normal),
            ("heavy", CliRunClass::Normal),
            ("batch", CliRunClass::Batch),
            ("bulk", CliRunClass::Batch),
            ("low", CliRunClass::Batch),
            ("idle", CliRunClass::Idle),
        ] {
            let parsed = Cli::try_parse_from([
                "floodgate",
                "run",
                "--class",
                raw,
                "--task-epoch",
                "1700000000123",
                "--",
                "true",
            ])
            .unwrap_or_else(|e| panic!("failed to parse --class {raw}: {e}"));
            match parsed.command {
                Commands::Run {
                    class, task_epoch, ..
                } => {
                    assert_eq!(class, expected);
                    assert_eq!(task_epoch, Some(1_700_000_000_123));
                }
                other => panic!("expected Run command, got {other:?}"),
            }
        }
    }

    #[test]
    fn cli_parses_shim_subcommand_with_passthrough_args() {
        let parsed = Cli::try_parse_from([
            "floodgate",
            "--config",
            "/tmp/test.yaml",
            "shim",
            "mytool",
            "--",
            "--option",
            "k",
            "v",
            "build",
        ])
        .expect("shim subcommand should parse");
        assert_eq!(parsed.config, Some(PathBuf::from("/tmp/test.yaml")));
        match parsed.command {
            Commands::Shim {
                tool,
                dry_run,
                json,
                args,
            } => {
                assert_eq!(tool, "mytool");
                assert!(!dry_run);
                assert!(!json);
                assert_eq!(args, vec!["--option", "k", "v", "build"]);
            }
            other => panic!("expected Shim command, got {other:?}"),
        }

        let dry = Cli::try_parse_from([
            "floodgate",
            "shim",
            "nix",
            "--dry-run",
            "--json",
            "--",
            "build",
            ".#pkg",
        ])
        .expect("shim --dry-run --json should parse");
        match dry.command {
            Commands::Shim {
                tool,
                dry_run,
                json,
                args,
            } => {
                assert_eq!(tool, "nix");
                assert!(dry_run);
                assert!(json);
                assert_eq!(args, vec!["build", ".#pkg"]);
            }
            other => panic!("expected Shim command, got {other:?}"),
        }

        assert!(
            Cli::try_parse_from(["floodgate", "shim", "nix", "--json", "--", "build"]).is_err()
        );
    }

    #[test]
    fn cli_parses_config_show_defaults_and_rejects_print_default() {
        let show = Cli::try_parse_from(["floodgate", "config", "show"]).unwrap();
        assert!(matches!(
            show.command,
            Commands::Config {
                action: ConfigCommands::Show { defaults: false }
            }
        ));

        let show_defaults =
            Cli::try_parse_from(["floodgate", "config", "show", "--defaults"]).unwrap();
        assert!(matches!(
            show_defaults.command,
            Commands::Config {
                action: ConfigCommands::Show { defaults: true }
            }
        ));

        assert!(Cli::try_parse_from(["floodgate", "config", "print-default"]).is_err());
    }

    #[test]
    fn cli_parses_subscribe_flags() {
        let parsed = Cli::try_parse_from([
            "floodgate",
            "subscribe",
            "--where",
            r#"kind == "holder.stalled" && elapsed >= duration("5m")"#,
            "--since-seq",
            "42",
            "--once",
            "--max-events",
            "3",
            "--cooldown",
            "30s",
            "--jsonl",
        ])
        .expect("subscribe flags should parse");
        match parsed.command {
            Commands::Subscribe {
                where_expr,
                since_seq,
                once,
                max_events,
                cooldown,
                jsonl,
            } => {
                assert_eq!(
                    where_expr.as_deref(),
                    Some(r#"kind == "holder.stalled" && elapsed >= duration("5m")"#)
                );
                assert_eq!(since_seq, Some(42));
                assert!(once);
                assert_eq!(max_events, Some(3));
                assert_eq!(cooldown.as_deref(), Some("30s"));
                assert!(jsonl);
            }
            other => panic!("expected Subscribe command, got {other:?}"),
        }
    }

    #[test]
    fn cli_parses_leased_cap_pause_resume_and_queue_controls() {
        let cap = Cli::try_parse_from([
            "floodgate",
            "cap",
            "--heavy-slots",
            "1",
            "--jobserver-tokens",
            "6",
            "--ttl",
            "10m",
            "--reason",
            "contain burst",
        ])
        .expect("cap with ttl should parse");
        assert!(matches!(
            cap.command,
            Commands::Cap {
                heavy_slots: Some(1),
                jobserver_tokens: Some(6),
                ttl: Some(_),
                ..
            }
        ));

        let pause = Cli::try_parse_from([
            "floodgate",
            "pause",
            "batch",
            "--ttl",
            "5m",
            "--reason",
            "direnv backlog",
        ])
        .expect("pause should parse");
        assert!(matches!(
            pause.command,
            Commands::Pause {
                class: CliRunClass::Batch,
                ..
            }
        ));

        // pause without mandatory --reason is rejected by clap.
        assert!(Cli::try_parse_from(["floodgate", "pause", "batch", "--ttl", "5m"]).is_err());

        let resume = Cli::try_parse_from(["floodgate", "resume", "batch"]).unwrap();
        assert!(matches!(
            resume.command,
            Commands::Resume {
                class: CliRunClass::Batch,
                ..
            }
        ));

        let reprio = Cli::try_parse_from([
            "floodgate",
            "queue",
            "reprioritize",
            "42",
            "--class",
            "interactive",
            "--reason",
            "unblock PR check",
        ])
        .expect("queue reprioritize should parse");
        assert!(matches!(
            reprio.command,
            Commands::Queue {
                action: QueueCommands::Reprioritize {
                    request_id: 42,
                    class: CliRunClass::Interactive,
                    ..
                }
            }
        ));

        let cancel = Cli::try_parse_from([
            "floodgate",
            "queue",
            "cancel",
            "99",
            "--reason",
            "duplicate direnv build",
        ])
        .expect("queue cancel should parse");
        assert!(matches!(
            cancel.command,
            Commands::Queue {
                action: QueueCommands::Cancel { request_id: 99, .. }
            }
        ));
    }

    #[test]
    fn cli_parses_status_and_health_format_flags_mutually_exclusive() {
        assert!(matches!(
            Cli::try_parse_from(["floodgate", "status", "--markdown"])
                .unwrap()
                .command,
            Commands::Status {
                json: false,
                markdown: true
            }
        ));
        assert!(Cli::try_parse_from(["floodgate", "status", "--json", "--markdown"]).is_err());

        assert!(matches!(
            Cli::try_parse_from(["floodgate", "health", "--json"])
                .unwrap()
                .command,
            Commands::Health {
                json: true,
                markdown: false
            }
        ));
        assert!(matches!(
            Cli::try_parse_from(["floodgate", "health", "--markdown"])
                .unwrap()
                .command,
            Commands::Health {
                json: false,
                markdown: true
            }
        ));
        assert!(Cli::try_parse_from(["floodgate", "health", "--json", "--markdown"]).is_err());
    }
}
