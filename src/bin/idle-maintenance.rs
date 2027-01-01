use clap::{Parser, Subcommand};
use cli_plugin_config::Loaded;
use floodgate::maintenance::{
    FloodgateExecutor, IR_SCHEMA_VERSION, InsideGateExecutor, MAINTENANCE_DEFAULTS_YAML,
    MaintenanceConfig, MaintenanceError, QueueTicket, available_disk_gib, compute_status,
    drain_due_work, enqueue_ticket, format_drain_report, format_maintenance_status,
    load_queue_tickets, load_stamps, now_secs,
};
use std::path::PathBuf;
use std::process::ExitCode;

#[derive(Parser, Debug)]
#[command(
    name = "idle-maintenance",
    version,
    about = "Idle-gated maintenance task runner driven by a typed YAML Cleanup IR and floodgate --class idle"
)]
struct Cli {
    /// Path to Cleanup IR YAML config (defaults to $XDG_CONFIG_HOME/idle-maintenance/config.yaml).
    #[arg(long, global = true)]
    config: Option<PathBuf>,

    /// Override state directory holding stamps/ and queue.d/.
    #[arg(long, global = true)]
    state_dir: Option<PathBuf>,

    /// Override floodgate daemon Unix socket path.
    #[arg(long, global = true)]
    socket: Option<PathBuf>,

    /// Override floodgate daemon atomic JSON status file path.
    #[arg(long, global = true)]
    status_file: Option<PathBuf>,

    /// Override path to the floodgate executable.
    #[arg(long, global = true)]
    floodgate_bin: Option<String>,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand, Debug)]
enum ConfigCommands {
    /// Print the effective YAML configuration with per-key provenance annotations (or embedded defaults with `--defaults`).
    Show {
        /// Emit the embedded `config/idle-maintenance.default.yaml` verbatim without merging user or env layers.
        #[arg(long)]
        defaults: bool,
    },
    /// Print the embedded default YAML configuration to stdout (legacy alias for `config show --defaults`).
    PrintDefault,
    /// Load and validate the YAML configuration file.
    Check,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Inspect recurring task schedules, cooldown stamps, disk tier, and queued tickets.
    Status {
        /// Emit machine-readable JSON output.
        #[arg(long)]
        json: bool,
    },

    /// Execute due recurring tasks and queued tickets sequentially under floodgate --class idle.
    Drain {
        /// Print the ordered execution plan without running commands or mutating state.
        #[arg(long)]
        dry_run: bool,

        /// Re-check idle admission via daemon status.json instead of acquiring a nested idle lease
        /// (used when invoked inside an outer `floodgate run --class idle --try`).
        #[arg(long)]
        inside_gate: bool,

        /// Emit machine-readable JSON output.
        #[arg(long)]
        json: bool,
    },

    /// Validate and write a one-off drop-in ticket under <state_dir>/queue.d/.
    Enqueue {
        /// Ticket identifier (ASCII [A-Za-z0-9._-]).
        #[arg(long)]
        id: String,

        /// Ascending execution priority (lower runs first).
        #[arg(long, default_value_t = 100)]
        priority: i32,

        /// Optional execution timeout (e.g. 5m, 30s).
        #[arg(long)]
        timeout: Option<String>,

        /// Optional working directory for the command.
        #[arg(long)]
        working_dir: Option<PathBuf>,

        /// Optional human-readable description.
        #[arg(long)]
        description: Option<String>,

        /// Command and arguments to execute.
        #[arg(required = true, trailing_var_arg = true, allow_hyphen_values = true)]
        command: Vec<String>,
    },

    /// Inspect or validate the Cleanup IR YAML configuration.
    Config {
        #[command(subcommand)]
        action: ConfigCommands,
    },
}

fn cli_set_string(key: &str, value: &str) -> Result<String, MaintenanceError> {
    let encoded = serde_json::to_string(value).map_err(|err| {
        MaintenanceError::Validation(format!("failed to encode CLI override `{key}`: {err}"))
    })?;
    Ok(format!("{key}={encoded}"))
}

fn cli_sets(cli: &Cli) -> Result<Vec<String>, MaintenanceError> {
    let path_overrides = [
        ("state_dir", "--state-dir", cli.state_dir.as_deref()),
        ("gate.socket", "--socket", cli.socket.as_deref()),
        (
            "gate.status_file",
            "--status-file",
            cli.status_file.as_deref(),
        ),
    ];
    path_overrides
        .into_iter()
        .filter_map(|(key, flag, path)| path.map(|p| (key, flag, p)))
        .map(|(key, flag, path)| {
            let raw = path.to_str().ok_or_else(|| {
                MaintenanceError::Validation(format!("invalid non-UTF-8 {flag} path"))
            })?;
            cli_set_string(key, raw)
        })
        .chain(
            cli.floodgate_bin
                .as_deref()
                .map(|bin| cli_set_string("gate.floodgate_bin", bin)),
        )
        .collect()
}

fn load_effective_loaded(cli: &Cli) -> Result<Loaded<MaintenanceConfig>, MaintenanceError> {
    let sets = cli_sets(cli)?;
    MaintenanceConfig::load_loaded(cli.config.as_deref(), &sets)
}

fn load_effective_config(cli: &Cli) -> Result<MaintenanceConfig, MaintenanceError> {
    load_effective_loaded(cli).map(|loaded| loaded.value)
}

fn main() -> ExitCode {
    let cli = Cli::parse();

    match &cli.command {
        Commands::Config { action } => match action {
            ConfigCommands::Show { defaults: true } | ConfigCommands::PrintDefault => {
                print!("{MAINTENANCE_DEFAULTS_YAML}");
                ExitCode::SUCCESS
            }
            ConfigCommands::Show { defaults: false } => match load_effective_loaded(&cli)
                .and_then(|loaded| MaintenanceConfig::render_annotated_yaml(&loaded))
            {
                Ok(yaml) => {
                    print!("{yaml}");
                    ExitCode::SUCCESS
                }
                Err(err) => {
                    eprintln!("idle-maintenance config error: {err}");
                    ExitCode::FAILURE
                }
            },
            ConfigCommands::Check => match load_effective_config(&cli) {
                Ok(_) => {
                    println!("config ok");
                    ExitCode::SUCCESS
                }
                Err(err) => {
                    eprintln!("idle-maintenance config check failed: {err}");
                    ExitCode::FAILURE
                }
            },
        },
        Commands::Status { json } => {
            let cfg = match load_effective_config(&cli) {
                Ok(c) => c,
                Err(err) => {
                    eprintln!("idle-maintenance error: {err}");
                    return ExitCode::FAILURE;
                }
            };
            let state_dir = cfg.resolve_state_dir(cli.state_dir.as_deref());
            let free_gib = available_disk_gib(&cfg.disk_check_path);
            let stamps = load_stamps(&state_dir, &cfg);
            let tickets = match load_queue_tickets(&state_dir) {
                Ok(t) => t,
                Err(err) => {
                    eprintln!("idle-maintenance status error: {err}");
                    return ExitCode::FAILURE;
                }
            };
            let status = compute_status(&cfg, &state_dir, free_gib, now_secs(), &stamps, &tickets);
            match format_maintenance_status(&status, *json) {
                Ok(out) => {
                    println!("{out}");
                    ExitCode::SUCCESS
                }
                Err(err) => {
                    eprintln!("idle-maintenance status error: {err}");
                    ExitCode::FAILURE
                }
            }
        }
        Commands::Drain {
            dry_run,
            inside_gate,
            json,
        } => {
            let cfg = match load_effective_config(&cli) {
                Ok(c) => c,
                Err(err) => {
                    eprintln!("idle-maintenance error: {err}");
                    return ExitCode::FAILURE;
                }
            };
            let state_dir = cfg.resolve_state_dir(cli.state_dir.as_deref());
            let free_gib = available_disk_gib(&cfg.disk_check_path);
            let drain_res = if *inside_gate {
                let mut executor = InsideGateExecutor;
                drain_due_work(
                    &cfg,
                    &state_dir,
                    free_gib,
                    now_secs(),
                    *dry_run,
                    &mut executor,
                )
            } else {
                let mut executor = FloodgateExecutor;
                drain_due_work(
                    &cfg,
                    &state_dir,
                    free_gib,
                    now_secs(),
                    *dry_run,
                    &mut executor,
                )
            };
            match drain_res.and_then(|rep| format_drain_report(&rep, *json)) {
                Ok(out) => {
                    println!("{out}");
                    ExitCode::SUCCESS
                }
                Err(err) => {
                    eprintln!("idle-maintenance drain error: {err}");
                    ExitCode::FAILURE
                }
            }
        }
        Commands::Enqueue {
            id,
            priority,
            timeout,
            working_dir,
            description,
            command,
        } => {
            let cfg = match load_effective_config(&cli) {
                Ok(c) => c,
                Err(err) => {
                    eprintln!("idle-maintenance error: {err}");
                    return ExitCode::FAILURE;
                }
            };
            let parsed_timeout = match timeout {
                Some(raw) => match humantime::parse_duration(raw) {
                    Ok(d) => Some(d),
                    Err(err) => {
                        eprintln!(
                            "idle-maintenance enqueue error: invalid --timeout '{raw}': {err}"
                        );
                        return ExitCode::FAILURE;
                    }
                },
                None => None,
            };
            let ticket = QueueTicket {
                schema_version: IR_SCHEMA_VERSION,
                id: id.clone(),
                command: command.clone(),
                priority: *priority,
                created_at_secs: now_secs(),
                timeout: parsed_timeout,
                working_dir: working_dir.clone(),
                description: description.clone(),
            };
            let state_dir = cfg.resolve_state_dir(cli.state_dir.as_deref());
            match enqueue_ticket(&state_dir, &ticket) {
                Ok(path) => {
                    println!("{}", path.display());
                    ExitCode::SUCCESS
                }
                Err(err) => {
                    eprintln!("idle-maintenance enqueue error: {err}");
                    ExitCode::FAILURE
                }
            }
        }
    }
}
