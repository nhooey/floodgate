mod cli;

use clap::Parser;
use cli::{Cli, Commands, ConfigCommands, QueueCommands, sample::run_sample};
use floodgate::client::{
    OutputFormat, RunOptions, SubscribeOptions, evaluate_health, exit_code_from_i32, format_health,
    format_status_with_mode, read_status_with_tick, run_gated_command, run_subscribe,
    send_cancel_queued, send_clear_override, send_override_update, send_ping, send_reprioritize,
};
use floodgate::config::{Config, DEFAULTS_YAML};
use floodgate::core::PriorityClass;
use floodgate::daemon::{DaemonConfig, run_daemon_foreground_with_factory};
use floodgate::paths::GatePaths;
use floodgate::shim::{
    ShimInvocationOptions, detect_multicall_invocation, run_shim, run_shim_dry_run,
};
use floodgate::telemetry::{NativeTelemetry, now_ms};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

fn output_format_from_flags(json: bool, markdown: bool) -> OutputFormat {
    if json {
        OutputFormat::Json
    } else if markdown {
        OutputFormat::Markdown
    } else {
        OutputFormat::Text
    }
}

fn main() -> ExitCode {
    if let Some((tool, args)) = detect_multicall_invocation(std::env::args_os()) {
        return run_shim(&tool, &args, ShimInvocationOptions::default());
    }

    let cli = Cli::parse();

    match cli.command {
        Commands::Daemon {
            heavy_slots,
            interactive_reserve,
            tick_ms,
        } => {
            let mut file_cfg = match Config::load(cli.config.as_deref()) {
                Ok(cfg) => cfg,
                Err(err) => {
                    eprintln!("floodgate config error: {err}");
                    return ExitCode::FAILURE;
                }
            };
            file_cfg.apply_cli_overrides(heavy_slots, interactive_reserve, tick_ms);
            if let Err(err) = file_cfg.validate() {
                eprintln!("floodgate config error: {err}");
                return ExitCode::FAILURE;
            }

            let paths = GatePaths::resolve_with_runtime_dir(
                file_cfg.runtime_dir.clone(),
                cli.socket,
                cli.status_file,
                cli.jobserver_fifo,
            );
            let build_process_names = file_cfg.build_process_names.clone();
            let tick_interval = file_cfg.sampling.tick.max(Duration::from_millis(100));
            let config = DaemonConfig {
                paths,
                policy: file_cfg.into_policy(),
                tick_interval,
                leak_grace: Duration::from_secs(3),
            };
            match run_daemon_foreground_with_factory(config, move |on_pressure_change| {
                Arc::new(
                    NativeTelemetry::new(Some(on_pressure_change))
                        .with_build_process_names(build_process_names.clone()),
                )
            }) {
                Ok(()) => ExitCode::SUCCESS,
                Err(err) => {
                    eprintln!("floodgate daemon error: {err}");
                    ExitCode::FAILURE
                }
            }
        }
        Commands::Run {
            class,
            task_epoch,
            try_only,
            min_human_idle,
            require_ac,
            headless_is_idle,
            skip_exit_zero,
            no_taskpolicy,
            command,
        } => {
            let loaded_cfg = Config::load(cli.config.as_deref()).unwrap_or_default();
            let paths = GatePaths::resolve_with_runtime_dir(
                loaded_cfg.runtime_dir.clone(),
                cli.socket,
                cli.status_file,
                cli.jobserver_fifo,
            );
            let class: PriorityClass = class.into();
            if (class != PriorityClass::Idle || !try_only)
                && (min_human_idle.is_some() || require_ac || skip_exit_zero)
            {
                eprintln!(
                    "floodgate run error: --min-human-idle, --require-ac, and --skip-exit-zero require --class idle --try"
                );
                return ExitCode::FAILURE;
            }
            let min_human_idle = match min_human_idle {
                Some(raw) => match humantime::parse_duration(&raw) {
                    Ok(dur) => dur,
                    Err(err) => {
                        eprintln!("floodgate run error: invalid --min-human-idle '{raw}': {err}");
                        return ExitCode::FAILURE;
                    }
                },
                None => Duration::ZERO,
            };
            let opts = RunOptions {
                socket_path: paths.socket_path,
                command,
                arg0: None,
                no_taskpolicy,
                class,
                task_epoch_ms: task_epoch,
                ancestor_stop_list: loaded_cfg.priority.effective_ancestor_stop_list(),
                shim_overrides: None,
                try_only,
                min_human_idle,
                require_ac,
                headless_is_idle,
                skip_exit_zero,
                fast_lane_hint: false,
            };
            match run_gated_command(&opts) {
                Ok(code) => exit_code_from_i32(code),
                Err(err) => {
                    eprintln!("floodgate run error: {err}");
                    ExitCode::FAILURE
                }
            }
        }
        Commands::Status { json, markdown } => {
            let loaded_cfg = Config::load(cli.config.as_deref()).ok();
            let sampling_tick = loaded_cfg
                .as_ref()
                .map_or(Duration::from_secs(1), |c| c.sampling.tick);
            let config_runtime_dir = loaded_cfg.and_then(|c| c.runtime_dir);
            let paths = GatePaths::resolve_with_runtime_dir(
                config_runtime_dir,
                cli.socket,
                cli.status_file,
                cli.jobserver_fifo,
            );
            let read = read_status_with_tick(&paths, sampling_tick);
            let mode = output_format_from_flags(json, markdown);
            match format_status_with_mode(&read, mode) {
                Ok(text) => {
                    println!("{text}");
                    ExitCode::SUCCESS
                }
                Err(err) => {
                    eprintln!("floodgate status error: {err}");
                    ExitCode::FAILURE
                }
            }
        }
        Commands::Health { json, markdown } => {
            let loaded_cfg = Config::load(cli.config.as_deref()).ok();
            let sampling_tick = loaded_cfg
                .as_ref()
                .map_or(Duration::from_secs(1), |c| c.sampling.tick);
            let starvation_ms = loaded_cfg.as_ref().map_or(10 * 60 * 1000, |c| {
                u64::try_from(c.starvation.max_wait.as_millis()).unwrap_or(u64::MAX)
            });
            let config_runtime_dir = loaded_cfg.and_then(|c| c.runtime_dir);
            let paths = GatePaths::resolve_with_runtime_dir(
                config_runtime_dir,
                cli.socket,
                cli.status_file,
                cli.jobserver_fifo,
            );
            let ping_res = send_ping(&paths.socket_path).map_err(|e| e.to_string());
            let read = read_status_with_tick(&paths, sampling_tick);
            let report = evaluate_health(&read, ping_res, starvation_ms, now_ms());
            let mode = output_format_from_flags(json, markdown);
            match format_health(&report, mode) {
                Ok(text) => {
                    println!("{text}");
                    ExitCode::from(report.exit_code)
                }
                Err(err) => {
                    eprintln!("floodgate health error: {err}");
                    ExitCode::from(2)
                }
            }
        }
        Commands::Cap {
            heavy_slots,
            jobserver_tokens,
            ttl,
            reason,
            actor,
            reset,
        } => {
            let config_runtime_dir = Config::load(cli.config.as_deref())
                .ok()
                .and_then(|c| c.runtime_dir);
            let paths = GatePaths::resolve_with_runtime_dir(
                config_runtime_dir,
                cli.socket,
                cli.status_file,
                cli.jobserver_fifo,
            );
            let res = if reset {
                send_clear_override(&paths.socket_path, true, Vec::new(), actor, reason)
            } else {
                let ttl_ms = match ttl {
                    Some(raw) => match humantime::parse_duration(&raw) {
                        Ok(dur) if !dur.is_zero() => {
                            Some(dur.as_millis().min(u64::MAX as u128) as u64)
                        }
                        Ok(_) => {
                            eprintln!("floodgate cap error: --ttl must be greater than 0");
                            return ExitCode::FAILURE;
                        }
                        Err(err) => {
                            eprintln!("floodgate cap error: invalid --ttl '{raw}': {err}");
                            return ExitCode::FAILURE;
                        }
                    },
                    None => None,
                };
                send_override_update(
                    &paths.socket_path,
                    heavy_slots,
                    jobserver_tokens,
                    Vec::new(),
                    ttl_ms,
                    actor,
                    reason,
                )
            };
            match res {
                Ok(resp) => {
                    println!(
                        "floodgate: updated caps (heavy_slots={}, jobserver_tokens={})",
                        resp.heavy_slot_limit, resp.jobserver_token_target
                    );
                    ExitCode::SUCCESS
                }
                Err(err) => {
                    eprintln!("floodgate cap error: {err}");
                    ExitCode::FAILURE
                }
            }
        }
        Commands::Pause {
            class,
            ttl,
            reason,
            actor,
        } => {
            if reason.trim().is_empty() {
                eprintln!("floodgate pause error: --reason must not be empty");
                return ExitCode::FAILURE;
            }
            let ttl_ms = match humantime::parse_duration(&ttl) {
                Ok(dur) if !dur.is_zero() => dur.as_millis().min(u64::MAX as u128) as u64,
                Ok(_) => {
                    eprintln!("floodgate pause error: --ttl must be greater than 0");
                    return ExitCode::FAILURE;
                }
                Err(err) => {
                    eprintln!("floodgate pause error: invalid --ttl '{ttl}': {err}");
                    return ExitCode::FAILURE;
                }
            };
            let config_runtime_dir = Config::load(cli.config.as_deref())
                .ok()
                .and_then(|c| c.runtime_dir);
            let paths = GatePaths::resolve_with_runtime_dir(
                config_runtime_dir,
                cli.socket,
                cli.status_file,
                cli.jobserver_fifo,
            );
            let target_class: PriorityClass = class.into();
            match send_override_update(
                &paths.socket_path,
                None,
                None,
                vec![target_class],
                Some(ttl_ms),
                actor,
                reason,
            ) {
                Ok(_) => {
                    println!("floodgate: paused class {target_class} (ttl={ttl})");
                    ExitCode::SUCCESS
                }
                Err(err) => {
                    eprintln!("floodgate pause error: {err}");
                    ExitCode::FAILURE
                }
            }
        }
        Commands::Resume {
            class,
            reason,
            actor,
        } => {
            let config_runtime_dir = Config::load(cli.config.as_deref())
                .ok()
                .and_then(|c| c.runtime_dir);
            let paths = GatePaths::resolve_with_runtime_dir(
                config_runtime_dir,
                cli.socket,
                cli.status_file,
                cli.jobserver_fifo,
            );
            let target_class: PriorityClass = class.into();
            match send_clear_override(&paths.socket_path, false, vec![target_class], actor, reason)
            {
                Ok(_) => {
                    println!("floodgate: resumed class {target_class}");
                    ExitCode::SUCCESS
                }
                Err(err) => {
                    eprintln!("floodgate resume error: {err}");
                    ExitCode::FAILURE
                }
            }
        }
        Commands::Queue { action } => {
            let config_runtime_dir = Config::load(cli.config.as_deref())
                .ok()
                .and_then(|c| c.runtime_dir);
            let paths = GatePaths::resolve_with_runtime_dir(
                config_runtime_dir,
                cli.socket,
                cli.status_file,
                cli.jobserver_fifo,
            );
            match action {
                QueueCommands::Reprioritize {
                    request_id,
                    class,
                    reason,
                    actor,
                } => {
                    if reason.trim().is_empty() {
                        eprintln!("floodgate queue reprioritize error: --reason must not be empty");
                        return ExitCode::FAILURE;
                    }
                    match send_reprioritize(
                        &paths.socket_path,
                        request_id,
                        class.into(),
                        actor,
                        reason,
                    ) {
                        Ok(detail) => {
                            println!("floodgate: reprioritized ({detail})");
                            ExitCode::SUCCESS
                        }
                        Err(err) => {
                            eprintln!("floodgate queue reprioritize error: {err}");
                            ExitCode::FAILURE
                        }
                    }
                }
                QueueCommands::Cancel {
                    request_id,
                    reason,
                    actor,
                } => {
                    if reason.trim().is_empty() {
                        eprintln!("floodgate queue cancel error: --reason must not be empty");
                        return ExitCode::FAILURE;
                    }
                    match send_cancel_queued(&paths.socket_path, request_id, actor, reason) {
                        Ok(detail) => {
                            println!("floodgate: {detail}");
                            ExitCode::SUCCESS
                        }
                        Err(err) => {
                            eprintln!("floodgate queue cancel error: {err}");
                            ExitCode::FAILURE
                        }
                    }
                }
            }
        }
        Commands::Config { action } => match action {
            ConfigCommands::Show { defaults: true } => {
                print!("{DEFAULTS_YAML}");
                ExitCode::SUCCESS
            }
            ConfigCommands::Show { defaults: false } => {
                match Config::load_loaded(cli.config.as_deref())
                    .and_then(|loaded| loaded.render_annotated_yaml().map_err(Into::into))
                {
                    Ok(yaml) => {
                        print!("{yaml}");
                        ExitCode::SUCCESS
                    }
                    Err(err) => {
                        eprintln!("floodgate config error: {err}");
                        ExitCode::FAILURE
                    }
                }
            }
            ConfigCommands::Check => match Config::load(cli.config.as_deref()) {
                Ok(_) => {
                    println!("config ok");
                    ExitCode::SUCCESS
                }
                Err(err) => {
                    eprintln!("floodgate config check failed: {err}");
                    ExitCode::FAILURE
                }
            },
        },
        Commands::Shim {
            tool,
            dry_run,
            json,
            args,
        } => {
            if dry_run {
                run_shim_dry_run(&tool, &args, cli.config.as_deref(), json)
            } else {
                run_shim(
                    &tool,
                    &args,
                    ShimInvocationOptions {
                        config_path: cli.config.as_deref(),
                        socket: cli.socket,
                        status_file: cli.status_file,
                        jobserver_fifo: cli.jobserver_fifo,
                    },
                )
            }
        }
        Commands::Subscribe {
            where_expr,
            since_seq,
            once,
            max_events,
            cooldown,
            jsonl,
        } => {
            let config_runtime_dir = Config::load(cli.config.as_deref())
                .ok()
                .and_then(|c| c.runtime_dir);
            let paths = GatePaths::resolve_with_runtime_dir(
                config_runtime_dir,
                cli.socket,
                cli.status_file,
                cli.jobserver_fifo,
            );
            let cooldown_ms = match cooldown {
                Some(raw) => match humantime::parse_duration(&raw) {
                    Ok(dur) => dur.as_millis().min(u64::MAX as u128) as u64,
                    Err(err) => {
                        eprintln!("floodgate subscribe error: invalid --cooldown '{raw}': {err}");
                        return ExitCode::FAILURE;
                    }
                },
                None => 0,
            };
            let opts = SubscribeOptions {
                socket_path: paths.socket_path,
                where_expr,
                since_seq,
                once,
                max_events,
                cooldown_ms,
                jsonl,
            };
            match run_subscribe(&opts) {
                Ok(()) => ExitCode::SUCCESS,
                Err(err) => {
                    eprintln!("floodgate subscribe error: {err}");
                    ExitCode::FAILURE
                }
            }
        }
        Commands::Sample {
            interval,
            duration,
            jsonl,
        } => {
            let file_cfg = match Config::load(cli.config.as_deref()) {
                Ok(cfg) => cfg,
                Err(err) => {
                    eprintln!("floodgate config error: {err}");
                    return ExitCode::FAILURE;
                }
            };
            match run_sample(&file_cfg, &interval, &duration, jsonl) {
                Ok(()) => ExitCode::SUCCESS,
                Err(err) => {
                    eprintln!("floodgate sample error: {err}");
                    ExitCode::FAILURE
                }
            }
        }
    }
}
