mod control;
mod exec;

pub use crate::format::{
    DaemonStatusRead, HealthReport, HealthState, MIN_STATUS_STALE_MS, OutputFormat,
    classify_status_freshness, evaluate_health, format_domain_event, format_health,
    format_queued_notice, format_status, format_status_with_mode, status_stale_threshold_ms,
};
pub use control::{
    OverrideUpdateResponse, SubscribeOptions, read_status, read_status_with_tick,
    read_status_with_tick_at, run_subscribe, send_cancel_queued, send_clear_override,
    send_override_update, send_ping, send_reprioritize,
};
pub use exec::exit_code_from_i32;

use crate::core::{IdleAdmissionRequest, JobProvenance, PriorityClass, QosTier, SlotRole};
use crate::epoch::{
    ProcessAncestor, collect_ancestors, resolve_initiator_from_ancestors,
    resolve_task_epoch_from_ancestors,
};
use crate::paths::resolve_repo_root;
use crate::protocol::{ClientRequest, ServerMessage};
use crate::shim::{
    extract_tool_and_subcommand, merge_jobserver_flag, resolve_tool_args, resolve_tool_env,
};
use crate::telemetry::now_ms;
use exec::{SlotEnv, report_exit_status, spawn_and_forward_signals};
use std::collections::BTreeMap;
use std::env;
use std::io::{self, BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// Distinct exit code returned when `--class idle --try` is denied (sysexits `EX_TEMPFAIL`).
pub const EX_TEMPFAIL: i32 = 75;

/// Environment variable exported to gated child processes to prevent nested re-entrancy deadlocks.
pub const ENV_ACTIVE: &str = "FLOODGATE_ACTIVE";
/// Environment variable carrying the daemon-assigned slot ID into gated child processes.
pub const ENV_SLOT_ID: &str = "FLOODGATE_SLOT_ID";
/// Environment variable carrying the scheduling role (`primary`, `idle`, `reentrant`, `direct`) into gated children.
pub const ENV_ROLE: &str = "FLOODGATE_ROLE";
/// Environment variable selecting the default priority class (`interactive`, `normal`, `batch`, `idle`).
pub const ENV_CLASS: &str = "FLOODGATE_CLASS";
/// Environment variable carrying the task start epoch in milliseconds since Unix epoch.
pub const ENV_TASK_EPOCH: &str = "FLOODGATE_TASK_EPOCH";
/// Optional override for the `taskpolicy` binary path (primarily for testing).
pub const ENV_TASKPOLICY_BIN: &str = "FLOODGATE_TASKPOLICY_BIN";
/// Optional short label or session identifier attached to job provenance (`<= 128` bytes).
pub const ENV_LABEL: &str = "FLOODGATE_LABEL";

const MAX_LABEL_BYTES: usize = 128;

fn read_optional_label() -> Option<String> {
    let raw = env::var(ENV_LABEL).ok()?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let mut end = trimmed.len().min(MAX_LABEL_BYTES);
    while end > 0 && !trimmed.is_char_boundary(end) {
        end -= 1;
    }
    Some(trimmed[..end].to_string())
}

fn build_job_provenance(
    command: &[String],
    arg0: Option<&str>,
    ancestors: &[ProcessAncestor],
    stop_list: &[String],
) -> JobProvenance {
    let cwd_path = env::current_dir().ok();
    let repo_root = cwd_path
        .as_deref()
        .and_then(resolve_repo_root)
        .map(|p| p.to_string_lossy().into_owned());
    let cwd = cwd_path.map(|p| p.to_string_lossy().into_owned());
    let (tool, subcommand) = extract_tool_and_subcommand(command, arg0);
    let initiator = resolve_initiator_from_ancestors(ancestors, stop_list);
    let label = read_optional_label();

    JobProvenance {
        cwd,
        repo_root,
        tool,
        subcommand,
        initiator,
        label,
    }
}

/// Optional per-tool environment, argument, and jobserver overrides for gated shim executions.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ShimOverrides {
    pub env: BTreeMap<String, Option<String>>,
    pub args: Vec<String>,
    pub slots: usize,
    pub jobserver_fifo: Option<PathBuf>,
}

pub(super) fn is_permission_denied(err: &io::Error) -> bool {
    err.kind() == io::ErrorKind::PermissionDenied
        || matches!(err.raw_os_error(), Some(libc::EPERM) | Some(libc::EACCES))
}

/// Options for `floodgate run`.
#[derive(Debug, Clone)]
pub struct RunOptions {
    pub socket_path: std::path::PathBuf,
    pub command: Vec<String>,
    pub arg0: Option<String>,
    pub no_taskpolicy: bool,
    pub class: PriorityClass,
    pub task_epoch_ms: Option<u64>,
    pub ancestor_stop_list: Vec<String>,
    pub shim_overrides: Option<ShimOverrides>,
    pub try_only: bool,
    pub min_human_idle: Duration,
    pub require_ac: bool,
    pub headless_is_idle: bool,
    pub skip_exit_zero: bool,
    pub fast_lane_hint: bool,
}

/// Execute a command gated by the daemon's priority admission queue or single-flight idle gate.
/// Queued requests fall back gracefully to direct execution (under `taskpolicy -c utility` on
/// macOS) if the daemon is unavailable. Idle-class `--try` requests fail closed with `EX_TEMPFAIL`
/// (or `0` with `--skip-exit-zero`) whenever denied or when the daemon is unreachable.
pub fn run_gated_command(opts: &RunOptions) -> io::Result<i32> {
    if opts.command.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "no command specified",
        ));
    }

    if env::var_os(ENV_ACTIVE).is_some_and(|v| v == "1") {
        // Already inside a gated process tree: pass through immediately to prevent nested deadlocks.
        return spawn_and_forward_signals(
            &opts.command,
            opts.arg0.as_deref(),
            QosTier::Default,
            true,
            None,
            None,
        );
    }

    let command_summary = opts.command.join(" ");

    if opts.try_only {
        if opts.class != PriorityClass::Idle {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "--try is only supported with --class idle",
            ));
        }
        let skip_code = if opts.skip_exit_zero { 0 } else { EX_TEMPFAIL };
        let idle_req = IdleAdmissionRequest {
            min_human_idle_ms: opts.min_human_idle.as_millis().min(u64::MAX as u128) as u64,
            require_ac: opts.require_ac,
            headless_is_idle: opts.headless_is_idle,
        };
        let ancestors = collect_ancestors(std::process::id());
        let provenance = build_job_provenance(
            &opts.command,
            opts.arg0.as_deref(),
            &ancestors,
            &opts.ancestor_stop_list,
        );
        return match try_acquire_idle_slot(
            &opts.socket_path,
            &command_summary,
            &idle_req,
            provenance,
        ) {
            Ok(IdleAcquireOutcome::Granted(mut stream, slot_id, qos)) => {
                let status_code = spawn_and_forward_signals(
                    &opts.command,
                    opts.arg0.as_deref(),
                    qos,
                    opts.no_taskpolicy,
                    Some(SlotEnv {
                        slot_id: Some(slot_id),
                        role: "idle",
                        task_epoch_ms: None,
                        extra_env: Vec::new(),
                    }),
                    Some(&mut stream),
                )?;
                report_exit_status(&mut stream, status_code);
                drop(stream);
                Ok(status_code)
            }
            Ok(IdleAcquireOutcome::Denied(reason)) => {
                eprintln!("floodgate: idle admission denied: {reason}");
                Ok(skip_code)
            }
            Err(err) if is_permission_denied(&err) => {
                eprintln!(
                    "floodgate: idle admission denied (permission denied connecting to {}: {err}; configure runtime_dir or FLOODGATE_RUNTIME_DIR)",
                    opts.socket_path.display()
                );
                Ok(skip_code)
            }
            Err(err) => {
                eprintln!("floodgate: idle admission denied (daemon unavailable: {err})");
                Ok(skip_code)
            }
        };
    }

    let ancestors = collect_ancestors(std::process::id());
    let resolved_epoch_ms = resolve_task_epoch_from_ancestors(
        opts.task_epoch_ms,
        &ancestors,
        &opts.ancestor_stop_list,
        now_ms(),
    );
    let ancestor_pids: Vec<u32> = ancestors
        .iter()
        .skip(1)
        .map(|a| a.pid)
        .filter(|&pid| pid > 1)
        .collect();
    let provenance = build_job_provenance(
        &opts.command,
        opts.arg0.as_deref(),
        &ancestors,
        &opts.ancestor_stop_list,
    );

    let (
        mut held_stream,
        slot_id,
        spawn_qos,
        role_str,
        granted_fifo,
        granted_fifo_tokens,
        skip_taskpolicy,
    ) = match acquire_slot(
        &opts.socket_path,
        &command_summary,
        opts.class,
        resolved_epoch_ms,
        ancestor_pids,
        provenance,
        opts.fast_lane_hint,
    ) {
        Ok(AcquireOutcome::Granted(acquired)) => {
            let role_str = match acquired.role {
                SlotRole::Primary => "primary",
                SlotRole::FastLane => "fast_lane",
                SlotRole::Idle => "idle",
            };
            (
                Some(acquired.stream),
                Some(acquired.slot_id),
                acquired.qos,
                role_str,
                acquired.jobserver_fifo,
                acquired.fifo_tokens,
                opts.no_taskpolicy,
            )
        }
        Ok(AcquireOutcome::Reentrant { ancestor_slot_id }) => (
            None,
            Some(ancestor_slot_id),
            QosTier::Default,
            "reentrant",
            None,
            None,
            true,
        ),
        Ok(AcquireOutcome::Denied(reason)) => {
            eprintln!("floodgate: request canceled/denied: {reason}");
            return Ok(EX_TEMPFAIL);
        }
        Err(err) if is_permission_denied(&err) => {
            eprintln!(
                "floodgate: warning: permission denied connecting to {} ({err}); likely sandboxed — configure runtime_dir or FLOODGATE_RUNTIME_DIR, running directly",
                opts.socket_path.display()
            );
            (
                None,
                None,
                QosTier::Default,
                "direct",
                None,
                None,
                opts.no_taskpolicy,
            )
        }
        Err(err) => {
            eprintln!("floodgate: warning: daemon unavailable ({err}), running directly");
            (
                None,
                None,
                QosTier::Default,
                "direct",
                None,
                None,
                opts.no_taskpolicy,
            )
        }
    };

    let mut effective_command = opts.command.clone();
    let mut extra_env = Vec::new();
    if let Some(ref overrides) = opts.shim_overrides {
        let effective_slots = granted_fifo_tokens
            .map(|t| t.saturating_add(1))
            .unwrap_or(overrides.slots)
            .max(1);
        if role_str != "reentrant" {
            effective_command.extend(resolve_tool_args(&overrides.args, effective_slots));
            extra_env.extend(resolve_tool_env(&overrides.env, effective_slots));
        }
        if role_str != "direct" && role_str != "reentrant" {
            let effective_fifo = if overrides.jobserver_fifo.is_some() {
                granted_fifo.as_ref().or(overrides.jobserver_fifo.as_ref())
            } else {
                None
            };
            if let Some(fifo) = effective_fifo {
                if fifo.exists() {
                    for var in ["MAKEFLAGS", "CARGO_MAKEFLAGS"] {
                        if !extra_env.iter().any(|(k, _)| k == var) {
                            let merged = merge_jobserver_flag(env::var(var).ok().as_deref(), fifo);
                            extra_env.push((var.to_string(), Some(merged)));
                        }
                    }
                }
            }
        }
    }

    let status_code = spawn_and_forward_signals(
        &effective_command,
        opts.arg0.as_deref(),
        spawn_qos,
        skip_taskpolicy,
        Some(SlotEnv {
            slot_id,
            role: role_str,
            task_epoch_ms: Some(resolved_epoch_ms),
            extra_env,
        }),
        held_stream.as_mut(),
    )?;
    // Report child exit code before dropping the Unix socket so `slot.released` events can
    // distinguish fast failures from misclassified lightweight commands.
    if let Some(stream) = held_stream.as_mut() {
        report_exit_status(stream, status_code);
    }
    // Explicitly keep the Unix socket open until the child exits so SIGKILL releases immediately.
    drop(held_stream);
    Ok(status_code)
}

enum IdleAcquireOutcome {
    Granted(UnixStream, u64, QosTier),
    Denied(String),
}

fn try_acquire_idle_slot(
    socket_path: &Path,
    command_summary: &str,
    idle_req: &IdleAdmissionRequest,
    provenance: JobProvenance,
) -> io::Result<IdleAcquireOutcome> {
    let mut stream = UnixStream::connect(socket_path)?;
    let req = ClientRequest::TryAcquireIdle {
        pid: std::process::id(),
        command: command_summary.to_string(),
        min_human_idle_ms: idle_req.min_human_idle_ms,
        require_ac: idle_req.require_ac,
        headless_is_idle: idle_req.headless_is_idle,
        provenance,
    };
    let mut encoded =
        serde_json::to_string(&req).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    encoded.push('\n');
    stream.write_all(encoded.as_bytes())?;
    stream.flush()?;

    let mut reader = BufReader::new(stream.try_clone()?);
    let mut line = String::new();
    let n = reader.read_line(&mut line)?;
    if n == 0 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "daemon closed connection before replying",
        ));
    }

    let msg: ServerMessage = serde_json::from_str(line.trim())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

    match msg {
        ServerMessage::Granted { slot_id, qos, .. } => {
            Ok(IdleAcquireOutcome::Granted(stream, slot_id, qos))
        }
        ServerMessage::Denied { reason } => Ok(IdleAcquireOutcome::Denied(reason)),
        ServerMessage::Error { message } => Err(io::Error::other(message)),
        other => Err(io::Error::other(format!("unexpected response: {other:?}"))),
    }
}

struct AcquiredSlot {
    stream: UnixStream,
    slot_id: u64,
    role: SlotRole,
    qos: QosTier,
    jobserver_fifo: Option<PathBuf>,
    fifo_tokens: Option<usize>,
}

enum AcquireOutcome {
    Granted(AcquiredSlot),
    Reentrant { ancestor_slot_id: u64 },
    Denied(String),
}

fn acquire_slot(
    socket_path: &Path,
    command_summary: &str,
    priority_class: PriorityClass,
    task_epoch_ms: u64,
    ancestor_pids: Vec<u32>,
    provenance: JobProvenance,
    fast_lane_hint: bool,
) -> io::Result<AcquireOutcome> {
    let mut stream = UnixStream::connect(socket_path)?;
    let req = ClientRequest::Acquire {
        pid: std::process::id(),
        command: command_summary.to_string(),
        priority_class,
        task_epoch_ms: Some(task_epoch_ms),
        ancestor_pids,
        provenance,
        fast_lane_hint,
    };
    let mut encoded =
        serde_json::to_string(&req).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    encoded.push('\n');
    stream.write_all(encoded.as_bytes())?;
    stream.flush()?;

    let mut reader = BufReader::new(stream.try_clone()?);
    let mut line = String::new();
    let mut last_printed = String::new();

    loop {
        line.clear();
        let n = reader.read_line(&mut line)?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "daemon closed connection before granting slot",
            ));
        }

        let msg: ServerMessage = serde_json::from_str(line.trim())
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

        match msg {
            ServerMessage::Granted {
                slot_id,
                role,
                qos,
                jobserver_fifo,
                fifo_tokens,
                ..
            } => {
                return Ok(AcquireOutcome::Granted(AcquiredSlot {
                    stream,
                    slot_id,
                    role,
                    qos,
                    jobserver_fifo: jobserver_fifo.map(PathBuf::from),
                    fifo_tokens,
                }));
            }
            ServerMessage::Reentrant {
                ancestor_slot_id, ..
            } => {
                return Ok(AcquireOutcome::Reentrant { ancestor_slot_id });
            }
            ServerMessage::Queued {
                position,
                queue_len,
                priority_class,
                active_slots,
                slot_limit,
                reason,
                memory_pressure,
                thermal_state,
                holders,
                estimated_wait_ms,
                ..
            } => {
                let notice = format_queued_notice(
                    position,
                    queue_len,
                    priority_class,
                    active_slots,
                    slot_limit,
                    memory_pressure,
                    thermal_state,
                    &reason,
                    &holders,
                    estimated_wait_ms,
                );
                if notice != last_printed {
                    eprintln!("{notice}");
                    last_printed = notice;
                }
            }
            ServerMessage::Denied { reason } => {
                return Ok(AcquireOutcome::Denied(reason));
            }
            ServerMessage::Error { message } => {
                return Err(io::Error::other(message));
            }
            ServerMessage::OverridesUpdated { .. }
            | ServerMessage::QueueUpdated { .. }
            | ServerMessage::Subscribed { .. }
            | ServerMessage::Event { .. }
            | ServerMessage::Lagged { .. }
            | ServerMessage::Pong { .. } => {}
        }
    }
}
