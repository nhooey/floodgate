use crate::config::{RoleArgsConfig, RoleEnvConfig};
use crate::core::{
    GateDomainEvent, GateEventPayload, HolderStallState, HolderSummary, IdleAdmissionRequest,
    JobProvenance, MemoryPressure, PolicyOverrideSet, PriorityClass, QosTier, SlotRole,
    ThermalState, WorkerVisibility,
};
use crate::epoch::{
    ProcessAncestor, collect_ancestors, resolve_initiator_from_ancestors,
    resolve_task_epoch_from_ancestors,
};
use crate::idle::HumanIdleReading;
use crate::paths::{GatePaths, resolve_repo_root};
use crate::protocol::{ClientRequest, ServerMessage, StatusSnapshot};
use crate::shim::{
    extract_tool_and_subcommand, merge_jobserver_flag, resolve_role_args, resolve_role_env,
};
use crate::telemetry::now_ms;
use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;
use std::env;
use std::fs;
use std::io::{self, BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

/// Distinct exit code returned when `--class idle --try` is denied (sysexits `EX_TEMPFAIL`).
pub const EX_TEMPFAIL: i32 = 75;

/// Environment variable exported to gated child processes to prevent nested re-entrancy deadlocks.
pub const ENV_ACTIVE: &str = "FLOODGATE_ACTIVE";
/// Environment variable carrying the daemon-assigned slot ID into gated child processes.
pub const ENV_SLOT_ID: &str = "FLOODGATE_SLOT_ID";
/// Environment variable carrying the scheduling role (`primary`, `backfill`, `idle`, `reentrant`, `direct`) into gated children.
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

/// Exit code returned by macOS `/usr/sbin/taskpolicy -b` when `setpriority()` fails with `EPERM`
/// inside `sandbox-exec` (sysexits `EX_SOFTWARE`).
const TASKPOLICY_EPERM_EXIT_CODE: i32 = 70;

struct SlotEnv<'a> {
    slot_id: Option<u64>,
    role: &'a str,
    task_epoch_ms: Option<u64>,
    extra_env: Vec<(String, Option<String>)>,
}

/// Optional per-role environment, argument, and jobserver overrides for gated shim executions.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RoleOverrides {
    pub env_by_role: RoleEnvConfig,
    pub args_by_role: RoleArgsConfig,
    pub slots: usize,
    pub jobserver_fifo: Option<PathBuf>,
}

fn is_permission_denied(err: &io::Error) -> bool {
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
    pub allow_backfill: bool,
    pub role_overrides: Option<RoleOverrides>,
    pub try_only: bool,
    pub min_human_idle: Duration,
    pub require_ac: bool,
    pub headless_is_idle: bool,
    pub skip_exit_zero: bool,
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
        opts.allow_backfill,
        ancestor_pids,
        provenance,
    ) {
        Ok(AcquireOutcome::Granted(acquired)) => {
            let role_str = match acquired.role {
                SlotRole::Primary => "primary",
                SlotRole::Backfill => "backfill",
                SlotRole::Idle => "idle",
            };
            // When the daemon enforces Background QoS live via PRIO_DARWIN_BG on backfill slots,
            // spawn unclamped (Default) so sandbox-exec does not EPERM on `taskpolicy -b` and so
            // live promotion (`clear_background_qos`) restores full P-core scheduling rather than
            // remaining permanently clamped by `taskpolicy -c utility`.
            let spawn_qos =
                if acquired.role == SlotRole::Backfill && acquired.qos == QosTier::Background {
                    QosTier::Default
                } else {
                    acquired.qos
                };
            (
                Some(acquired.stream),
                Some(acquired.slot_id),
                spawn_qos,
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
    if let Some(ref overrides) = opts.role_overrides {
        let effective_slots = granted_fifo_tokens
            .map(|t| t.saturating_add(1))
            .unwrap_or(overrides.slots)
            .max(1);
        let extra_args = resolve_role_args(&overrides.args_by_role, role_str, effective_slots);
        effective_command.extend(extra_args);
        extra_env.extend(resolve_role_env(
            &overrides.env_by_role,
            role_str,
            effective_slots,
        ));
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
    allow_backfill: bool,
    ancestor_pids: Vec<u32>,
    provenance: JobProvenance,
) -> io::Result<AcquireOutcome> {
    let mut stream = UnixStream::connect(socket_path)?;
    let req = ClientRequest::Acquire {
        pid: std::process::id(),
        command: command_summary.to_string(),
        priority_class,
        task_epoch_ms: Some(task_epoch_ms),
        allow_backfill,
        ancestor_pids,
        provenance,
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
            ServerMessage::CapUpdated { .. }
            | ServerMessage::OverridesUpdated { .. }
            | ServerMessage::QueueUpdated { .. }
            | ServerMessage::Subscribed { .. }
            | ServerMessage::Event { .. }
            | ServerMessage::Lagged { .. }
            | ServerMessage::Pong { .. } => {}
        }
    }
}

fn probe_taskpolicy(bin: &Path, args: &[&str]) -> bool {
    let probe_cmd = if Path::new("/usr/bin/true").exists() {
        "/usr/bin/true"
    } else {
        "true"
    };
    match Command::new(bin)
        .args(args)
        .arg(probe_cmd)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
    {
        Ok(status) => status.success(),
        Err(_) => false,
    }
}

fn resolve_taskpolicy_invocation(bin: &Path, qos: QosTier) -> Option<Vec<&'static str>> {
    match qos {
        QosTier::Default => None,
        QosTier::Utility => {
            if probe_taskpolicy(bin, &["-c", "utility"]) {
                Some(vec!["-c", "utility"])
            } else {
                eprintln!(
                    "floodgate: warning: taskpolicy -c utility unavailable (likely sandboxed); executing command directly"
                );
                None
            }
        }
        QosTier::Background => {
            if probe_taskpolicy(bin, &["-b"]) {
                Some(vec!["-b"])
            } else if probe_taskpolicy(bin, &["-c", "utility"]) {
                eprintln!(
                    "floodgate: warning: taskpolicy -b denied (exit {TASKPOLICY_EPERM_EXIT_CODE} / EPERM, likely sandboxed); falling back to taskpolicy -c utility"
                );
                Some(vec!["-c", "utility"])
            } else {
                eprintln!(
                    "floodgate: warning: taskpolicy -b and -c utility unavailable (likely sandboxed); executing command directly"
                );
                None
            }
        }
    }
}

fn apply_slot_env(cmd: &mut Command, slot_env: Option<&SlotEnv<'_>>) {
    if let Some(env_meta) = slot_env {
        cmd.env(ENV_ACTIVE, "1");
        cmd.env(ENV_ROLE, env_meta.role);
        if let Some(slot_id) = env_meta.slot_id {
            cmd.env(ENV_SLOT_ID, slot_id.to_string());
        }
        if let Some(epoch_ms) = env_meta.task_epoch_ms {
            cmd.env(ENV_TASK_EPOCH, epoch_ms.to_string());
        }
        for (key, value) in &env_meta.extra_env {
            match value {
                Some(val) => {
                    cmd.env(key, val);
                }
                None => {
                    cmd.env_remove(key);
                }
            }
        }
    }
}

fn send_best_effort_request(stream: &mut UnixStream, req: &ClientRequest) {
    if let Ok(mut encoded) = serde_json::to_string(req) {
        encoded.push('\n');
        let _ = stream.write_all(encoded.as_bytes());
        let _ = stream.flush();
    }
}

fn report_child_pid(stream: &mut UnixStream, pid: u32) {
    send_best_effort_request(stream, &ClientRequest::ReportChildPid { pid });
}

fn report_exit_status(stream: &mut UnixStream, exit_code: i32) {
    send_best_effort_request(stream, &ClientRequest::ReportExitStatus { exit_code });
}

fn spawn_and_forward_signals(
    command: &[String],
    arg0: Option<&str>,
    qos: QosTier,
    no_taskpolicy: bool,
    slot_env: Option<SlotEnv<'_>>,
    held_stream: Option<&mut UnixStream>,
) -> io::Result<i32> {
    let custom_taskpolicy = env::var_os(ENV_TASKPOLICY_BIN)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from);
    let use_taskpolicy = (cfg!(target_os = "macos") || custom_taskpolicy.is_some())
        && !no_taskpolicy
        && env::var_os("FLOODGATE_NO_TASKPOLICY").is_none_or(|v| v != "1");

    let taskpolicy_bin = custom_taskpolicy.unwrap_or_else(|| PathBuf::from("/usr/sbin/taskpolicy"));
    let taskpolicy_args = if use_taskpolicy {
        resolve_taskpolicy_invocation(&taskpolicy_bin, qos)
    } else {
        None
    };

    let build_direct = || {
        let mut c = Command::new(&command[0]);
        if let Some(name) = arg0 {
            c.arg0(name);
        }
        c.args(&command[1..]);
        c
    };

    let mut cmd = if let Some(ref tp_args) = taskpolicy_args {
        let mut c = Command::new(&taskpolicy_bin);
        c.args(tp_args);
        c.arg(&command[0]);
        c.args(&command[1..]);
        c
    } else {
        build_direct()
    };

    apply_slot_env(&mut cmd, slot_env.as_ref());

    cmd.stdin(Stdio::inherit())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit());

    let mut child = match cmd.spawn() {
        Ok(child) => child,
        Err(err)
            if taskpolicy_args.is_some()
                && (is_permission_denied(&err) || err.kind() == io::ErrorKind::NotFound) =>
        {
            eprintln!(
                "floodgate: warning: failed to launch taskpolicy ({err}); executing command directly"
            );
            let mut fallback = build_direct();
            apply_slot_env(&mut fallback, slot_env.as_ref());
            fallback
                .stdin(Stdio::inherit())
                .stdout(Stdio::inherit())
                .stderr(Stdio::inherit())
                .spawn()?
        }
        Err(err) => return Err(err),
    };
    let raw_child_pid = child.id();
    if let Some(stream) = held_stream {
        report_child_pid(stream, raw_child_pid);
    }
    let child_pid = Pid::from_raw(raw_child_pid as i32);

    let got_int = Arc::new(AtomicBool::new(false));
    let got_term = Arc::new(AtomicBool::new(false));
    let _ = signal_hook::flag::register(signal_hook::consts::SIGINT, got_int.clone());
    let _ = signal_hook::flag::register(signal_hook::consts::SIGTERM, got_term.clone());

    loop {
        if got_int.swap(false, Ordering::SeqCst) {
            let _ = kill(child_pid, Signal::SIGINT);
        }
        if got_term.swap(false, Ordering::SeqCst) {
            let _ = kill(child_pid, Signal::SIGTERM);
        }

        if let Some(status) = child.try_wait()? {
            return Ok(status_to_exit_code(status));
        }
        thread::sleep(Duration::from_millis(10));
    }
}

fn status_to_exit_code(status: std::process::ExitStatus) -> i32 {
    if let Some(code) = status.code() {
        code
    } else if let Some(sig) = status.signal() {
        128 + sig
    } else {
        1
    }
}

pub fn exit_code_from_i32(code: i32) -> ExitCode {
    ExitCode::from(code.clamp(0, 255) as u8)
}

/// Options for `floodgate subscribe`.
#[derive(Debug, Clone)]
pub struct SubscribeOptions {
    pub socket_path: PathBuf,
    pub where_expr: Option<String>,
    pub since_seq: Option<u64>,
    pub once: bool,
    pub max_events: Option<usize>,
    pub cooldown_ms: u64,
    pub jsonl: bool,
}

/// Connect synchronously to the daemon event stream, validate the subscription, and stream
/// matching events to stdout until `--once`/`--max-events`, EOF, `BrokenPipe`, or `SIGINT`/`SIGTERM`.
pub fn run_subscribe(opts: &SubscribeOptions) -> io::Result<()> {
    let mut stream = UnixStream::connect(&opts.socket_path)?;
    let req = ClientRequest::Subscribe {
        where_expr: opts.where_expr.clone(),
        since_seq: opts.since_seq,
        cooldown_ms: opts.cooldown_ms,
    };
    let mut encoded =
        serde_json::to_string(&req).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    encoded.push('\n');
    stream.write_all(encoded.as_bytes())?;
    stream.flush()?;

    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    let n = reader.read_line(&mut line)?;
    if n == 0 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "daemon closed connection before acknowledging subscription",
        ));
    }

    let ack: ServerMessage = serde_json::from_str(line.trim())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    match ack {
        ServerMessage::Subscribed { .. } => {}
        ServerMessage::Error { message } => {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, message));
        }
        other => {
            return Err(io::Error::other(format!(
                "unexpected subscribe response: {other:?}"
            )));
        }
    }

    let effective_limit = match (opts.once, opts.max_events) {
        (true, Some(n)) => Some(n.min(1)),
        (true, None) => Some(1),
        (false, limit) => limit,
    };
    if effective_limit == Some(0) {
        return Ok(());
    }

    let shutdown = Arc::new(AtomicBool::new(false));
    let _ = signal_hook::flag::register(signal_hook::consts::SIGINT, shutdown.clone());
    let _ = signal_hook::flag::register(signal_hook::consts::SIGTERM, shutdown.clone());
    let _ = reader
        .get_ref()
        .set_read_timeout(Some(Duration::from_millis(200)));

    let mut stdout = io::stdout().lock();
    let mut delivered: usize = 0;

    while !shutdown.load(Ordering::SeqCst) {
        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) => break,
            Ok(_) => {
                let msg: ServerMessage = serde_json::from_str(line.trim())
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                match msg {
                    ServerMessage::Event { event } => {
                        let rendered = if opts.jsonl {
                            serde_json::to_string(&event)
                                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?
                        } else {
                            format_domain_event(&event)
                        };
                        if let Err(err) = writeln!(stdout, "{rendered}") {
                            if err.kind() == io::ErrorKind::BrokenPipe {
                                break;
                            }
                            return Err(err);
                        }
                        if let Err(err) = stdout.flush() {
                            if err.kind() == io::ErrorKind::BrokenPipe {
                                break;
                            }
                            return Err(err);
                        }
                        delivered += 1;
                        if effective_limit.is_some_and(|limit| delivered >= limit) {
                            break;
                        }
                    }
                    ServerMessage::Lagged { dropped } => {
                        eprintln!(
                            "floodgate: warning: subscriber lagged (dropped {dropped} event(s))"
                        );
                    }
                    ServerMessage::Error { message } => {
                        return Err(io::Error::other(message));
                    }
                    _ => {}
                }
            }
            Err(err)
                if matches!(
                    err.kind(),
                    io::ErrorKind::WouldBlock
                        | io::ErrorKind::TimedOut
                        | io::ErrorKind::Interrupted
                ) =>
            {
                continue;
            }
            Err(err) => return Err(err),
        }
    }

    Ok(())
}

/// Format a single [`GateDomainEvent`] into a compact human-readable line.
pub fn format_domain_event(event: &GateDomainEvent) -> String {
    let detail = match &event.payload {
        GateEventPayload::PressureChanged {
            from,
            to,
            swapin_mib_per_s,
            swapout_mib_per_s,
            ..
        } => format!(
            "{from} -> {to} (swap_in={swapin_mib_per_s:.1} MiB/s, swap_out={swapout_mib_per_s:.1} MiB/s)"
        ),
        GateEventPayload::SlotGranted {
            slot_id,
            pid,
            role,
            priority_class,
            command,
            wait_ms,
            ..
        } => format!(
            "slot={slot_id} pid={pid} [{role}/{priority_class}] wait={wait_ms}ms: {}",
            truncate_command(command, 64)
        ),
        GateEventPayload::SlotReleased {
            slot_id,
            pid,
            role,
            priority_class,
            command,
            wait_ms,
            duration_ms,
            exit_code,
            ..
        } => {
            let exit_suffix = exit_code.map_or_else(String::new, |code| format!(" exit={code}"));
            format!(
                "slot={slot_id} pid={pid} [{role}/{priority_class}] wait={wait_ms}ms dur={duration_ms}ms{exit_suffix}: {}",
                truncate_command(command, 64)
            )
        }
        GateEventPayload::SlotReentrant {
            pid,
            ancestor_slot_id,
            ancestor_pid,
            command,
            ..
        } => format!(
            "pid={pid} ancestor_slot={ancestor_slot_id} ancestor_pid={ancestor_pid}: {}",
            truncate_command(command, 64)
        ),
        GateEventPayload::HolderStalled {
            slot_id,
            pid,
            elapsed_ms,
            idle_for_ms,
            same_repo_waiters,
            command,
            ..
        } => format!(
            "slot={slot_id} pid={pid} elapsed={elapsed_ms}ms idle={idle_for_ms}ms same_repo_waiters={same_repo_waiters}: {}",
            truncate_command(command, 64)
        ),
        GateEventPayload::QueueWaitExceeded {
            request_id,
            pid,
            priority_class,
            wait_ms,
            position,
            queue_len,
            command,
            ..
        } => format!(
            "req={request_id} pid={pid} [{priority_class}] pos={position}/{queue_len} wait={wait_ms}ms: {}",
            truncate_command(command, 64)
        ),
        GateEventPayload::QueueDepthCrossed {
            depth,
            threshold,
            active_slots,
            slot_limit,
            ..
        } => format!("depth={depth} (threshold={threshold}, active={active_slots}/{slot_limit})"),
        GateEventPayload::JobserverLeaksRecovered {
            recovered_tokens,
            in_use,
            target,
        } => format!("recovered={recovered_tokens} in_use={in_use} target={target}"),
        GateEventPayload::SupervisorChanged {
            action,
            actor,
            reason,
            detail,
        } => {
            if reason.is_empty() {
                format!("{action} by {actor} ({detail})")
            } else {
                format!("{action} by {actor} ({detail}; reason: {reason})")
            }
        }
    };
    format!("[#{}] {} {detail}", event.seq, event.kind())
}

/// Summary returned after updating or clearing supervisor overrides.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OverrideUpdateResponse {
    pub heavy_slot_limit: usize,
    pub primary_slot_limit: usize,
    pub backfill_slot_limit: usize,
    pub jobserver_token_target: usize,
    pub overrides: PolicyOverrideSet,
}

fn send_control_request(socket_path: &Path, req: &ClientRequest) -> io::Result<ServerMessage> {
    let mut stream = UnixStream::connect(socket_path)?;
    let mut encoded =
        serde_json::to_string(req).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    encoded.push('\n');
    stream.write_all(encoded.as_bytes())?;
    stream.flush()?;

    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    let n = reader.read_line(&mut line)?;
    if n == 0 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "daemon closed connection before replying",
        ));
    }
    serde_json::from_str(line.trim()).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

/// Send a TTL-leased override update (`cap --ttl` or `pause <class> --ttl`).
#[allow(clippy::too_many_arguments)]
pub fn send_override_update(
    socket_path: &Path,
    heavy_slots: Option<usize>,
    primary_slots: Option<usize>,
    backfill_slots: Option<usize>,
    jobserver_tokens: Option<usize>,
    pause_classes: Vec<PriorityClass>,
    ttl_ms: Option<u64>,
    actor: String,
    reason: String,
) -> io::Result<OverrideUpdateResponse> {
    let req = ClientRequest::SetOverride {
        heavy_slots,
        primary_slots,
        backfill_slots,
        jobserver_tokens,
        pause_classes,
        ttl_ms,
        actor,
        reason,
    };
    match send_control_request(socket_path, &req)? {
        ServerMessage::OverridesUpdated {
            heavy_slot_limit,
            primary_slot_limit,
            backfill_slot_limit,
            jobserver_token_target,
            overrides,
        } => Ok(OverrideUpdateResponse {
            heavy_slot_limit,
            primary_slot_limit,
            backfill_slot_limit,
            jobserver_token_target,
            overrides: *overrides,
        }),
        ServerMessage::Error { message } => Err(io::Error::other(message)),
        other => Err(io::Error::other(format!("unexpected response: {other:?}"))),
    }
}

/// Clear all overrides (`cap --reset`) or resume specific paused priority classes (`resume <class>`).
pub fn send_clear_override(
    socket_path: &Path,
    reset_all: bool,
    resume_classes: Vec<PriorityClass>,
    actor: String,
    reason: String,
) -> io::Result<OverrideUpdateResponse> {
    let req = ClientRequest::ClearOverride {
        reset_all,
        resume_classes,
        actor,
        reason,
    };
    match send_control_request(socket_path, &req)? {
        ServerMessage::OverridesUpdated {
            heavy_slot_limit,
            primary_slot_limit,
            backfill_slot_limit,
            jobserver_token_target,
            overrides,
        } => Ok(OverrideUpdateResponse {
            heavy_slot_limit,
            primary_slot_limit,
            backfill_slot_limit,
            jobserver_token_target,
            overrides: *overrides,
        }),
        ServerMessage::Error { message } => Err(io::Error::other(message)),
        other => Err(io::Error::other(format!("unexpected response: {other:?}"))),
    }
}

/// Reprioritize a queued waiter (`queue reprioritize`).
pub fn send_reprioritize(
    socket_path: &Path,
    request_id: u64,
    priority_class: Option<PriorityClass>,
    allow_backfill: Option<bool>,
    actor: String,
    reason: String,
) -> io::Result<String> {
    let req = ClientRequest::Reprioritize {
        request_id,
        priority_class,
        allow_backfill,
        actor,
        reason,
    };
    match send_control_request(socket_path, &req)? {
        ServerMessage::QueueUpdated { detail, .. } => Ok(detail),
        ServerMessage::Error { message } => Err(io::Error::other(message)),
        other => Err(io::Error::other(format!("unexpected response: {other:?}"))),
    }
}

/// Cancel a queued waiter (`queue cancel`), causing its waiting CLI process to exit cleanly.
pub fn send_cancel_queued(
    socket_path: &Path,
    request_id: u64,
    actor: String,
    reason: String,
) -> io::Result<String> {
    let req = ClientRequest::CancelQueued {
        request_id,
        actor,
        reason,
    };
    match send_control_request(socket_path, &req)? {
        ServerMessage::QueueUpdated { detail, .. } => Ok(detail),
        ServerMessage::Error { message } => Err(io::Error::other(message)),
        other => Err(io::Error::other(format!("unexpected response: {other:?}"))),
    }
}

/// Send a dynamic cap adjustment to the running daemon (legacy `SetCap` wire helper).
pub fn send_cap_update(
    socket_path: &Path,
    heavy_slots: Option<usize>,
    jobserver_tokens: Option<usize>,
    reset: bool,
) -> io::Result<(usize, usize)> {
    let mut stream = UnixStream::connect(socket_path)?;
    let req = ClientRequest::SetCap {
        heavy_slots,
        jobserver_tokens,
        reset,
    };
    let mut encoded =
        serde_json::to_string(&req).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    encoded.push('\n');
    stream.write_all(encoded.as_bytes())?;
    stream.flush()?;

    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line)?;
    let msg: ServerMessage = serde_json::from_str(line.trim())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

    match msg {
        ServerMessage::CapUpdated {
            heavy_slot_limit,
            jobserver_token_target,
        } => Ok((heavy_slot_limit, jobserver_token_target)),
        ServerMessage::Error { message } => Err(io::Error::other(message)),
        other => Err(io::Error::other(format!("unexpected response: {other:?}"))),
    }
}

/// Result of reading the daemon's atomic status snapshot.
#[derive(Debug, Clone)]
pub enum DaemonStatusRead {
    Online(Box<StatusSnapshot>),
    Offline,
    PermissionDenied { path: PathBuf, error: String },
}

/// Read the daemon's status snapshot and verify the recorded PID is still alive.
pub fn read_status(paths: &GatePaths) -> DaemonStatusRead {
    let raw = match fs::read_to_string(&paths.status_file) {
        Ok(raw) => raw,
        Err(err) if is_permission_denied(&err) => {
            return DaemonStatusRead::PermissionDenied {
                path: paths.status_file.clone(),
                error: err.to_string(),
            };
        }
        Err(_) => return DaemonStatusRead::Offline,
    };
    let Ok(snapshot) = serde_json::from_str::<StatusSnapshot>(&raw) else {
        return DaemonStatusRead::Offline;
    };
    if !is_pid_alive(snapshot.daemon_pid) {
        return DaemonStatusRead::Offline;
    }
    DaemonStatusRead::Online(Box::new(snapshot))
}

fn is_pid_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    // kill(pid, 0) checks process existence without delivering a signal.
    let rc = unsafe { libc::kill(pid as libc::pid_t, 0) };
    if rc == 0 {
        true
    } else {
        io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
    }
}

/// Format status output for `floodgate status [--json]`.
pub fn format_status(read: &DaemonStatusRead, json: bool) -> io::Result<String> {
    if json {
        let value = match read {
            DaemonStatusRead::Online(snapshot) => serde_json::json!({
                "online": true,
                "status": snapshot,
            }),
            DaemonStatusRead::Offline => serde_json::json!({
                "online": false,
                "permission_denied": false,
                "status": null,
            }),
            DaemonStatusRead::PermissionDenied { path, error } => serde_json::json!({
                "online": false,
                "permission_denied": true,
                "path": path,
                "error": error,
                "status": null,
            }),
        };
        return serde_json::to_string_pretty(&value)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e));
    }

    match read {
        DaemonStatusRead::Offline => Ok("floodgate: offline".to_string()),
        DaemonStatusRead::PermissionDenied { path, error } => Ok(format!(
            "floodgate: permission denied reading {} ({error})\n  hint: likely running inside a sandbox; configure runtime_dir or FLOODGATE_RUNTIME_DIR",
            path.display()
        )),
        DaemonStatusRead::Online(s) => {
            let comp_gib = s.telemetry.compressor_bytes as f64 / (1024.0 * 1024.0 * 1024.0);
            let swap_gib = s.telemetry.swap_used_bytes as f64 / (1024.0 * 1024.0 * 1024.0);
            let age_secs = s.telemetry.timestamp_ms.saturating_sub(s.pressure.since_ms) / 1000;
            let age_str = format_duration_short(age_secs);
            let avail_str = match s.pressure.signals.available_memory_pct {
                Some(pct) => format!("{pct:.0}%"),
                None => "n/a".to_string(),
            };
            let headroom_str = match s.pressure.signals.swap_headroom_gib {
                Some(h) => format!("{h:.1} GiB"),
                None => "n/a".to_string(),
            };
            let human_idle_str = match s.idle.human_idle {
                HumanIdleReading::Idle { duration_ms } => {
                    format!("human idle {}", format_duration_short(duration_ms / 1000))
                }
                HumanIdleReading::NoSession => "no interactive session".to_string(),
                HumanIdleReading::Unavailable => "telemetry unavailable".to_string(),
            };
            let idle_lease_str = match &s.idle.active_lease {
                Some(holder) => format!("active (pid {}: {})", holder.pid, holder.command),
                None => "free".to_string(),
            };
            let cpu_str = match s.telemetry.cpu_utilization {
                Some(util) => format!("{:.0}%", util * 100.0),
                None => "n/a".to_string(),
            };
            let queue_summary = format_queue_class_breakdown(&s.heavy_slots.queue);
            let median_str = s
                .heavy_slots
                .estimated_slot_duration_ms
                .map(|ms| format!(", median ~{}", format_duration_short(ms / 1000)))
                .unwrap_or_default();
            let mut out = format!(
                "floodgate: online (pid {})\n  pressure:    {} (for {age_str}, kernel level {} [{}], avail {avail_str})\n  paging:      swap-in {:.1} MiB/s, swap-out {:.1} MiB/s, headroom {headroom_str}\n  heavy slots: {}/{} active, {} queued{queue_summary}{median_str}\n  idle:        {human_idle_str}, power {}, lease {idle_lease_str}\n  jobserver:   {}/{} in use (target {})\n  memory:      compressor {:.2} GiB, swap {:.2} GiB\n  thermal:     {} (qos {}, cpu {cpu_str}, load1m {:.2})",
                s.daemon_pid,
                s.pressure.state,
                s.telemetry.raw_pressure_level,
                s.telemetry.memory_pressure,
                s.pressure.signals.swapin_mib_per_s,
                s.pressure.signals.swapout_mib_per_s,
                s.heavy_slots.active,
                s.heavy_slots.limit,
                s.heavy_slots.queued,
                s.idle.power_source,
                s.jobserver.in_use,
                s.jobserver.pool_size,
                s.jobserver.target,
                comp_gib,
                swap_gib,
                s.telemetry.thermal_state,
                s.recommended_qos,
                s.telemetry.load_avg_1m,
            );
            if let Some(ref reason) = s.admission_blocked_reason {
                out.push_str(&format!("\n  admission:   held ({reason})"));
            } else if let Some(ref exit) = s.pressure.signals.exit_condition {
                out.push_str(&format!("\n  exit:        {exit}"));
            }
            if let Some(ref bf_reason) = s.heavy_slots.backfill_blocked_reason {
                if s.heavy_slots.active > 0 || s.heavy_slots.queued > 0 {
                    out.push_str(&format!("\n  backfill:    blocked ({bf_reason})"));
                }
            }
            if !s.heavy_slots.holders.is_empty() {
                out.push_str("\n  holders:");
                for holder in &s.heavy_slots.holders {
                    let elapsed = format_duration_short(
                        s.telemetry
                            .timestamp_ms
                            .saturating_sub(holder.acquired_at_ms)
                            / 1000,
                    );
                    let cmd = truncate_command(&holder.command, 72);
                    let mut tags = Vec::new();
                    if let Some(loc) = holder.provenance.location_key() {
                        let short = Path::new(loc)
                            .file_name()
                            .and_then(|n| n.to_str())
                            .unwrap_or(loc);
                        tags.push(short.to_string());
                    }
                    if let Some(ref init) = holder.provenance.initiator {
                        tags.push(format!("by {init}"));
                    }
                    if holder.health.worker_visibility == WorkerVisibility::OpaqueWorker {
                        tags.push("opaque".to_string());
                    } else if let Some(cpu) = holder.health.cpu_pct {
                        tags.push(format!("cpu {cpu:.1}%"));
                    }
                    if let Some(rss) = holder.health.rss_bytes {
                        tags.push(format!("rss {:.0}MiB", rss as f64 / (1024.0 * 1024.0)));
                    }
                    if matches!(holder.health.stall_state, HolderStallState::Stalled { .. }) {
                        tags.push("STALLED".to_string());
                    }
                    let meta = if tags.is_empty() {
                        String::new()
                    } else {
                        format!(" [{}]", tags.join(", "))
                    };
                    out.push_str(&format!(
                        "\n    - [{}/{}/{}] pid {} ({elapsed}){meta}: {cmd}",
                        holder.role, holder.qos, holder.priority_class, holder.pid
                    ));
                }
            }
            if !s.heavy_slots.queue.is_empty() {
                const MAX_DISPLAY_QUEUE: usize = 5;
                out.push_str("\n  queue:");
                for (idx, req) in s
                    .heavy_slots
                    .queue
                    .iter()
                    .take(MAX_DISPLAY_QUEUE)
                    .enumerate()
                {
                    let waited = format_duration_short(
                        s.telemetry.timestamp_ms.saturating_sub(req.enqueued_at_ms) / 1000,
                    );
                    let cmd = truncate_command(&req.command, 72);
                    let mut tags = Vec::new();
                    if let Some(blocked) = req.blocked_by {
                        tags.push(blocked.to_string());
                    }
                    if let Some(loc) = req.provenance.location_key() {
                        let short = Path::new(loc)
                            .file_name()
                            .and_then(|n| n.to_str())
                            .unwrap_or(loc);
                        tags.push(short.to_string());
                    }
                    let meta = if tags.is_empty() {
                        String::new()
                    } else {
                        format!(" [{}]", tags.join(", "))
                    };
                    out.push_str(&format!(
                        "\n    {}. [{}] waiting {waited}{meta}: {cmd}",
                        idx + 1,
                        req.priority_class
                    ));
                }
                if s.heavy_slots.queue.len() > MAX_DISPLAY_QUEUE {
                    out.push_str(&format!(
                        "\n    ... and {} more",
                        s.heavy_slots.queue.len() - MAX_DISPLAY_QUEUE
                    ));
                }
            }
            if !s.overrides.is_empty() {
                let mut parts = Vec::new();
                if let Some(ref l) = s.overrides.heavy_slots {
                    parts.push(format!("heavy_slots={}", l.value));
                }
                if let Some(ref l) = s.overrides.primary_slots {
                    parts.push(format!("primary_slots={}", l.value));
                }
                if let Some(ref l) = s.overrides.backfill_slots {
                    parts.push(format!("backfill_slots={}", l.value));
                }
                if let Some(ref l) = s.overrides.jobserver_tokens {
                    parts.push(format!("jobserver_tokens={}", l.value));
                }
                if !s.overrides.pause_classes.is_empty() {
                    let classes: Vec<String> = s
                        .overrides
                        .pause_classes
                        .keys()
                        .map(ToString::to_string)
                        .collect();
                    parts.push(format!("paused=[{}]", classes.join(",")));
                }
                out.push_str(&format!("\n  overrides:   {}", parts.join(", ")));
            }
            if !s.subscribers.is_empty() {
                out.push_str(&format!("\n  subscribers: {} active", s.subscribers.len()));
                for sub in &s.subscribers {
                    let last_seq = sub
                        .last_event_seq
                        .map_or_else(|| "none".to_string(), |seq| seq.to_string());
                    out.push_str(&format!(
                        "\n    - #{} (delivered {}, last_seq {}, lagged {}): {}",
                        sub.id,
                        sub.events_delivered,
                        last_seq,
                        sub.lagged_events,
                        truncate_command(&sub.where_expr, 72)
                    ));
                }
            }
            Ok(out)
        }
    }
}

/// Format a queued-wait stderr line showing position, queue depth, priority class, ETA,
/// and active slot holders with their elapsed runtime.
#[allow(clippy::too_many_arguments)]
pub fn format_queued_notice(
    position: usize,
    queue_len: usize,
    priority_class: PriorityClass,
    active_slots: usize,
    slot_limit: usize,
    memory_pressure: MemoryPressure,
    thermal_state: ThermalState,
    reason: &str,
    holders: &[HolderSummary],
    estimated_wait_ms: Option<u64>,
) -> String {
    let pos_part = if queue_len > 0 {
        format!("pos {position}/{queue_len}")
    } else {
        format!("pos {position}")
    };
    let eta_part = estimated_wait_ms
        .map(|ms| format!(", eta ~{}", format_duration_short(ms / 1000)))
        .unwrap_or_default();
    let holder_part = if holders.is_empty() {
        String::new()
    } else {
        let items: Vec<String> = holders
            .iter()
            .map(|h| {
                let elapsed = format_duration_short(h.elapsed_ms / 1000);
                let cmd = truncate_command(&h.command, 56);
                format!("{cmd} ({elapsed}, {})", h.role)
            })
            .collect();
        format!("; held by: {}", items.join(", "))
    };
    format!(
        "floodgate: waiting ({pos_part}, class {priority_class}, slots {active_slots}/{slot_limit}, mem {memory_pressure}, thermal {thermal_state}{eta_part}): {reason}{holder_part}"
    )
}

fn format_queue_class_breakdown(queue: &[crate::core::QueuedRequest]) -> String {
    if queue.is_empty() {
        return String::new();
    }
    let classes = [
        PriorityClass::Interactive,
        PriorityClass::Normal,
        PriorityClass::Batch,
        PriorityClass::Idle,
    ];
    let parts: Vec<String> = classes
        .into_iter()
        .filter_map(|class| {
            let count = queue.iter().filter(|q| q.priority_class == class).count();
            (count > 0).then(|| format!("{count} {class}"))
        })
        .collect();
    if parts.is_empty() {
        String::new()
    } else {
        format!(" ({})", parts.join(", "))
    }
}

fn truncate_command(command: &str, max_chars: usize) -> String {
    let trimmed = command.trim();
    if trimmed.chars().count() <= max_chars {
        trimmed.to_string()
    } else {
        let keep = max_chars.saturating_sub(3);
        let prefix: String = trimmed.chars().take(keep).collect();
        format!("{prefix}...")
    }
}

fn format_duration_short(total_secs: u64) -> String {
    if total_secs < 60 {
        format!("{total_secs}s")
    } else if total_secs < 3600 {
        let mins = total_secs / 60;
        let secs = total_secs % 60;
        format!("{mins}m {secs}s")
    } else {
        let hours = total_secs / 3600;
        let mins = (total_secs % 3600) / 60;
        format!("{hours}h {mins}m")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::{
        HardwareTopology, Holder, PressureSignals, PressureState, QueuedRequest, TelemetrySnapshot,
    };
    use crate::idle::PowerSource;
    use crate::protocol::{HeavySlotsStatus, IdleStatus, JobserverStatus, PressureStatus};

    #[test]
    fn format_queued_notice_includes_holders_elapsed_class_and_eta() {
        let holders = vec![HolderSummary {
            id: 72,
            pid: 4242,
            role: SlotRole::Primary,
            qos: QosTier::Default,
            priority_class: PriorityClass::Normal,
            command: "nix build --out-link /tmp/devenv-shell .#devShells".to_string(),
            elapsed_ms: (60 + 44) * 60 * 1_000,
            provenance: JobProvenance::default(),
        }];
        let line = format_queued_notice(
            1,
            58,
            PriorityClass::Interactive,
            1,
            2,
            MemoryPressure::Normal,
            ThermalState::Nominal,
            "slots full (1/2)",
            &holders,
            Some(135_000),
        );
        assert!(line.contains("pos 1/58"), "line: {line}");
        assert!(line.contains("class interactive"), "line: {line}");
        assert!(line.contains("eta ~2m 15s"), "line: {line}");
        assert!(line.contains("held by: nix build"), "line: {line}");
        assert!(line.contains("(1h 44m, primary)"), "line: {line}");
    }

    #[test]
    fn format_status_displays_active_holders_and_queue_breakdown() {
        let snapshot = StatusSnapshot {
            schema_version: 2,
            updated_at_ms: 200_000,
            daemon_pid: 999,
            started_at_ms: 1_000,
            socket_path: "/tmp/rg.sock".to_string(),
            jobserver_fifo_path: "/tmp/rg.fifo".to_string(),
            heavy_slots: HeavySlotsStatus {
                active: 1,
                limit: 2,
                primary_limit: 1,
                backfill_limit: 0,
                backfill_blocked_reason: Some("cpu utilization 82% > watermark 70%".to_string()),
                queued: 2,
                cap_override: None,
                estimated_slot_duration_ms: Some(45_000),
                holders: vec![Holder {
                    id: 72,
                    pid: 4242,
                    command: "nix build .#devenv".to_string(),
                    acquired_at_ms: 100_000,
                    qos: QosTier::Default,
                    role: SlotRole::Primary,
                    priority_class: PriorityClass::Normal,
                    task_epoch_ms: 100_000,
                    child_pid: None,
                    fifo_path: None,
                    ..Holder::default()
                }],
                queue: vec![
                    QueuedRequest {
                        id: 73,
                        pid: 4300,
                        command: "nix flake check".to_string(),
                        enqueued_at_ms: 190_000,
                        priority_class: PriorityClass::Interactive,
                        task_epoch_ms: 190_000,
                        allow_backfill: false,
                        ..QueuedRequest::default()
                    },
                    QueuedRequest {
                        id: 74,
                        pid: 4301,
                        command: "nix build --out-link /repo/.direnv/profile".to_string(),
                        enqueued_at_ms: 140_000,
                        priority_class: PriorityClass::Batch,
                        task_epoch_ms: 140_000,
                        allow_backfill: false,
                        ..QueuedRequest::default()
                    },
                ],
            },
            jobserver: JobserverStatus {
                in_use: 2,
                available: 8,
                target: 10,
                pool_size: 10,
                cap_override: None,
            },
            pressure: PressureStatus {
                state: PressureState::Normal,
                since_ms: 1_000,
                reasons: Vec::new(),
                signals: PressureSignals {
                    raw_state: PressureState::Normal,
                    swapin_mib_per_s: 0.0,
                    swapout_mib_per_s: 0.0,
                    decompress_mib_per_s: 0.0,
                    swap_headroom_gib: Some(100.0),
                    available_memory_pct: Some(65.0),
                    cpu_utilization: Some(0.82),
                    warmed_up: true,
                    exit_condition: None,
                },
            },
            idle: IdleStatus {
                human_idle: HumanIdleReading::Idle { duration_ms: 5_000 },
                power_source: PowerSource::Ac,
                active_lease: None,
            },
            telemetry: TelemetrySnapshot {
                timestamp_ms: 200_000,
                ..TelemetrySnapshot::default()
            },
            topology: HardwareTopology {
                perf_cores: 8,
                efficiency_cores: 4,
                total_memory_bytes: 32 * 1024 * 1024 * 1024,
            },
            recommended_qos: QosTier::Default,
            admission_blocked_reason: None,
            overrides: PolicyOverrideSet::default(),
            subscribers: Vec::new(),
        };

        let text = format_status(&DaemonStatusRead::Online(Box::new(snapshot)), false).unwrap();
        assert!(
            text.contains("2 queued (1 interactive, 1 batch), median ~45s"),
            "text:\n{text}"
        );
        assert!(
            text.contains("backfill:    blocked (cpu utilization 82% > watermark 70%)"),
            "text:\n{text}"
        );
        assert!(
            text.contains("[primary/default/normal] pid 4242 (1m 40s): nix build .#devenv"),
            "text:\n{text}"
        );
        assert!(
            text.contains("1. [interactive] waiting 10s: nix flake check"),
            "text:\n{text}"
        );
        assert!(
            text.contains("2. [batch] waiting 1m 0s: nix build --out-link /repo/.direnv/profile"),
            "text:\n{text}"
        );
    }
}
