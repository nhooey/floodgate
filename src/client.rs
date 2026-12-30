use crate::core::{
    IdleAdmissionRequest, JobProvenance, PolicyOverrideSet, PriorityClass, QosTier, SlotRole,
};
use crate::epoch::{
    ProcessAncestor, collect_ancestors, resolve_initiator_from_ancestors,
    resolve_task_epoch_from_ancestors,
};
pub use crate::format::{
    DaemonStatusRead, HealthReport, HealthState, MIN_STATUS_STALE_MS, OutputFormat,
    classify_status_freshness, evaluate_health, format_domain_event, format_health,
    format_queued_notice, format_status, format_status_with_mode, status_stale_threshold_ms,
};
use crate::paths::{GatePaths, resolve_repo_root};
use crate::protocol::{ClientRequest, ServerMessage, StatusSnapshot};
use crate::shim::{
    extract_tool_and_subcommand, merge_jobserver_flag, resolve_tool_args, resolve_tool_env,
};
use crate::telemetry::now_ms;
use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;
use std::collections::BTreeMap;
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

/// Exit code returned by macOS `/usr/sbin/taskpolicy -b` when `setpriority()` fails with `EPERM`
/// inside `sandbox-exec` (sysexits `EX_SOFTWARE`).
const TASKPOLICY_EPERM_EXIT_CODE: i32 = 70;

struct SlotEnv<'a> {
    slot_id: Option<u64>,
    role: &'a str,
    task_epoch_ms: Option<u64>,
    extra_env: Vec<(String, Option<String>)>,
}

/// Optional per-tool environment, argument, and jobserver overrides for gated shim executions.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ShimOverrides {
    pub env: BTreeMap<String, Option<String>>,
    pub args: Vec<String>,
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

/// Summary returned after updating or clearing supervisor overrides.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OverrideUpdateResponse {
    pub heavy_slot_limit: usize,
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
    jobserver_tokens: Option<usize>,
    pause_classes: Vec<PriorityClass>,
    ttl_ms: Option<u64>,
    actor: String,
    reason: String,
) -> io::Result<OverrideUpdateResponse> {
    let req = ClientRequest::SetOverride {
        heavy_slots,
        jobserver_tokens,
        pause_classes,
        ttl_ms,
        actor,
        reason,
    };
    match send_control_request(socket_path, &req)? {
        ServerMessage::OverridesUpdated {
            heavy_slot_limit,
            jobserver_token_target,
            overrides,
        } => Ok(OverrideUpdateResponse {
            heavy_slot_limit,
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
            jobserver_token_target,
            overrides,
        } => Ok(OverrideUpdateResponse {
            heavy_slot_limit,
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
    priority_class: PriorityClass,
    actor: String,
    reason: String,
) -> io::Result<String> {
    let req = ClientRequest::Reprioritize {
        request_id,
        priority_class,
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

/// Send a bounded `Ping` control request over the Unix socket and return the daemon PID on `Pong`.
pub fn send_ping(socket_path: &Path) -> io::Result<u32> {
    let timeout = Some(Duration::from_secs(2));
    let mut stream = UnixStream::connect(socket_path)?;
    let _ = stream.set_read_timeout(timeout);
    let _ = stream.set_write_timeout(timeout);
    let mut encoded = serde_json::to_string(&ClientRequest::Ping)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    encoded.push('\n');
    stream.write_all(encoded.as_bytes())?;
    stream.flush()?;

    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    let n = reader.read_line(&mut line)?;
    if n == 0 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "daemon closed connection before replying to ping",
        ));
    }
    match serde_json::from_str::<ServerMessage>(line.trim())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?
    {
        ServerMessage::Pong { pid } => Ok(pid),
        ServerMessage::Error { message } => Err(io::Error::other(message)),
        other => Err(io::Error::other(format!(
            "unexpected ping response: {other:?}"
        ))),
    }
}

/// Read the daemon's status snapshot using the default 1s sampling tick freshness bound (`10s`).
pub fn read_status(paths: &GatePaths) -> DaemonStatusRead {
    read_status_with_tick(paths, Duration::from_secs(1))
}

/// Read the daemon's status snapshot and verify both PID liveness and `updated_at_ms` freshness
/// against `max(3 * sampling_tick, 10s)`.
pub fn read_status_with_tick(paths: &GatePaths, sampling_tick: Duration) -> DaemonStatusRead {
    read_status_with_tick_at(paths, sampling_tick, now_ms())
}

/// Read the daemon's status snapshot evaluated against an explicit wall-clock `now_epoch_ms`.
pub fn read_status_with_tick_at(
    paths: &GatePaths,
    sampling_tick: Duration,
    now_epoch_ms: u64,
) -> DaemonStatusRead {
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
    let alive = is_pid_alive(snapshot.daemon_pid);
    classify_status_freshness(snapshot, alive, now_epoch_ms, sampling_tick)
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
