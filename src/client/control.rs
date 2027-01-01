use super::is_permission_denied;
use crate::core::{PolicyOverrideSet, PriorityClass};
use crate::format::{DaemonStatusRead, classify_status_freshness, format_domain_event};
use crate::paths::GatePaths;
use crate::protocol::{ClientRequest, ServerMessage, StatusSnapshot};
use crate::telemetry::now_ms;
use std::fs;
use std::io::{self, BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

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
