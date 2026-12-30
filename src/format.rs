#![forbid(unsafe_code)]

use crate::core::{
    GateDomainEvent, GateEventPayload, Holder, HolderStallState, HolderSummary, HumanIdleReading,
    MemoryPressure, PressureState, PriorityClass, QueuedRequest, ThermalState, WorkerVisibility,
};
use crate::protocol::StatusSnapshot;
use serde::Serialize;
use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// Minimum freshness window for `status.json` snapshots before a live daemon is classified stale.
pub const MIN_STATUS_STALE_MS: u64 = 10_000;

/// Output mode shared by `floodgate status` and `floodgate health`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputFormat {
    Text,
    Json,
    Markdown,
}

/// Result of reading the daemon's atomic status snapshot.
#[derive(Debug, Clone)]
pub enum DaemonStatusRead {
    Online(Box<StatusSnapshot>),
    Stale {
        status: Box<StatusSnapshot>,
        age_ms: u64,
        max_age_ms: u64,
    },
    Offline,
    PermissionDenied {
        path: PathBuf,
        error: String,
    },
}

/// Compute the status freshness threshold: `max(3 * sampling_tick, 10s)`.
pub fn status_stale_threshold_ms(sampling_tick: Duration) -> u64 {
    let tick_ms = u64::try_from(sampling_tick.as_millis()).unwrap_or(u64::MAX);
    tick_ms.saturating_mul(3).max(MIN_STATUS_STALE_MS)
}

/// Pure classifier combining process liveness with `updated_at_ms` freshness.
pub fn classify_status_freshness(
    snapshot: StatusSnapshot,
    pid_alive: bool,
    now_epoch_ms: u64,
    sampling_tick: Duration,
) -> DaemonStatusRead {
    if !pid_alive {
        return DaemonStatusRead::Offline;
    }
    let max_age_ms = status_stale_threshold_ms(sampling_tick);
    let age_ms = now_epoch_ms.saturating_sub(snapshot.updated_at_ms);
    if age_ms > max_age_ms {
        DaemonStatusRead::Stale {
            status: Box::new(snapshot),
            age_ms,
            max_age_ms,
        }
    } else {
        DaemonStatusRead::Online(Box::new(snapshot))
    }
}

/// Overall health verdict returned by `floodgate health`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HealthState {
    Healthy,
    Degraded,
    Unreachable,
    Stale,
}

impl HealthState {
    pub const fn exit_code(self) -> u8 {
        match self {
            Self::Healthy => 0,
            Self::Degraded => 1,
            Self::Unreachable | Self::Stale => 2,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Healthy => "healthy",
            Self::Degraded => "degraded",
            Self::Unreachable => "unreachable",
            Self::Stale => "stale",
        }
    }
}

/// Structured evaluation returned by [`evaluate_health`].
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct HealthReport {
    pub state: HealthState,
    pub exit_code: u8,
    pub reachable: bool,
    pub fresh: bool,
    pub daemon_pid: Option<u32>,
    pub status_age_ms: Option<u64>,
    pub max_status_age_ms: Option<u64>,
    pub pressure_state: Option<PressureState>,
    pub hold_reason: Option<String>,
    pub active_slots: Option<usize>,
    pub slot_limit: Option<usize>,
    pub queued: Option<usize>,
    pub oldest_wait_ms: Option<u64>,
    pub reasons: Vec<String>,
}

/// Evaluate daemon health from a `Ping`/`Pong` probe and `status.json` read.
pub fn evaluate_health(
    status: &DaemonStatusRead,
    ping_result: Result<u32, String>,
    starvation_threshold_ms: u64,
    now_epoch_ms: u64,
) -> HealthReport {
    let ping_pid = match ping_result {
        Ok(pid) => pid,
        Err(err) => {
            let state = HealthState::Unreachable;
            return HealthReport {
                state,
                exit_code: state.exit_code(),
                reachable: false,
                fresh: false,
                daemon_pid: None,
                status_age_ms: None,
                max_status_age_ms: None,
                pressure_state: None,
                hold_reason: None,
                active_slots: None,
                slot_limit: None,
                queued: None,
                oldest_wait_ms: None,
                reasons: vec![format!("daemon ping failed: {err}")],
            };
        }
    };

    match status {
        DaemonStatusRead::Offline => {
            let state = HealthState::Unreachable;
            HealthReport {
                state,
                exit_code: state.exit_code(),
                reachable: true,
                fresh: false,
                daemon_pid: Some(ping_pid),
                status_age_ms: None,
                max_status_age_ms: None,
                pressure_state: None,
                hold_reason: None,
                active_slots: None,
                slot_limit: None,
                queued: None,
                oldest_wait_ms: None,
                reasons: vec!["status snapshot missing or unreadable".to_string()],
            }
        }
        DaemonStatusRead::PermissionDenied { path, error } => {
            let state = HealthState::Unreachable;
            HealthReport {
                state,
                exit_code: state.exit_code(),
                reachable: true,
                fresh: false,
                daemon_pid: Some(ping_pid),
                status_age_ms: None,
                max_status_age_ms: None,
                pressure_state: None,
                hold_reason: None,
                active_slots: None,
                slot_limit: None,
                queued: None,
                oldest_wait_ms: None,
                reasons: vec![format!(
                    "permission denied reading {}: {error}",
                    path.display()
                )],
            }
        }
        DaemonStatusRead::Stale {
            status: s,
            age_ms,
            max_age_ms,
        } => {
            let state = HealthState::Stale;
            HealthReport {
                state,
                exit_code: state.exit_code(),
                reachable: true,
                fresh: false,
                daemon_pid: Some(s.daemon_pid),
                status_age_ms: Some(*age_ms),
                max_status_age_ms: Some(*max_age_ms),
                pressure_state: Some(s.pressure.state),
                hold_reason: s.heavy_slots.hold_reason.map(|r| r.to_string()),
                active_slots: Some(s.heavy_slots.active),
                slot_limit: Some(s.heavy_slots.limit),
                queued: Some(s.heavy_slots.queued),
                oldest_wait_ms: oldest_queue_wait_ms(s),
                reasons: vec![format!(
                    "status snapshot stale ({} > {})",
                    format_duration_short(age_ms / 1000),
                    format_duration_short(max_age_ms / 1000),
                )],
            }
        }
        DaemonStatusRead::Online(s) => {
            let status_age_ms = now_epoch_ms.saturating_sub(s.updated_at_ms);
            let oldest_wait_ms = oldest_queue_wait_ms(s);
            if ping_pid != s.daemon_pid {
                let state = HealthState::Stale;
                return HealthReport {
                    state,
                    exit_code: state.exit_code(),
                    reachable: true,
                    fresh: false,
                    daemon_pid: Some(s.daemon_pid),
                    status_age_ms: Some(status_age_ms),
                    max_status_age_ms: None,
                    pressure_state: Some(s.pressure.state),
                    hold_reason: s.heavy_slots.hold_reason.map(|r| r.to_string()),
                    active_slots: Some(s.heavy_slots.active),
                    slot_limit: Some(s.heavy_slots.limit),
                    queued: Some(s.heavy_slots.queued),
                    oldest_wait_ms,
                    reasons: vec![format!(
                        "daemon PID mismatch (ping pid {ping_pid} != status pid {})",
                        s.daemon_pid
                    )],
                };
            }
            let mut reasons = Vec::new();
            let in_startup_warmup =
                !s.pressure.signals.warmed_up && s.heavy_slots.hold_reason.is_none();
            let hold_reason = s
                .heavy_slots
                .hold_reason
                .map(|r| r.to_string())
                .or_else(|| {
                    if in_startup_warmup {
                        None
                    } else {
                        s.admission_blocked_reason.clone()
                    }
                });
            if let Some(ref hold) = hold_reason {
                reasons.push(format!("admission hold: {hold}"));
            } else if matches!(
                s.pressure.state,
                PressureState::Pressured | PressureState::Critical
            ) {
                reasons.push(format!("pressure state: {}", s.pressure.state));
            }
            if let Some(wait_ms) = oldest_wait_ms {
                if wait_ms >= starvation_threshold_ms {
                    reasons.push(format!(
                        "queue starved (oldest waiter {} >= {})",
                        format_duration_short(wait_ms / 1000),
                        format_duration_short(starvation_threshold_ms / 1000),
                    ));
                }
            }
            if let Some(ref paused) = s.fast_lane.paused_reason {
                if paused.contains("starv") && !reasons.iter().any(|r| r.contains("starv")) {
                    reasons.push(format!("queue starved ({paused})"));
                }
            }
            let state = if reasons.is_empty() {
                HealthState::Healthy
            } else {
                HealthState::Degraded
            };
            HealthReport {
                state,
                exit_code: state.exit_code(),
                reachable: true,
                fresh: true,
                daemon_pid: Some(s.daemon_pid),
                status_age_ms: Some(status_age_ms),
                max_status_age_ms: None,
                pressure_state: Some(s.pressure.state),
                hold_reason,
                active_slots: Some(s.heavy_slots.active),
                slot_limit: Some(s.heavy_slots.limit),
                queued: Some(s.heavy_slots.queued),
                oldest_wait_ms,
                reasons,
            }
        }
    }
}

fn oldest_queue_wait_ms(s: &StatusSnapshot) -> Option<u64> {
    s.heavy_slots
        .queue
        .iter()
        .map(|q| s.telemetry.timestamp_ms.saturating_sub(q.enqueued_at_ms))
        .max()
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
        GateEventPayload::FastLaneDemoted {
            slot_id,
            pid,
            key,
            elapsed_ms,
            demote_after_ms,
            active_heavy_slots,
            heavy_slot_limit,
            command,
            ..
        } => format!(
            "slot={slot_id} pid={pid} key={key} elapsed={elapsed_ms}ms (>{demote_after_ms}ms) heavy={active_heavy_slots}/{heavy_slot_limit}: {}",
            truncate_command(command, 64)
        ),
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

/// Format status output for `floodgate status [--json]`.
pub fn format_status(read: &DaemonStatusRead, json: bool) -> io::Result<String> {
    let mode = if json {
        OutputFormat::Json
    } else {
        OutputFormat::Text
    };
    format_status_with_mode(read, mode)
}

/// Format status output for `floodgate status [--json | --markdown]`.
pub fn format_status_with_mode(read: &DaemonStatusRead, mode: OutputFormat) -> io::Result<String> {
    match mode {
        OutputFormat::Json => format_status_json(read),
        OutputFormat::Markdown => Ok(format_status_markdown(read)),
        OutputFormat::Text => Ok(format_status_text(read)),
    }
}

fn format_status_json(read: &DaemonStatusRead) -> io::Result<String> {
    let value = match read {
        DaemonStatusRead::Online(snapshot) => serde_json::json!({
            "online": true,
            "stale": false,
            "status": snapshot,
        }),
        DaemonStatusRead::Stale {
            status,
            age_ms,
            max_age_ms,
        } => serde_json::json!({
            "online": false,
            "stale": true,
            "age_ms": age_ms,
            "max_age_ms": max_age_ms,
            "status": status,
        }),
        DaemonStatusRead::Offline => serde_json::json!({
            "online": false,
            "stale": false,
            "permission_denied": false,
            "status": null,
        }),
        DaemonStatusRead::PermissionDenied { path, error } => serde_json::json!({
            "online": false,
            "stale": false,
            "permission_denied": true,
            "path": path,
            "error": error,
            "status": null,
        }),
    };
    serde_json::to_string_pretty(&value).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

fn format_status_text(read: &DaemonStatusRead) -> String {
    match read {
        DaemonStatusRead::Offline => "floodgate: offline".to_string(),
        DaemonStatusRead::Stale {
            status,
            age_ms,
            max_age_ms,
        } => format!(
            "floodgate: stale (pid {}, last update {} ago, max {})",
            status.daemon_pid,
            format_duration_short(age_ms / 1000),
            format_duration_short(max_age_ms / 1000),
        ),
        DaemonStatusRead::PermissionDenied { path, error } => format!(
            "floodgate: permission denied reading {} ({error})\n  hint: likely running inside a sandbox; configure runtime_dir or FLOODGATE_RUNTIME_DIR",
            path.display()
        ),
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
            let target_str = if s.heavy_slots.target_limit > 0
                && s.heavy_slots.target_limit != s.heavy_slots.limit
            {
                format!(" (target {})", s.heavy_slots.target_limit)
            } else {
                String::new()
            };
            let cooldown_str = if s.heavy_slots.cooldown_remaining_ms > 0 {
                let secs = (s.heavy_slots.cooldown_remaining_ms as f64 / 1000.0).ceil() as u64;
                format!(", cooldown {secs}s")
            } else {
                String::new()
            };
            let hold_str = s
                .heavy_slots
                .hold_reason
                .map(|r| format!(", hold: {r}"))
                .unwrap_or_default();
            let fast_lane_str = if s.fast_lane.limit > 0
                || s.fast_lane.active > 0
                || !s.fast_lane.denylisted_keys.is_empty()
            {
                let paused = s
                    .fast_lane
                    .paused_reason
                    .as_deref()
                    .map(|r| format!(" (paused: {r})"))
                    .unwrap_or_default();
                let denied = if s.fast_lane.denylisted_keys.is_empty() {
                    String::new()
                } else {
                    format!(", denylist=[{}]", s.fast_lane.denylisted_keys.join(", "))
                };
                format!(
                    "\n  fast lane:   {}/{} active{paused}{denied}",
                    s.fast_lane.active, s.fast_lane.limit
                )
            } else {
                String::new()
            };
            let mut out = format!(
                "floodgate: online (pid {})\n  pressure:    {} (for {age_str}, kernel level {} [{}], avail {avail_str})\n  paging:      swap-in {:.1} MiB/s, swap-out {:.1} MiB/s, headroom {headroom_str}\n  heavy slots: {}/{}{target_str} active, {} queued{queue_summary}{median_str}{cooldown_str}{hold_str}{fast_lane_str}\n  idle:        {human_idle_str}, power {}, lease {idle_lease_str}\n  jobserver:   {}/{} in use (target {})\n  memory:      compressor {:.2} GiB, swap {:.2} GiB\n  thermal:     {} (qos {}, cpu {cpu_str}, load1m {:.2})",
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
            out
        }
    }
}

fn format_status_markdown(read: &DaemonStatusRead) -> String {
    match read {
        DaemonStatusRead::Offline => render_md_table(
            &["Metric", "Value"],
            &[vec!["State".into(), "offline".into()]],
        ),
        DaemonStatusRead::Stale {
            status,
            age_ms,
            max_age_ms,
        } => render_md_table(
            &["Metric", "Value"],
            &[
                vec!["State".into(), "stale".into()],
                vec!["PID".into(), status.daemon_pid.to_string()],
                vec![
                    "Last Update".into(),
                    format!("{} ago", format_duration_short(age_ms / 1000)),
                ],
                vec!["Max Age".into(), format_duration_short(max_age_ms / 1000)],
            ],
        ),
        DaemonStatusRead::PermissionDenied { path, error } => render_md_table(
            &["Metric", "Value"],
            &[
                vec!["State".into(), "permission_denied".into()],
                vec!["Path".into(), path.display().to_string()],
                vec!["Error".into(), error.clone()],
            ],
        ),
        DaemonStatusRead::Online(s) => {
            let comp_gib = s.telemetry.compressor_bytes as f64 / (1024.0 * 1024.0 * 1024.0);
            let swap_gib = s.telemetry.swap_used_bytes as f64 / (1024.0 * 1024.0 * 1024.0);
            let avail_str = s
                .pressure
                .signals
                .available_memory_pct
                .map_or_else(|| "—".to_string(), |pct| format!("{pct:.0}%"));
            let cpu_str = s
                .telemetry
                .cpu_utilization
                .map_or_else(|| "—".to_string(), |util| format!("{:.0}%", util * 100.0));
            let hold_str = s
                .heavy_slots
                .hold_reason
                .map(|r| r.to_string())
                .or_else(|| s.admission_blocked_reason.clone())
                .unwrap_or_else(|| "—".to_string());
            let mut summary_rows = vec![
                vec!["State".into(), "online".into()],
                vec!["PID".into(), s.daemon_pid.to_string()],
                vec![
                    "Pressure".into(),
                    format!(
                        "{} (kernel {} [{}], avail {})",
                        s.pressure.state,
                        s.telemetry.raw_pressure_level,
                        s.telemetry.memory_pressure,
                        avail_str
                    ),
                ],
                vec![
                    "Paging".into(),
                    format!(
                        "swap-in {:.1} MiB/s, swap-out {:.1} MiB/s",
                        s.pressure.signals.swapin_mib_per_s, s.pressure.signals.swapout_mib_per_s
                    ),
                ],
                vec![
                    "Heavy Slots".into(),
                    format!(
                        "{}/{} active, {} queued",
                        s.heavy_slots.active, s.heavy_slots.limit, s.heavy_slots.queued
                    ),
                ],
                vec![
                    "Fast Lane".into(),
                    format!("{}/{} active", s.fast_lane.active, s.fast_lane.limit),
                ],
                vec![
                    "Jobserver".into(),
                    format!(
                        "{}/{} in use (target {})",
                        s.jobserver.in_use, s.jobserver.pool_size, s.jobserver.target
                    ),
                ],
                vec![
                    "Memory".into(),
                    format!("compressor {comp_gib:.2} GiB, swap {swap_gib:.2} GiB"),
                ],
                vec![
                    "Thermal".into(),
                    format!(
                        "{} (qos {}, cpu {}, load1m {:.2})",
                        s.telemetry.thermal_state,
                        s.recommended_qos,
                        cpu_str,
                        s.telemetry.load_avg_1m
                    ),
                ],
                vec!["Admission Hold".into(), hold_str],
            ];
            if !s.fast_lane.denylisted_keys.is_empty() {
                summary_rows.push(vec![
                    "Fast-Lane Denylist".into(),
                    s.fast_lane.denylisted_keys.join(", "),
                ]);
            }
            let mut out = render_md_table(&["Metric", "Value"], &summary_rows);

            if !s.heavy_slots.holders.is_empty() {
                out.push_str("\n\n### Active Holders\n\n");
                let rows = s
                    .heavy_slots
                    .holders
                    .iter()
                    .map(|holder| format_holder_md_row(holder, s.telemetry.timestamp_ms))
                    .collect::<Vec<_>>();
                out.push_str(&render_md_table(
                    &[
                        "Slot",
                        "PID",
                        "Role/QoS/Class",
                        "Elapsed",
                        "Meta",
                        "Command",
                    ],
                    &rows,
                ));
            }

            if !s.fast_lane.holders.is_empty() {
                out.push_str("\n\n### Fast-Lane Holders\n\n");
                let rows = s
                    .fast_lane
                    .holders
                    .iter()
                    .map(|holder| format_holder_md_row(holder, s.telemetry.timestamp_ms))
                    .collect::<Vec<_>>();
                out.push_str(&render_md_table(
                    &[
                        "Slot",
                        "PID",
                        "Role/QoS/Class",
                        "Elapsed",
                        "Meta",
                        "Command",
                    ],
                    &rows,
                ));
            }

            if !s.heavy_slots.queue.is_empty() {
                out.push_str("\n\n### Queue\n\n");
                let rows = s
                    .heavy_slots
                    .queue
                    .iter()
                    .enumerate()
                    .map(|(idx, req)| {
                        let waited = format_duration_short(
                            s.telemetry.timestamp_ms.saturating_sub(req.enqueued_at_ms) / 1000,
                        );
                        let blocked = req
                            .blocked_by
                            .map_or_else(|| "—".to_string(), |b| b.to_string());
                        let repo = req
                            .provenance
                            .location_key()
                            .and_then(|loc| Path::new(loc).file_name().and_then(|n| n.to_str()))
                            .unwrap_or("—")
                            .to_string();
                        vec![
                            (idx + 1).to_string(),
                            req.priority_class.to_string(),
                            waited,
                            blocked,
                            repo,
                            truncate_command(&req.command, 72),
                        ]
                    })
                    .collect::<Vec<_>>();
                out.push_str(&render_md_table(
                    &["Pos", "Class", "Waiting", "Blocked", "Repo", "Command"],
                    &rows,
                ));
            }

            out
        }
    }
}

fn format_holder_md_row(holder: &Holder, now_ts_ms: u64) -> Vec<String> {
    let elapsed = format_duration_short(now_ts_ms.saturating_sub(holder.acquired_at_ms) / 1000);
    let mut tags = Vec::new();
    if let Some(loc) = holder.provenance.location_key() {
        let short = Path::new(loc)
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or(loc);
        tags.push(short.to_string());
    }
    if holder.health.worker_visibility == WorkerVisibility::OpaqueWorker {
        tags.push("opaque".to_string());
    } else if let Some(cpu) = holder.health.cpu_pct {
        tags.push(format!("cpu {cpu:.1}%"));
    }
    if matches!(holder.health.stall_state, HolderStallState::Stalled { .. }) {
        tags.push("STALLED".to_string());
    }
    let meta = if tags.is_empty() {
        "—".to_string()
    } else {
        tags.join(", ")
    };
    vec![
        holder.id.to_string(),
        holder.pid.to_string(),
        format!("{}/{}/{}", holder.role, holder.qos, holder.priority_class),
        elapsed,
        meta,
        truncate_command(&holder.command, 72),
    ]
}

/// Format health output for `floodgate health [--json | --markdown]`.
pub fn format_health(report: &HealthReport, mode: OutputFormat) -> io::Result<String> {
    match mode {
        OutputFormat::Json => serde_json::to_string_pretty(report)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e)),
        OutputFormat::Text => {
            let mut out = format!(
                "floodgate health: {} (exit {}, reachable={}, fresh={})",
                report.state.as_str(),
                report.exit_code,
                report.reachable,
                report.fresh,
            );
            if let Some(pid) = report.daemon_pid {
                out.push_str(&format!("\n  pid:      {pid}"));
            }
            if let Some(pressure) = report.pressure_state {
                out.push_str(&format!("\n  pressure: {pressure}"));
            }
            if let (Some(active), Some(limit), Some(queued)) =
                (report.active_slots, report.slot_limit, report.queued)
            {
                out.push_str(&format!(
                    "\n  slots:    {active}/{limit} active, {queued} queued"
                ));
            }
            if let Some(age_ms) = report.status_age_ms {
                out.push_str(&format!(
                    "\n  age:      {}",
                    format_duration_short(age_ms / 1000)
                ));
            }
            if !report.reasons.is_empty() {
                out.push_str(&format!("\n  reasons:  {}", report.reasons.join("; ")));
            }
            Ok(out)
        }
        OutputFormat::Markdown => {
            let slots = match (report.active_slots, report.slot_limit, report.queued) {
                (Some(a), Some(l), Some(q)) => format!("{a}/{l} active, {q} queued"),
                _ => "—".to_string(),
            };
            let rows = vec![
                vec!["State".into(), report.state.as_str().to_string()],
                vec!["Exit Code".into(), report.exit_code.to_string()],
                vec!["Reachable".into(), report.reachable.to_string()],
                vec!["Fresh".into(), report.fresh.to_string()],
                vec![
                    "PID".into(),
                    report
                        .daemon_pid
                        .map_or_else(|| "—".to_string(), |p| p.to_string()),
                ],
                vec![
                    "Pressure".into(),
                    report
                        .pressure_state
                        .map_or_else(|| "—".to_string(), |p| p.to_string()),
                ],
                vec![
                    "Hold Reason".into(),
                    report
                        .hold_reason
                        .clone()
                        .unwrap_or_else(|| "—".to_string()),
                ],
                vec!["Heavy Slots".into(), slots],
                vec![
                    "Oldest Wait".into(),
                    report
                        .oldest_wait_ms
                        .map_or_else(|| "—".to_string(), |ms| format_duration_short(ms / 1000)),
                ],
                vec![
                    "Status Age".into(),
                    report
                        .status_age_ms
                        .map_or_else(|| "—".to_string(), |ms| format_duration_short(ms / 1000)),
                ],
                vec![
                    "Reasons".into(),
                    if report.reasons.is_empty() {
                        "—".to_string()
                    } else {
                        report.reasons.join("; ")
                    },
                ],
            ];
            Ok(render_md_table(&["Field", "Value"], &rows))
        }
    }
}

fn escape_md_cell(raw: &str) -> String {
    let normalized = raw.replace(['\n', '\r'], " ");
    let trimmed = normalized.trim();
    if trimmed.is_empty() {
        "—".to_string()
    } else {
        trimmed.replace('\\', "\\\\").replace('|', "\\|")
    }
}

fn render_md_table(headers: &[&str], rows: &[Vec<String>]) -> String {
    let mut out = String::new();
    out.push_str("| ");
    out.push_str(
        &headers
            .iter()
            .map(|h| escape_md_cell(h))
            .collect::<Vec<_>>()
            .join(" | "),
    );
    out.push_str(" |\n| ");
    out.push_str(&vec!["---"; headers.len()].join(" | "));
    out.push_str(" |");
    for row in rows {
        out.push_str("\n| ");
        let cells: Vec<String> = (0..headers.len())
            .map(|i| {
                row.get(i)
                    .map_or_else(|| "—".to_string(), |c| escape_md_cell(c))
            })
            .collect();
        out.push_str(&cells.join(" | "));
        out.push_str(" |");
    }
    out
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

fn format_queue_class_breakdown(queue: &[QueuedRequest]) -> String {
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
        EVENT_SCHEMA_VERSION, HardwareTopology, Holder, JobProvenance, PolicyOverrideSet,
        PowerSource, PressureSignals, PressureState, QosTier, QueuedRequest, SlotRole,
        TelemetrySnapshot,
    };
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
                target_limit: 2,
                cooldown_remaining_ms: 0,
                hold_reason: None,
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
                        ..QueuedRequest::default()
                    },
                    QueuedRequest {
                        id: 74,
                        pid: 4301,
                        command: "nix build --out-link /repo/.direnv/profile".to_string(),
                        enqueued_at_ms: 140_000,
                        priority_class: PriorityClass::Batch,
                        task_epoch_ms: 140_000,
                        ..QueuedRequest::default()
                    },
                ],
                active_by_repo: std::collections::BTreeMap::new(),
            },
            fast_lane: crate::protocol::FastLaneStatus::default(),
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
                    cgroup_cpu_throttle_ratio: None,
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

    #[test]
    fn format_domain_event_renders_supervisor_and_pressure_lines() {
        let ev = GateDomainEvent {
            schema_version: EVENT_SCHEMA_VERSION,
            seq: 7,
            timestamp_ms: 10_000,
            payload: GateEventPayload::SupervisorChanged {
                action: "pause".to_string(),
                actor: "cli".to_string(),
                reason: "burst".to_string(),
                detail: "paused=[batch]".to_string(),
            },
        };
        assert_eq!(
            format_domain_event(&ev),
            "[#7] supervisor.changed pause by cli (paused=[batch]; reason: burst)"
        );
    }

    fn base_test_snapshot() -> StatusSnapshot {
        StatusSnapshot {
            schema_version: 2,
            updated_at_ms: 200_000,
            daemon_pid: 999,
            started_at_ms: 1_000,
            socket_path: "/tmp/rg.sock".to_string(),
            jobserver_fifo_path: "/tmp/rg.fifo".to_string(),
            heavy_slots: HeavySlotsStatus {
                active: 0,
                limit: 4,
                target_limit: 4,
                cooldown_remaining_ms: 0,
                hold_reason: None,
                queued: 0,
                cap_override: None,
                estimated_slot_duration_ms: None,
                holders: Vec::new(),
                queue: Vec::new(),
                active_by_repo: std::collections::BTreeMap::new(),
            },
            fast_lane: crate::protocol::FastLaneStatus {
                active: 0,
                limit: 2,
                paused_reason: None,
                holders: Vec::new(),
                denylisted_keys: Vec::new(),
            },
            jobserver: JobserverStatus {
                in_use: 0,
                available: 8,
                target: 8,
                pool_size: 8,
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
                    swap_headroom_gib: Some(64.0),
                    available_memory_pct: Some(72.0),
                    cpu_utilization: Some(0.25),
                    cgroup_cpu_throttle_ratio: None,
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
        }
    }

    fn assert_valid_gfm_tables(md: &str) {
        let mut saw_table = false;
        for line in md.lines() {
            let trimmed = line.trim();
            if !trimmed.starts_with('|') {
                continue;
            }
            saw_table = true;
            assert!(trimmed.ends_with('|'), "unclosed table row: {trimmed}");
            // Split on unescaped `|` characters only.
            let mut cells = Vec::new();
            let mut cur = String::new();
            let mut escaped = false;
            for ch in trimmed[1..trimmed.len() - 1].chars() {
                if escaped {
                    cur.push(ch);
                    escaped = false;
                } else if ch == '\\' {
                    cur.push(ch);
                    escaped = true;
                } else if ch == '|' {
                    cells.push(cur);
                    cur = String::new();
                } else {
                    cur.push(ch);
                }
            }
            cells.push(cur);
            for cell in &cells {
                assert!(
                    !cell.trim().is_empty(),
                    "empty GFM table cell found in row: {trimmed}"
                );
            }
        }
        assert!(saw_table, "expected at least one GFM table in:\n{md}");
    }

    #[test]
    fn status_markdown_empty_active_fast_lane_and_queued_have_valid_gfm_tables() {
        // 1. Empty idle online snapshot.
        let empty = base_test_snapshot();
        let md_empty = format_status_with_mode(
            &DaemonStatusRead::Online(Box::new(empty)),
            OutputFormat::Markdown,
        )
        .unwrap();
        assert_valid_gfm_tables(&md_empty);
        assert!(
            md_empty.contains("| Admission Hold | — |"),
            "md:\n{md_empty}"
        );
        assert!(!md_empty.contains("### Active Holders"));
        assert!(!md_empty.contains("### Fast-Lane Holders"));
        assert!(!md_empty.contains("### Queue"));

        // 2. Active holder + fast-lane holder + queued waiter with pipes and empty command.
        let mut busy = base_test_snapshot();
        busy.heavy_slots.active = 1;
        busy.heavy_slots.queued = 1;
        busy.heavy_slots.holders.push(Holder {
            id: 1,
            pid: 1001,
            command: "sh -c 'echo a | cat'".to_string(),
            acquired_at_ms: 190_000,
            qos: QosTier::Default,
            role: SlotRole::Primary,
            priority_class: PriorityClass::Normal,
            task_epoch_ms: 190_000,
            ..Holder::default()
        });
        busy.fast_lane.active = 1;
        busy.fast_lane.holders.push(Holder {
            id: 2,
            pid: 1002,
            command: "cargo check".to_string(),
            acquired_at_ms: 198_000,
            qos: QosTier::Default,
            role: SlotRole::FastLane,
            priority_class: PriorityClass::Interactive,
            task_epoch_ms: 198_000,
            ..Holder::default()
        });
        busy.heavy_slots.queue.push(QueuedRequest {
            id: 3,
            pid: 1003,
            command: "   ".to_string(),
            enqueued_at_ms: 195_000,
            priority_class: PriorityClass::Batch,
            task_epoch_ms: 195_000,
            ..QueuedRequest::default()
        });

        let md_busy = format_status_with_mode(
            &DaemonStatusRead::Online(Box::new(busy)),
            OutputFormat::Markdown,
        )
        .unwrap();
        assert_valid_gfm_tables(&md_busy);
        assert!(md_busy.contains("### Active Holders"), "md:\n{md_busy}");
        assert!(md_busy.contains("### Fast-Lane Holders"), "md:\n{md_busy}");
        assert!(md_busy.contains("### Queue"), "md:\n{md_busy}");
        assert!(
            md_busy.contains(r"sh -c 'echo a \| cat'"),
            "expected escaped pipe in:\n{md_busy}"
        );
        assert!(
            md_busy.contains("| 1 | batch | 5s | — | — | — |"),
            "expected placeholder cells in:\n{md_busy}"
        );

        // 3. Offline and Stale snapshots.
        let md_offline =
            format_status_with_mode(&DaemonStatusRead::Offline, OutputFormat::Markdown).unwrap();
        assert_valid_gfm_tables(&md_offline);
        let md_stale = format_status_with_mode(
            &DaemonStatusRead::Stale {
                status: Box::new(base_test_snapshot()),
                age_ms: 25_000,
                max_age_ms: 10_000,
            },
            OutputFormat::Markdown,
        )
        .unwrap();
        assert_valid_gfm_tables(&md_stale);
        assert!(md_stale.contains("| State | stale |"), "md:\n{md_stale}");
    }

    #[test]
    fn freshness_threshold_and_classifier_handle_liveness_and_staleness() {
        assert_eq!(status_stale_threshold_ms(Duration::from_secs(1)), 10_000);
        assert_eq!(status_stale_threshold_ms(Duration::from_secs(5)), 15_000);

        let snap = base_test_snapshot();
        assert!(matches!(
            classify_status_freshness(snap.clone(), false, 200_000, Duration::from_secs(1)),
            DaemonStatusRead::Offline
        ));
        assert!(matches!(
            classify_status_freshness(snap.clone(), true, 209_999, Duration::from_secs(1)),
            DaemonStatusRead::Online(_)
        ));
        match classify_status_freshness(snap, true, 210_001, Duration::from_secs(1)) {
            DaemonStatusRead::Stale {
                age_ms, max_age_ms, ..
            } => {
                assert_eq!(age_ms, 10_001);
                assert_eq!(max_age_ms, 10_000);
            }
            other => panic!("expected Stale, got {other:?}"),
        }
    }

    #[test]
    fn evaluate_health_and_markdown_cover_exit_codes_0_1_2() {
        let healthy_snap = base_test_snapshot();
        let healthy = evaluate_health(
            &DaemonStatusRead::Online(Box::new(healthy_snap.clone())),
            Ok(999),
            600_000,
            201_000,
        );
        assert_eq!(healthy.state, HealthState::Healthy);
        assert_eq!(healthy.exit_code, 0);
        assert_valid_gfm_tables(&format_health(&healthy, OutputFormat::Markdown).unwrap());

        let mut held_snap = healthy_snap.clone();
        held_snap.heavy_slots.hold_reason =
            Some(crate::core::AdmissionHoldReason::MemoryPressureWarning);
        let degraded_hold = evaluate_health(
            &DaemonStatusRead::Online(Box::new(held_snap)),
            Ok(999),
            600_000,
            201_000,
        );
        assert_eq!(degraded_hold.state, HealthState::Degraded);
        assert_eq!(degraded_hold.exit_code, 1);

        let mut starved_snap = healthy_snap.clone();
        starved_snap.heavy_slots.queued = 1;
        starved_snap.heavy_slots.queue.push(QueuedRequest {
            id: 1,
            pid: 42,
            command: "nix build .#slow".to_string(),
            enqueued_at_ms: 0,
            priority_class: PriorityClass::Normal,
            task_epoch_ms: 0,
            ..QueuedRequest::default()
        });
        let degraded_starved = evaluate_health(
            &DaemonStatusRead::Online(Box::new(starved_snap)),
            Ok(999),
            60_000,
            201_000,
        );
        assert_eq!(degraded_starved.state, HealthState::Degraded);
        assert_eq!(degraded_starved.exit_code, 1);

        let unreachable = evaluate_health(
            &DaemonStatusRead::Online(Box::new(healthy_snap.clone())),
            Err("connection refused | socket missing".to_string()),
            600_000,
            201_000,
        );
        assert_eq!(unreachable.state, HealthState::Unreachable);
        assert_eq!(unreachable.exit_code, 2);
        let md_unreach = format_health(&unreachable, OutputFormat::Markdown).unwrap();
        assert_valid_gfm_tables(&md_unreach);
        assert!(md_unreach.contains(r"\|"), "md:\n{md_unreach}");

        let stale = evaluate_health(
            &DaemonStatusRead::Stale {
                status: Box::new(healthy_snap.clone()),
                age_ms: 30_000,
                max_age_ms: 10_000,
            },
            Ok(999),
            600_000,
            230_000,
        );
        assert_eq!(stale.state, HealthState::Stale);
        assert_eq!(stale.exit_code, 2);
        assert_valid_gfm_tables(&format_health(&stale, OutputFormat::Markdown).unwrap());

        // Startup warmup without a real pressure hold or starvation stays Healthy (exit 0).
        let mut warmup_snap = healthy_snap.clone();
        warmup_snap.pressure.signals.warmed_up = false;
        warmup_snap.admission_blocked_reason = Some("warming up telemetry (5s)".to_string());
        let warmup_health = evaluate_health(
            &DaemonStatusRead::Online(Box::new(warmup_snap)),
            Ok(999),
            600_000,
            201_000,
        );
        assert_eq!(warmup_health.state, HealthState::Healthy);
        assert_eq!(warmup_health.exit_code, 0);

        // PID mismatch between Pong and status.json is reported Stale (exit 2).
        let pid_mismatch = evaluate_health(
            &DaemonStatusRead::Online(Box::new(healthy_snap)),
            Ok(1234),
            600_000,
            201_000,
        );
        assert_eq!(pid_mismatch.state, HealthState::Stale);
        assert_eq!(pid_mismatch.exit_code, 2);
        assert!(
            pid_mismatch
                .reasons
                .iter()
                .any(|r| r.contains("PID mismatch")),
            "reasons: {:?}",
            pid_mismatch.reasons
        );
    }

    #[test]
    fn escape_md_cell_escapes_backslashes_before_pipes() {
        assert_eq!(escape_md_cell(r"rg 'a\|b'"), r"rg 'a\\\|b'");
        assert_eq!(escape_md_cell("   "), "—");
    }
}
