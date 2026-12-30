#![forbid(unsafe_code)]

use crate::core::{
    GateDomainEvent, GateEventPayload, HolderStallState, HolderSummary, HumanIdleReading,
    MemoryPressure, PriorityClass, QueuedRequest, ThermalState, WorkerVisibility,
};
use crate::protocol::StatusSnapshot;
use std::io;
use std::path::{Path, PathBuf};

/// Result of reading the daemon's atomic status snapshot.
#[derive(Debug, Clone)]
pub enum DaemonStatusRead {
    Online(Box<StatusSnapshot>),
    Offline,
    PermissionDenied { path: PathBuf, error: String },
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
}
