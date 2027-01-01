#![forbid(unsafe_code)]

mod health;
mod status;

pub use health::{HealthReport, HealthState, evaluate_health, format_health};
pub use status::{format_status, format_status_with_mode};

use crate::core::{
    GateDomainEvent, GateEventPayload, HolderSummary, MemoryPressure, PriorityClass, QueuedRequest,
    ThermalState,
};
use crate::protocol::StatusSnapshot;
use std::path::PathBuf;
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

pub(super) fn escape_md_cell(raw: &str) -> String {
    let normalized = raw.replace(['\n', '\r'], " ");
    let trimmed = normalized.trim();
    if trimmed.is_empty() {
        "—".to_string()
    } else {
        trimmed.replace('\\', "\\\\").replace('|', "\\|")
    }
}

pub(super) fn render_md_table(headers: &[&str], rows: &[Vec<String>]) -> String {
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

pub(super) fn format_queue_class_breakdown(queue: &[QueuedRequest]) -> String {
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

pub(super) fn truncate_command(command: &str, max_chars: usize) -> String {
    let trimmed = command.trim();
    if trimmed.chars().count() <= max_chars {
        trimmed.to_string()
    } else {
        let keep = max_chars.saturating_sub(3);
        let prefix: String = trimmed.chars().take(keep).collect();
        format!("{prefix}...")
    }
}

pub(super) fn format_duration_short(total_secs: u64) -> String {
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
pub(super) mod test_support {
    use crate::core::{
        HardwareTopology, HumanIdleReading, PolicyOverrideSet, PowerSource, PressureSignals,
        PressureState, QosTier, TelemetrySnapshot,
    };
    use crate::protocol::{
        FastLaneStatus, HeavySlotsStatus, IdleStatus, JobserverStatus, PressureStatus,
        StatusSnapshot,
    };

    pub(super) fn base_test_snapshot() -> StatusSnapshot {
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
            fast_lane: FastLaneStatus {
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

    pub(super) fn assert_valid_gfm_tables(md: &str) {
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
}

#[cfg(test)]
mod tests {
    use super::test_support::base_test_snapshot;
    use super::*;
    use crate::core::{EVENT_SCHEMA_VERSION, JobProvenance, QosTier, SlotRole};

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
    fn escape_md_cell_escapes_backslashes_before_pipes() {
        assert_eq!(escape_md_cell(r"rg 'a\|b'"), r"rg 'a\\\|b'");
        assert_eq!(escape_md_cell("   "), "—");
    }
}
