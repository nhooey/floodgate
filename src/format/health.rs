use super::{DaemonStatusRead, OutputFormat, format_duration_short, render_md_table};
use crate::core::PressureState;
use crate::protocol::StatusSnapshot;
use serde::Serialize;
use std::io;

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

#[cfg(test)]
mod tests {
    use super::super::test_support::{assert_valid_gfm_tables, base_test_snapshot};
    use super::*;
    use crate::core::{PriorityClass, QueuedRequest};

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
}
