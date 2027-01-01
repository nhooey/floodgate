use super::{
    DaemonStatusRead, OutputFormat, format_duration_short, format_queue_class_breakdown,
    render_md_table, truncate_command,
};
use crate::core::{Holder, HolderStallState, HumanIdleReading, WorkerVisibility};
use std::io;
use std::path::Path;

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

#[cfg(test)]
mod tests {
    use super::super::test_support::{assert_valid_gfm_tables, base_test_snapshot};
    use super::*;
    use crate::core::{
        HardwareTopology, PolicyOverrideSet, PowerSource, PressureSignals, PressureState,
        PriorityClass, QosTier, QueuedRequest, SlotRole, TelemetrySnapshot,
    };
    use crate::protocol::{
        HeavySlotsStatus, IdleStatus, JobserverStatus, PressureStatus, StatusSnapshot,
    };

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
}
