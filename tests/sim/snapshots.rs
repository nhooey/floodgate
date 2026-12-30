use crate::engine::{GIB_U64, apple_silicon_topology};
use cli_plugin_config::NamedYaml;
use floodgate::config::Config;
use floodgate::core::{
    AdmissionHoldReason, Holder, HolderHealth, HolderStallState, HumanIdleReading, JobProvenance,
    MemoryPressure, PolicyOverrideSet, PowerSource, PressureSignals, PressureState, PriorityClass,
    QosTier, QueueBlockReason, QueuedRequest, SlotRole, TelemetrySnapshot, ThermalState,
    WorkerVisibility,
};
use floodgate::format::{
    DaemonStatusRead, OutputFormat, evaluate_health, format_health, format_status_with_mode,
};
use floodgate::protocol::{
    FastLaneStatus, HeavySlotsStatus, IdleStatus, JobserverStatus, PressureStatus,
    STATUS_SCHEMA_VERSION, StatusSnapshot,
};
use std::collections::BTreeMap;

fn deterministic_online_snapshot() -> StatusSnapshot {
    let mut active_by_repo = BTreeMap::new();
    active_by_repo.insert("/work/alpha".to_string(), 1);

    StatusSnapshot {
        schema_version: STATUS_SCHEMA_VERSION,
        updated_at_ms: 1_700_000_120_000,
        daemon_pid: 4242,
        started_at_ms: 1_700_000_000_000,
        socket_path: "/run/user/1000/floodgate/daemon.sock".to_string(),
        jobserver_fifo_path: "/run/user/1000/floodgate/jobserver.fifo".to_string(),
        heavy_slots: HeavySlotsStatus {
            active: 1,
            limit: 2,
            target_limit: 2,
            cooldown_remaining_ms: 0,
            hold_reason: None,
            queued: 1,
            cap_override: None,
            estimated_slot_duration_ms: Some(45_000),
            holders: vec![Holder {
                id: 7,
                pid: 5101,
                command: "cargo build --release".to_string(),
                acquired_at_ms: 100_000,
                qos: QosTier::Default,
                role: SlotRole::Primary,
                priority_class: PriorityClass::Normal,
                task_epoch_ms: 99_000,
                child_pid: Some(5102),
                fifo_path: Some("/run/user/1000/floodgate/slot-7.fifo".to_string()),
                provenance: JobProvenance {
                    cwd: Some("/work/alpha".to_string()),
                    repo_root: Some("/work/alpha".to_string()),
                    tool: Some("cargo".to_string()),
                    subcommand: Some("build".to_string()),
                    initiator: Some("codex".to_string()),
                    label: None,
                },
                health: HolderHealth {
                    wait_ms: 0,
                    cpu_pct: Some(74.5),
                    rss_bytes: Some(512 * 1024 * 1024),
                    peak_rss_bytes: Some(640 * 1024 * 1024),
                    process_count: Some(4),
                    cpu_idle_since_ms: None,
                    last_cpu_sample: Some((120_000, 9_500_000_000)),
                    worker_visibility: WorkerVisibility::LocalSubtree,
                    stall_state: HolderStallState::Active,
                    same_repo_waiters: 0,
                },
            }],
            queue: vec![QueuedRequest {
                id: 8,
                pid: 5201,
                command: "nix flake check".to_string(),
                enqueued_at_ms: 112_000,
                priority_class: PriorityClass::Normal,
                task_epoch_ms: 112_000,
                provenance: JobProvenance {
                    cwd: Some("/work/beta".to_string()),
                    repo_root: Some("/work/beta".to_string()),
                    tool: Some("nix".to_string()),
                    subcommand: Some("flake check".to_string()),
                    initiator: None,
                    label: None,
                },
                blocked_by: Some(QueueBlockReason::LaunchCooldown),
                fast_lane_hint: false,
            }],
            active_by_repo,
        },
        fast_lane: FastLaneStatus {
            active: 1,
            limit: 2,
            paused_reason: None,
            holders: vec![Holder {
                id: 9,
                pid: 5301,
                command: "cargo check --all-targets".to_string(),
                acquired_at_ms: 118_000,
                qos: QosTier::Default,
                role: SlotRole::FastLane,
                priority_class: PriorityClass::Normal,
                task_epoch_ms: 118_000,
                child_pid: Some(5302),
                fifo_path: None,
                provenance: JobProvenance {
                    cwd: Some("/work/gamma".to_string()),
                    repo_root: Some("/work/gamma".to_string()),
                    tool: Some("cargo".to_string()),
                    subcommand: Some("check".to_string()),
                    initiator: None,
                    label: None,
                },
                health: HolderHealth {
                    wait_ms: 0,
                    cpu_pct: Some(22.0),
                    rss_bytes: Some(128 * 1024 * 1024),
                    peak_rss_bytes: Some(128 * 1024 * 1024),
                    process_count: Some(2),
                    cpu_idle_since_ms: None,
                    last_cpu_sample: Some((120_000, 440_000_000)),
                    worker_visibility: WorkerVisibility::LocalSubtree,
                    stall_state: HolderStallState::Active,
                    same_repo_waiters: 0,
                },
            }],
            denylisted_keys: Vec::new(),
        },
        jobserver: JobserverStatus {
            in_use: 4,
            available: 6,
            target: 10,
            pool_size: 10,
            cap_override: None,
        },
        pressure: PressureStatus {
            state: PressureState::Normal,
            since_ms: 0,
            reasons: Vec::new(),
            signals: PressureSignals {
                raw_state: PressureState::Normal,
                swapin_mib_per_s: 0.0,
                swapout_mib_per_s: 0.0,
                decompress_mib_per_s: 0.0,
                swap_headroom_gib: Some(76.0),
                available_memory_pct: Some(68.0),
                cpu_utilization: Some(0.54),
                cgroup_cpu_throttle_ratio: None,
                warmed_up: true,
                exit_condition: None,
            },
        },
        idle: IdleStatus {
            human_idle: HumanIdleReading::Idle {
                duration_ms: 180_000,
            },
            power_source: PowerSource::Ac,
            active_lease: None,
        },
        telemetry: TelemetrySnapshot {
            timestamp_ms: 120_000,
            memory_pressure: MemoryPressure::Normal,
            thermal_state: ThermalState::Nominal,
            compressor_bytes: 2 * GIB_U64,
            internal_bytes: 9 * GIB_U64,
            purgeable_bytes: GIB_U64,
            swap_used_bytes: 0,
            swap_total_bytes: 0,
            load_avg_1m: 3.25,
            cpu_utilization: Some(0.54),
            page_size_bytes: 16_384,
            raw_pressure_level: 1,
            memorystatus_level: Some(68),
            swapfile_cnt: 0,
            swapfile_limit: 100,
            swapfile_size_max: GIB_U64,
            vm_volume_free_bytes: 176 * GIB_U64,
            ..TelemetrySnapshot::default()
        },
        topology: apple_silicon_topology(),
        recommended_qos: QosTier::Default,
        admission_blocked_reason: None,
        overrides: PolicyOverrideSet::default(),
        subscribers: Vec::new(),
    }
}

fn deterministic_degraded_snapshot() -> StatusSnapshot {
    let mut snap = deterministic_online_snapshot();
    snap.heavy_slots.limit = 0;
    snap.heavy_slots.hold_reason = Some(AdmissionHoldReason::MemoryPressureWarning);
    snap.pressure.state = PressureState::Pressured;
    snap.pressure.reasons = vec!["kernel memory pressure warning".to_string()];
    snap.pressure.signals.raw_state = PressureState::Pressured;
    snap.pressure.signals.available_memory_pct = Some(14.0);
    snap.pressure.signals.swapout_mib_per_s = 64.0;
    snap.pressure.signals.exit_condition =
        Some("resumes at 1 slot(s) after memory pressure warning clears for 5s".to_string());
    snap.telemetry.memory_pressure = MemoryPressure::Warning;
    snap.telemetry.raw_pressure_level = 2;
    snap.admission_blocked_reason = Some(
        "kernel memory pressure warning; resumes at 1 slot(s) after memory pressure warning clears for 5s"
            .to_string(),
    );
    snap.fast_lane.denylisted_keys = vec!["cargo:check".to_string()];
    snap
}

#[test]
fn snapshot_status_json_online() {
    let read = DaemonStatusRead::Online(Box::new(deterministic_online_snapshot()));
    let rendered = format_status_with_mode(&read, OutputFormat::Json).unwrap();
    insta::with_settings!({
        snapshot_path => "../snapshots",
        prepend_module_to_snapshot => false,
    }, {
        insta::assert_snapshot!("status_json_online", rendered);
    });
}

#[test]
fn snapshot_status_markdown_online() {
    let read = DaemonStatusRead::Online(Box::new(deterministic_online_snapshot()));
    let rendered = format_status_with_mode(&read, OutputFormat::Markdown).unwrap();
    insta::with_settings!({
        snapshot_path => "../snapshots",
        prepend_module_to_snapshot => false,
    }, {
        insta::assert_snapshot!("status_markdown_online", rendered);
    });
}

#[test]
fn snapshot_health_json_healthy_and_degraded() {
    let healthy_snap = deterministic_online_snapshot();
    let healthy_read = DaemonStatusRead::Online(Box::new(healthy_snap.clone()));
    let healthy_report = evaluate_health(&healthy_read, Ok(4242), 600_000, 1_700_000_120_500);
    let healthy_json = format_health(&healthy_report, OutputFormat::Json).unwrap();

    let degraded_snap = deterministic_degraded_snapshot();
    let degraded_read = DaemonStatusRead::Online(Box::new(degraded_snap));
    let degraded_report = evaluate_health(&degraded_read, Ok(4242), 600_000, 1_700_000_120_500);
    let degraded_json = format_health(&degraded_report, OutputFormat::Json).unwrap();

    insta::with_settings!({
        snapshot_path => "../snapshots",
        prepend_module_to_snapshot => false,
    }, {
        insta::assert_snapshot!("health_json_healthy", healthy_json);
        insta::assert_snapshot!("health_json_degraded", degraded_json);
    });
}

#[test]
fn snapshot_config_show_provenance() {
    let user_yaml = "sampling:\n  warmup: 7s\nconcurrency:\n  max-slots: 6\n";
    let mut env_vars = BTreeMap::new();
    env_vars.insert("FLOODGATE__SAMPLING__TICK".to_string(), "2s".to_string());
    env_vars.insert(
        "FLOODGATE__CONCURRENCY__LAUNCH_COOLDOWN".to_string(),
        "6s".to_string(),
    );

    let loaded = Config::load_from_loaded(
        Some(NamedYaml {
            label: "/etc/floodgate/config.yaml",
            yaml: user_yaml,
        }),
        &env_vars,
    )
    .expect("load layered config");
    let rendered = loaded
        .render_annotated_yaml()
        .expect("render annotated YAML");

    insta::with_settings!({
        snapshot_path => "../snapshots",
        prepend_module_to_snapshot => false,
    }, {
        insta::assert_snapshot!("config_show_provenance", rendered);
    });
}
