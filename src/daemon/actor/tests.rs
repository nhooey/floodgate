use super::*;
use crate::core::{
    HumanIdleReading, HysteresisDurations, MemoryPressure, PolicyConfig, PowerSource,
    ProcessTreeMetrics, ThermalState,
};
use crate::paths::GatePaths;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

pub(super) struct FakeClock {
    now_ms: AtomicU64,
}

impl FakeClock {
    pub(super) fn new(initial_ms: u64) -> Arc<Self> {
        Arc::new(Self {
            now_ms: AtomicU64::new(initial_ms),
        })
    }

    pub(super) fn advance(&self, delta_ms: u64) {
        self.now_ms.fetch_add(delta_ms, Ordering::SeqCst);
    }
}

impl MonotonicClock for FakeClock {
    fn now_ms(&self) -> u64 {
        self.now_ms.load(Ordering::SeqCst)
    }
}

pub(super) struct CountingTelemetry {
    topology: HardwareTopology,
    clock: Arc<FakeClock>,
    active_builds: AtomicUsize,
    scan_calls: AtomicUsize,
}

impl CountingTelemetry {
    pub(super) fn new(clock: Arc<FakeClock>) -> Arc<Self> {
        Arc::new(Self {
            topology: HardwareTopology {
                perf_cores: 8,
                efficiency_cores: 4,
                total_memory_bytes: 32 * 1024 * 1024 * 1024,
            },
            clock,
            active_builds: AtomicUsize::new(0),
            scan_calls: AtomicUsize::new(0),
        })
    }

    pub(super) fn scan_calls(&self) -> usize {
        self.scan_calls.load(Ordering::SeqCst)
    }
}

impl TelemetrySource for CountingTelemetry {
    fn topology(&self) -> HardwareTopology {
        self.topology
    }

    fn sample(&self) -> TelemetrySnapshot {
        TelemetrySnapshot {
            timestamp_ms: self.clock.now_ms(),
            memory_pressure: MemoryPressure::Normal,
            thermal_state: ThermalState::Nominal,
            raw_pressure_level: 1,
            memorystatus_level: Some(75),
            ..TelemetrySnapshot::default()
        }
    }

    fn count_active_build_processes(&self) -> usize {
        self.scan_calls.fetch_add(1, Ordering::SeqCst);
        self.active_builds.load(Ordering::SeqCst)
    }
}

pub(super) struct CountingSampler {
    calls: AtomicUsize,
}

impl CountingSampler {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
        })
    }

    pub(super) fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

impl ProcessTreeSampler for CountingSampler {
    fn sample_tree(&self, _root_pid: u32, now_ms: u64) -> Option<ProcessTreeMetrics> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Some(ProcessTreeMetrics {
            sample_ts_ms: now_ms,
            total_cpu_ns: 1_000_000,
            rss_bytes: 64 * 1024 * 1024,
            process_count: 1,
        })
    }
}

pub(super) fn make_test_actor(
    dir: &std::path::Path,
    clock: Arc<FakeClock>,
    telemetry: Arc<CountingTelemetry>,
    sampler: Arc<CountingSampler>,
) -> DaemonActor {
    let mut policy = PolicyConfig::default();
    policy.sampling.warmup = Duration::ZERO;
    policy.hysteresis.escalate_after = HysteresisDurations::ZERO;
    policy.hysteresis.relax_after = HysteresisDurations::ZERO;
    policy.concurrency.min_slots = 2;
    policy.concurrency.max_slots = 2;
    policy.concurrency.launch_cooldown = Duration::ZERO;
    policy.concurrency.recovery_dwell = Duration::ZERO;
    policy.health.sample_interval = Duration::from_secs(5);

    let paths = GatePaths {
        socket_path: dir.join("daemon.sock"),
        status_file: dir.join("status.json"),
        jobserver_fifo: dir.join("jobserver.fifo"),
    };
    let topology = telemetry.topology();
    let last_sample = telemetry.sample();
    let controller = ControllerState::new(&last_sample, &topology, &policy);
    let state = GateState::new();
    let budget = compute_budget(&topology, &controller, &policy, &state.overrides, 0, None);
    let jobserver =
        FifoJobserver::create(paths.jobserver_fifo.clone(), budget.jobserver_token_target)
            .unwrap()
            .with_leak_grace(Duration::from_secs(3));

    DaemonActor::new(
        DaemonConfig {
            paths,
            policy,
            tick_interval: Duration::from_secs(1),
            leak_grace: Duration::from_secs(3),
        },
        telemetry,
        sampler,
        clock,
        None,
        topology,
        last_sample,
        IdleTelemetrySnapshot::default(),
        controller,
        state,
        budget,
        jobserver,
        1_000,
        std::process::id(),
    )
}

#[test]
fn injected_monotonic_clock_drives_override_ttl_and_health_sampling() {
    let tmp = tempfile::tempdir().unwrap();
    let clock = FakeClock::new(50_000);
    let telemetry = CountingTelemetry::new(clock.clone());
    let sampler = CountingSampler::new();
    let mut actor = make_test_actor(tmp.path(), clock.clone(), telemetry, sampler.clone());

    // Apply a 10s override cap and acquire a slot.
    let (override_tx, mut override_rx) = oneshot::channel();
    actor.handle_command(DaemonCommand::SetOverride {
        patch: OverridePatch {
            heavy_slots: Some(1),
            ttl_ms: Some(10_000),
            actor: "test".to_string(),
            reason: "ttl check".to_string(),
            ..OverridePatch::default()
        },
        reply: override_tx,
    });
    assert!(matches!(
        override_rx.try_recv().unwrap(),
        ServerMessage::OverridesUpdated {
            heavy_slot_limit: 1,
            ..
        }
    ));

    let (queued_tx, _queued_rx) = mpsc::channel(8);
    let (decision_tx, mut decision_rx) = oneshot::channel();
    actor.handle_command(DaemonCommand::Acquire {
        client_id: 1,
        pid: 4242,
        command: "cargo test".to_string(),
        priority_class: PriorityClass::Normal,
        task_epoch_ms: None,
        ancestor_pids: Vec::new(),
        provenance: JobProvenance::default(),
        fast_lane_hint: false,
        outbox: ClientOutbox {
            queued_tx,
            decision_tx: Some(decision_tx),
        },
    });
    assert!(matches!(
        decision_rx.try_recv().unwrap(),
        ServerMessage::Granted { slot_id: 1, .. }
    ));

    // Tick at t=51_000 -> first health sample runs.
    clock.advance(1_000);
    actor.handle_telemetry_tick();
    assert_eq!(sampler.calls(), 1);
    assert_eq!(actor.budget.heavy_slot_limit, 1);

    // Tick at t=54_000 (+3s < 5s health_sample_interval) -> health sampler skipped.
    clock.advance(3_000);
    actor.handle_telemetry_tick();
    assert_eq!(sampler.calls(), 1);

    // Tick at t=56_000 (+5s since last health sample) -> health sampler runs again.
    clock.advance(2_000);
    actor.handle_telemetry_tick();
    assert_eq!(sampler.calls(), 2);

    // Advance past 10s override TTL (t=60_000) -> override expires automatically.
    clock.advance(4_000);
    actor.handle_telemetry_tick();
    assert!(actor.state.overrides.is_empty());
    assert_eq!(actor.budget.heavy_slot_limit, 2);
}

#[test]
fn expired_override_grants_waiter_even_when_subscribe_rejected_at_capacity() {
    let tmp = tempfile::tempdir().unwrap();
    let clock = FakeClock::new(10_000);
    let telemetry = CountingTelemetry::new(clock.clone());
    let sampler = CountingSampler::new();
    let mut actor = make_test_actor(tmp.path(), clock.clone(), telemetry, sampler);
    actor.config.policy.events.max_subscribers = 1;

    // Fill the 1 allowed subscriber slot.
    let (sub1_tx, mut sub1_rx) = oneshot::channel();
    actor.handle_command(DaemonCommand::Subscribe {
        client_id: 100,
        where_expr: "true".to_string(),
        since_seq: None,
        reply: sub1_tx,
    });
    assert!(sub1_rx.try_recv().unwrap().is_ok());

    // Hold admissions with a 5s heavy_slots=0 override and enqueue a waiter.
    let (ov_tx, mut ov_rx) = oneshot::channel();
    actor.handle_command(DaemonCommand::SetOverride {
        patch: OverridePatch {
            heavy_slots: Some(0),
            ttl_ms: Some(5_000),
            actor: "test".to_string(),
            reason: "temporary hold".to_string(),
            ..OverridePatch::default()
        },
        reply: ov_tx,
    });
    assert!(matches!(
        ov_rx.try_recv().unwrap(),
        ServerMessage::OverridesUpdated {
            heavy_slot_limit: 0,
            ..
        }
    ));

    let (queued_tx, mut queued_rx) = mpsc::channel(8);
    let (decision_tx, mut decision_rx) = oneshot::channel();
    actor.handle_command(DaemonCommand::Acquire {
        client_id: 42,
        pid: 4242,
        command: "cargo build".to_string(),
        priority_class: PriorityClass::Normal,
        task_epoch_ms: None,
        ancestor_pids: Vec::new(),
        provenance: JobProvenance::default(),
        fast_lane_hint: false,
        outbox: ClientOutbox {
            queued_tx,
            decision_tx: Some(decision_tx),
        },
    });
    assert!(matches!(
        queued_rx.try_recv().unwrap(),
        ServerMessage::Queued { .. }
    ));
    assert!(decision_rx.try_recv().is_err());

    // Advance past the 5s TTL and send a second Subscribe that will be rejected at capacity.
    clock.advance(6_000);
    let (sub2_tx, mut sub2_rx) = oneshot::channel();
    actor.handle_command(DaemonCommand::Subscribe {
        client_id: 101,
        where_expr: "true".to_string(),
        since_seq: None,
        reply: sub2_tx,
    });

    // Second subscribe was rejected, YET the waiting client #42 still received Granted + FIFO!
    assert!(sub2_rx.try_recv().unwrap().is_err());
    let grant_msg = decision_rx
        .try_recv()
        .expect("admitted waiter must receive ServerMessage::Granted even on rejected Subscribe");
    assert!(matches!(
        grant_msg,
        ServerMessage::Granted {
            slot_id: 42,
            jobserver_fifo: Some(_),
            ..
        }
    ));
    assert_eq!(actor.state.active_holders.len(), 1);
    assert!(actor.slot_fifos.contains_key(&42));
}

#[test]
fn subscribe_replay_includes_both_override_expired_and_slot_granted_together() {
    let tmp = tempfile::tempdir().unwrap();
    let clock = FakeClock::new(10_000);
    let telemetry = CountingTelemetry::new(clock.clone());
    let sampler = CountingSampler::new();
    let mut actor = make_test_actor(tmp.path(), clock.clone(), telemetry, sampler);

    let (ov_tx, _ov_rx) = oneshot::channel();
    actor.handle_command(DaemonCommand::SetOverride {
        patch: OverridePatch {
            heavy_slots: Some(0),
            ttl_ms: Some(5_000),
            actor: "test".to_string(),
            reason: "hold".to_string(),
            ..OverridePatch::default()
        },
        reply: ov_tx,
    });

    let (queued_tx, _queued_rx) = mpsc::channel(8);
    let (decision_tx, mut decision_rx) = oneshot::channel();
    actor.handle_command(DaemonCommand::Acquire {
        client_id: 7,
        pid: 7007,
        command: "cargo check".to_string(),
        priority_class: PriorityClass::Normal,
        task_epoch_ms: None,
        ancestor_pids: Vec::new(),
        provenance: JobProvenance::default(),
        fast_lane_hint: false,
        outbox: ClientOutbox {
            queued_tx,
            decision_tx: Some(decision_tx),
        },
    });

    // Expire override on the exact Subscribe call requesting replay from seq 0.
    clock.advance(6_000);
    let (sub_tx, mut sub_rx) = oneshot::channel();
    actor.handle_command(DaemonCommand::Subscribe {
        client_id: 200,
        where_expr: "true".to_string(),
        since_seq: Some(0),
        reply: sub_tx,
    });

    let reg = sub_rx
        .try_recv()
        .unwrap()
        .expect("subscribe should succeed");
    let kinds: Vec<&str> = reg
        .replay
        .expect("replay slice present")
        .events
        .iter()
        .map(GateDomainEvent::kind)
        .collect();
    assert!(
        kinds.contains(&"supervisor.changed") && kinds.contains(&"slot.granted"),
        "replay must include both override_expired and slot.granted together, got {kinds:?}"
    );
    assert!(matches!(
        decision_rx.try_recv().unwrap(),
        ServerMessage::Granted { slot_id: 7, .. }
    ));
}

#[test]
fn stale_background_idle_refresh_cannot_overwrite_newer_on_demand_sample() {
    let tmp = tempfile::tempdir().unwrap();
    let clock = FakeClock::new(10_000);
    let telemetry = CountingTelemetry::new(clock.clone());
    let sampler = CountingSampler::new();
    let mut actor = make_test_actor(tmp.path(), clock, telemetry, sampler);

    // Capture generation before an on-demand TryAcquireIdle arrives.
    let started_gen = actor.idle_sample_generation();
    let fresh_busy = IdleTelemetrySnapshot {
        human_idle: HumanIdleReading::Idle { duration_ms: 0 },
        power_source: PowerSource::Ac,
    };
    let (reply_tx, mut reply_rx) = oneshot::channel();
    actor.handle_command(DaemonCommand::TryAcquireIdle {
        client_id: 50,
        pid: 5050,
        command: "idle-maint".to_string(),
        idle_req: IdleAdmissionRequest {
            min_human_idle_ms: 600_000,
            require_ac: true,
            headless_is_idle: true,
        },
        idle_sample: fresh_busy,
        provenance: JobProvenance::default(),
        reply: reply_tx,
    });
    assert!(matches!(
        reply_rx.try_recv().unwrap(),
        ServerMessage::Denied { .. }
    ));
    assert_eq!(actor.last_idle_sample, fresh_busy);

    // Stale background refresh started at `started_gen` finishes with an older idle reading -> ignored!
    let stale_idle = IdleTelemetrySnapshot {
        human_idle: HumanIdleReading::Idle {
            duration_ms: 900_000,
        },
        power_source: PowerSource::Ac,
    };
    actor.update_idle_sample(stale_idle, started_gen);
    assert_eq!(actor.last_idle_sample, fresh_busy);

    // Fresh background refresh matching current generation updates normally.
    let current_gen = actor.idle_sample_generation();
    actor.update_idle_sample(stale_idle, current_gen);
    assert_eq!(actor.last_idle_sample, stale_idle);
}
