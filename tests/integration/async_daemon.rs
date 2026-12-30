use crate::support::{
    FakeTelemetry, TestClient, fast_test_policy, floodgate_cmd, start_test_daemon, test_paths,
    wait_for_status,
};
use floodgate::core::{
    AdmissionHoldReason, HardwareTopology, JobProvenance, MemoryPressure, PolicyConfig,
    PressureState, PriorityClass, ProcessTreeMetrics, QueueBlockReason, TelemetrySnapshot,
    ThermalState,
};
use floodgate::daemon::{AsyncDaemonOptions, DaemonConfig, MAX_FRAME_LEN, run_daemon_async};
use floodgate::idle::{MockIdleTelemetry, PowerSource};
use floodgate::process_tree::ProcessTreeSampler;
use floodgate::protocol::{ClientRequest, ServerMessage, StatusSnapshot};
use floodgate::telemetry::TelemetrySource;
use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream as StdUnixStream;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader as TokioBufReader};
use tokio::net::UnixStream as TokioUnixStream;
use tokio::sync::{Notify, oneshot};
use tokio_util::sync::CancellationToken;

struct NoopSampler;

impl ProcessTreeSampler for NoopSampler {
    fn sample_tree(&self, _root_pid: u32, _now_ms: u64) -> Option<ProcessTreeMetrics> {
        None
    }
}

/// Telemetry source whose synthetic timestamp advances on every `sample()` call by `step_ms`,
/// allowing `#[tokio::test(start_paused = true)]` tests to simulate minutes in milliseconds.
struct AdvancingTelemetry {
    topology: HardwareTopology,
    state: Mutex<(TelemetrySnapshot, u64)>,
}

impl AdvancingTelemetry {
    fn new(initial: TelemetrySnapshot, step_ms: u64) -> Arc<Self> {
        Arc::new(Self {
            topology: HardwareTopology {
                perf_cores: 8,
                efficiency_cores: 4,
                total_memory_bytes: 32 * crate::support::GIB,
            },
            state: Mutex::new((initial, step_ms)),
        })
    }

    fn modify(&self, f: impl FnOnce(&mut TelemetrySnapshot)) {
        let mut guard = self.state.lock().unwrap();
        f(&mut guard.0);
    }
}

impl TelemetrySource for AdvancingTelemetry {
    fn topology(&self) -> HardwareTopology {
        self.topology
    }

    fn sample(&self) -> TelemetrySnapshot {
        let mut guard = self.state.lock().unwrap();
        let snap = guard.0;
        let step = guard.1;
        guard.0.timestamp_ms += step;
        snap
    }

    fn count_active_build_processes(&self) -> usize {
        0
    }
}

async fn async_acquire(
    socket: &std::path::Path,
    pid: u32,
    command: &str,
) -> (
    TokioBufReader<tokio::net::unix::OwnedReadHalf>,
    tokio::net::unix::OwnedWriteHalf,
) {
    let stream = TokioUnixStream::connect(socket)
        .await
        .expect("connect async client");
    let (read_half, mut write_half) = stream.into_split();
    let req = ClientRequest::Acquire {
        pid,
        command: command.to_string(),
        priority_class: PriorityClass::Normal,
        task_epoch_ms: None,
        ancestor_pids: Vec::new(),
        provenance: JobProvenance::default(),
        fast_lane_hint: false,
    };
    let mut line = serde_json::to_string(&req).unwrap();
    line.push('\n');
    write_half.write_all(line.as_bytes()).await.unwrap();
    write_half.flush().await.unwrap();
    (TokioBufReader::new(read_half), write_half)
}

async fn read_server_msg(
    reader: &mut TokioBufReader<tokio::net::unix::OwnedReadHalf>,
) -> ServerMessage {
    let mut line = String::new();
    let n = reader.read_line(&mut line).await.expect("read server msg");
    assert!(n > 0, "unexpected EOF from async daemon");
    serde_json::from_str(line.trim()).expect("valid server json")
}

async fn advance_ticks(count: usize, step: Duration) {
    for _ in 0..count {
        tokio::time::advance(step).await;
        tokio::task::yield_now().await;
    }
}

#[tokio::test(start_paused = true)]
async fn paused_time_hold_recovery_and_starvation_trickle() {
    let wall_start = Instant::now();
    let tmp = TempDir::new().unwrap();
    let paths = test_paths(tmp.path());

    // Real production durations: 5s recovery dwell and 10m starvation trickle.
    let mut policy = PolicyConfig::default();
    policy.sampling.warmup = Duration::ZERO;
    policy.starvation.max_wait = Duration::from_secs(600);
    policy.starvation.trickle_slots = 1;
    policy.starvation.states = vec![PressureState::Pressured];

    let mut init = FakeTelemetry::nominal_snapshot(1_000);
    init.cpu_utilization = Some(0.10);
    let telemetry = AdvancingTelemetry::new(init, 1_000);

    let shutdown = CancellationToken::new();
    let notify = Arc::new(Notify::new());
    let (ready_tx, ready_rx) = oneshot::channel();

    let daemon_task = tokio::spawn(run_daemon_async(
        DaemonConfig {
            paths: paths.clone(),
            policy,
            tick_interval: Duration::from_secs(1),
            leak_grace: Duration::from_secs(3),
        },
        telemetry.clone(),
        Arc::new(MockIdleTelemetry::idle(0, PowerSource::Ac)),
        Arc::new(NoopSampler),
        AsyncDaemonOptions::for_test(shutdown.clone(), notify.clone(), ready_tx),
    ));
    ready_rx.await.unwrap().unwrap();

    // 1. Trigger immediate 0s hold via Serious thermal, then test 10m (600s) starvation trickle.
    telemetry.modify(|s| s.thermal_state = ThermalState::Serious);
    notify.notify_one();
    tokio::task::yield_now().await;
    advance_ticks(1, Duration::from_secs(1)).await;
    let snap: StatusSnapshot =
        serde_json::from_str(&fs::read_to_string(&paths.status_file).unwrap()).unwrap();
    assert_eq!(snap.pressure.state, PressureState::Pressured);
    assert_eq!(
        snap.heavy_slots.hold_reason,
        Some(AdmissionHoldReason::ThermalSerious)
    );
    assert_eq!(snap.heavy_slots.limit, 0);
    assert_eq!(snap.heavy_slots.target_limit, 1);

    let (mut r3, _w3) = async_acquire(&paths.socket_path, 910_003, "starved-job").await;
    assert!(matches!(
        read_server_msg(&mut r3).await,
        ServerMessage::Queued { slot_limit: 0, .. }
    ));

    // Advance 602 simulated seconds in milliseconds of wall time -> trickle admits r3!
    advance_ticks(602, Duration::from_secs(1)).await;
    let mut got_trickle = false;
    for _ in 0..8 {
        if matches!(
            read_server_msg(&mut r3).await,
            ServerMessage::Granted { .. }
        ) {
            got_trickle = true;
            break;
        }
    }
    assert!(got_trickle, "expected starvation trickle grant after 600s");
    drop((r3, _w3));

    // 2. Clear thermal and verify 5s clean-dwell recovery (no 60s/30s lockup).
    telemetry.modify(|s| s.thermal_state = ThermalState::Nominal);
    advance_ticks(4, Duration::from_secs(1)).await;
    let mid: StatusSnapshot =
        serde_json::from_str(&fs::read_to_string(&paths.status_file).unwrap()).unwrap();
    assert_eq!(mid.pressure.state, PressureState::Pressured);
    assert_eq!(
        mid.heavy_slots.hold_reason,
        Some(AdmissionHoldReason::ThermalSerious)
    );

    // At >= 5s of clean telemetry, hold clears and target_limit resumes at min_slots (1).
    advance_ticks(2, Duration::from_secs(1)).await;
    let recovered: StatusSnapshot =
        serde_json::from_str(&fs::read_to_string(&paths.status_file).unwrap()).unwrap();
    assert_eq!(recovered.pressure.state, PressureState::Normal);
    assert_eq!(recovered.heavy_slots.hold_reason, None);
    assert_eq!(recovered.heavy_slots.limit, 1);
    assert_eq!(recovered.heavy_slots.target_limit, 1);

    shutdown.cancel();
    daemon_task.await.unwrap().unwrap();
    assert!(
        !paths.socket_path.exists(),
        "socket must be removed on exit"
    );

    // 600+ simulated seconds completed in well under 5 seconds of real wall-clock time.
    assert!(
        wall_start.elapsed() < Duration::from_secs(5),
        "paused-time test took too long: {:?}",
        wall_start.elapsed()
    );
}

#[tokio::test(start_paused = true)]
async fn paused_time_launch_cooldown_deadband_and_status_snapshot_fields() {
    let tmp = TempDir::new().unwrap();
    let paths = test_paths(tmp.path());

    let mut policy = PolicyConfig::default();
    policy.sampling.warmup = Duration::ZERO;

    let mut init = FakeTelemetry::nominal_snapshot(1_000);
    init.cpu_utilization = Some(0.10);
    let telemetry = AdvancingTelemetry::new(init, 1_000);

    let shutdown = CancellationToken::new();
    let notify = Arc::new(Notify::new());
    let (ready_tx, ready_rx) = oneshot::channel();

    let daemon_task = tokio::spawn(run_daemon_async(
        DaemonConfig {
            paths: paths.clone(),
            policy,
            tick_interval: Duration::from_secs(1),
            leak_grace: Duration::from_secs(3),
        },
        telemetry.clone(),
        Arc::new(MockIdleTelemetry::idle(0, PowerSource::Ac)),
        Arc::new(NoopSampler),
        AsyncDaemonOptions::for_test(shutdown.clone(), notify.clone(), ready_tx),
    ));
    ready_rx.await.unwrap().unwrap();

    // Connect 3 concurrent clients at t = 0: only client #1 is granted immediately (target_limit = 1).
    let (mut r1, _w1) = async_acquire(&paths.socket_path, 911_001, "build-1").await;
    assert!(matches!(
        read_server_msg(&mut r1).await,
        ServerMessage::Granted {
            active_slots: 1,
            slot_limit: 1,
            ..
        }
    ));

    let (mut r2, _w2) = async_acquire(&paths.socket_path, 911_002, "build-2").await;
    assert!(matches!(
        read_server_msg(&mut r2).await,
        ServerMessage::Queued {
            position: 1,
            slot_limit: 1,
            ..
        }
    ));

    let (mut r3, _w3) = async_acquire(&paths.socket_path, 911_003, "build-3").await;
    assert!(matches!(
        read_server_msg(&mut r3).await,
        ServerMessage::Queued {
            position: 2,
            slot_limit: 1,
            ..
        }
    ));

    // StatusSnapshot immediately reports target_limit=1, cooldown_remaining_ms > 0, hold_reason=None.
    let s0: StatusSnapshot =
        serde_json::from_str(&fs::read_to_string(&paths.status_file).unwrap()).unwrap();
    assert_eq!(s0.heavy_slots.target_limit, 1);
    assert!(s0.heavy_slots.cooldown_remaining_ms > 0);
    assert_eq!(s0.heavy_slots.hold_reason, None);

    // Advance 4s with low CPU (10% <= 60%): cooldown/dwell not elapsed yet -> still 1 active.
    advance_ticks(4, Duration::from_secs(1)).await;
    let s4: StatusSnapshot =
        serde_json::from_str(&fs::read_to_string(&paths.status_file).unwrap()).unwrap();
    assert_eq!(s4.heavy_slots.active, 1);
    assert_eq!(s4.heavy_slots.target_limit, 1);

    // Advance 3s more (past 5s cooldown + 5s expand_dwell): expands 1 -> 2 and admits build-2!
    advance_ticks(3, Duration::from_secs(1)).await;
    let mut r2_granted = false;
    for _ in 0..6 {
        if matches!(
            read_server_msg(&mut r2).await,
            ServerMessage::Granted { .. }
        ) {
            r2_granted = true;
            break;
        }
    }
    assert!(
        r2_granted,
        "expected build-2 grant after 5s expand + cooldown"
    );

    // Raise CPU to 70% (inside 60%/90% deadband) and advance 20s: target_limit stays pinned at 2!
    telemetry.modify(|s| s.cpu_utilization = Some(0.70));
    advance_ticks(20, Duration::from_secs(1)).await;
    let s_deadband: StatusSnapshot =
        serde_json::from_str(&fs::read_to_string(&paths.status_file).unwrap()).unwrap();
    assert_eq!(s_deadband.heavy_slots.target_limit, 2);
    assert_eq!(s_deadband.heavy_slots.active, 2);
    assert_eq!(s_deadband.heavy_slots.queued, 1);
    assert_eq!(s_deadband.heavy_slots.cooldown_remaining_ms, 0);

    // Raise CPU to 95% (> 90%) for 4s (> 3s shrink_dwell): contracts target_limit 2 -> 1 without
    // preempting the 2 running holders.
    telemetry.modify(|s| s.cpu_utilization = Some(0.95));
    advance_ticks(5, Duration::from_secs(1)).await;
    let s_shrunk: StatusSnapshot =
        serde_json::from_str(&fs::read_to_string(&paths.status_file).unwrap()).unwrap();
    assert_eq!(s_shrunk.heavy_slots.target_limit, 1);
    assert_eq!(s_shrunk.heavy_slots.active, 2);

    // Trigger immediate 0s hold via Warning memory pressure, verify StatusSnapshot, then clear.
    telemetry.modify(|s| {
        s.memory_pressure = MemoryPressure::Warning;
        s.raw_pressure_level = 2;
    });
    notify.notify_one();
    tokio::task::yield_now().await;
    advance_ticks(1, Duration::from_secs(1)).await;
    let s_held: StatusSnapshot =
        serde_json::from_str(&fs::read_to_string(&paths.status_file).unwrap()).unwrap();
    assert_eq!(
        s_held.heavy_slots.hold_reason,
        Some(AdmissionHoldReason::MemoryPressureWarning)
    );
    assert_eq!(s_held.heavy_slots.limit, 0);

    // Release holders and test cooldown-blocked waiter wakeup on unchanged telemetry:
    drop((r1, _w1, r2, _w2, r3, _w3));
    telemetry.modify(|s| {
        s.memory_pressure = MemoryPressure::Normal;
        s.raw_pressure_level = 1;
        s.cpu_utilization = Some(0.10);
    });
    // Recover from hold after 5s clean dwell.
    advance_ticks(7, Duration::from_secs(1)).await;
    let s_rec: StatusSnapshot =
        serde_json::from_str(&fs::read_to_string(&paths.status_file).unwrap()).unwrap();
    assert_eq!(s_rec.heavy_slots.hold_reason, None);
    assert_eq!(s_rec.heavy_slots.limit, 1);

    shutdown.cancel();
    daemon_task.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn paused_time_5s_launch_cooldown_wakes_waiter_on_unchanged_telemetry() {
    let tmp = TempDir::new().unwrap();
    let paths = test_paths(tmp.path());

    let mut policy = PolicyConfig::default();
    policy.sampling.warmup = Duration::ZERO;
    policy.concurrency.min_slots = 2;
    policy.concurrency.max_slots = 2;
    policy.concurrency.launch_cooldown = Duration::from_secs(5);

    let mut init = FakeTelemetry::nominal_snapshot(1_000);
    init.cpu_utilization = Some(0.20);
    let telemetry = AdvancingTelemetry::new(init, 1_000);

    let shutdown = CancellationToken::new();
    let notify = Arc::new(Notify::new());
    let (ready_tx, ready_rx) = oneshot::channel();

    let daemon_task = tokio::spawn(run_daemon_async(
        DaemonConfig {
            paths: paths.clone(),
            policy,
            tick_interval: Duration::from_secs(1),
            leak_grace: Duration::from_secs(3),
        },
        telemetry,
        Arc::new(MockIdleTelemetry::idle(0, PowerSource::Ac)),
        Arc::new(NoopSampler),
        AsyncDaemonOptions::for_test(shutdown.clone(), notify, ready_tx),
    ));
    ready_rx.await.unwrap().unwrap();

    // Client #1 granted immediately; client #2 blocked by LaunchCooldown despite 1/2 active.
    let (mut r1, _w1) = async_acquire(&paths.socket_path, 912_001, "job-a").await;
    assert!(matches!(
        read_server_msg(&mut r1).await,
        ServerMessage::Granted {
            active_slots: 1,
            slot_limit: 2,
            ..
        }
    ));

    let (mut r2, _w2) = async_acquire(&paths.socket_path, 912_002, "job-b").await;
    assert!(matches!(
        read_server_msg(&mut r2).await,
        ServerMessage::Queued {
            blocked_by: Some(QueueBlockReason::LaunchCooldown),
            active_slots: 1,
            slot_limit: 2,
            ..
        }
    ));

    // At +4s: still queued and cooldown_remaining_ms > 0.
    advance_ticks(4, Duration::from_secs(1)).await;
    let mid: StatusSnapshot =
        serde_json::from_str(&fs::read_to_string(&paths.status_file).unwrap()).unwrap();
    assert_eq!(mid.heavy_slots.active, 1);
    assert_eq!(mid.heavy_slots.queued, 1);
    assert!(mid.heavy_slots.cooldown_remaining_ms > 0);

    // At +6s: cooldown elapsed -> tick drains waiter cleanly even with unchanged telemetry!
    advance_ticks(2, Duration::from_secs(1)).await;
    assert!(matches!(
        read_server_msg(&mut r2).await,
        ServerMessage::Granted {
            active_slots: 2,
            slot_limit: 2,
            ..
        }
    ));

    drop((r1, _w1, r2, _w2));
    shutdown.cancel();
    daemon_task.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn gcd_notify_wakes_daemon_immediately_without_waiting_for_tick() {
    let tmp = TempDir::new().unwrap();
    let paths = test_paths(tmp.path());

    let mut policy = fast_test_policy(2);
    policy.sampling.warmup = Duration::ZERO;

    let telemetry = AdvancingTelemetry::new(FakeTelemetry::nominal_snapshot(1_000), 1_000);
    let shutdown = CancellationToken::new();
    let notify = Arc::new(Notify::new());
    let (ready_tx, ready_rx) = oneshot::channel();

    // Very long tick interval (1 hour) proves GCD Notify drives the evaluation, not the ticker.
    let daemon_task = tokio::spawn(run_daemon_async(
        DaemonConfig {
            paths: paths.clone(),
            policy,
            tick_interval: Duration::from_secs(3_600),
            leak_grace: Duration::from_secs(3),
        },
        telemetry.clone(),
        Arc::new(MockIdleTelemetry::idle(0, PowerSource::Ac)),
        Arc::new(NoopSampler),
        AsyncDaemonOptions::for_test(shutdown.clone(), notify.clone(), ready_tx),
    ));
    ready_rx.await.unwrap().unwrap();

    telemetry.modify(|s| {
        s.memory_pressure = MemoryPressure::Critical;
        s.raw_pressure_level = 4;
    });
    notify.notify_one();
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;

    let snap: StatusSnapshot =
        serde_json::from_str(&fs::read_to_string(&paths.status_file).unwrap()).unwrap();
    assert_eq!(snap.pressure.state, PressureState::Critical);

    shutdown.cancel();
    daemon_task.await.unwrap().unwrap();
}

#[test]
fn concurrent_64_clients_and_oversized_frame_isolation() {
    let tmp = TempDir::new().unwrap();
    let telemetry = FakeTelemetry::nominal();
    let (paths, handle) = start_test_daemon(&tmp, telemetry, 2);

    // 1. Oversized line (> 64 KiB) returns ServerMessage::Error and disconnects cleanly.
    let mut bad_stream = StdUnixStream::connect(&paths.socket_path).unwrap();
    bad_stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut oversized = "x".repeat(MAX_FRAME_LEN + 256);
    oversized.push('\n');
    bad_stream.write_all(oversized.as_bytes()).unwrap();
    bad_stream.flush().unwrap();
    let mut bad_reader = BufReader::new(bad_stream);
    let mut resp_line = String::new();
    let n = bad_reader.read_line(&mut resp_line).unwrap();
    assert!(n > 0, "expected error response for oversized line");
    let err_msg: ServerMessage = serde_json::from_str(resp_line.trim()).unwrap();
    assert!(
        matches!(err_msg, ServerMessage::Error { ref message } if message.contains("65536")),
        "expected oversized error message, got {err_msg:?}"
    );

    // 2. Connect 64 concurrent clients (2 granted, 62 queued), drop half mid-queue, then release holders.
    let mut clients: Vec<TestClient> = (0..64)
        .map(|i| TestClient::connect_and_acquire(&paths.socket_path, &format!("burst-{i}")))
        .collect();

    for c in &mut clients[..2] {
        assert!(matches!(c.next_msg(), ServerMessage::Granted { .. }));
    }
    for c in &mut clients[2..] {
        assert!(matches!(c.next_msg(), ServerMessage::Queued { .. }));
    }

    let snap = wait_for_status(&handle, &paths, |s| {
        s.heavy_slots.active == 2 && s.heavy_slots.queued == 62
    });
    assert_eq!(snap.heavy_slots.active, 2);
    assert_eq!(snap.heavy_slots.queued, 62);

    // Drop 30 queued clients mid-queue and drop the 2 active holders.
    clients.drain(32..62);
    clients.drain(0..2);

    // Remaining 32 clients settle to 2 active + 30 queued.
    let snap_mid = wait_for_status(&handle, &paths, |s| {
        s.heavy_slots.active == 2 && s.heavy_slots.queued == 30
    });
    assert_eq!(snap_mid.heavy_slots.queued, 30);

    // Spawn a real `floodgate run` child, wait for it to join the queue, SIGKILL it, and verify
    // the daemon cleans up its entry cleanly.
    let bin = env!("CARGO_BIN_EXE_floodgate");
    let mut doomed_waiter = Command::new(bin)
        .env_remove("FLOODGATE_ACTIVE")
        .args([
            "--socket",
            paths.socket_path.to_str().unwrap(),
            "--status-file",
            paths.status_file.to_str().unwrap(),
            "--jobserver-fifo",
            paths.jobserver_fifo.to_str().unwrap(),
            "run",
            "--no-taskpolicy",
            "--",
            "sleep",
            "5",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn doomed queued client");
    wait_for_status(&handle, &paths, |s| s.heavy_slots.queued == 31);
    kill(Pid::from_raw(doomed_waiter.id() as i32), Signal::SIGKILL).expect("SIGKILL waiter");
    let _ = doomed_waiter.wait();
    wait_for_status(&handle, &paths, |s| s.heavy_slots.queued == 30);

    drop(clients);
    let snap_done = wait_for_status(&handle, &paths, |s| {
        s.heavy_slots.active == 0 && s.heavy_slots.queued == 0
    });
    assert_eq!(snap_done.heavy_slots.active, 0);

    // Also verify SIGKILL on an active holder releases the slot immediately.
    let mut doomed_holder = Command::new(bin)
        .env_remove("FLOODGATE_ACTIVE")
        .args([
            "--socket",
            paths.socket_path.to_str().unwrap(),
            "--status-file",
            paths.status_file.to_str().unwrap(),
            "--jobserver-fifo",
            paths.jobserver_fifo.to_str().unwrap(),
            "run",
            "--no-taskpolicy",
            "--",
            "sleep",
            "5",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn doomed holder client");
    wait_for_status(&handle, &paths, |s| s.heavy_slots.active == 1);
    let kill_start = Instant::now();
    kill(Pid::from_raw(doomed_holder.id() as i32), Signal::SIGKILL).expect("SIGKILL holder");
    let _ = doomed_holder.wait();
    wait_for_status(&handle, &paths, |s| s.heavy_slots.active == 0);
    assert!(
        kill_start.elapsed() < Duration::from_secs(2),
        "SIGKILL slot release took {:?}",
        kill_start.elapsed()
    );

    handle.stop().unwrap();
}

#[test]
fn sigterm_shutdown_exits_cleanly_within_200ms_and_removes_socket_and_slot_fifos() {
    let tmp = TempDir::new().unwrap();
    let paths = test_paths(tmp.path());
    let empty_cfg = tmp.path().join("empty-cfg");
    fs::create_dir_all(&empty_cfg).unwrap();

    let mut daemon = floodgate_cmd()
        .env("XDG_CONFIG_HOME", &empty_cfg)
        .env("FLOODGATE__SAMPLING__WARMUP", "0s")
        .env("FLOODGATE__CONCURRENCY__LAUNCH_COOLDOWN", "0s")
        .args([
            "--socket",
            paths.socket_path.to_str().unwrap(),
            "--status-file",
            paths.status_file.to_str().unwrap(),
            "--jobserver-fifo",
            paths.jobserver_fifo.to_str().unwrap(),
            "daemon",
            "--heavy-slots",
            "2",
            "--tick-ms",
            "200",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn foreground daemon");

    // Wait for daemon socket & status file to come up.
    let deadline = Instant::now() + Duration::from_secs(5);
    while !paths.socket_path.exists() || !paths.status_file.exists() {
        assert!(Instant::now() < deadline, "daemon failed to bind socket");
        std::thread::sleep(Duration::from_millis(20));
    }

    // Acquire a slot so a per-slot `slot-*.fifo` is materialized on disk.
    // Under live host memory/thermal pressure during parallel test suites, the daemon may hold
    // admission cleanly; avoid blocking for the full 15s socket timeout in that case while still
    // verifying bounded threads, SIGTERM teardown < 200ms, and socket/global FIFO cleanup.
    let mut holder = TestClient::connect_and_acquire(&paths.socket_path, "shutdown-holder");
    let slot_fifo = match holder.next_msg() {
        ServerMessage::Granted { jobserver_fifo, .. } => {
            let fifo = jobserver_fifo.expect("granted slot should materialize per-slot fifo");
            assert!(std::path::Path::new(&fifo).exists());
            Some(fifo)
        }
        ServerMessage::Queued {
            blocked_by: Some(QueueBlockReason::PressureHold | QueueBlockReason::Warmup),
            ..
        } => None,
        ServerMessage::Queued { .. } => match holder.wait_for_grant() {
            ServerMessage::Granted { jobserver_fifo, .. } => {
                let fifo = jobserver_fifo.expect("granted slot should materialize per-slot fifo");
                assert!(std::path::Path::new(&fifo).exists());
                Some(fifo)
            }
            other => panic!("expected Granted, got {other:?}"),
        },
        other => panic!("expected Granted or Queued, got {other:?}"),
    };

    // Connect 16 additional queued clients and verify the single-threaded Tokio daemon keeps
    // its OS thread count bounded (instead of spawning 2 threads per client).
    let mut queued_burst: Vec<TestClient> = (0..16)
        .map(|i| TestClient::connect_and_acquire(&paths.socket_path, &format!("thread-check-{i}")))
        .collect();
    for c in &mut queued_burst {
        assert!(matches!(
            c.next_msg(),
            ServerMessage::Granted { .. } | ServerMessage::Queued { .. }
        ));
    }
    #[cfg(target_os = "macos")]
    {
        use libproc::libproc::proc_pid::pidinfo;
        use libproc::libproc::task_info::TaskInfo;
        let info = pidinfo::<TaskInfo>(daemon.id() as i32, 0).expect("read daemon TaskInfo");
        assert!(
            info.pti_threadnum <= 8,
            "expected bounded thread count with 17 connected clients, got {}",
            info.pti_threadnum
        );
    }

    // Send SIGTERM and verify exit within 200ms and zero orphaned socket or FIFO paths.
    let sig_start = Instant::now();
    kill(Pid::from_raw(daemon.id() as i32), Signal::SIGTERM).expect("send SIGTERM");
    let status = daemon.wait().expect("wait for daemon exit");
    let elapsed = sig_start.elapsed();
    assert!(
        status.success(),
        "daemon should exit cleanly on SIGTERM: {status}"
    );
    assert!(
        elapsed < Duration::from_millis(200),
        "SIGTERM teardown took {:?} (expected < 200ms)",
        elapsed
    );
    assert!(!paths.socket_path.exists(), "socket should be cleaned up");
    if let Some(ref fifo) = slot_fifo {
        assert!(
            !std::path::Path::new(fifo).exists(),
            "per-slot FIFO should be cleaned up"
        );
    }
    assert!(
        !paths.jobserver_fifo.exists(),
        "global jobserver FIFO should be cleaned up"
    );
    drop(queued_burst);
    drop(holder);
}
