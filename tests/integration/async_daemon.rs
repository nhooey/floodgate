use crate::support::{
    FakeTelemetry, NoopProcessTree, TestClient, fast_test_policy, start_test_daemon, test_paths,
    wait_for_status,
};
use floodgate::core::{
    HardwareTopology, HysteresisDurations, JobProvenance, MemoryPressure, PolicyConfig,
    PressureState, PriorityClass, ProcessTreeMetrics, SlotRole, TelemetrySnapshot, ThermalState,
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
        allow_backfill: true,
        ancestor_pids: Vec::new(),
        provenance: JobProvenance::default(),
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
async fn paused_time_hysteresis_relaxation_starvation_trickle_and_backfill_dwell() {
    let wall_start = Instant::now();
    let tmp = TempDir::new().unwrap();
    let paths = test_paths(tmp.path());

    // Real production durations: 60s relaxation, 10m starvation trickle, 4s backfill CPU dwell!
    let mut policy = PolicyConfig::default();
    policy.sampling.warmup_ms = 0;
    policy.hysteresis.escalate_after = HysteresisDurations {
        elevated_ms: 0,
        pressured_ms: 0,
        critical_ms: 0,
    };
    policy.hysteresis.relax_after = HysteresisDurations {
        elevated_ms: 60_000,
        pressured_ms: 60_000,
        critical_ms: 60_000,
    };
    policy.starvation.max_wait_ms = 600_000;
    policy.starvation.trickle_slots = 1;
    policy.starvation.allow_in_pressured = true;
    policy.backfill.primary_slots = 1;
    policy.backfill.backfill_slots = 1;
    policy.backfill.cpu_dwell_ms = 4_000;

    let mut init = FakeTelemetry::nominal_snapshot(1_000);
    init.cpu_utilization = Some(0.90);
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
        Arc::new(NoopProcessTree),
        Arc::new(NoopSampler),
        AsyncDaemonOptions::for_test(shutdown.clone(), notify.clone(), ready_tx),
    ));
    ready_rx.await.unwrap().unwrap();

    // 1. Backfill 4s CPU dwell under Normal pressure.
    let (mut r1, _w1) = async_acquire(&paths.socket_path, 910_001, "primary-job").await;
    assert!(matches!(
        read_server_msg(&mut r1).await,
        ServerMessage::Granted {
            role: SlotRole::Primary,
            ..
        }
    ));
    let (mut r2, _w2) = async_acquire(&paths.socket_path, 910_002, "backfill-job").await;
    assert!(matches!(
        read_server_msg(&mut r2).await,
        ServerMessage::Queued { .. }
    ));

    // Drop CPU below watermark (0.25) and advance 2s -> still blocked by 4s dwell.
    telemetry.modify(|s| s.cpu_utilization = Some(0.25));
    advance_ticks(2, Duration::from_secs(1)).await;
    let snap: StatusSnapshot =
        serde_json::from_str(&fs::read_to_string(&paths.status_file).unwrap()).unwrap();
    assert_eq!(snap.heavy_slots.backfill_limit, 0);

    // Advance 4 more seconds -> dwell completes and backfill slot grants!
    advance_ticks(4, Duration::from_secs(1)).await;
    let mut got_backfill = false;
    for _ in 0..8 {
        if let ServerMessage::Granted {
            role: SlotRole::Backfill,
            ..
        } = read_server_msg(&mut r2).await
        {
            got_backfill = true;
            break;
        }
    }
    assert!(got_backfill, "expected backfill grant after 4s CPU dwell");
    drop((r1, _w1, r2, _w2));
    for _ in 0..20 {
        advance_ticks(1, Duration::from_secs(1)).await;
        let snap: StatusSnapshot =
            serde_json::from_str(&fs::read_to_string(&paths.status_file).unwrap()).unwrap();
        if snap.heavy_slots.active == 0 && snap.heavy_slots.queued == 0 {
            break;
        }
    }

    // 2. Escalate to Pressured via Serious thermal, then test 10m (600s) starvation trickle.
    telemetry.modify(|s| s.thermal_state = ThermalState::Serious);
    notify.notify_one();
    tokio::task::yield_now().await;
    advance_ticks(1, Duration::from_secs(1)).await;
    let snap: StatusSnapshot =
        serde_json::from_str(&fs::read_to_string(&paths.status_file).unwrap()).unwrap();
    assert_eq!(snap.pressure.state, PressureState::Pressured);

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

    // 3. Clear thermal and verify 60s single-step relaxation (Pressured -> Elevated -> Normal).
    telemetry.modify(|s| s.thermal_state = ThermalState::Nominal);
    advance_ticks(30, Duration::from_secs(1)).await;
    let mid: StatusSnapshot =
        serde_json::from_str(&fs::read_to_string(&paths.status_file).unwrap()).unwrap();
    assert_eq!(mid.pressure.state, PressureState::Pressured);

    advance_ticks(35, Duration::from_secs(1)).await;
    let stepped: StatusSnapshot =
        serde_json::from_str(&fs::read_to_string(&paths.status_file).unwrap()).unwrap();
    assert_eq!(stepped.pressure.state, PressureState::Elevated);

    advance_ticks(65, Duration::from_secs(1)).await;
    let relaxed: StatusSnapshot =
        serde_json::from_str(&fs::read_to_string(&paths.status_file).unwrap()).unwrap();
    assert_eq!(relaxed.pressure.state, PressureState::Normal);

    shutdown.cancel();
    daemon_task.await.unwrap().unwrap();
    assert!(
        !paths.socket_path.exists(),
        "socket must be removed on exit"
    );

    // 700+ simulated seconds completed in well under 5 seconds of real wall-clock time.
    assert!(
        wall_start.elapsed() < Duration::from_secs(5),
        "paused-time test took too long: {:?}",
        wall_start.elapsed()
    );
}

#[tokio::test(start_paused = true)]
async fn gcd_notify_wakes_daemon_immediately_without_waiting_for_tick() {
    let tmp = TempDir::new().unwrap();
    let paths = test_paths(tmp.path());

    let mut policy = fast_test_policy(2);
    policy.sampling.warmup_ms = 0;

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
        Arc::new(NoopProcessTree),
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
    let bin = env!("CARGO_BIN_EXE_floodgate");

    let mut daemon = Command::new(bin)
        .env_remove("FLOODGATE_ACTIVE")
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
    let mut holder = TestClient::connect_and_acquire(&paths.socket_path, "shutdown-holder");
    let slot_fifo = match holder.wait_for_grant() {
        ServerMessage::Granted { jobserver_fifo, .. } => {
            jobserver_fifo.expect("granted slot should materialize per-slot fifo")
        }
        other => panic!("expected Granted, got {other:?}"),
    };
    assert!(std::path::Path::new(&slot_fifo).exists());

    // Connect 16 additional queued clients and verify the single-threaded Tokio daemon keeps
    // its OS thread count bounded (instead of spawning 2 threads per client).
    let mut queued_burst: Vec<TestClient> = (0..16)
        .map(|i| TestClient::connect_and_acquire(&paths.socket_path, &format!("thread-check-{i}")))
        .collect();
    for c in &mut queued_burst[..1] {
        assert!(matches!(c.next_msg(), ServerMessage::Granted { .. }));
    }
    for c in &mut queued_burst[1..] {
        assert!(matches!(c.next_msg(), ServerMessage::Queued { .. }));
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
    assert!(
        !std::path::Path::new(&slot_fifo).exists(),
        "per-slot FIFO should be cleaned up"
    );
    assert!(
        !paths.jobserver_fifo.exists(),
        "global jobserver FIFO should be cleaned up"
    );
    drop(queued_burst);
    drop(holder);
}
