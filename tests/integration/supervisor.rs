use crate::support::{
    FakeTelemetry, NoopProcessTree, TestClient, fast_test_policy, start_test_daemon_with_policy,
    test_paths, wait_for_status,
};
use floodgate::core::{
    GateDomainEvent, GateEventPayload, HardwareTopology, JobProvenance, PolicyConfig,
    PriorityClass, ProcessTreeMetrics, QueueBlockReason, TelemetrySnapshot,
};
use floodgate::daemon::{AsyncDaemonOptions, DaemonConfig, run_daemon_async};
use floodgate::idle::{MockIdleTelemetry, PowerSource};
use floodgate::process_tree::ProcessTreeSampler;
use floodgate::protocol::{ClientRequest, ServerMessage, StatusSnapshot};
use floodgate::telemetry::TelemetrySource;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream as StdUnixStream;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;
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

async fn send_async_req(socket: &std::path::Path, req: &ClientRequest) -> ServerMessage {
    let mut stream = TokioUnixStream::connect(socket).await.unwrap();
    let mut line = serde_json::to_string(req).unwrap();
    line.push('\n');
    stream.write_all(line.as_bytes()).await.unwrap();
    stream.flush().await.unwrap();
    let mut reader = TokioBufReader::new(stream);
    let mut resp = String::new();
    let n = reader.read_line(&mut resp).await.unwrap();
    assert!(n > 0);
    serde_json::from_str(resp.trim()).unwrap()
}

async fn advance_ticks(count: usize, step: Duration) {
    for _ in 0..count {
        tokio::time::advance(step).await;
        tokio::task::yield_now().await;
    }
}

#[tokio::test(start_paused = true)]
async fn paused_time_ttl_expiry_restores_caps_and_clears_paused_classes() {
    let tmp = TempDir::new().unwrap();
    let paths = test_paths(tmp.path());

    let mut policy = PolicyConfig::default();
    policy.sampling.warmup_ms = 0;
    policy.backfill.cpu_dwell_ms = 0;
    policy.budget.normal.heavy_slots = 2;
    policy.backfill.primary_slots = 2;
    policy.backfill.backfill_slots = 0;

    let telemetry = AdvancingTelemetry::new(FakeTelemetry::nominal_snapshot(1_000), 1_000);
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
        Arc::new(NoopProcessTree),
        Arc::new(NoopSampler),
        AsyncDaemonOptions::for_test(shutdown.clone(), notify, ready_tx),
    ));
    ready_rx.await.unwrap().unwrap();

    // Pause `batch` and cap `heavy_slots = 1` with a 30s TTL.
    let resp = send_async_req(
        &paths.socket_path,
        &ClientRequest::SetOverride {
            heavy_slots: Some(1),
            primary_slots: None,
            backfill_slots: None,
            jobserver_tokens: None,
            pause_classes: vec![PriorityClass::Batch],
            ttl_ms: Some(30_000),
            actor: "supervisor".to_string(),
            reason: "cooldown batch storm".to_string(),
        },
    )
    .await;
    assert!(matches!(
        resp,
        ServerMessage::OverridesUpdated {
            heavy_slot_limit: 1,
            ..
        }
    ));

    // A Batch client queues with `QueueBlockReason::ClassPaused` while an Interactive client is admitted.
    let batch_stream = TokioUnixStream::connect(&paths.socket_path).await.unwrap();
    let (batch_r, mut batch_w) = batch_stream.into_split();
    let mut batch_reader = TokioBufReader::new(batch_r);
    let batch_req = ClientRequest::Acquire {
        pid: 920_001,
        command: "nix build .#direnv".to_string(),
        priority_class: PriorityClass::Batch,
        task_epoch_ms: None,
        allow_backfill: true,
        ancestor_pids: Vec::new(),
        provenance: JobProvenance::default(),
    };
    batch_w
        .write_all(format!("{}\n", serde_json::to_string(&batch_req).unwrap()).as_bytes())
        .await
        .unwrap();
    let mut line = String::new();
    batch_reader.read_line(&mut line).await.unwrap();
    assert!(matches!(
        serde_json::from_str::<ServerMessage>(line.trim()).unwrap(),
        ServerMessage::Queued {
            blocked_by: Some(QueueBlockReason::ClassPaused),
            ..
        }
    ));

    // Interactive client is NOT paused and immediately takes the 1 available slot.
    let int_stream = TokioUnixStream::connect(&paths.socket_path).await.unwrap();
    let (int_r, mut int_w) = int_stream.into_split();
    let mut int_reader = TokioBufReader::new(int_r);
    let int_req = ClientRequest::Acquire {
        pid: 920_002,
        command: "cargo test".to_string(),
        priority_class: PriorityClass::Interactive,
        task_epoch_ms: None,
        allow_backfill: true,
        ancestor_pids: Vec::new(),
        provenance: JobProvenance::default(),
    };
    int_w
        .write_all(format!("{}\n", serde_json::to_string(&int_req).unwrap()).as_bytes())
        .await
        .unwrap();
    line.clear();
    int_reader.read_line(&mut line).await.unwrap();
    assert!(matches!(
        serde_json::from_str::<ServerMessage>(line.trim()).unwrap(),
        ServerMessage::Granted { .. }
    ));

    // After 15s (before 30s TTL): overrides remain active and batch is still queued.
    advance_ticks(15, Duration::from_secs(1)).await;
    let mid: StatusSnapshot =
        serde_json::from_str(&fs::read_to_string(&paths.status_file).unwrap()).unwrap();
    assert_eq!(mid.heavy_slots.limit, 1);
    assert!(
        mid.overrides
            .pause_classes
            .contains_key(&PriorityClass::Batch)
    );

    // Advance past 30s TTL -> leases prune automatically, heavy_slots restores to 2, and
    // the paused Batch waiter is immediately admitted into slot 2!
    advance_ticks(20, Duration::from_secs(1)).await;
    let after: StatusSnapshot =
        serde_json::from_str(&fs::read_to_string(&paths.status_file).unwrap()).unwrap();
    assert_eq!(after.heavy_slots.limit, 2);
    assert!(after.overrides.is_empty());
    assert_eq!(after.heavy_slots.active, 2);
    assert_eq!(after.heavy_slots.queued, 0);

    drop((batch_reader, batch_w, int_reader, int_w));
    shutdown.cancel();
    daemon_task.await.unwrap().unwrap();
}

#[test]
fn closed_loop_direnv_backlog_subscribe_pause_reprioritize_cancel_and_audit() {
    let tmp = TempDir::new().unwrap();
    let telemetry = FakeTelemetry::nominal();
    let mut policy = fast_test_policy(1);
    policy.events.queue_depth_threshold = 5;
    let (paths, handle) =
        start_test_daemon_with_policy(&tmp, telemetry, policy, Duration::from_millis(50));
    let bin = env!("CARGO_BIN_EXE_floodgate");

    // Start an audit subscriber recording `queue.depth_crossed` and every `supervisor.changed`.
    let mut sub_stream = StdUnixStream::connect(&paths.socket_path).unwrap();
    sub_stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let sub_req = serde_json::to_string(&ClientRequest::Subscribe {
        where_expr: Some(
            r#"kind == "queue.depth_crossed" || kind == "supervisor.changed""#.to_string(),
        ),
        since_seq: None,
        cooldown_ms: 0,
    })
    .unwrap();
    sub_stream
        .write_all(format!("{sub_req}\n").as_bytes())
        .unwrap();
    sub_stream.flush().unwrap();
    let mut sub_reader = BufReader::new(sub_stream);
    let mut line = String::new();
    sub_reader.read_line(&mut line).unwrap();
    assert!(matches!(
        serde_json::from_str::<ServerMessage>(line.trim()).unwrap(),
        ServerMessage::Subscribed { .. }
    ));

    // 1. Hold the single slot, then build a 10-job `.direnv` batch backlog + 1 normal PR check.
    let mut holder = TestClient::connect_and_acquire(&paths.socket_path, "nix build .#main");
    assert!(matches!(
        holder.wait_for_grant(),
        ServerMessage::Granted { .. }
    ));

    let mut direnv_waiters: Vec<TestClient> = (0..9)
        .map(|i| {
            TestClient::connect_and_acquire_with_priority(
                &paths.socket_path,
                &format!("nix build --out-link /repo/.direnv/profile-{i}"),
                PriorityClass::Batch,
                Some(1_000 + i as u64),
            )
        })
        .collect();
    for w in &mut direnv_waiters {
        assert!(matches!(w.next_msg(), ServerMessage::Queued { .. }));
    }

    // 10th queued job is a real `floodgate run` CLI process that we will cancel cleanly via CLI.
    let doomed_cli = Command::new(bin)
        .env_remove("FLOODGATE_ACTIVE")
        .args([
            "--socket",
            paths.socket_path.to_str().unwrap(),
            "--status-file",
            paths.status_file.to_str().unwrap(),
            "--jobserver-fifo",
            paths.jobserver_fifo.to_str().unwrap(),
            "run",
            "--class",
            "batch",
            "--no-taskpolicy",
            "--",
            "/bin/sh",
            "-c",
            "echo SHOULD_NOT_RUN; exit 0",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn duplicate direnv CLI job");

    // Also queue a normal PR check behind the backlog.
    let mut pr_check = TestClient::connect_and_acquire_with_priority(
        &paths.socket_path,
        "cargo test --workspace",
        PriorityClass::Normal,
        Some(2_000),
    );
    assert!(matches!(pr_check.next_msg(), ServerMessage::Queued { .. }));

    let snap = wait_for_status(&handle, &paths, |s| s.heavy_slots.queued == 11);

    // Subscriber must wake immediately on `queue.depth_crossed`.
    line.clear();
    sub_reader.read_line(&mut line).unwrap();
    let depth_ev = match serde_json::from_str::<ServerMessage>(line.trim()).unwrap() {
        ServerMessage::Event { event } => *event,
        other => panic!("expected queue.depth_crossed event, got {other:?}"),
    };
    assert_eq!(depth_ev.kind(), "queue.depth_crossed");

    // 2. Pause `batch` via CLI with TTL and reason.
    let pause_out = Command::new(bin)
        .args([
            "--socket",
            paths.socket_path.to_str().unwrap(),
            "pause",
            "batch",
            "--ttl",
            "5m",
            "--reason",
            "contain direnv storm",
            "--actor",
            "supervisor-agent",
        ])
        .output()
        .expect("run floodgate pause");
    assert!(
        pause_out.status.success(),
        "pause failed: {}",
        String::from_utf8_lossy(&pause_out.stderr)
    );

    // 3. Promote the PR check to `interactive` via CLI.
    let pr_id = snap
        .heavy_slots
        .queue
        .iter()
        .find(|q| q.command == "cargo test --workspace")
        .unwrap()
        .id;
    let reprio_out = Command::new(bin)
        .args([
            "--socket",
            paths.socket_path.to_str().unwrap(),
            "queue",
            "reprioritize",
            &pr_id.to_string(),
            "--class",
            "interactive",
            "--reason",
            "prioritize interactive PR check",
            "--actor",
            "supervisor-agent",
        ])
        .output()
        .expect("run floodgate queue reprioritize");
    assert!(
        reprio_out.status.success(),
        "reprioritize failed: {}",
        String::from_utf8_lossy(&reprio_out.stderr)
    );

    // 4. Cancel the duplicate `.direnv` CLI waiter via CLI and prove it exits cleanly WITHOUT
    //    executing its command!
    let doomed_id = snap
        .heavy_slots
        .queue
        .iter()
        .find(|q| q.command.contains("SHOULD_NOT_RUN"))
        .unwrap()
        .id;
    let cancel_out = Command::new(bin)
        .args([
            "--socket",
            paths.socket_path.to_str().unwrap(),
            "queue",
            "cancel",
            &doomed_id.to_string(),
            "--reason",
            "duplicate direnv entry",
            "--actor",
            "supervisor-agent",
        ])
        .output()
        .expect("run floodgate queue cancel");
    assert!(
        cancel_out.status.success(),
        "cancel failed: {}",
        String::from_utf8_lossy(&cancel_out.stderr)
    );

    let doomed_res = doomed_cli.wait_with_output().unwrap();
    assert_eq!(
        doomed_res.status.code(),
        Some(75),
        "canceled client should exit with EX_TEMPFAIL (75), stderr={}",
        String::from_utf8_lossy(&doomed_res.stderr)
    );
    assert!(
        doomed_res.stdout.is_empty(),
        "canceled client must NOT execute its command: {:?}",
        String::from_utf8_lossy(&doomed_res.stdout)
    );

    // 5. Release the active holder: the promoted interactive PR check is admitted, while all
    //    paused `batch` `.direnv` jobs remain held with `ClassPaused` even after the PR check finishes!
    drop(holder);
    assert!(matches!(
        pr_check.wait_for_grant(),
        ServerMessage::Granted { .. }
    ));
    drop(pr_check);

    let paused_snap = wait_for_status(&handle, &paths, |s| {
        s.heavy_slots.active == 0 && s.heavy_slots.queued == 9
    });
    assert!(
        paused_snap
            .heavy_slots
            .queue
            .iter()
            .all(|q| q.blocked_by == Some(QueueBlockReason::ClassPaused))
    );

    // 6. Verify all three `supervisor.changed` audit events emitted in exact order.
    let mut actions = Vec::new();
    for _ in 0..3 {
        line.clear();
        sub_reader.read_line(&mut line).unwrap();
        let ev: GateDomainEvent = match serde_json::from_str::<ServerMessage>(line.trim()).unwrap()
        {
            ServerMessage::Event { event } => *event,
            other => panic!("expected supervisor.changed event, got {other:?}"),
        };
        match ev.payload {
            GateEventPayload::SupervisorChanged { action, actor, .. } => {
                assert_eq!(actor, "supervisor-agent");
                actions.push(action);
            }
            other => panic!("expected SupervisorChanged, got {other:?}"),
        }
    }
    assert_eq!(actions, vec!["pause", "reprioritize", "cancel"]);

    drop(direnv_waiters);
    drop(sub_reader);
    handle.stop().unwrap();
}

#[test]
fn set_override_rejects_caps_above_pressured_and_critical_safety_limits() {
    let tmp = TempDir::new().unwrap();
    let telemetry = FakeTelemetry::nominal();
    let (paths, handle) = start_test_daemon_with_policy(
        &tmp,
        telemetry.clone(),
        fast_test_policy(2),
        Duration::from_millis(25),
    );
    let bin = env!("CARGO_BIN_EXE_floodgate");

    telemetry.set_thermal(floodgate::core::ThermalState::Serious);
    wait_for_status(&handle, &paths, |s| {
        s.pressure.state == floodgate::core::PressureState::Pressured
    });

    let err_pressured = Command::new(bin)
        .args([
            "--socket",
            paths.socket_path.to_str().unwrap(),
            "cap",
            "--heavy-slots",
            "1",
            "--ttl",
            "5m",
            "--reason",
            "attempt bypass",
        ])
        .output()
        .expect("run cap under Pressured");
    assert!(!err_pressured.status.success());
    assert!(
        String::from_utf8_lossy(&err_pressured.stderr).contains("safety limit"),
        "stderr={}",
        String::from_utf8_lossy(&err_pressured.stderr)
    );

    telemetry.set_pressure(floodgate::core::MemoryPressure::Critical);
    wait_for_status(&handle, &paths, |s| {
        s.pressure.state == floodgate::core::PressureState::Critical
    });

    let err_critical = Command::new(bin)
        .args([
            "--socket",
            paths.socket_path.to_str().unwrap(),
            "cap",
            "--jobserver-tokens",
            "4",
            "--ttl",
            "5m",
        ])
        .output()
        .expect("run cap under Critical");
    assert!(!err_critical.status.success());
    assert!(
        String::from_utf8_lossy(&err_critical.stderr).contains("safety limit"),
        "stderr={}",
        String::from_utf8_lossy(&err_critical.stderr)
    );

    handle.stop().unwrap();
}
