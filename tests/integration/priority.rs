use crate::support::{FakeTelemetry, TestClient, start_test_daemon};
use floodgate::client::{DaemonStatusRead, read_status};
use floodgate::core::PriorityClass;
use floodgate::protocol::ServerMessage;
use std::process::Command;
use tempfile::TempDir;

#[test]
fn priority_classes_dequeue_in_tier_then_fifo_order_without_task_epoch() {
    let tmp = TempDir::new().unwrap();
    let tel = FakeTelemetry::nominal();
    let (paths, handle) = start_test_daemon(&tmp, tel, 1);

    // Occupy the single slot.
    let mut holder = TestClient::connect_and_acquire_with_priority(
        &paths.socket_path,
        "holder",
        PriorityClass::Normal,
        Some(1_000),
    );
    assert!(matches!(holder.next_msg(), ServerMessage::Granted { .. }));

    // Queue idle, batch, normal(earlier/newer epoch), normal(later/older epoch), interactive.
    let mut c_idle = TestClient::connect_and_acquire_with_priority(
        &paths.socket_path,
        "idle-job",
        PriorityClass::Idle,
        Some(500),
    );
    assert!(matches!(c_idle.next_msg(), ServerMessage::Queued { .. }));

    let mut c_batch = TestClient::connect_and_acquire_with_priority(
        &paths.socket_path,
        "batch-job",
        PriorityClass::Batch,
        Some(600),
    );
    assert!(matches!(c_batch.next_msg(), ServerMessage::Queued { .. }));

    let mut c_normal_first = TestClient::connect_and_acquire_with_priority(
        &paths.socket_path,
        "normal-first",
        PriorityClass::Normal,
        Some(900),
    );
    assert!(matches!(
        c_normal_first.next_msg(),
        ServerMessage::Queued { .. }
    ));

    let mut c_normal_second = TestClient::connect_and_acquire_with_priority(
        &paths.socket_path,
        "normal-second",
        PriorityClass::Normal,
        Some(700),
    );
    assert!(matches!(
        c_normal_second.next_msg(),
        ServerMessage::Queued { .. }
    ));

    let mut c_interactive = TestClient::connect_and_acquire_with_priority(
        &paths.socket_path,
        "interactive-job",
        PriorityClass::Interactive,
        Some(2_000),
    );
    assert!(matches!(
        c_interactive.next_msg(),
        ServerMessage::Queued { position: 1, .. }
    ));

    // Verify status.json queue order matches (interactive, normal-first, normal-second, batch, idle).
    let snap = match read_status(&paths) {
        DaemonStatusRead::Online(s) => s,
        other => panic!("expected daemon online, got {other:?}"),
    };
    let queued_cmds: Vec<&str> = snap
        .heavy_slots
        .queue
        .iter()
        .map(|q| q.command.as_str())
        .collect();
    assert_eq!(
        queued_cmds,
        vec![
            "interactive-job",
            "normal-first",
            "normal-second",
            "batch-job",
            "idle-job"
        ]
    );

    // Release each holder and verify strict priority-order grants.
    drop(holder);
    assert!(matches!(
        c_interactive.wait_for_grant(),
        ServerMessage::Granted { .. }
    ));
    drop(c_interactive);
    assert!(matches!(
        c_normal_first.wait_for_grant(),
        ServerMessage::Granted { .. }
    ));
    drop(c_normal_first);
    assert!(matches!(
        c_normal_second.wait_for_grant(),
        ServerMessage::Granted { .. }
    ));
    drop(c_normal_second);
    assert!(matches!(
        c_batch.wait_for_grant(),
        ServerMessage::Granted { .. }
    ));
    drop(c_batch);
    assert!(matches!(
        c_idle.wait_for_grant(),
        ServerMessage::Granted { .. }
    ));
    drop(c_idle);

    handle.stop().unwrap();
}

#[test]
fn cli_env_vars_propagate_priority_class_and_task_epoch() {
    let tmp = TempDir::new().unwrap();
    let tel = FakeTelemetry::nominal();
    let (paths, handle) = start_test_daemon(&tmp, tel, 1);
    let bin = env!("CARGO_BIN_EXE_floodgate");

    let out = Command::new(bin)
        .env_remove("FLOODGATE_ACTIVE")
        .env("FLOODGATE_CLASS", "batch")
        .env("FLOODGATE_TASK_EPOCH", "1700000123456")
        .args([
            "--socket",
            paths.socket_path.to_str().unwrap(),
            "run",
            "--no-taskpolicy",
            "--",
            "/bin/sh",
            "-c",
            "printf '%s' \"$FLOODGATE_TASK_EPOCH\"",
        ])
        .output()
        .expect("run with env vars");
    assert!(
        out.status.success(),
        "expected success, stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&out.stdout), "1700000123456");

    handle.stop().unwrap();
}

#[test]
fn bulk_alias_queues_below_normal_and_interactive() {
    let tmp = TempDir::new().unwrap();
    let tel = FakeTelemetry::nominal();
    let (paths, handle) = start_test_daemon(&tmp, tel, 1);

    let mut holder = TestClient::connect_and_acquire(&paths.socket_path, "holder");
    assert!(matches!(holder.next_msg(), ServerMessage::Granted { .. }));

    let bin = env!("CARGO_BIN_EXE_floodgate");
    let bulk_child = Command::new(bin)
        .env_remove("FLOODGATE_ACTIVE")
        .env_remove("FLOODGATE_CLASS")
        .args([
            "--socket",
            paths.socket_path.to_str().unwrap(),
            "run",
            "--class",
            "bulk",
            "--no-taskpolicy",
            "--",
            "/bin/sh",
            "-c",
            "echo bulk-ok",
        ])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn bulk run");

    let snap = crate::support::wait_for_status(&handle, &paths, |s| s.heavy_slots.queue.len() == 1);
    assert_eq!(
        snap.heavy_slots.queue[0].priority_class,
        PriorityClass::Batch
    );

    drop(holder);
    let out = bulk_child.wait_with_output().expect("wait bulk child");
    assert!(out.status.success());
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "bulk-ok");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("held by: holder"),
        "expected holder info on waiting stderr, got: {stderr}"
    );

    handle.stop().unwrap();
}

#[test]
fn soft_per_repo_drr_interleaves_idle_repos_ahead_of_overlapping_burst() {
    use floodgate::core::JobProvenance;

    let tmp = TempDir::new().unwrap();
    let tel = FakeTelemetry::nominal();
    let (paths, handle) = start_test_daemon(&tmp, tel, 1);

    let repo = |path: &str| JobProvenance {
        repo_root: Some(path.to_string()),
        tool: Some("cargo".to_string()),
        subcommand: Some("build".to_string()),
        ..JobProvenance::default()
    };

    // repo-a holds slot 1 and bursts a2 right behind it; repo-b and repo-c arrive after.
    let mut a1 = TestClient::connect_and_acquire_full(
        &paths.socket_path,
        "a1",
        PriorityClass::Normal,
        Some(1_000),
        repo("/work/repo-a"),
        false,
    );
    assert!(matches!(a1.next_msg(), ServerMessage::Granted { .. }));

    let mut a2 = TestClient::connect_and_acquire_full(
        &paths.socket_path,
        "a2",
        PriorityClass::Normal,
        Some(1_000),
        repo("/work/repo-a"),
        false,
    );
    assert!(matches!(a2.next_msg(), ServerMessage::Queued { .. }));

    let mut b1 = TestClient::connect_and_acquire_full(
        &paths.socket_path,
        "b1",
        PriorityClass::Normal,
        Some(2_000),
        repo("/work/repo-b"),
        false,
    );
    assert!(matches!(b1.next_msg(), ServerMessage::Queued { .. }));

    let mut c1 = TestClient::connect_and_acquire_full(
        &paths.socket_path,
        "c1",
        PriorityClass::Normal,
        Some(3_000),
        repo("/work/repo-c"),
        false,
    );
    assert!(matches!(c1.next_msg(), ServerMessage::Queued { .. }));

    let snap = crate::support::wait_for_status(&handle, &paths, |s| s.heavy_slots.queue.len() == 3);
    assert_eq!(snap.heavy_slots.active_by_repo["/work/repo-a"], 1);
    let queued_cmds: Vec<&str> = snap
        .heavy_slots
        .queue
        .iter()
        .map(|q| q.command.as_str())
        .collect();
    // Idle repos b1 and c1 jump ahead of overlapping a2 even though repo-a has an older epoch.
    assert_eq!(queued_cmds, vec!["b1", "c1", "a2"]);

    // Releasing a1 serves b1, then c1, then a2.
    drop(a1);
    assert!(matches!(b1.wait_for_grant(), ServerMessage::Granted { .. }));
    drop(b1);
    assert!(matches!(c1.wait_for_grant(), ServerMessage::Granted { .. }));
    drop(c1);
    assert!(matches!(a2.wait_for_grant(), ServerMessage::Granted { .. }));
    drop(a2);

    handle.stop().unwrap();
}
