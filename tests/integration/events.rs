use crate::support::{
    FakeTelemetry, TestClient, fast_test_policy, start_test_daemon_with_policy, test_paths,
    wait_for_status,
};
use floodgate::core::GateEventPayload;
use floodgate::protocol::{ClientRequest, ServerMessage};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};
use tempfile::TempDir;

#[test]
fn subscribe_cli_once_jsonl_filters_slot_released_wait_and_duration() {
    let tmp = TempDir::new().unwrap();
    let telemetry = FakeTelemetry::nominal();
    let policy = fast_test_policy(1);
    let (paths, handle) =
        start_test_daemon_with_policy(&tmp, telemetry, policy, Duration::from_millis(50));
    let bin = env!("CARGO_BIN_EXE_floodgate");

    let query = r#"kind == "slot.released" && exit_code == 0 && duration < duration("500ms") && wait > duration("100ms")"#;
    let subscriber = Command::new(bin)
        .env_remove("FLOODGATE_ACTIVE")
        .args([
            "--socket",
            paths.socket_path.to_str().unwrap(),
            "--status-file",
            paths.status_file.to_str().unwrap(),
            "--jobserver-fifo",
            paths.jobserver_fifo.to_str().unwrap(),
            "subscribe",
            "--once",
            "--jsonl",
            "--where",
            query,
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn floodgate subscribe");

    // Verify the subscriber appears in status.json with its query for watchdog checks.
    let snap = wait_for_status(&handle, &paths, |s| s.subscribers.len() == 1);
    assert_eq!(snap.subscribers[0].where_expr, query);
    assert_eq!(snap.subscribers[0].events_delivered, 0);
    assert_eq!(snap.subscribers[0].lagged_events, 0);

    // 1. Non-matching command: runs immediately (`wait == 0ms`, fails `wait > 100ms`).
    let fast_no_wait = Command::new(bin)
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
            "true",
        ])
        .status()
        .expect("run non-matching command");
    assert!(fast_no_wait.success());

    // 2. Fast-failing command (`false`) that waits > 100ms must NOT match `exit_code == 0`.
    let mut fail_blocker = TestClient::connect_and_acquire(&paths.socket_path, "fail-blocker");
    assert!(matches!(
        fail_blocker.wait_for_grant(),
        ServerMessage::Granted { .. }
    ));
    let socket_fail = paths.socket_path.clone();
    let status_fail = paths.status_file.clone();
    let fifo_fail = paths.jobserver_fifo.clone();
    let queued_fail_thread = thread::spawn(move || {
        Command::new(bin)
            .env_remove("FLOODGATE_ACTIVE")
            .args([
                "--socket",
                socket_fail.to_str().unwrap(),
                "--status-file",
                status_fail.to_str().unwrap(),
                "--jobserver-fifo",
                fifo_fail.to_str().unwrap(),
                "run",
                "--no-taskpolicy",
                "--",
                "false",
            ])
            .status()
            .expect("run queued failing command")
    });
    wait_for_status(&handle, &paths, |s| s.heavy_slots.queued == 1);
    thread::sleep(Duration::from_millis(160));
    drop(fail_blocker);
    let fail_status = queued_fail_thread.join().unwrap();
    assert!(!fail_status.success());

    // 3. Occupy the single slot for 160ms, queue a fast succeeding command (`true`) behind it so
    //    it waits > 100ms, exits 0, and executes in < 500ms, then release the holder.
    let mut blocker = TestClient::connect_and_acquire(&paths.socket_path, "blocker-holder");
    assert!(matches!(
        blocker.wait_for_grant(),
        ServerMessage::Granted { .. }
    ));

    let socket_clone = paths.socket_path.clone();
    let status_clone = paths.status_file.clone();
    let fifo_clone = paths.jobserver_fifo.clone();
    let queued_thread = thread::spawn(move || {
        Command::new(bin)
            .env_remove("FLOODGATE_ACTIVE")
            .args([
                "--socket",
                socket_clone.to_str().unwrap(),
                "--status-file",
                status_clone.to_str().unwrap(),
                "--jobserver-fifo",
                fifo_clone.to_str().unwrap(),
                "run",
                "--no-taskpolicy",
                "--",
                "true",
            ])
            .status()
            .expect("run queued fast command")
    });

    wait_for_status(&handle, &paths, |s| s.heavy_slots.queued == 1);
    thread::sleep(Duration::from_millis(160));
    drop(blocker);

    let queued_status = queued_thread.join().unwrap();
    assert!(queued_status.success());

    let output = subscriber.wait_with_output().expect("wait for subscriber");
    assert!(
        output.status.success(),
        "subscriber failed: stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(
        lines.len(),
        1,
        "expected exclusively one NDJSON event line, got:\n{stdout}"
    );
    let parsed: floodgate::core::GateDomainEvent =
        serde_json::from_str(lines[0]).expect("valid GateDomainEvent NDJSON");
    match parsed.payload {
        GateEventPayload::SlotReleased {
            wait_ms,
            duration_ms,
            exit_code,
            command,
            ..
        } => {
            assert!(wait_ms > 100, "expected wait_ms > 100, got {wait_ms}");
            assert!(
                duration_ms < 500,
                "expected duration_ms < 500, got {duration_ms}"
            );
            assert_eq!(exit_code, Some(0), "expected exit_code Some(0)");
            assert!(command.contains("true"), "command={command}");
        }
        other => panic!("expected SlotReleased, got {other:?}"),
    }

    // Once the subscriber exits, status.json removes it cleanly.
    wait_for_status(&handle, &paths, |s| s.subscribers.is_empty());
    handle.stop().unwrap();
}

#[test]
fn subscribe_cli_rejects_unknown_identifiers_and_non_boolean_expressions() {
    let tmp = TempDir::new().unwrap();
    let telemetry = FakeTelemetry::nominal();
    let (paths, handle) = start_test_daemon_with_policy(
        &tmp,
        telemetry,
        fast_test_policy(2),
        Duration::from_millis(50),
    );
    let bin = env!("CARGO_BIN_EXE_floodgate");

    for (expr, expected_err) in [
        (r#"elapsd > duration("1s")"#, "elapsd"),
        (r#""hello""#, "bool"),
        ("1 + 2", "bool"),
    ] {
        let out = Command::new(bin)
            .env_remove("FLOODGATE_ACTIVE")
            .args([
                "--socket",
                paths.socket_path.to_str().unwrap(),
                "--status-file",
                paths.status_file.to_str().unwrap(),
                "--jobserver-fifo",
                paths.jobserver_fifo.to_str().unwrap(),
                "subscribe",
                "--where",
                expr,
            ])
            .output()
            .expect("run invalid subscribe");
        assert!(
            !out.status.success(),
            "expected subscribe with `{expr}` to fail"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains(expected_err),
            "expected stderr for `{expr}` to mention `{expected_err}`, got: {stderr}"
        );
    }

    handle.stop().unwrap();
}

#[test]
fn flood_300_events_past_paused_subscriber_isolates_admission_and_reports_lagged() {
    let tmp = TempDir::new().unwrap();
    let telemetry = FakeTelemetry::nominal();
    let mut policy = fast_test_policy(2);
    policy.events.ring_capacity = 32;
    policy.events.max_subscribers = 2;
    let (paths, handle) =
        start_test_daemon_with_policy(&tmp, telemetry, policy, Duration::from_millis(50));

    // Connect a subscriber, read its Subscribed ack, and then pause reading so its socket buffer
    // fills and its broadcast receiver lags behind.
    let mut paused_stream = UnixStream::connect(&paths.socket_path).unwrap();
    paused_stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let sub_req = serde_json::to_string(&ClientRequest::Subscribe {
        where_expr: None,
        since_seq: None,
        cooldown_ms: 0,
    })
    .unwrap();
    paused_stream
        .write_all(format!("{sub_req}\n").as_bytes())
        .unwrap();
    paused_stream.flush().unwrap();

    let mut paused_reader = BufReader::new(paused_stream);
    let mut ack_line = String::new();
    paused_reader.read_line(&mut ack_line).unwrap();
    assert!(matches!(
        serde_json::from_str::<ServerMessage>(ack_line.trim()).unwrap(),
        ServerMessage::Subscribed { .. }
    ));

    // Emit 320 events (160 Acquire + Release cycles with ~1 KiB command strings so socket buffers
    // fill quickly and exercise broadcast lag) while verifying admission latency stays crisp.
    let padded_cmd = format!("flood-job-{}", "a".repeat(1_024));
    let flood_start = Instant::now();
    for _ in 0..160 {
        let mut client = TestClient::connect_and_acquire(&paths.socket_path, &padded_cmd);
        assert!(matches!(
            client.wait_for_grant(),
            ServerMessage::Granted { .. }
        ));
        drop(client);
    }
    let flood_elapsed = flood_start.elapsed();
    assert!(
        flood_elapsed < Duration::from_secs(10),
        "160 acquire/release cycles took too long during paused subscriber flood: {flood_elapsed:?}"
    );

    // Resume reading on the paused subscriber and verify `ServerMessage::Lagged` arrives.
    let mut saw_lagged = false;
    let mut received_events = 0usize;
    let _ = paused_reader
        .get_ref()
        .set_read_timeout(Some(Duration::from_millis(500)));
    for _ in 0..400 {
        let mut line = String::new();
        match paused_reader.read_line(&mut line) {
            Ok(0) => break,
            Ok(_) => match serde_json::from_str::<ServerMessage>(line.trim()).unwrap() {
                ServerMessage::Lagged { dropped } => {
                    assert!(dropped > 0);
                    saw_lagged = true;
                    break;
                }
                ServerMessage::Event { .. } => {
                    received_events += 1;
                }
                other => panic!("unexpected message: {other:?}"),
            },
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                break;
            }
            Err(err) => panic!("read error: {err}"),
        }
    }
    assert!(
        saw_lagged,
        "expected ServerMessage::Lagged on paused subscriber (received {received_events} events)"
    );

    // Also verify `since_seq: Some(0)` replay reports exact dropped count on the 32-entry ring,
    // and that `max_subscribers = 2` rejects a 3rd simultaneous subscriber.
    let mut replay_stream = UnixStream::connect(&paths.socket_path).unwrap();
    replay_stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let replay_req = serde_json::to_string(&ClientRequest::Subscribe {
        where_expr: Some(r#"kind == "slot.released""#.to_string()),
        since_seq: Some(0),
        cooldown_ms: 0,
    })
    .unwrap();
    replay_stream
        .write_all(format!("{replay_req}\n").as_bytes())
        .unwrap();
    replay_stream.flush().unwrap();
    let mut replay_reader = BufReader::new(replay_stream);
    let mut line = String::new();
    replay_reader.read_line(&mut line).unwrap();
    assert!(matches!(
        serde_json::from_str::<ServerMessage>(line.trim()).unwrap(),
        ServerMessage::Subscribed { latest_seq, .. } if latest_seq >= 320
    ));
    line.clear();
    replay_reader.read_line(&mut line).unwrap();
    assert!(matches!(
        serde_json::from_str::<ServerMessage>(line.trim()).unwrap(),
        ServerMessage::Lagged { dropped } if dropped >= 288
    ));

    // 3rd subscriber exceeds `max_subscribers = 2` and receives an Error.
    let mut third = UnixStream::connect(&paths.socket_path).unwrap();
    third
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    third.write_all(format!("{sub_req}\n").as_bytes()).unwrap();
    third.flush().unwrap();
    let mut third_reader = BufReader::new(third);
    let mut err_line = String::new();
    third_reader.read_line(&mut err_line).unwrap();
    assert!(matches!(
        serde_json::from_str::<ServerMessage>(err_line.trim()).unwrap(),
        ServerMessage::Error { message } if message.contains("maximum active subscribers")
    ));

    // Verify status.json records lagged_events > 0 for the lagged subscribers.
    let snap = wait_for_status(&handle, &paths, |s| {
        s.subscribers.len() == 2 && s.subscribers.iter().all(|sub| sub.lagged_events > 0)
    });
    assert_eq!(snap.subscribers.len(), 2);

    drop(replay_reader);
    drop(paused_reader);
    let _ = test_paths(tmp.path());
    handle.stop().unwrap();
}
