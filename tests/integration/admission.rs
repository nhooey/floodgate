use crate::support::{
    FakeTelemetry, GIB, PAGES_PER_MIB_16K, TestClient, fast_test_policy, isolated_floodgate_cmd,
    start_test_daemon, start_test_daemon_with_policy, test_paths, wait_for_status,
};
use floodgate::client::{
    DaemonStatusRead, format_status, send_clear_override, send_override_update,
};
use floodgate::core::{
    AdmissionHoldReason, MemoryPressure, PolicyConfig, PressureState, QosTier, ThermalState,
};
use floodgate::daemon::{DaemonConfig, spawn_daemon};
use floodgate::protocol::{STATUS_SCHEMA_VERSION, ServerMessage, StatusSnapshot};
use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;
use std::fs;
use std::process::Stdio;
use std::time::{Duration, Instant};
use tempfile::TempDir;

#[test]
fn socket_admission_fifo_ordering_and_status_json() {
    let tmp = TempDir::new().unwrap();
    let telemetry = FakeTelemetry::nominal();
    let paths = test_paths(tmp.path());
    let config = DaemonConfig {
        paths: paths.clone(),
        policy: fast_test_policy(2),
        tick_interval: Duration::from_millis(50),
        leak_grace: Duration::from_millis(120),
    };
    let handle = spawn_daemon(config, telemetry).expect("daemon should start");

    let mut c1 = TestClient::connect_and_acquire(&paths.socket_path, "job-1");
    assert!(matches!(
        c1.next_msg(),
        ServerMessage::Granted {
            qos: QosTier::Default,
            active_slots: 1,
            slot_limit: 2,
            ..
        }
    ));

    let mut c2 = TestClient::connect_and_acquire(&paths.socket_path, "job-2");
    assert!(matches!(
        c2.next_msg(),
        ServerMessage::Granted {
            active_slots: 2,
            slot_limit: 2,
            ..
        }
    ));

    let mut c3 = TestClient::connect_and_acquire(&paths.socket_path, "job-3");
    match c3.next_msg() {
        ServerMessage::Queued {
            position: 1,
            queue_len: 1,
            active_slots: 2,
            slot_limit: 2,
            holders,
            ..
        } => {
            assert_eq!(holders.len(), 2);
            let holder_cmds: Vec<&str> = holders.iter().map(|h| h.command.as_str()).collect();
            assert!(holder_cmds.contains(&"job-1"));
            assert!(holder_cmds.contains(&"job-2"));
        }
        other => panic!("expected Queued with holder summaries, got {other:?}"),
    }

    let mut c4 = TestClient::connect_and_acquire(&paths.socket_path, "job-4");
    assert!(matches!(
        c4.next_msg(),
        ServerMessage::Queued {
            position: 2,
            active_slots: 2,
            slot_limit: 2,
            ..
        }
    ));

    let status_raw = fs::read_to_string(&paths.status_file).unwrap();
    let snapshot: StatusSnapshot = serde_json::from_str(&status_raw).unwrap();
    assert_eq!(snapshot.schema_version, STATUS_SCHEMA_VERSION);
    assert_eq!(snapshot.pressure.state, PressureState::Normal);
    assert_eq!(snapshot.heavy_slots.active, 2);
    assert_eq!(snapshot.heavy_slots.queued, 2);

    drop(c1);
    assert!(matches!(c3.next_msg(), ServerMessage::Granted { .. }));
    assert!(matches!(
        c4.next_msg(),
        ServerMessage::Queued { position: 1, .. }
    ));

    drop(c2);
    assert!(matches!(c4.next_msg(), ServerMessage::Granted { .. }));

    handle.stop().unwrap();
}

#[test]
fn pressure_and_thermal_gates_hold_new_admissions_without_starving_active() {
    let tmp = TempDir::new().unwrap();
    let telemetry = FakeTelemetry::nominal();
    let (paths, handle) = start_test_daemon(&tmp, telemetry.clone(), 2);

    let mut c1 = TestClient::connect_and_acquire(&paths.socket_path, "long-job");
    assert!(matches!(c1.next_msg(), ServerMessage::Granted { .. }));

    // Trigger Serious thermal throttling and wait for TelemetryTick to step the controller.
    telemetry.set_thermal(ThermalState::Serious);
    wait_for_status(&handle, &paths, |s| {
        s.pressure.state == PressureState::Pressured
    });

    let mut c2 = TestClient::connect_and_acquire(&paths.socket_path, "new-job");
    match c2.next_msg() {
        ServerMessage::Queued {
            slot_limit: 0,
            thermal_state: ThermalState::Serious,
            reason,
            ..
        } => assert!(reason.contains("thermal"), "unexpected reason: {reason}"),
        other => panic!("expected Queued under thermal load, got {other:?}"),
    }

    // Clear thermal state -> controller relaxes and c2 is admitted automatically.
    telemetry.set_thermal(ThermalState::Nominal);
    assert!(matches!(c2.wait_for_grant(), ServerMessage::Granted { .. }));

    // Critical memory pressure holds at 0 slots and shrinks tokens to 1; SetOverride refuses
    // to raise caps above safety limits.
    telemetry.set_pressure(MemoryPressure::Critical);
    wait_for_status(&handle, &paths, |s| {
        s.pressure.state == PressureState::Critical
    });
    assert!(
        send_override_update(
            &paths.socket_path,
            Some(1),
            Some(4),
            Vec::new(),
            Some(60_000),
            "test".to_string(),
            "attempt raise under critical".to_string(),
        )
        .is_err()
    );

    telemetry.set_pressure(MemoryPressure::Normal);
    wait_for_status(&handle, &paths, |s| {
        s.pressure.state == PressureState::Normal
    });
    let resp = send_clear_override(
        &paths.socket_path,
        true,
        Vec::new(),
        "test".to_string(),
        "reset".to_string(),
    )
    .unwrap();
    assert_eq!(resp.heavy_slot_limit, 2);
    assert_eq!(resp.jobserver_token_target, 10);

    drop(c1);
    drop(c2);
    handle.stop().unwrap();
}

#[test]
fn scripted_counter_series_warn_holds_immediately_and_recovers_after_clean_dwell() {
    let tmp = TempDir::new().unwrap();
    let telemetry = FakeTelemetry::nominal();

    // Start under WARN with 23 GiB cold swap and active swap-in (50 MiB/s).
    let mut base = FakeTelemetry::nominal_snapshot(0);
    base.memory_pressure = MemoryPressure::Warning;
    base.raw_pressure_level = 2;
    base.memorystatus_level = Some(36);
    base.swap_used_bytes = 23 * GIB;
    base.swap_total_bytes = 24 * GIB;
    telemetry.set_snapshot(base);

    // Script 6 seconds past 5s warmup while WARN stays active -> held immediately at 0 slots.
    let mut script = Vec::new();
    let mut cur = base;
    for _ in 0..6 {
        cur.timestamp_ms += 1_000;
        cur.swapins += 50 * PAGES_PER_MIB_16K;
        script.push(cur);
    }
    telemetry.push_script(script);

    let (paths, handle) = start_test_daemon_with_policy(
        &tmp,
        telemetry.clone(),
        PolicyConfig::default(),
        Duration::from_millis(10),
    );

    // Wait until warmup finishes while WARN holds admissions at 0 slots.
    let held = wait_for_status(&handle, &paths, |s| {
        s.pressure.state == PressureState::Pressured
            && s.pressure.signals.warmed_up
            && s.heavy_slots.hold_reason == Some(AdmissionHoldReason::MemoryPressureWarning)
    });
    assert_eq!(held.heavy_slots.limit, 0);

    // Client connects while WARN hold is active -> must be queued with slot_limit 0.
    let mut c1 = TestClient::connect_and_acquire(&paths.socket_path, "waiting-build");
    assert!(matches!(
        c1.next_msg(),
        ServerMessage::Queued { slot_limit: 0, .. }
    ));

    // Pressure clears to Normal with 0 paging: after 5s clean dwell, hold clears and client admits!
    cur.memory_pressure = MemoryPressure::Normal;
    cur.raw_pressure_level = 1;
    let mut calm_script = Vec::new();
    for _ in 0..8 {
        cur.timestamp_ms += 1_000;
        calm_script.push(cur);
    }
    telemetry.push_script(calm_script);

    let grant = c1.wait_for_grant();
    assert!(matches!(
        grant,
        ServerMessage::Granted { slot_limit: 1, .. }
    ));

    let st = wait_for_status(&handle, &paths, |s| {
        s.heavy_slots.hold_reason.is_none() && s.heavy_slots.active == 1
    });
    assert_eq!(st.telemetry.memory_pressure, MemoryPressure::Normal);
    assert_eq!(st.heavy_slots.target_limit, 1);

    drop(c1);
    handle.stop().unwrap();
}

#[test]
fn status_json_v2_carries_pressure_state_and_signals() {
    let tmp = TempDir::new().unwrap();
    let telemetry = FakeTelemetry::nominal();
    let mut snap = FakeTelemetry::nominal_snapshot(10_000);
    snap.memory_pressure = MemoryPressure::Warning;
    snap.raw_pressure_level = 2;
    snap.memorystatus_level = Some(36);
    snap.swap_used_bytes = 23 * GIB;
    snap.swap_total_bytes = 24 * GIB;
    snap.swapfile_cnt = 24;
    snap.swapfile_limit = 100;
    snap.swapfile_size_max = GIB;
    snap.vm_volume_free_bytes = 176 * GIB;
    telemetry.set_snapshot(snap);

    let paths = test_paths(tmp.path());
    let config = DaemonConfig {
        paths: paths.clone(),
        policy: fast_test_policy(2),
        tick_interval: Duration::from_millis(50),
        leak_grace: Duration::from_millis(120),
    };
    let handle = spawn_daemon(config, telemetry).expect("daemon should start");
    let st = wait_for_status(&handle, &paths, |s| s.schema_version == 2);
    assert_eq!(st.schema_version, 2);
    assert_eq!(st.pressure.state, PressureState::Pressured);
    assert_eq!(
        st.heavy_slots.hold_reason,
        Some(AdmissionHoldReason::MemoryPressureWarning)
    );
    assert_eq!(st.heavy_slots.target_limit, 2);
    assert_eq!(st.pressure.signals.available_memory_pct, Some(36.0));
    assert!(st.pressure.signals.swap_headroom_gib.is_some());

    let text = format_status(&DaemonStatusRead::Online(Box::new(st)), false).unwrap();
    assert!(text.contains("pressure:    pressured"), "got: {text}");
    assert!(text.contains("kernel level 2 [warning]"), "got: {text}");
    assert!(text.contains("avail 36%"), "got: {text}");
    assert!(text.contains("swap-in"), "got: {text}");
    assert!(text.contains("headroom"), "got: {text}");
    assert!(
        text.contains("hold: memory pressure warning"),
        "got: {text}"
    );

    handle.stop().unwrap();
}

#[test]
fn starvation_trickle_admits_exactly_one_client_after_max_wait() {
    let tmp = TempDir::new().unwrap();
    let telemetry = FakeTelemetry::nominal();
    let mut snap = FakeTelemetry::nominal_snapshot(1_000);
    snap.thermal_state = ThermalState::Serious; // Pressured state
    telemetry.set_snapshot(snap);

    let mut policy = fast_test_policy(2);
    policy.starvation.max_wait = Duration::from_secs(600); // 10 minutes
    policy.starvation.trickle_slots = 1;

    let (paths, handle) =
        start_test_daemon_with_policy(&tmp, telemetry.clone(), policy, Duration::from_millis(15));

    wait_for_status(&handle, &paths, |s| {
        s.pressure.state == PressureState::Pressured
    });

    // Enqueue two clients while in Pressured (0 slots).
    let mut c1 = TestClient::connect_and_acquire(&paths.socket_path, "starved-1");
    assert!(matches!(
        c1.next_msg(),
        ServerMessage::Queued {
            position: 1,
            slot_limit: 0,
            ..
        }
    ));
    let mut c2 = TestClient::connect_and_acquire(&paths.socket_path, "starved-2");
    assert!(matches!(
        c2.next_msg(),
        ServerMessage::Queued {
            position: 2,
            slot_limit: 0,
            ..
        }
    ));

    // Advance synthetic clock past 10 minutes while still Pressured:
    snap.timestamp_ms += 601_000;
    telemetry.push_script([snap]);

    // Exactly ONE client (c1) is admitted via trickle!
    assert!(matches!(
        c1.wait_for_grant(),
        ServerMessage::Granted {
            active_slots: 1,
            slot_limit: 1,
            ..
        }
    ));

    // c2 remains queued at position 1 (NOT granted while c1 holds the trickle slot).
    let st = wait_for_status(&handle, &paths, |s| {
        s.heavy_slots.active == 1 && s.heavy_slots.queued == 1
    });
    assert_eq!(st.heavy_slots.active, 1);
    assert_eq!(st.heavy_slots.queued, 1);

    drop(c1);
    drop(c2);
    handle.stop().unwrap();
}

#[test]
fn sigkill_of_gated_process_releases_slot_immediately() {
    let tmp = TempDir::new().unwrap();
    let telemetry = FakeTelemetry::nominal();
    let (paths, handle) = start_test_daemon(&tmp, telemetry, 1);

    let mut child = isolated_floodgate_cmd(tmp.path())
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
            "30",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn floodgate run");

    wait_for_status(&handle, &paths, |s| s.heavy_slots.active == 1);

    let mut waiter = TestClient::connect_and_acquire(&paths.socket_path, "after-kill");
    assert!(matches!(
        waiter.next_msg(),
        ServerMessage::Queued { position: 1, .. }
    ));

    let kill_start = Instant::now();
    kill(Pid::from_raw(child.id() as i32), Signal::SIGKILL).unwrap();
    let _ = child.wait();

    assert!(matches!(waiter.next_msg(), ServerMessage::Granted { .. }));
    assert!(
        kill_start.elapsed() < Duration::from_secs(2),
        "slot release after SIGKILL took too long"
    );

    handle.stop().unwrap();
}

#[test]
fn nested_floodgate_run_passes_through_without_deadlocking() {
    let tmp = TempDir::new().unwrap();
    let tel = FakeTelemetry::nominal();
    // heavy_slots = 1 would deadlock immediately if nested run tried to acquire a second slot.
    let (paths, handle) = start_test_daemon(&tmp, tel, 1);
    let bin = env!("CARGO_BIN_EXE_floodgate");

    let out = isolated_floodgate_cmd(tmp.path())
        .args([
            "--socket",
            paths.socket_path.to_str().unwrap(),
            "run",
            "--no-taskpolicy",
            "--",
            bin,
            "--socket",
            paths.socket_path.to_str().unwrap(),
            "run",
            "--no-taskpolicy",
            "--",
            "/bin/sh",
            "-c",
            "printf '%s|%s|%s' \"$FLOODGATE_ACTIVE\" \"$FLOODGATE_ROLE\" \"$FLOODGATE_SLOT_ID\"",
        ])
        .output()
        .expect("nested floodgate run should complete without deadlocking");

    assert!(
        out.status.success(),
        "nested run failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let parts: Vec<&str> = stdout.split('|').collect();
    assert_eq!(parts.len(), 3, "unexpected output: {stdout}");
    assert_eq!(parts[0], "1");
    assert_eq!(parts[1], "primary");
    assert!(
        parts[2].parse::<u64>().is_ok(),
        "expected numeric slot id, got: {}",
        parts[2]
    );

    handle.stop().unwrap();
}

#[test]
fn nested_command_with_stripped_env_bypasses_via_ancestor_pid_without_deadlocking() {
    let tmp = TempDir::new().unwrap();
    let tel = FakeTelemetry::nominal();
    // heavy_slots = 1 would self-deadlock if the grandchild queued behind its own ancestor
    // after FLOODGATE_ACTIVE is stripped from the environment.
    let (paths, handle) = start_test_daemon(&tmp, tel, 1);
    let bin = env!("CARGO_BIN_EXE_floodgate");

    let script = format!(
        "outer_slot=\"$FLOODGATE_SLOT_ID\"; \
         unset FLOODGATE_ACTIVE FLOODGATE_ROLE FLOODGATE_SLOT_ID; \
         inner=\"$({bin} --socket '{}' run --no-taskpolicy -- /bin/sh -c 'printf \"%s|%s|%s\" \"$FLOODGATE_ACTIVE\" \"$FLOODGATE_ROLE\" \"$FLOODGATE_SLOT_ID\"')\"; \
         printf '%s>>%s' \"$outer_slot\" \"$inner\"",
        paths.socket_path.display()
    );

    let out = isolated_floodgate_cmd(tmp.path())
        .args([
            "--socket",
            paths.socket_path.to_str().unwrap(),
            "run",
            "--no-taskpolicy",
            "--",
            "/bin/sh",
            "-c",
            &script,
        ])
        .output()
        .expect("nested run with stripped env should bypass via ancestor PID without deadlocking");

    assert!(
        out.status.success(),
        "nested stripped-env run failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let (outer_slot, inner) = stdout
        .split_once(">>")
        .unwrap_or_else(|| panic!("unexpected output: {stdout}"));
    let parts: Vec<&str> = inner.split('|').collect();
    assert_eq!(parts.len(), 3, "unexpected inner output: {stdout}");
    assert_eq!(
        parts[0], "1",
        "re-entrant run must re-stamp FLOODGATE_ACTIVE=1"
    );
    assert_eq!(parts[1], "reentrant");
    assert_eq!(
        parts[2], outer_slot,
        "re-entrant run should inherit ancestor slot id ({outer_slot}), got {stdout}"
    );

    handle.stop().unwrap();
}

#[test]
fn provenance_and_live_holder_health_reported_in_status_json() {
    let tmp = TempDir::new().unwrap();
    let repo_dir = tmp.path().join("sample-repo");
    let sub_dir = repo_dir.join("crates/app");
    fs::create_dir_all(&sub_dir).unwrap();
    fs::write(repo_dir.join(".git"), "gitdir: /tmp/fake-git-dir\n").unwrap();

    let telemetry = FakeTelemetry::nominal();
    let mut policy = fast_test_policy(2);
    policy.health.sample_interval = Duration::from_millis(100);
    policy.health.stall_cpu_threshold_pct = 5.0;
    policy.health.stall_after = Duration::from_millis(150);
    let (paths, handle) =
        start_test_daemon_with_policy(&tmp, telemetry, policy, Duration::from_millis(50));

    struct ChildGuard(Option<std::process::Child>);
    impl Drop for ChildGuard {
        fn drop(&mut self) {
            if let Some(mut c) = self.0.take() {
                let pgid = -(c.id() as i32);
                let _ = kill(Pid::from_raw(pgid), Signal::SIGKILL);
                let _ = c.kill();
                let _ = c.wait();
            }
        }
    }

    use std::os::unix::process::CommandExt;

    let sleeper = ChildGuard(Some(
        isolated_floodgate_cmd(tmp.path())
            .current_dir(&sub_dir)
            .env("FLOODGATE_LABEL", "supervisor-test-sleep")
            .process_group(0)
            .args([
                "--socket",
                paths.socket_path.to_str().unwrap(),
                "run",
                "--no-taskpolicy",
                "--",
                "sleep",
                "10",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn sleeping gated job"),
    ));

    let busy = ChildGuard(Some(
        isolated_floodgate_cmd(tmp.path())
            .current_dir(&sub_dir)
            .env("FLOODGATE_LABEL", "supervisor-test-busy")
            .process_group(0)
            .args([
                "--socket",
                paths.socket_path.to_str().unwrap(),
                "run",
                "--no-taskpolicy",
                "--",
                "/bin/sh",
                "-c",
                "end=$(($(date +%s) + 30)); i=0; while [ $i -lt 50000000 ]; do i=$((i + 1)); [ $((i % 50000)) -eq 0 ] && [ $(date +%s) -ge $end ] && break; done",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn cpu-busy gated job"),
    ));

    let snap = wait_for_status(&handle, &paths, |s| {
        s.heavy_slots.holders.len() == 2
            && s.heavy_slots.holders.iter().any(|h| {
                h.provenance.label.as_deref() == Some("supervisor-test-sleep")
                    && h.health.cpu_idle_since_ms.is_some()
                    && h.health.rss_bytes.is_some_and(|r| r > 0)
            })
            && s.heavy_slots.holders.iter().any(|h| {
                h.provenance.label.as_deref() == Some("supervisor-test-busy")
                    && h.health.cpu_pct.is_some_and(|c| c > 5.0)
                    && h.health.rss_bytes.is_some_and(|r| r > 0)
            })
    });

    let expected_repo = fs::canonicalize(&repo_dir).unwrap();
    let expected_cwd = fs::canonicalize(&sub_dir).unwrap();
    for holder in &snap.heavy_slots.holders {
        assert_eq!(
            holder.provenance.repo_root.as_deref(),
            Some(expected_repo.to_string_lossy().as_ref())
        );
        assert_eq!(
            holder.provenance.cwd.as_deref(),
            Some(expected_cwd.to_string_lossy().as_ref())
        );
        assert!(holder.provenance.tool.is_some());
    }

    let sleep_holder = snap
        .heavy_slots
        .holders
        .iter()
        .find(|h| h.provenance.label.as_deref() == Some("supervisor-test-sleep"))
        .unwrap();
    assert_eq!(sleep_holder.provenance.tool.as_deref(), Some("sleep"));
    assert!(sleep_holder.health.cpu_pct.unwrap() < 5.0);
    assert!(sleep_holder.health.cpu_idle_since_ms.is_some());

    let busy_holder = snap
        .heavy_slots
        .holders
        .iter()
        .find(|h| h.provenance.label.as_deref() == Some("supervisor-test-busy"))
        .unwrap();
    assert_eq!(busy_holder.provenance.tool.as_deref(), Some("sh"));
    assert!(busy_holder.health.cpu_pct.unwrap() > 5.0);
    assert!(busy_holder.health.rss_bytes.unwrap() > 0);
    assert_eq!(busy_holder.health.cpu_idle_since_ms, None);

    for child_pid in [sleep_holder.child_pid, busy_holder.child_pid]
        .into_iter()
        .flatten()
    {
        let _ = kill(Pid::from_raw(child_pid as i32), Signal::SIGKILL);
    }
    drop(sleeper);
    drop(busy);
    handle.stop().unwrap();
}

#[test]
fn fast_lane_bypasses_saturated_heavy_slots_and_reports_per_key_eta() {
    let tmp = TempDir::new().unwrap();
    let telemetry = FakeTelemetry::nominal();
    let mut policy = fast_test_policy(1);
    policy.concurrency.fast_lane_max_slots = 2;
    policy.concurrency.eta_default_duration = Duration::from_secs(42);
    let (paths, handle) =
        start_test_daemon_with_policy(&tmp, telemetry, policy, Duration::from_millis(50));

    let cargo_build = floodgate::core::JobProvenance {
        tool: Some("cargo".to_string()),
        subcommand: Some("build".to_string()),
        ..floodgate::core::JobProvenance::default()
    };
    let cargo_check = floodgate::core::JobProvenance {
        tool: Some("cargo".to_string()),
        subcommand: Some("check".to_string()),
        ..floodgate::core::JobProvenance::default()
    };

    // Saturate the single heavy slot.
    let mut heavy = TestClient::connect_and_acquire_full(
        &paths.socket_path,
        "cargo build",
        floodgate::core::PriorityClass::Normal,
        None,
        cargo_build.clone(),
        false,
    );
    assert!(matches!(
        heavy.next_msg(),
        ServerMessage::Granted {
            role: floodgate::core::SlotRole::Primary,
            ..
        }
    ));

    // A second heavy job queues and receives the configured default ETA for unseen keys.
    let mut heavy_waiter = TestClient::connect_and_acquire_full(
        &paths.socket_path,
        "cargo build",
        floodgate::core::PriorityClass::Normal,
        None,
        cargo_build,
        false,
    );
    match heavy_waiter.next_msg() {
        ServerMessage::Queued {
            position: 1,
            estimated_wait_ms: Some(eta),
            ..
        } => {
            assert!(eta > 0 && eta <= 42_000, "unexpected ETA: {eta}ms");
        }
        other => panic!("expected Queued with ETA, got {other:?}"),
    }

    // A hinted fast-lane job bypasses the saturated heavy queue immediately!
    let mut fast = TestClient::connect_and_acquire_full(
        &paths.socket_path,
        "cargo check",
        floodgate::core::PriorityClass::Normal,
        None,
        cargo_check,
        true,
    );
    assert!(matches!(
        fast.next_msg(),
        ServerMessage::Granted {
            role: floodgate::core::SlotRole::FastLane,
            active_slots: 1,
            slot_limit: 2,
            ..
        }
    ));

    let snap = wait_for_status(&handle, &paths, |s| {
        s.heavy_slots.active == 1 && s.heavy_slots.queued == 1 && s.fast_lane.active == 1
    });
    assert_eq!(snap.fast_lane.limit, 2);
    assert_eq!(snap.fast_lane.holders.len(), 1);
    assert_eq!(snap.fast_lane.holders[0].command, "cargo check");

    drop(fast);
    drop(heavy_waiter);
    drop(heavy);
    handle.stop().unwrap();
}
