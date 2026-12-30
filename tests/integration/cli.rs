use crate::support::{
    FakeTelemetry, fast_test_policy, isolated_floodgate_cmd, start_test_daemon_with_policy,
    test_paths, wait_for_status,
};
use floodgate::client::{DaemonStatusRead, format_status, read_status};
use floodgate::core::{QosTier, ThermalState};
use floodgate::daemon::{DaemonConfig, spawn_daemon};
use floodgate::paths::GatePaths;
use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Stdio;
use std::time::{Duration, Instant};
use tempfile::TempDir;

#[test]
fn cli_fallback_when_daemon_stopped_and_offline_status() {
    let tmp = TempDir::new().unwrap();
    let paths = GatePaths {
        socket_path: tmp.path().join("missing.sock"),
        status_file: tmp.path().join("missing-status.json"),
        jobserver_fifo: tmp.path().join("missing.fifo"),
    };

    let read = read_status(&paths);
    assert!(matches!(read, DaemonStatusRead::Offline));
    assert_eq!(format_status(&read, false).unwrap(), "floodgate: offline");
    let json_text = format_status(&read, true).unwrap();
    assert!(json_text.contains("\"online\": false"));

    let output = isolated_floodgate_cmd(tmp.path())
        .args([
            "--socket",
            paths.socket_path.to_str().unwrap(),
            "run",
            "--no-taskpolicy",
            "--",
            "/bin/sh",
            "-c",
            "echo fallback-ok; exit 7",
        ])
        .output()
        .expect("run fallback command");

    assert_eq!(output.status.code(), Some(7));
    assert_eq!(
        String::from_utf8_lossy(&output.stdout).trim(),
        "fallback-ok"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("daemon unavailable"),
        "expected fallback warning on stderr, got: {stderr}"
    );
}

#[test]
fn cli_config_show_defaults_provenance_and_check() {
    let tmp = TempDir::new().unwrap();
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/config");
    let empty_xdg = tmp.path().join("empty-xdg");
    fs::create_dir_all(&empty_xdg).unwrap();

    // 1. config show --defaults emits tracked config/defaults.yaml byte-for-byte.
    let defaults_out = isolated_floodgate_cmd(tmp.path())
        .env("XDG_CONFIG_HOME", &empty_xdg)
        .args(["config", "show", "--defaults"])
        .output()
        .expect("run config show --defaults");
    assert!(
        defaults_out.status.success(),
        "config show --defaults failed: {}",
        String::from_utf8_lossy(&defaults_out.stderr)
    );
    let defaults_yaml = String::from_utf8(defaults_out.stdout).unwrap();
    assert_eq!(defaults_yaml, include_str!("../../config/defaults.yaml"));
    let parsed_default =
        floodgate::config::Config::from_yaml_str(&defaults_yaml).expect("valid default YAML");
    assert_eq!(parsed_default, floodgate::config::Config::default());

    // 2. config check & config show succeed with no user config file, annotating `# defaults`.
    let no_user_check = isolated_floodgate_cmd(tmp.path())
        .env("XDG_CONFIG_HOME", &empty_xdg)
        .args(["config", "check"])
        .output()
        .expect("run config check with no user file");
    assert!(
        no_user_check.status.success(),
        "config check without user file failed: {}",
        String::from_utf8_lossy(&no_user_check.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&no_user_check.stdout).trim(),
        "config ok"
    );

    let no_user_show = isolated_floodgate_cmd(tmp.path())
        .env("XDG_CONFIG_HOME", &empty_xdg)
        .args(["config", "show"])
        .output()
        .expect("run config show with no user file");
    assert!(
        no_user_show.status.success(),
        "config show without user file failed: {}",
        String::from_utf8_lossy(&no_user_show.stderr)
    );
    let default_shown = String::from_utf8(no_user_show.stdout).unwrap();
    assert!(
        default_shown.contains("# defaults"),
        "expected defaults provenance annotations:\n{default_shown}"
    );
    assert_eq!(
        floodgate::config::Config::from_yaml_str(&default_shown).unwrap(),
        floodgate::config::Config::default()
    );

    // 3. config check --config <valid> succeeds.
    let valid_path = fixtures.join("valid.yaml");
    let check_ok = isolated_floodgate_cmd(tmp.path())
        .args(["config", "check", "--config", valid_path.to_str().unwrap()])
        .output()
        .expect("run config check on valid file");
    assert!(
        check_ok.status.success(),
        "config check failed: {}",
        String::from_utf8_lossy(&check_ok.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&check_ok.stdout).trim(),
        "config ok"
    );

    // 4. config check --config <invalid> rejects unknown keys.
    let invalid_path = fixtures.join("invalid-unknown-section.yaml");
    let check_err = isolated_floodgate_cmd(tmp.path())
        .args([
            "config",
            "check",
            "--config",
            invalid_path.to_str().unwrap(),
        ])
        .output()
        .expect("run config check on invalid file");
    assert!(!check_err.status.success());

    // 5. config show --config <valid> merges sparse file + FLOODGATE__* env with provenance.
    let show_out = isolated_floodgate_cmd(tmp.path())
        .args(["config", "show", "--config", valid_path.to_str().unwrap()])
        .env("FLOODGATE__SAMPLING__TICK", "3s")
        .env("FLOODGATE__STARVATION__MAX_WAIT", "12m")
        .output()
        .expect("run config show");
    assert!(
        show_out.status.success(),
        "config show failed: {}",
        String::from_utf8_lossy(&show_out.stderr)
    );
    let shown_yaml = String::from_utf8(show_out.stdout).unwrap();
    assert!(
        shown_yaml.contains("# defaults"),
        "expected defaults provenance:\n{shown_yaml}"
    );
    assert!(
        shown_yaml.contains("# user:"),
        "expected user file provenance:\n{shown_yaml}"
    );
    assert!(
        shown_yaml.contains("# env: FLOODGATE__SAMPLING__TICK"),
        "expected env provenance:\n{shown_yaml}"
    );
    let parsed_shown =
        floodgate::config::Config::from_yaml_str(&shown_yaml).expect("valid shown YAML");
    assert_eq!(parsed_shown.sampling.tick, Duration::from_secs(3));
    assert_eq!(parsed_shown.memory.swapin_mib_per_s.elevated.enter, 6.0);
    assert_eq!(parsed_shown.memory.swapin_mib_per_s.elevated.exit, 2.0);
    assert_eq!(
        parsed_shown.starvation.max_wait,
        Duration::from_secs(12 * 60)
    );

    // 6. config show without --config discovers $XDG_CONFIG_HOME/floodgate/config.yaml.
    let xdg_dir = tmp.path().join("xdg");
    let xdg_app_dir = xdg_dir.join("floodgate");
    fs::create_dir_all(&xdg_app_dir).unwrap();
    fs::copy(
        fixtures.join("xdg-warmup.yaml"),
        xdg_app_dir.join("config.yaml"),
    )
    .unwrap();
    let xdg_show = isolated_floodgate_cmd(tmp.path())
        .args(["config", "show"])
        .env("XDG_CONFIG_HOME", &xdg_dir)
        .output()
        .expect("run config show with XDG_CONFIG_HOME");
    assert!(
        xdg_show.status.success(),
        "XDG config show failed: {}",
        String::from_utf8_lossy(&xdg_show.stderr)
    );
    let xdg_yaml = String::from_utf8(xdg_show.stdout).unwrap();
    assert!(
        xdg_yaml.contains("# user:"),
        "expected XDG user provenance:\n{xdg_yaml}"
    );
    let parsed_xdg =
        floodgate::config::Config::from_yaml_str(&xdg_yaml).expect("valid XDG shown YAML");
    assert_eq!(parsed_xdg.sampling.warmup, Duration::from_secs(9));
}

#[test]
fn xdg_runtime_path_precedence_respects_floodgate_runtime_dir_xdg_runtime_and_state() {
    let tmp = TempDir::new().unwrap();
    let empty_cfg = tmp.path().join("cfg");
    let xdg_state = tmp.path().join("xdg-state");
    let xdg_runtime = tmp.path().join("xdg-runtime");
    let fg_runtime = tmp.path().join("fg-runtime");
    fs::create_dir_all(&empty_cfg).unwrap();

    let wait_file = |path: &Path| {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !path.exists() {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {}",
                path.display()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    };

    // 1. Lowest precedence: XDG_STATE_HOME when FLOODGATE_RUNTIME_DIR and XDG_RUNTIME_DIR are unset.
    let mut d_state = isolated_floodgate_cmd(tmp.path())
        .env("XDG_CONFIG_HOME", &empty_cfg)
        .env("XDG_STATE_HOME", &xdg_state)
        .env_remove("XDG_RUNTIME_DIR")
        .args(["daemon", "--tick-ms", "200"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn daemon with XDG_STATE_HOME");
    let state_status = xdg_state.join("floodgate/status.json");
    wait_file(&state_status);
    let st_out = isolated_floodgate_cmd(tmp.path())
        .env("XDG_CONFIG_HOME", &empty_cfg)
        .env("XDG_STATE_HOME", &xdg_state)
        .env_remove("XDG_RUNTIME_DIR")
        .args(["status", "--json"])
        .output()
        .expect("status with XDG_STATE_HOME");
    assert!(st_out.status.success());
    let st_json: serde_json::Value = serde_json::from_slice(&st_out.stdout).unwrap();
    assert_eq!(st_json["online"], true);
    assert_eq!(
        st_json["status"]["socket_path"],
        xdg_state
            .join("floodgate/daemon.sock")
            .to_string_lossy()
            .as_ref()
    );
    kill(Pid::from_raw(d_state.id() as i32), Signal::SIGTERM).unwrap();
    let _ = d_state.wait();

    // 2. Middle precedence: XDG_RUNTIME_DIR overrides XDG_STATE_HOME for socket & FIFO.
    let mut d_xdg_rt = isolated_floodgate_cmd(tmp.path())
        .env("XDG_CONFIG_HOME", &empty_cfg)
        .env("XDG_STATE_HOME", &xdg_state)
        .env("XDG_RUNTIME_DIR", &xdg_runtime)
        .args(["daemon", "--tick-ms", "200"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn daemon with XDG_RUNTIME_DIR");
    wait_file(&xdg_runtime.join("floodgate/daemon.sock"));
    wait_file(&state_status);
    let rt_out = isolated_floodgate_cmd(tmp.path())
        .env("XDG_CONFIG_HOME", &empty_cfg)
        .env("XDG_STATE_HOME", &xdg_state)
        .env("XDG_RUNTIME_DIR", &xdg_runtime)
        .args(["status", "--json"])
        .output()
        .expect("status with XDG_RUNTIME_DIR");
    assert!(rt_out.status.success());
    let rt_json: serde_json::Value = serde_json::from_slice(&rt_out.stdout).unwrap();
    assert_eq!(rt_json["online"], true);
    assert_eq!(
        rt_json["status"]["socket_path"],
        xdg_runtime
            .join("floodgate/daemon.sock")
            .to_string_lossy()
            .as_ref()
    );
    assert_eq!(
        rt_json["status"]["jobserver_fifo_path"],
        xdg_runtime
            .join("floodgate/jobserver.fifo")
            .to_string_lossy()
            .as_ref()
    );
    kill(Pid::from_raw(d_xdg_rt.id() as i32), Signal::SIGTERM).unwrap();
    let _ = d_xdg_rt.wait();

    // 3. Highest precedence: FLOODGATE_RUNTIME_DIR overrides both XDG_RUNTIME_DIR and XDG_STATE_HOME.
    let mut d_fg_rt = isolated_floodgate_cmd(tmp.path())
        .env("XDG_CONFIG_HOME", &empty_cfg)
        .env("XDG_STATE_HOME", &xdg_state)
        .env("XDG_RUNTIME_DIR", &xdg_runtime)
        .env("FLOODGATE_RUNTIME_DIR", &fg_runtime)
        .args(["daemon", "--tick-ms", "200"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn daemon with FLOODGATE_RUNTIME_DIR");
    wait_file(&fg_runtime.join("status.json"));
    let fg_out = isolated_floodgate_cmd(tmp.path())
        .env("XDG_CONFIG_HOME", &empty_cfg)
        .env("XDG_STATE_HOME", &xdg_state)
        .env("XDG_RUNTIME_DIR", &xdg_runtime)
        .env("FLOODGATE_RUNTIME_DIR", &fg_runtime)
        .args(["status", "--json"])
        .output()
        .expect("status with FLOODGATE_RUNTIME_DIR");
    assert!(fg_out.status.success());
    let fg_json: serde_json::Value = serde_json::from_slice(&fg_out.stdout).unwrap();
    assert_eq!(fg_json["online"], true);
    assert_eq!(
        fg_json["status"]["socket_path"],
        fg_runtime.join("daemon.sock").to_string_lossy().as_ref()
    );
    assert_eq!(
        fg_json["status"]["jobserver_fifo_path"],
        fg_runtime.join("jobserver.fifo").to_string_lossy().as_ref()
    );
    kill(Pid::from_raw(d_fg_rt.id() as i32), Signal::SIGTERM).unwrap();
    let _ = d_fg_rt.wait();
}

#[test]
fn custom_runtime_dir_env_wires_status_and_creates_0700_dir() {
    let tmp = TempDir::new().unwrap();
    let rt_dir = tmp.path().join("custom-rt");
    let tel = FakeTelemetry::nominal();
    let paths = test_paths(&rt_dir);
    let handle = spawn_daemon(
        DaemonConfig {
            paths: paths.clone(),
            policy: fast_test_policy(1),
            tick_interval: Duration::from_millis(50),
            leak_grace: Duration::from_millis(200),
        },
        tel,
    )
    .expect("start daemon in custom runtime_dir");

    wait_for_status(&handle, &paths, |_| true);
    let mode = fs::metadata(&rt_dir).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o700, "runtime_dir should be 0700");

    let out = isolated_floodgate_cmd(tmp.path())
        .env("XDG_CONFIG_HOME", tmp.path().join("empty-cfg"))
        .env("FLOODGATE_RUNTIME_DIR", &rt_dir)
        .args(["status", "--json"])
        .output()
        .expect("run status with FLOODGATE_RUNTIME_DIR");
    assert!(out.status.success());
    let parsed: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(parsed["online"], true);

    handle.stop().unwrap();
}

#[test]
fn status_distinguishes_permission_denied_from_offline() {
    let tmp = TempDir::new().unwrap();
    let restricted_dir = tmp.path().join("no-access");
    fs::create_dir(&restricted_dir).unwrap();
    let status_file = restricted_dir.join("status.json");
    fs::write(&status_file, "{}").unwrap();

    // Remove all permissions so reading status.json fails with EACCES/PermissionDenied.
    fs::set_permissions(&status_file, fs::Permissions::from_mode(0o000)).unwrap();

    let paths = GatePaths {
        socket_path: restricted_dir.join("daemon.sock"),
        status_file: status_file.clone(),
        jobserver_fifo: restricted_dir.join("jobserver.fifo"),
    };
    let read = read_status(&paths);
    // Restore permissions before asserting so TempDir cleanup always succeeds.
    let _ = fs::set_permissions(&status_file, fs::Permissions::from_mode(0o600));

    assert!(
        matches!(read, DaemonStatusRead::PermissionDenied { .. }),
        "expected PermissionDenied, got {read:?}"
    );
    let human = format_status(&read, false).unwrap();
    assert!(human.contains("permission denied"));
    assert!(human.contains("FLOODGATE_RUNTIME_DIR"));

    let json_text = format_status(&read, true).unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&json_text).unwrap();
    assert_eq!(parsed["online"], false);
    assert_eq!(parsed["permission_denied"], true);
}

#[test]
fn taskpolicy_background_eperm_falls_back_gracefully() {
    let tmp = TempDir::new().unwrap();
    let tel = FakeTelemetry::nominal();
    // Explicitly configure Elevated to Background QoS so we test `-b` -> `-c utility` -> direct
    // fallback, and verify Normal pressure (`Default` QoS) skips `taskpolicy` completely.
    let mut policy = fast_test_policy(1);
    policy.budget.elevated.qos = QosTier::Background;
    let (paths, handle) =
        start_test_daemon_with_policy(&tmp, tel.clone(), policy, Duration::from_millis(25));

    // Mock taskpolicy: reject BOTH `-b` and `-c utility` with exit 70.
    let mock_tp_deny_all = tmp.path().join("mock-taskpolicy-deny-all.sh");
    fs::write(
        &mock_tp_deny_all,
        include_str!("../fixtures/shims/mock-taskpolicy-deny-all.sh"),
    )
    .unwrap();
    fs::set_permissions(&mock_tp_deny_all, fs::Permissions::from_mode(0o755)).unwrap();

    // Under Normal pressure (`QosTier::Default`), taskpolicy is not invoked at all (no warnings).
    let out_normal = isolated_floodgate_cmd(tmp.path())
        .env("XDG_CONFIG_HOME", tmp.path().join("empty-cfg"))
        .env("FLOODGATE_TASKPOLICY_BIN", &mock_tp_deny_all)
        .args([
            "--socket",
            paths.socket_path.to_str().unwrap(),
            "run",
            "--",
            "/bin/sh",
            "-c",
            "echo ok-default",
        ])
        .output()
        .expect("run under Normal pressure without taskpolicy");
    assert!(out_normal.status.success());
    assert_eq!(
        String::from_utf8_lossy(&out_normal.stdout).trim(),
        "ok-default"
    );
    assert!(
        out_normal.stderr.is_empty(),
        "expected no taskpolicy warnings under Default QoS, got: {}",
        String::from_utf8_lossy(&out_normal.stderr)
    );

    // Switch to Elevated (`Background` QoS) to exercise `-b` -> `-c utility` -> direct fallbacks.
    tel.set_thermal(ThermalState::Fair);
    wait_for_status(&handle, &paths, |s| {
        s.recommended_qos == QosTier::Background
    });

    // Mock taskpolicy: reject `-b` with exit 70 (simulating sandbox-exec EPERM), allow `-c utility`.
    let mock_tp_utility = tmp.path().join("mock-taskpolicy-utility.sh");
    fs::write(
        &mock_tp_utility,
        include_str!("../fixtures/shims/mock-taskpolicy-utility.sh"),
    )
    .unwrap();
    fs::set_permissions(&mock_tp_utility, fs::Permissions::from_mode(0o755)).unwrap();

    let out = isolated_floodgate_cmd(tmp.path())
        .env("XDG_CONFIG_HOME", tmp.path().join("empty-cfg"))
        .env("FLOODGATE_TASKPOLICY_BIN", &mock_tp_utility)
        .args([
            "--socket",
            paths.socket_path.to_str().unwrap(),
            "run",
            "--",
            "/bin/sh",
            "-c",
            "echo ok-utility",
        ])
        .output()
        .expect("run with mock taskpolicy falling back to -c utility");
    assert!(
        out.status.success(),
        "expected success after -b fallback, stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "ok-utility");
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("falling back to taskpolicy -c utility"),
        "expected fallback warning, got: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let out_direct = isolated_floodgate_cmd(tmp.path())
        .env("XDG_CONFIG_HOME", tmp.path().join("empty-cfg"))
        .env("FLOODGATE_TASKPOLICY_BIN", &mock_tp_deny_all)
        .args([
            "--socket",
            paths.socket_path.to_str().unwrap(),
            "run",
            "--",
            "/bin/sh",
            "-c",
            "echo ok-direct",
        ])
        .output()
        .expect("run with mock taskpolicy falling back to direct exec");
    assert!(
        out_direct.status.success(),
        "expected success after direct exec fallback, stderr: {}",
        String::from_utf8_lossy(&out_direct.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&out_direct.stdout).trim(),
        "ok-direct"
    );
    assert!(
        String::from_utf8_lossy(&out_direct.stderr).contains("executing command directly"),
        "expected direct fallback warning, got: {}",
        String::from_utf8_lossy(&out_direct.stderr)
    );

    handle.stop().unwrap();
}

#[test]
fn shim_dry_run_emits_structured_decision_without_spawning_tool() {
    let tmp = TempDir::new().unwrap();
    let empty_xdg = tmp.path().join("empty-xdg");
    let fake_bin_dir = tmp.path().join("fake-bin");
    fs::create_dir_all(&empty_xdg).unwrap();
    fs::create_dir_all(&fake_bin_dir).unwrap();

    // Put executable sentinel binaries for `nix` and `cargo` first on PATH.
    // If `--dry-run` ever spawns either tool, `sentinel` is created.
    let sentinel = tmp.path().join("spawned.sentinel");
    let script = format!(
        "#!/bin/sh\necho spawned > '{}'\nexit 99\n",
        sentinel.display()
    );
    for tool in ["nix", "cargo"] {
        let p = fake_bin_dir.join(tool);
        fs::write(&p, &script).unwrap();
        fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
    }

    let path_env = std::env::join_paths([&fake_bin_dir]).unwrap();

    // 1. Human output for `nix --log-format bar --max-jobs 4 build .#pkg`.
    let human_out = isolated_floodgate_cmd(tmp.path())
        .env("XDG_CONFIG_HOME", &empty_xdg)
        .env("PATH", &path_env)
        .env_remove("FLOODGATE_ACTIVE")
        .env_remove("FLOODGATE_DISABLE")
        .env_remove("FLOODGATE_CLASS")
        .args([
            "shim",
            "nix",
            "--dry-run",
            "--",
            "--log-format",
            "bar",
            "--max-jobs",
            "4",
            "build",
            ".#pkg",
        ])
        .output()
        .expect("run shim nix --dry-run");
    assert!(
        human_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&human_out.stderr)
    );
    let human_stdout = String::from_utf8_lossy(&human_out.stdout);
    assert!(human_stdout.contains("decision:   gate"), "{human_stdout}");
    assert!(human_stdout.contains("tool:       nix"), "{human_stdout}");
    assert!(human_stdout.contains("subcommand: build"), "{human_stdout}");
    assert!(human_stdout.contains("priority:"), "{human_stdout}");
    assert!(human_stdout.contains("reason:"), "{human_stdout}");
    assert!(!sentinel.exists(), "nix binary must not be spawned");

    // 2. JSON output for `nix build .#pkg`.
    let nix_json_out = isolated_floodgate_cmd(tmp.path())
        .env("XDG_CONFIG_HOME", &empty_xdg)
        .env("PATH", &path_env)
        .env_remove("FLOODGATE_ACTIVE")
        .env_remove("FLOODGATE_DISABLE")
        .env_remove("FLOODGATE_CLASS")
        .args(["shim", "nix", "--dry-run", "--json", "--", "build", ".#pkg"])
        .output()
        .expect("run shim nix --dry-run --json");
    assert!(
        nix_json_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&nix_json_out.stderr)
    );
    let nix_json: serde_json::Value = serde_json::from_slice(&nix_json_out.stdout).unwrap();
    assert_eq!(nix_json["decision"], "gate");
    assert_eq!(nix_json["tool"], "nix");
    assert_eq!(nix_json["subcommand"], "build");
    assert!(nix_json["priority"].is_string());
    assert!(nix_json["reason"].is_string());
    assert!(!sentinel.exists(), "nix binary must not be spawned");

    // 3. JSON output for fast-lane `cargo +nightly -p foo check`.
    let cargo_json_out = isolated_floodgate_cmd(tmp.path())
        .env("XDG_CONFIG_HOME", &empty_xdg)
        .env("PATH", &path_env)
        .env_remove("FLOODGATE_ACTIVE")
        .env_remove("FLOODGATE_DISABLE")
        .env_remove("FLOODGATE_CLASS")
        .args([
            "shim",
            "cargo",
            "--dry-run",
            "--json",
            "--",
            "+nightly",
            "-p",
            "foo",
            "check",
        ])
        .output()
        .expect("run shim cargo --dry-run --json");
    assert!(
        cargo_json_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&cargo_json_out.stderr)
    );
    let cargo_json: serde_json::Value = serde_json::from_slice(&cargo_json_out.stdout).unwrap();
    assert_eq!(cargo_json["decision"], "fast-lane");
    assert_eq!(cargo_json["tool"], "cargo");
    assert_eq!(cargo_json["subcommand"], "check");
    assert!(cargo_json["priority"].is_string());
    assert!(cargo_json["reason"].is_string());
    assert!(!sentinel.exists(), "cargo binary must not be spawned");

    // 4. JSON output for multi-word passthrough `nix flake metadata`.
    let meta_out = isolated_floodgate_cmd(tmp.path())
        .env("XDG_CONFIG_HOME", &empty_xdg)
        .env("PATH", &path_env)
        .env_remove("FLOODGATE_ACTIVE")
        .env_remove("FLOODGATE_DISABLE")
        .env_remove("FLOODGATE_CLASS")
        .args([
            "shim",
            "nix",
            "--dry-run",
            "--json",
            "--",
            "flake",
            "metadata",
        ])
        .output()
        .expect("run shim nix flake metadata --dry-run --json");
    assert!(meta_out.status.success());
    let meta_json: serde_json::Value = serde_json::from_slice(&meta_out.stdout).unwrap();
    assert_eq!(meta_json["decision"], "passthrough");
    assert_eq!(meta_json["tool"], "nix");
    assert_eq!(meta_json["subcommand"], "flake metadata");
    assert!(!sentinel.exists(), "nix binary must not be spawned");

    // 5. `--json` without `--dry-run` is rejected by CLI parsing.
    let bad_args = isolated_floodgate_cmd(tmp.path())
        .env("XDG_CONFIG_HOME", &empty_xdg)
        .args(["shim", "nix", "--json", "--", "build", ".#pkg"])
        .output()
        .expect("run shim nix --json without --dry-run");
    assert!(!bad_args.status.success());
    assert!(!sentinel.exists(), "nix binary must not be spawned");
}

#[test]
fn socket_and_status_permissions_hardened_in_private_and_shared_dirs() {
    // 1. Private runtime directory (created with 0700) -> daemon.sock 0600, status.json 0600.
    let tmp = TempDir::new().unwrap();
    let rt_dir = tmp.path().join("private-rt");
    let tel = FakeTelemetry::nominal();
    let paths = test_paths(&rt_dir);
    let handle = spawn_daemon(
        DaemonConfig {
            paths: paths.clone(),
            policy: fast_test_policy(1),
            tick_interval: Duration::from_millis(50),
            leak_grace: Duration::from_millis(200),
        },
        tel,
    )
    .expect("start daemon in private runtime dir");
    wait_for_status(&handle, &paths, |_| true);

    assert_eq!(
        fs::metadata(&rt_dir).unwrap().permissions().mode() & 0o777,
        0o700
    );
    assert_eq!(
        fs::metadata(&paths.socket_path)
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    assert_eq!(
        fs::metadata(&paths.status_file)
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    handle.stop().unwrap();

    // 2. Shared directory (0755) -> sibling 0700 temp dir + atomic rename yields 0600 socket
    //    without altering the shared directory mode or leaking `.fg-*` directories.
    let shared_dir = tmp.path().join("shared-dir");
    fs::create_dir(&shared_dir).unwrap();
    fs::set_permissions(&shared_dir, fs::Permissions::from_mode(0o755)).unwrap();
    let shared_paths = GatePaths {
        socket_path: shared_dir.join("daemon.sock"),
        status_file: shared_dir.join("status.json"),
        jobserver_fifo: rt_dir.join("jobserver.fifo"),
    };
    let handle2 = spawn_daemon(
        DaemonConfig {
            paths: shared_paths.clone(),
            policy: fast_test_policy(1),
            tick_interval: Duration::from_millis(50),
            leak_grace: Duration::from_millis(200),
        },
        FakeTelemetry::nominal(),
    )
    .expect("start daemon with socket in shared dir");
    wait_for_status(&handle2, &shared_paths, |_| true);

    assert_eq!(
        fs::metadata(&shared_dir).unwrap().permissions().mode() & 0o777,
        0o755,
        "shared directory mode must remain unchanged"
    );
    assert_eq!(
        fs::metadata(&shared_paths.socket_path)
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    assert_eq!(
        fs::metadata(&shared_paths.status_file)
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    let leftover_tmp: Vec<_> = fs::read_dir(&shared_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().starts_with(".fg-"))
        .collect();
    assert!(
        leftover_tmp.is_empty(),
        "unexpected leftover temp dirs: {leftover_tmp:?}"
    );
    handle2.stop().unwrap();
}

#[test]
fn health_exit_codes_staleness_and_markdown_status_cli() {
    let tmp = TempDir::new().unwrap();
    let empty_cfg = tmp.path().join("empty-cfg");
    fs::create_dir_all(&empty_cfg).unwrap();

    // 1. Unreachable (exit 2) across plain, --json, and --markdown.
    let missing_paths = test_paths(&tmp.path().join("missing"));
    for extra in [&[][..], &["--json"][..], &["--markdown"][..]] {
        let mut cmd = isolated_floodgate_cmd(tmp.path());
        cmd.env("XDG_CONFIG_HOME", &empty_cfg).args([
            "--socket",
            missing_paths.socket_path.to_str().unwrap(),
            "--status-file",
            missing_paths.status_file.to_str().unwrap(),
            "health",
        ]);
        cmd.args(extra);
        let out = cmd.output().expect("run health on missing daemon");
        assert_eq!(out.status.code(), Some(2), "flags={extra:?}");
        let stdout = String::from_utf8_lossy(&out.stdout);
        if extra == ["--json"] {
            let json: serde_json::Value = serde_json::from_str(&stdout).unwrap();
            assert_eq!(json["state"], "unreachable");
            assert_eq!(json["exit_code"], 2);
        } else if extra == ["--markdown"] {
            assert!(stdout.contains("| State | unreachable |"), "{stdout}");
        }
    }

    // 2. Healthy (exit 0) and status --markdown.
    let tel = FakeTelemetry::nominal();
    let (paths, handle) = start_test_daemon_with_policy(
        &tmp,
        tel.clone(),
        fast_test_policy(2),
        Duration::from_millis(25),
    );
    wait_for_status(&handle, &paths, |_| true);

    let health_ok = isolated_floodgate_cmd(tmp.path())
        .env("XDG_CONFIG_HOME", &empty_cfg)
        .args([
            "--socket",
            paths.socket_path.to_str().unwrap(),
            "--status-file",
            paths.status_file.to_str().unwrap(),
            "health",
            "--json",
        ])
        .output()
        .expect("run health on healthy daemon");
    assert_eq!(
        health_ok.status.code(),
        Some(0),
        "stdout={}\nstderr={}",
        String::from_utf8_lossy(&health_ok.stdout),
        String::from_utf8_lossy(&health_ok.stderr)
    );
    let ok_json: serde_json::Value = serde_json::from_slice(&health_ok.stdout).unwrap();
    assert_eq!(ok_json["state"], "healthy");

    let status_md = isolated_floodgate_cmd(tmp.path())
        .env("XDG_CONFIG_HOME", &empty_cfg)
        .args([
            "--socket",
            paths.socket_path.to_str().unwrap(),
            "--status-file",
            paths.status_file.to_str().unwrap(),
            "status",
            "--markdown",
        ])
        .output()
        .expect("run status --markdown");
    assert!(status_md.status.success());
    let md_text = String::from_utf8_lossy(&status_md.stdout);
    assert!(md_text.contains("| Metric | Value |"), "{md_text}");
    assert!(md_text.contains("| State | online |"), "{md_text}");

    // 3. Degraded (exit 1) under active critical memory pressure hold.
    tel.set_pressure(floodgate::core::MemoryPressure::Critical);
    wait_for_status(&handle, &paths, |s| s.heavy_slots.hold_reason.is_some());

    let health_deg = isolated_floodgate_cmd(tmp.path())
        .env("XDG_CONFIG_HOME", &empty_cfg)
        .args([
            "--socket",
            paths.socket_path.to_str().unwrap(),
            "--status-file",
            paths.status_file.to_str().unwrap(),
            "health",
            "--markdown",
        ])
        .output()
        .expect("run health on degraded daemon");
    assert_eq!(
        health_deg.status.code(),
        Some(1),
        "stdout={}",
        String::from_utf8_lossy(&health_deg.stdout)
    );
    let deg_md = String::from_utf8_lossy(&health_deg.stdout);
    assert!(deg_md.contains("| State | degraded |"), "{deg_md}");

    // 4. Stale (exit 2) when status.json has an old updated_at_ms despite live daemon PID.
    let mut stale_paths = paths.clone();
    stale_paths.status_file = tmp.path().join("stale-status.json");
    let mut snap: floodgate::protocol::StatusSnapshot =
        serde_json::from_slice(&fs::read(&paths.status_file).unwrap()).unwrap();
    snap.updated_at_ms = snap.updated_at_ms.saturating_sub(60_000);
    floodgate::daemon::write_status_atomic(&stale_paths.status_file, &snap).unwrap();

    assert!(
        matches!(read_status(&stale_paths), DaemonStatusRead::Stale { .. }),
        "expected DaemonStatusRead::Stale"
    );

    let health_stale = isolated_floodgate_cmd(tmp.path())
        .env("XDG_CONFIG_HOME", &empty_cfg)
        .args([
            "--socket",
            paths.socket_path.to_str().unwrap(),
            "--status-file",
            stale_paths.status_file.to_str().unwrap(),
            "health",
            "--json",
        ])
        .output()
        .expect("run health on stale status");
    assert_eq!(health_stale.status.code(), Some(2));
    let stale_json: serde_json::Value = serde_json::from_slice(&health_stale.stdout).unwrap();
    assert_eq!(stale_json["state"], "stale");
    assert_eq!(stale_json["reachable"], true);
    assert_eq!(stale_json["fresh"], false);

    handle.stop().unwrap();
}
