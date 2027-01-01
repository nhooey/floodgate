use floodgate::client::{DaemonStatusRead, read_status};
use floodgate::core::{
    HardwareTopology, HysteresisDurations, MemoryPressure, PolicyConfig, TelemetrySnapshot,
    ThermalState,
};
use floodgate::daemon::{DaemonConfig, DaemonHandle, spawn_daemon_with_idle_telemetry};
use floodgate::idle::{HumanIdleReading, MockIdleTelemetry, PowerSource};
use floodgate::maintenance::{
    DrainItemOutcome, DrainReport, MaintenanceConfig, MaintenanceStatus, queue_dir, read_stamp,
};
use floodgate::paths::GatePaths;
use floodgate::protocol::StatusSnapshot;
use floodgate::telemetry::TelemetrySource;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tempfile::TempDir;

const GIB: u64 = 1024 * 1024 * 1024;
const MAINT_BIN: &str = env!("CARGO_BIN_EXE_idle-maintenance");
const GATE_BIN: &str = env!("CARGO_BIN_EXE_floodgate");

struct NominalTelemetry;

impl TelemetrySource for NominalTelemetry {
    fn topology(&self) -> HardwareTopology {
        HardwareTopology {
            perf_cores: 8,
            efficiency_cores: 4,
            total_memory_bytes: 32 * GIB,
        }
    }

    fn sample(&self) -> TelemetrySnapshot {
        TelemetrySnapshot {
            timestamp_ms: 1_000,
            memory_pressure: MemoryPressure::Normal,
            thermal_state: ThermalState::Nominal,
            load_avg_1m: 1.0,
            raw_pressure_level: 1,
            memorystatus_level: Some(75),
            ..TelemetrySnapshot::default()
        }
    }

    fn count_active_build_processes(&self) -> usize {
        0
    }
}

fn fast_policy() -> PolicyConfig {
    let mut policy = PolicyConfig::default();
    policy.sampling.warmup = Duration::ZERO;
    policy.hysteresis.escalate_after = HysteresisDurations::ZERO;
    policy.hysteresis.relax_after = HysteresisDurations::ZERO;
    policy
}

fn fixtures_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/maintenance")
}

struct MaintenanceHarness {
    tmp: TempDir,
    state_dir: PathBuf,
    log_file: PathBuf,
    paths: GatePaths,
    config_path: PathBuf,
    idle_telemetry: Arc<MockIdleTelemetry>,
    daemon: DaemonHandle,
}

impl MaintenanceHarness {
    fn start(config_fixture: &str, log_name: &str) -> Self {
        let tmp = TempDir::new().unwrap();
        let state_dir = tmp.path().join("state");
        let log_file = tmp.path().join(log_name);
        let paths = GatePaths {
            socket_path: tmp.path().join("daemon.sock"),
            status_file: tmp.path().join("status.json"),
            jobserver_fifo: tmp.path().join("jobserver.fifo"),
        };
        let idle_telemetry = Arc::new(MockIdleTelemetry::idle(15 * 60 * 1_000, PowerSource::Ac));
        let daemon = spawn_daemon_with_idle_telemetry(
            DaemonConfig {
                paths: paths.clone(),
                policy: fast_policy(),
                tick_interval: Duration::from_millis(25),
                leak_grace: Duration::from_millis(120),
            },
            Arc::new(NominalTelemetry),
            idle_telemetry.clone(),
        )
        .expect("start test daemon");

        Self {
            tmp,
            state_dir,
            log_file,
            paths,
            config_path: fixtures_dir().join(config_fixture),
            idle_telemetry,
            daemon,
        }
    }

    fn drain_cmd(&self) -> Command {
        let mut cmd = Command::new(MAINT_BIN);
        for var in [
            "FLOODGATE_ACTIVE",
            "FLOODGATE_SLOT_ID",
            "FLOODGATE_ROLE",
            "FLOODGATE_TASK_EPOCH",
        ] {
            cmd.env_remove(var);
        }
        cmd.args([
            "--config",
            self.config_path.to_str().unwrap(),
            "--state-dir",
            self.state_dir.to_str().unwrap(),
            "--socket",
            self.paths.socket_path.to_str().unwrap(),
            "--floodgate-bin",
            GATE_BIN,
            "drain",
            "--json",
        ])
        .env("MAINTENANCE_TEST_LOG", &self.log_file);
        cmd
    }

    fn wait_for_status(&self, pred: impl Fn(&StatusSnapshot) -> bool) -> StatusSnapshot {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let seen_seq = self.daemon.status_seq();
            if let DaemonStatusRead::Online(s) = read_status(&self.paths) {
                if pred(&s) {
                    return *s;
                }
            }
            let remaining = deadline
                .checked_duration_since(Instant::now())
                .expect("timed out waiting for daemon status");
            assert!(
                self.daemon
                    .wait_for_status_update(seen_seq, remaining)
                    .is_some(),
                "timed out waiting for daemon status"
            );
        }
    }

    fn stop(self) {
        self.daemon.stop().unwrap();
    }
}

fn isolated_maintenance_cmd(xdg_config_home: &Path) -> Command {
    let mut cmd = Command::new(MAINT_BIN);
    for (key, _) in std::env::vars() {
        if key.starts_with("IDLE_MAINTENANCE__") {
            cmd.env_remove(key);
        }
    }
    cmd.env("XDG_CONFIG_HOME", xdg_config_home);
    cmd
}

#[test]
fn cli_config_print_default_show_provenance_and_check() {
    let tmp = TempDir::new().unwrap();
    let empty_xdg = tmp.path().join("empty-xdg");
    fs::create_dir_all(&empty_xdg).unwrap();
    let fixtures = fixtures_dir();

    // 1. Both `config show --defaults` and legacy `config print-default` emit tracked
    //    config/idle-maintenance.default.yaml byte-for-byte.
    for args in [
        vec!["config", "show", "--defaults"],
        vec!["config", "print-default"],
    ] {
        let default_out = isolated_maintenance_cmd(&empty_xdg)
            .args(&args)
            .output()
            .expect("run defaults output command");
        assert!(
            default_out.status.success(),
            "{args:?} failed: {}",
            String::from_utf8_lossy(&default_out.stderr)
        );
        let default_yaml = String::from_utf8(default_out.stdout).unwrap();
        assert_eq!(
            default_yaml,
            include_str!("../config/idle-maintenance.default.yaml")
        );
        let parsed_default =
            MaintenanceConfig::from_yaml_str(&default_yaml).expect("default YAML should parse");
        assert_eq!(parsed_default, MaintenanceConfig::default());
    }

    // 2. config check and config show succeed with no user file and annotate `# defaults`.
    let no_user_check = isolated_maintenance_cmd(&empty_xdg)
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

    let no_user_show = isolated_maintenance_cmd(&empty_xdg)
        .args(["config", "show"])
        .output()
        .expect("run config show with no user file");
    assert!(
        no_user_show.status.success(),
        "config show without user file failed: {}",
        String::from_utf8_lossy(&no_user_show.stderr)
    );
    let shown_default = String::from_utf8(no_user_show.stdout).unwrap();
    assert!(
        shown_default.contains("# defaults"),
        "expected defaults provenance annotations:\n{shown_default}"
    );
    assert_eq!(
        MaintenanceConfig::from_yaml_str(&shown_default).expect("shown defaults should parse"),
        MaintenanceConfig::default()
    );

    // 3. config check rejects invalid configs and accepts valid ones.
    let invalid_path = fixtures.join("invalid-unknown-field.yaml");
    let invalid_check = isolated_maintenance_cmd(&empty_xdg)
        .args([
            "config",
            "check",
            "--config",
            invalid_path.to_str().unwrap(),
        ])
        .output()
        .expect("run config check on invalid file");
    assert!(!invalid_check.status.success());

    // 4. config show merges sparse file, IDLE_MAINTENANCE__* env, and CLI overrides with provenance.
    let sparse_path = fixtures.join("sparse-override.yaml");
    let custom_socket = tmp.path().join("custom.sock");
    let custom_status = tmp.path().join("custom-status.json");
    let custom_state = tmp.path().join("custom-state");
    let show_out = isolated_maintenance_cmd(&empty_xdg)
        .args([
            "--config",
            sparse_path.to_str().unwrap(),
            "--state-dir",
            custom_state.to_str().unwrap(),
            "--socket",
            custom_socket.to_str().unwrap(),
            "--status-file",
            custom_status.to_str().unwrap(),
            "--floodgate-bin",
            "/usr/local/bin/floodgate",
            "config",
            "show",
        ])
        .env("IDLE_MAINTENANCE__GATE__MIN_HUMAN_IDLE", "15m")
        .env("IDLE_MAINTENANCE__GATE__NO_TASKPOLICY", "true")
        .output()
        .expect("run layered config show");
    assert!(
        show_out.status.success(),
        "layered config show failed: {}",
        String::from_utf8_lossy(&show_out.stderr)
    );
    let shown_layered = String::from_utf8(show_out.stdout).unwrap();
    assert!(
        shown_layered.contains("# defaults"),
        "expected defaults provenance:\n{shown_layered}"
    );
    assert!(
        shown_layered.contains("# user:"),
        "expected user provenance:\n{shown_layered}"
    );
    assert!(
        shown_layered.contains("# env: IDLE_MAINTENANCE__GATE__MIN_HUMAN_IDLE"),
        "expected env provenance:\n{shown_layered}"
    );
    assert!(
        shown_layered.contains("# env: IDLE_MAINTENANCE__GATE__NO_TASKPOLICY"),
        "expected env provenance:\n{shown_layered}"
    );
    assert!(
        shown_layered.contains("# cli: --set"),
        "expected cli override provenance:\n{shown_layered}"
    );
    let parsed_layered =
        MaintenanceConfig::from_yaml_str(&shown_layered).expect("layered shown YAML should parse");
    assert_eq!(parsed_layered.state_dir, Some(custom_state));
    assert_eq!(parsed_layered.disk_check_path, PathBuf::from("/var"));
    assert_eq!(parsed_layered.low_disk_threshold_gib, Some(42.5));
    assert_eq!(
        parsed_layered.gate.floodgate_bin,
        "/usr/local/bin/floodgate"
    );
    assert_eq!(parsed_layered.gate.socket, Some(custom_socket));
    assert_eq!(parsed_layered.gate.status_file, Some(custom_status));
    assert_eq!(
        parsed_layered.gate.min_human_idle,
        Duration::from_secs(15 * 60)
    );
    assert!(parsed_layered.gate.require_ac);
    assert!(parsed_layered.gate.headless_is_idle);
    assert!(parsed_layered.gate.no_taskpolicy);

    // 5. config show without --config discovers $XDG_CONFIG_HOME/idle-maintenance/config.yaml.
    let xdg_dir = tmp.path().join("xdg");
    let xdg_app_dir = xdg_dir.join("idle-maintenance");
    fs::create_dir_all(&xdg_app_dir).unwrap();
    fs::copy(&sparse_path, xdg_app_dir.join("config.yaml")).unwrap();
    let xdg_show = isolated_maintenance_cmd(&xdg_dir)
        .args(["config", "show"])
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
    let parsed_xdg = MaintenanceConfig::from_yaml_str(&xdg_yaml).expect("XDG YAML should parse");
    assert_eq!(parsed_xdg.disk_check_path, PathBuf::from("/var"));
    assert_eq!(parsed_xdg.low_disk_threshold_gib, Some(42.5));
    assert_eq!(parsed_xdg.gate.min_human_idle, Duration::from_secs(20 * 60));
    assert!(parsed_xdg.gate.require_ac);

    // 6. config show with recurring tasks preserves task entries with provenance and round-trips.
    let valid_ir_path = fixtures.join("valid-ir.yaml");
    let tasks_show = isolated_maintenance_cmd(&empty_xdg)
        .args([
            "--config",
            valid_ir_path.to_str().unwrap(),
            "config",
            "show",
        ])
        .output()
        .expect("run config show with recurring tasks");
    assert!(
        tasks_show.status.success(),
        "config show with tasks failed: {}",
        String::from_utf8_lossy(&tasks_show.stderr)
    );
    let tasks_yaml = String::from_utf8(tasks_show.stdout).unwrap();
    assert!(
        tasks_yaml.contains("tasks:  # user:"),
        "expected user provenance on tasks:\n{tasks_yaml}"
    );
    let parsed_tasks = MaintenanceConfig::from_yaml_str(&tasks_yaml)
        .expect("shown YAML with recurring tasks should round-trip");
    assert_eq!(
        parsed_tasks,
        MaintenanceConfig::load_file(&valid_ir_path).expect("valid-ir.yaml should load")
    );
}

#[test]
fn cli_status_json_enqueue_and_dry_run_on_fixtures() {
    let tmp = TempDir::new().unwrap();
    let state_dir = tmp.path().join("state");
    let config_path = fixtures_dir().join("valid-ir.yaml");

    // 1. config check passes on valid fixture.
    let check_out = Command::new(MAINT_BIN)
        .args(["config", "check", "--config", config_path.to_str().unwrap()])
        .output()
        .expect("run config check");
    assert!(
        check_out.status.success(),
        "config check failed: {}",
        String::from_utf8_lossy(&check_out.stderr)
    );

    // 2. enqueue a dynamic ticket at priority 15.
    let enq_out = Command::new(MAINT_BIN)
        .args([
            "--config",
            config_path.to_str().unwrap(),
            "--state-dir",
            state_dir.to_str().unwrap(),
            "enqueue",
            "--id",
            "extra-ticket",
            "--priority",
            "15",
            "--",
            "/bin/sh",
            "-c",
            "echo extra",
        ])
        .output()
        .expect("run enqueue");
    assert!(
        enq_out.status.success(),
        "enqueue failed: {}",
        String::from_utf8_lossy(&enq_out.stderr)
    );
    let ticket_path = PathBuf::from(String::from_utf8_lossy(&enq_out.stdout).trim());
    assert!(ticket_path.exists());

    // 3. status --json returns deterministic sorted tasks + queued ticket.
    let status_out = Command::new(MAINT_BIN)
        .args([
            "--config",
            config_path.to_str().unwrap(),
            "--state-dir",
            state_dir.to_str().unwrap(),
            "status",
            "--json",
        ])
        .output()
        .expect("run status --json");
    assert!(status_out.status.success());
    let status: MaintenanceStatus =
        serde_json::from_slice(&status_out.stdout).expect("valid status JSON");
    let task_ids: Vec<&str> = status.tasks.iter().map(|t| t.id.as_str()).collect();
    assert_eq!(task_ids, vec!["alpha", "beta", "gamma"]);
    assert_eq!(status.tickets.len(), 1);
    assert_eq!(status.tickets[0].id, "extra-ticket");

    // 4. drain --dry-run --json orders tasks and tickets by priority without side effects.
    let dry_out = Command::new(MAINT_BIN)
        .args([
            "--config",
            config_path.to_str().unwrap(),
            "--state-dir",
            state_dir.to_str().unwrap(),
            "drain",
            "--dry-run",
            "--json",
        ])
        .output()
        .expect("run drain --dry-run --json");
    assert!(dry_out.status.success());
    let report: DrainReport = serde_json::from_slice(&dry_out.stdout).expect("valid drain JSON");
    assert!(report.dry_run);
    assert!(!report.halted_busy);
    let order: Vec<&str> = report.results.iter().map(|r| r.id.as_str()).collect();
    assert_eq!(order, vec!["alpha", "extra-ticket", "beta", "gamma"]);
    assert!(
        report
            .results
            .iter()
            .all(|r| r.outcome == DrainItemOutcome::DryRun)
    );
    assert!(read_stamp(&state_dir, "alpha").is_none());
    assert!(ticket_path.exists());
}

#[test]
fn cli_drain_runs_in_priority_order_records_stamps_and_consumes_tickets() {
    let harness = MaintenanceHarness::start("drain-tasks.yaml", "run.log");

    // Enqueue a priority-15 ticket that appends to $MAINTENANCE_TEST_LOG.
    let enq = Command::new(MAINT_BIN)
        .args([
            "--config",
            harness.config_path.to_str().unwrap(),
            "--state-dir",
            harness.state_dir.to_str().unwrap(),
            "enqueue",
            "--id",
            "queued-mid",
            "--priority",
            "15",
            "--",
            "/bin/sh",
            "-c",
            "echo queued-mid >> \"$MAINTENANCE_TEST_LOG\"",
        ])
        .output()
        .expect("enqueue ticket");
    assert!(enq.status.success());

    // First drain runs step-one (10), queued-mid (15), step-two (20), step-three (30).
    let drain_out = harness.drain_cmd().output().expect("run drain");
    assert!(
        drain_out.status.success(),
        "drain failed: {}",
        String::from_utf8_lossy(&drain_out.stderr)
    );
    let report: DrainReport = serde_json::from_slice(&drain_out.stdout).expect("valid drain JSON");
    assert!(!report.halted_busy);
    assert_eq!(report.results.len(), 4);
    assert!(
        report
            .results
            .iter()
            .all(|r| r.outcome == DrainItemOutcome::Succeeded)
    );

    let log_lines: Vec<String> = fs::read_to_string(&harness.log_file)
        .unwrap()
        .lines()
        .map(ToString::to_string)
        .collect();
    assert_eq!(
        log_lines,
        vec!["step-one", "queued-mid", "step-two", "step-three"]
    );
    assert!(read_stamp(&harness.state_dir, "step-one").is_some());
    assert!(read_stamp(&harness.state_dir, "step-two").is_some());
    assert!(read_stamp(&harness.state_dir, "step-three").is_some());
    assert_eq!(
        fs::read_dir(queue_dir(&harness.state_dir)).unwrap().count(),
        0
    );

    // Second drain immediately after: all recurring tasks are within cooldown -> nothing due.
    let second_out = harness.drain_cmd().output().expect("run second drain");
    assert!(second_out.status.success());
    let second_report: DrainReport =
        serde_json::from_slice(&second_out.stdout).expect("valid second drain JSON");
    assert!(second_report.results.is_empty());

    harness.stop();
}

#[test]
fn cli_drain_halts_mid_pass_when_human_returns_between_tasks() {
    let harness = MaintenanceHarness::start("mid-drain-busy.yaml", "busy.log");
    let marker_file = harness.tmp.path().join("step1.started");
    let proceed_file = harness.tmp.path().join("step1.proceed");

    let child = harness
        .drain_cmd()
        .env("MAINTENANCE_STEP1_MARKER", &marker_file)
        .env("MAINTENANCE_PROCEED_FILE", &proceed_file)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn drain");

    // Wait until first-step has acquired the idle gate lease from the daemon.
    harness.wait_for_status(|s| s.idle.active_lease.is_some());

    // Human returns before second-step starts!
    harness
        .idle_telemetry
        .set_human_idle(HumanIdleReading::Idle { duration_ms: 0 });
    fs::write(&proceed_file, "go\n").unwrap();

    let output = child.wait_with_output().expect("wait for drain");
    assert!(
        output.status.success(),
        "drain failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report: DrainReport = serde_json::from_slice(&output.stdout).expect("valid drain JSON");
    assert!(report.halted_busy);
    assert_eq!(report.results.len(), 2);
    assert_eq!(report.results[0].id, "first-step");
    assert_eq!(report.results[0].outcome, DrainItemOutcome::Succeeded);
    assert_eq!(report.results[1].id, "second-step");
    assert_eq!(report.results[1].outcome, DrainItemOutcome::SkippedBusy);

    assert_eq!(
        fs::read_to_string(&harness.log_file).unwrap().trim(),
        "first-step"
    );
    assert!(read_stamp(&harness.state_dir, "first-step").is_some());
    assert!(read_stamp(&harness.state_dir, "second-step").is_none());

    harness.stop();
}

#[test]
fn outer_floodgate_idle_invokes_idle_maintenance_drain_inside_gate() {
    let harness = MaintenanceHarness::start("drain-tasks.yaml", "outer.log");

    let mut out_cmd = Command::new(GATE_BIN);
    for var in [
        "FLOODGATE_ACTIVE",
        "FLOODGATE_SLOT_ID",
        "FLOODGATE_ROLE",
        "FLOODGATE_TASK_EPOCH",
    ] {
        out_cmd.env_remove(var);
    }
    let out = out_cmd
        .args([
            "--socket",
            harness.paths.socket_path.to_str().unwrap(),
            "--status-file",
            harness.paths.status_file.to_str().unwrap(),
            "run",
            "--class",
            "idle",
            "--try",
            "--skip-exit-zero",
            "--min-human-idle",
            "10m",
            "--require-ac",
            "--no-taskpolicy",
            "--",
            MAINT_BIN,
            "--config",
            harness.config_path.to_str().unwrap(),
            "--state-dir",
            harness.state_dir.to_str().unwrap(),
            "--socket",
            harness.paths.socket_path.to_str().unwrap(),
            "--status-file",
            harness.paths.status_file.to_str().unwrap(),
            "drain",
            "--inside-gate",
            "--json",
        ])
        .env("MAINTENANCE_TEST_LOG", &harness.log_file)
        .output()
        .expect("run outer floodgate -> idle-maintenance drain --inside-gate");
    assert!(
        out.status.success(),
        "outer idle drain failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let report: DrainReport = serde_json::from_slice(&out.stdout).expect("valid drain JSON");
    assert!(!report.halted_busy);
    assert_eq!(report.results.len(), 3);
    assert!(
        report
            .results
            .iter()
            .all(|r| r.outcome == DrainItemOutcome::Succeeded)
    );
    let lines: Vec<String> = fs::read_to_string(&harness.log_file)
        .unwrap()
        .lines()
        .map(ToString::to_string)
        .collect();
    assert_eq!(lines, vec!["step-one", "step-two", "step-three"]);

    harness.stop();
}
