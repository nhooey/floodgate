use crate::support::{
    FakeTelemetry, TestClient, fast_test_policy, isolated_floodgate_cmd, isolated_program_cmd,
    start_test_daemon, start_test_daemon_with_policy, wait_for_status,
};
use floodgate::config::Config;
use floodgate::core::{
    DEFAULT_NIX_STORE_PREFIX, PriorityClass, ShimClassifyContext, ShimDecision,
    classify_shim_invocation, is_nixbase32_store_path,
};
use floodgate::protocol::ServerMessage;
use floodgate::shim::probe_fs_path;
use rstest::rstest;
use std::ffi::OsString;
use std::fs;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;
use tempfile::TempDir;

#[test]
fn shim_fast_path_passthrough_skips_daemon_and_preserves_argv0() {
    let tmp = TempDir::new().unwrap();
    let shim_dir = tmp.path().join("shims");
    let real_dir = tmp.path().join("real");
    fs::create_dir_all(&shim_dir).unwrap();
    fs::create_dir_all(&real_dir).unwrap();

    let bin = env!("CARGO_BIN_EXE_floodgate");
    let shim_link = shim_dir.join("faketool");
    symlink(bin, &shim_link).unwrap();

    let real_tool = real_dir.join("faketool");
    fs::write(&real_tool, include_str!("../fixtures/shims/faketool.sh")).unwrap();
    fs::set_permissions(&real_tool, fs::Permissions::from_mode(0o755)).unwrap();

    let cfg_path = tmp.path().join("config.yaml");
    fs::write(
        &cfg_path,
        include_str!("../fixtures/config/shims-passthrough.yaml"),
    )
    .unwrap();

    let path_env = std::env::join_paths([&shim_dir, &real_dir]).unwrap();

    // 1. FLOODGATE_ACTIVE=1 bypasses config & daemon immediately.
    let active_out = isolated_program_cmd(&shim_link, tmp.path())
        .env("PATH", &path_env)
        .env("FLOODGATE_ACTIVE", "1")
        .args(["build", "--release"])
        .output()
        .expect("run shim with FLOODGATE_ACTIVE=1");
    assert!(active_out.status.success());
    assert!(
        active_out.stderr.is_empty(),
        "expected zero daemon warnings, got: {}",
        String::from_utf8_lossy(&active_out.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&active_out.stdout),
        format!(
            "argv0={} active=1 args=build --release",
            real_tool.display()
        )
    );

    // 2. FLOODGATE_DISABLE=1 bypasses config & daemon immediately.
    let disabled_out = isolated_program_cmd(&shim_link, tmp.path())
        .env("PATH", &path_env)
        .env("FLOODGATE_DISABLE", "1")
        .args(["build"])
        .output()
        .expect("run shim with FLOODGATE_DISABLE=1");
    assert!(disabled_out.status.success());
    assert!(disabled_out.stderr.is_empty());
    assert_eq!(
        String::from_utf8_lossy(&disabled_out.stdout),
        format!("argv0={} active=unset args=build", real_tool.display())
    );

    // 3. Non-matching subcommand passes through with zero daemon IPC (no daemon running).
    let non_heavy_out = isolated_floodgate_cmd(tmp.path())
        .env("PATH", &path_env)
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "shim",
            "faketool",
            "--",
            "--version",
        ])
        .output()
        .expect("run non-heavy shim subcommand");
    assert!(non_heavy_out.status.success());
    assert!(
        non_heavy_out.stderr.is_empty(),
        "expected zero daemon IPC warnings, got: {}",
        String::from_utf8_lossy(&non_heavy_out.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&non_heavy_out.stdout),
        format!("argv0={} active=unset args=--version", real_tool.display())
    );

    // 4. Loop-safe PATH resolution returns exit 127 when only shims are in PATH.
    let loop_only_path = std::env::join_paths([&shim_dir]).unwrap();
    let loop_out = isolated_program_cmd(&shim_link, tmp.path())
        .env("PATH", &loop_only_path)
        .env("FLOODGATE_ACTIVE", "1")
        .args(["--version"])
        .output()
        .expect("run shim with loop-only PATH");
    assert_eq!(loop_out.status.code(), Some(127));
    assert!(String::from_utf8_lossy(&loop_out.stderr).contains("could not locate real executable"));
}

#[test]
fn shim_gated_execution_acquires_slot_expands_slots_and_injects_jobserver() {
    let tmp = TempDir::new().unwrap();
    let tel = FakeTelemetry::nominal();
    let (paths, handle) = start_test_daemon(&tmp, tel, 1);

    let shim_dir = tmp.path().join("shims");
    let real_dir = tmp.path().join("real");
    fs::create_dir_all(&shim_dir).unwrap();
    fs::create_dir_all(&real_dir).unwrap();

    let bin = env!("CARGO_BIN_EXE_floodgate");
    let cargo_shim = shim_dir.join("fakecargo");
    symlink(bin, &cargo_shim).unwrap();

    let real_cargo = real_dir.join("fakecargo");
    fs::write(&real_cargo, include_str!("../fixtures/shims/fakecargo.sh")).unwrap();
    fs::set_permissions(&real_cargo, fs::Permissions::from_mode(0o755)).unwrap();

    let real_nix = real_dir.join("fakenix");
    fs::write(&real_nix, include_str!("../fixtures/shims/fakenix.sh")).unwrap();
    fs::set_permissions(&real_nix, fs::Permissions::from_mode(0o755)).unwrap();

    let cfg_path = tmp.path().join("config.yaml");
    let cfg_yaml = include_str!("../fixtures/config/shims-gated.yaml")
        .replace("__SHIM_DIR__", &shim_dir.display().to_string());
    fs::write(&cfg_path, cfg_yaml).unwrap();

    let path_env = std::env::join_paths([&shim_dir, &real_dir]).unwrap();

    // 1. Explicit `floodgate shim fakecargo -- +nightly test` gates via daemon,
    // expands ${SLOTS}, unsets CARGO_BUILD_JOBS, injects MAKEFLAGS, and appends args.
    let cargo_out = isolated_floodgate_cmd(tmp.path())
        .env("PATH", &path_env)
        .env_remove("MAKEFLAGS")
        .env_remove("CARGO_MAKEFLAGS")
        .env("CARGO_BUILD_JOBS", "99")
        .env("FLOODGATE_NO_TASKPOLICY", "1")
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "--socket",
            paths.socket_path.to_str().unwrap(),
            "--status-file",
            paths.status_file.to_str().unwrap(),
            "--jobserver-fifo",
            paths.jobserver_fifo.to_str().unwrap(),
            "shim",
            "fakecargo",
            "--",
            "+nightly",
            "test",
        ])
        .output()
        .expect("run gated fakecargo shim");
    assert!(
        cargo_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&cargo_out.stderr)
    );
    let stdout = String::from_utf8_lossy(&cargo_out.stdout);
    // FakeTelemetry::nominal() has 8 P-cores + 4 E-cores - 2 reserve = 10 jobserver target tokens.
    assert!(stdout.contains("role=primary"), "stdout: {stdout}");
    assert!(stdout.contains("active=1"), "stdout: {stdout}");
    assert!(stdout.contains("threads=10"), "stdout: {stdout}");
    assert!(stdout.contains("jobs=unset"), "stdout: {stdout}");
    assert!(
        stdout.contains(&format!(
            "makeflags=--jobserver-auth=fifo:{}/slot-",
            tmp.path().display()
        )),
        "expected per-slot FIFO in MAKEFLAGS, stdout: {stdout}"
    );
    assert!(
        stdout.contains("args=+nightly test --extra=10"),
        "stdout: {stdout}"
    );

    // 2. Flag-skipping multi-word match (`--option k v flake check`) with inject_jobserver: false.
    let nix_out = isolated_floodgate_cmd(tmp.path())
        .env("PATH", &path_env)
        .env_remove("MAKEFLAGS")
        .env_remove("CARGO_MAKEFLAGS")
        .env("FLOODGATE_NO_TASKPOLICY", "1")
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "--socket",
            paths.socket_path.to_str().unwrap(),
            "--status-file",
            paths.status_file.to_str().unwrap(),
            "--jobserver-fifo",
            paths.jobserver_fifo.to_str().unwrap(),
            "shim",
            "fakenix",
            "--",
            "--option",
            "warn-dirty",
            "false",
            "flake",
            "check",
        ])
        .output()
        .expect("run gated fakenix shim");
    assert!(
        nix_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&nix_out.stderr)
    );
    let nix_stdout = String::from_utf8_lossy(&nix_out.stdout);
    assert_eq!(
        nix_stdout,
        "role=primary nixcfg=max-jobs = 2 makeflags=unset args=--option warn-dirty false flake check"
    );

    // 3. Multi-call symlink dispatch (`fakecargo build`) discovers config via XDG_CONFIG_HOME
    // and gates via daemon paths from FLOODGATE_* env vars.
    let xdg_cfg_dir = tmp.path().join("xdg/floodgate");
    fs::create_dir_all(&xdg_cfg_dir).unwrap();
    fs::copy(&cfg_path, xdg_cfg_dir.join("config.yaml")).unwrap();

    let symlink_out = isolated_program_cmd(&cargo_shim, tmp.path())
        .env("PATH", &path_env)
        .env("XDG_CONFIG_HOME", tmp.path().join("xdg"))
        .env("FLOODGATE_SOCKET", &paths.socket_path)
        .env("FLOODGATE_STATUS_FILE", &paths.status_file)
        .env("FLOODGATE_JOBSERVER_FIFO", &paths.jobserver_fifo)
        .env("FLOODGATE_NO_TASKPOLICY", "1")
        .env_remove("MAKEFLAGS")
        .env_remove("CARGO_MAKEFLAGS")
        .args(["build"])
        .output()
        .expect("run gated fakecargo via symlink");
    assert!(
        symlink_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&symlink_out.stderr)
    );
    let symlink_stdout = String::from_utf8_lossy(&symlink_out.stdout);
    assert!(
        symlink_stdout.contains("role=primary"),
        "stdout: {symlink_stdout}"
    );
    assert!(
        symlink_stdout.contains("threads=10"),
        "stdout: {symlink_stdout}"
    );
    assert!(
        symlink_stdout.contains("args=build --extra=10"),
        "stdout: {symlink_stdout}"
    );

    handle.stop().unwrap();
}

#[test]
fn nix_shim_exempts_lightweight_commands_and_demotes_direnv_builds_to_bulk() {
    let tmp = TempDir::new().unwrap();
    let tel = FakeTelemetry::nominal();
    let (paths, handle) = start_test_daemon(&tmp, tel, 1);

    let shim_dir = tmp.path().join("shims");
    let real_dir = tmp.path().join("real");
    fs::create_dir_all(&shim_dir).unwrap();
    fs::create_dir_all(&real_dir).unwrap();

    let bin = env!("CARGO_BIN_EXE_floodgate");
    let nix_shim = shim_dir.join("nix");
    symlink(bin, &nix_shim).unwrap();

    let real_nix = real_dir.join("nix");
    fs::write(&real_nix, include_str!("../fixtures/shims/faketool.sh")).unwrap();
    fs::set_permissions(&real_nix, fs::Permissions::from_mode(0o755)).unwrap();

    let cfg_path = tmp.path().join("config.yaml");
    let cfg_yaml = include_str!("../fixtures/config/shims-nix-lightweight.yaml")
        .replace("__SHIM_DIR__", &shim_dir.display().to_string());
    fs::write(&cfg_path, cfg_yaml).unwrap();

    let path_env = std::env::join_paths([&shim_dir, &real_dir]).unwrap();

    // Hold the single heavy slot with a long-running primary build.
    let mut primary = TestClient::connect_and_acquire(&paths.socket_path, "wedged-devenv-build");
    assert!(matches!(primary.next_msg(), ServerMessage::Granted { .. }));

    // 1. Lightweight Nix commands and exec wrappers pass through immediately without waiting!
    for lightweight in [
        &["develop", "--command", "bb", "check"][..],
        &["develop", ".#analysis", "-c", "git", "perf", "push"],
        &["shell", "nixpkgs#jq", "-c", "jq", "."],
        &[
            "--extra-experimental-features",
            "nix-command flakes",
            "run",
            "github:org/repo",
            "--",
            "verify",
            "--json",
        ],
        &["eval", ".#packages.aarch64-darwin.default.name"],
        &["fmt"],
        &["build", "--dry-run", ".#default"],
        &["flake", "check", "--dry-run"],
    ] {
        let out = isolated_floodgate_cmd(tmp.path())
            .env("PATH", &path_env)
            .args([
                "--config",
                cfg_path.to_str().unwrap(),
                "--socket",
                paths.socket_path.to_str().unwrap(),
                "--status-file",
                paths.status_file.to_str().unwrap(),
                "--jobserver-fifo",
                paths.jobserver_fifo.to_str().unwrap(),
                "shim",
                "nix",
                "--",
            ])
            .args(lightweight)
            .output()
            .expect("run lightweight nix shim");
        assert!(
            out.status.success(),
            "lightweight `nix {}` failed: {}",
            lightweight.join(" "),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            out.stderr.is_empty(),
            "expected zero queue waits for `nix {}`, got stderr: {}",
            lightweight.join(" "),
            String::from_utf8_lossy(&out.stderr)
        );
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            stdout.contains("active=unset"),
            "expected direct passthrough without FLOODGATE_ACTIVE, got: {stdout}"
        );
    }

    // 2. Bulk `.direnv` build queues as `batch` while an interactive PR check jumps to pos 1
    // and reports the active holder on stderr!
    let direnv_child = isolated_floodgate_cmd(tmp.path())
        .env("PATH", &path_env)
        .env("FLOODGATE_NO_TASKPOLICY", "1")
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "--socket",
            paths.socket_path.to_str().unwrap(),
            "--status-file",
            paths.status_file.to_str().unwrap(),
            "--jobserver-fifo",
            paths.jobserver_fifo.to_str().unwrap(),
            "shim",
            "nix",
            "--",
            "build",
            "--out-link",
            "/tmp/repo/.direnv/flake-profile-1",
            ".#devShells",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn direnv nix build");

    wait_for_status(&handle, &paths, |s| {
        s.heavy_slots.queue.len() == 1
            && s.heavy_slots.queue[0].priority_class == PriorityClass::Batch
    });

    let pr_check = isolated_floodgate_cmd(tmp.path())
        .env("PATH", &path_env)
        .env("FLOODGATE_CLASS", "interactive")
        .env("FLOODGATE_NO_TASKPOLICY", "1")
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "--socket",
            paths.socket_path.to_str().unwrap(),
            "--status-file",
            paths.status_file.to_str().unwrap(),
            "--jobserver-fifo",
            paths.jobserver_fifo.to_str().unwrap(),
            "shim",
            "nix",
            "--",
            "flake",
            "check",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn interactive flake check");

    // Interactive PR check jumps ahead of the queued `.direnv` Batch build!
    let snap = wait_for_status(&handle, &paths, |s| s.heavy_slots.queue.len() == 2);
    assert_eq!(
        snap.heavy_slots.queue[0].priority_class,
        PriorityClass::Interactive
    );
    assert!(snap.heavy_slots.queue[0].command.contains("flake check"));
    assert_eq!(
        snap.heavy_slots.queue[1].priority_class,
        PriorityClass::Batch
    );
    assert!(snap.heavy_slots.queue[1].command.contains(".direnv/"));

    // Release primary -> both finish, and stderr of interactive PR check named the active holder!
    drop(primary);
    let pr_out = pr_check.wait_with_output().expect("wait pr check");
    let direnv_out = direnv_child.wait_with_output().expect("wait direnv child");
    assert!(pr_out.status.success());
    assert!(direnv_out.status.success());

    let pr_stderr = String::from_utf8_lossy(&pr_out.stderr);
    assert!(
        pr_stderr.contains("class interactive")
            && pr_stderr.contains("held by: wedged-devenv-build"),
        "expected interactive class and active holder visibility in stderr, got: {pr_stderr}"
    );

    handle.stop().unwrap();
}

#[test]
fn shim_cargo_check_bypasses_saturated_heavy_slot_via_fast_lane_and_realized_store_path_passes_through()
 {
    let tmp = TempDir::new().unwrap();
    let tel = FakeTelemetry::nominal();
    let mut policy = fast_test_policy(1);
    policy.concurrency.fast_lane_max_slots = 2;
    let (paths, handle) =
        start_test_daemon_with_policy(&tmp, tel, policy, Duration::from_millis(25));

    let real_dir = tmp.path().join("real");
    fs::create_dir_all(&real_dir).unwrap();

    let real_cargo = real_dir.join("cargo");
    fs::write(&real_cargo, include_str!("../fixtures/shims/fakecargo.sh")).unwrap();
    fs::set_permissions(&real_cargo, fs::Permissions::from_mode(0o755)).unwrap();

    let real_nix = real_dir.join("nix");
    fs::write(&real_nix, include_str!("../fixtures/shims/faketool.sh")).unwrap();
    fs::set_permissions(&real_nix, fs::Permissions::from_mode(0o755)).unwrap();

    let path_env = std::env::join_paths([&real_dir]).unwrap();

    // Saturate the single heavy slot so any heavy-gated invocation would block indefinitely.
    let mut heavy = TestClient::connect_and_acquire(&paths.socket_path, "saturated-heavy-build");
    assert!(matches!(heavy.next_msg(), ServerMessage::Granted { .. }));

    // 1. `floodgate shim cargo -- +nightly -p app check` hits the bounded fast lane immediately!
    let check_out = isolated_floodgate_cmd(tmp.path())
        .env("PATH", &path_env)
        .env("FLOODGATE_NO_TASKPOLICY", "1")
        .args([
            "--socket",
            paths.socket_path.to_str().unwrap(),
            "--status-file",
            paths.status_file.to_str().unwrap(),
            "--jobserver-fifo",
            paths.jobserver_fifo.to_str().unwrap(),
            "shim",
            "cargo",
            "--",
            "+nightly",
            "-p",
            "app",
            "check",
        ])
        .output()
        .expect("run fast-lane cargo check shim");
    assert!(
        check_out.status.success(),
        "cargo check fast-lane shim failed: {}",
        String::from_utf8_lossy(&check_out.stderr)
    );
    let check_stdout = String::from_utf8_lossy(&check_out.stdout);
    assert!(
        check_stdout.contains("role=fast_lane"),
        "expected role=fast_lane bypass, got: {check_stdout}"
    );
    assert!(
        check_out.stderr.is_empty(),
        "fast-lane cargo check must not print queue wait notices, got: {}",
        String::from_utf8_lossy(&check_out.stderr)
    );

    // 2. End-to-end realized `/nix/store` GC-root symlink passthrough against the saturated daemon.
    if let Some(realized_store_entry) = find_realized_nix_store_entry() {
        let direnv_dir = tmp.path().join("repo/.direnv");
        fs::create_dir_all(&direnv_dir).unwrap();
        let gc_root = direnv_dir.join("flake-profile-1");
        symlink(&realized_store_entry, &gc_root).unwrap();
        let out_link = direnv_dir.join("flake-profile-out");

        let direnv_out = isolated_floodgate_cmd(tmp.path())
            .env("PATH", &path_env)
            .env("DIRENV_IN_ENVRC", "1")
            .args([
                "--socket",
                paths.socket_path.to_str().unwrap(),
                "--status-file",
                paths.status_file.to_str().unwrap(),
                "--jobserver-fifo",
                paths.jobserver_fifo.to_str().unwrap(),
                "shim",
                "nix",
                "--",
                "build",
                "--out-link",
                out_link.to_str().unwrap(),
                gc_root.to_str().unwrap(),
            ])
            .output()
            .expect("run realized store-path nix build shim");
        assert!(
            direnv_out.status.success(),
            "realized store-path passthrough failed: {}",
            String::from_utf8_lossy(&direnv_out.stderr)
        );
        assert!(
            direnv_out.stderr.is_empty(),
            "realized store-path passthrough must not wait on daemon, got stderr: {}",
            String::from_utf8_lossy(&direnv_out.stderr)
        );
        let direnv_stdout = String::from_utf8_lossy(&direnv_out.stdout);
        assert!(
            direnv_stdout.contains("active=unset"),
            "realized store-path must pass through without FLOODGATE_ACTIVE, got: {direnv_stdout}"
        );
    }

    drop(heavy);
    handle.stop().unwrap();
}

fn find_realized_nix_store_entry() -> Option<PathBuf> {
    let entries = fs::read_dir(DEFAULT_NIX_STORE_PREFIX).ok()?;
    for entry in entries.flatten().take(256) {
        let path = entry.path();
        if path
            .to_str()
            .is_some_and(|s| is_nixbase32_store_path(s) && !s.ends_with(".drv"))
            && path.exists()
        {
            return Some(path);
        }
    }
    None
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Expected {
    Passthrough,
    FastLane,
    Gate,
}

struct E5CorpusFixtures {
    _tmp: TempDir,
    store_prefix: PathBuf,
    repo_dir: PathBuf,
    realized_1: String,
    realized_2: String,
    drv: String,
    drv_out: String,
    gc_1: String,
    rel: String,
    drv_link: PathBuf,
    chain_8: String,
    chain_9: String,
    dangling: String,
    cycle: String,
    direnv_out_1: String,
    direnv_out_2: String,
    direnv_out_3: String,
}

impl E5CorpusFixtures {
    fn new() -> Self {
        let tmp = TempDir::new().unwrap();
        let store_prefix = tmp.path().join("nix/store");
        let repo_dir = tmp.path().join("repo");
        let direnv_dir = repo_dir.join(".direnv");
        fs::create_dir_all(&store_prefix).unwrap();
        fs::create_dir_all(&direnv_dir).unwrap();

        let realized_1 = store_prefix.join("0123456789abcdfghijklmnpqrsvwxyz-devshell-env");
        let realized_2 = store_prefix.join("1123456789abcdfghijklmnpqrsvwxyz-extra-tool");
        let drv_path = store_prefix.join("2123456789abcdfghijklmnpqrsvwxyz-devshell.drv");
        fs::create_dir_all(&realized_1).unwrap();
        fs::create_dir_all(&realized_2).unwrap();
        fs::write(&drv_path, b"Derive([])").unwrap();

        let drv_out = format!(
            "{}.drv^out",
            store_prefix
                .join("2123456789abcdfghijklmnpqrsvwxyz-devshell")
                .display()
        );

        let gc_root_1hop = direnv_dir.join("flake-profile-1");
        symlink(&realized_1, &gc_root_1hop).unwrap();

        let rel_link = direnv_dir.join("rel-profile");
        symlink(
            "../../nix/store/0123456789abcdfghijklmnpqrsvwxyz-devshell-env",
            &rel_link,
        )
        .unwrap();

        let drv_link = direnv_dir.join("drv-link");
        symlink(&drv_path, &drv_link).unwrap();

        let mut prev: PathBuf = realized_1.clone();
        for idx in (0..9).rev() {
            let link = tmp.path().join(format!("chain-{idx}"));
            symlink(&prev, &link).unwrap();
            prev = link;
        }
        let chain_8hop = tmp.path().join("chain-1");
        let chain_9hop = tmp.path().join("chain-0");

        let dangling = direnv_dir.join("dangling");
        symlink(
            store_prefix.join("3123456789abcdfghijklmnpqrsvwxyz-missing"),
            &dangling,
        )
        .unwrap();

        let cycle_a = tmp.path().join("cycle-a");
        let cycle_b = tmp.path().join("cycle-b");
        symlink(&cycle_b, &cycle_a).unwrap();
        symlink(&cycle_a, &cycle_b).unwrap();

        let s = |p: &Path| p.to_string_lossy().into_owned();
        Self {
            _tmp: tmp,
            store_prefix,
            repo_dir,
            realized_1: s(&realized_1),
            realized_2: s(&realized_2),
            drv: s(&drv_path),
            drv_out,
            gc_1: s(&gc_root_1hop),
            rel: s(&rel_link),
            drv_link,
            chain_8: s(&chain_8hop),
            chain_9: s(&chain_9hop),
            dangling: s(&dangling),
            cycle: s(&cycle_a),
            direnv_out_1: s(&direnv_dir.join("flake-profile-out-1")),
            direnv_out_2: s(&direnv_dir.join("flake-profile-out-2")),
            direnv_out_3: s(&direnv_dir.join("flake-profile-out-3")),
        }
    }

    fn expand_arg(&self, token: &str) -> OsString {
        let resolved = match token {
            "{realized_1}" => &self.realized_1,
            "{realized_2}" => &self.realized_2,
            "{drv}" => &self.drv,
            "{drv_out}" => &self.drv_out,
            "{gc_1}" => &self.gc_1,
            "{rel}" => &self.rel,
            "{chain_8}" => &self.chain_8,
            "{chain_9}" => &self.chain_9,
            "{dangling}" => &self.dangling,
            "{cycle}" => &self.cycle,
            "{direnv_out_1}" => &self.direnv_out_1,
            "{direnv_out_2}" => &self.direnv_out_2,
            "{direnv_out_3}" => &self.direnv_out_3,
            other => other,
        };
        OsString::from(resolved)
    }
}

#[rstest]
// --- 5 nix-direnv / realized store-path GC-root passthroughs ---
#[case::direnv_realized_out_link("nix", &["build", "--out-link", "{direnv_out_1}", "{realized_1}"], Expected::Passthrough, Some("build"), true, Some("realized-store-path"), PriorityClass::Normal)]
#[case::direnv_gc_root_1hop("nix", &["build", "{gc_1}"], Expected::Passthrough, Some("build"), true, Some("realized-store-path"), PriorityClass::Normal)]
#[case::direnv_gc_root_8hop("nix", &["build", "{chain_8}"], Expected::Passthrough, Some("build"), true, Some("realized-store-path"), PriorityClass::Normal)]
#[case::direnv_realized_relative_symlink("nix", &["build", "--no-link", "--print-out-paths", "{rel}"], Expected::Passthrough, Some("build"), true, Some("realized-store-path"), PriorityClass::Normal)]
#[case::direnv_realized_multi_target_with_option("nix", &["--option", "warn-dirty", "false", "build", "--out-link", "{direnv_out_2}", "{realized_1}", "{realized_2}"], Expected::Passthrough, Some("build"), true, Some("realized-store-path"), PriorityClass::Normal)]
// --- 9 lightweight nix passthroughs ---
#[case::nix_eval("nix", &["eval", ".#packages.aarch64-darwin.default.name"], Expected::Passthrough, Some("eval"), false, None, PriorityClass::Normal)]
#[case::nix_fmt("nix", &["fmt"], Expected::Passthrough, Some("fmt"), false, None, PriorityClass::Normal)]
#[case::nix_flake_metadata("nix", &["flake", "metadata"], Expected::Passthrough, Some("flake metadata"), false, None, PriorityClass::Normal)]
#[case::nix_flake_show_json("nix", &["flake", "show", "--json"], Expected::Passthrough, Some("flake show"), false, None, PriorityClass::Normal)]
#[case::nix_develop_command("nix", &["develop", ".#analysis", "--command", "cargo", "test"], Expected::Passthrough, Some("develop"), false, None, PriorityClass::Normal)]
#[case::nix_develop_short_c("nix", &["develop", ".#analysis", "-c", "git", "status"], Expected::Passthrough, Some("develop"), false, None, PriorityClass::Normal)]
#[case::nix_shell_short_c("nix", &["shell", "nixpkgs#jq", "-c", "jq", "."], Expected::Passthrough, Some("shell"), false, None, PriorityClass::Normal)]
#[case::nix_run_with_extra_experimental("nix", &["--extra-experimental-features", "nix-command flakes", "run", "nixpkgs#hello", "--", "--version"], Expected::Passthrough, Some("run"), false, None, PriorityClass::Normal)]
#[case::nix_build_dry_run("nix", &["build", "--dry-run", ".#default"], Expected::Passthrough, Some("build"), false, None, PriorityClass::Normal)]
// --- 2 nix fast-lane subcommands ---
#[case::nix_print_dev_env("nix", &["print-dev-env"], Expected::FastLane, Some("print-dev-env"), false, Some("fast-lane-subcommand:print-dev-env"), PriorityClass::Normal)]
#[case::nix_print_dev_env_direnv_profile("nix", &["--option", "warn-dirty", "false", "print-dev-env", "--profile", "{direnv_out_1}"], Expected::FastLane, Some("print-dev-env"), true, Some("fast-lane-subcommand:print-dev-env"), PriorityClass::Batch)]
// --- 5 cargo fast-lane + passthrough ---
#[case::cargo_nightly_pkg_check("cargo", &["+nightly", "-p", "foo", "check"], Expected::FastLane, Some("check"), false, None, PriorityClass::Normal)]
#[case::cargo_check_all_targets("cargo", &["check", "--all-targets"], Expected::FastLane, Some("check"), false, None, PriorityClass::Normal)]
#[case::cargo_manifest_target_dir_check("cargo", &["--manifest-path", "Cargo.toml", "--target-dir", "target/x", "check"], Expected::FastLane, Some("check"), false, None, PriorityClass::Normal)]
#[case::cargo_metadata("cargo", &["metadata", "--format-version", "1"], Expected::Passthrough, Some("metadata"), false, None, PriorityClass::Normal)]
#[case::cargo_version("cargo", &["--version"], Expected::Passthrough, None, false, None, PriorityClass::Normal)]
// --- 2 npm passthroughs ---
#[case::npm_version("npm", &["--version"], Expected::Passthrough, None, false, None, PriorityClass::Normal)]
#[case::npm_ls("npm", &["ls", "--depth=0"], Expected::Passthrough, Some("ls"), false, None, PriorityClass::Normal)]
// --- 2 pnpm passthroughs ---
#[case::pnpm_version("pnpm", &["--version"], Expected::Passthrough, None, false, None, PriorityClass::Normal)]
#[case::pnpm_outdated("pnpm", &["outdated"], Expected::Passthrough, Some("outdated"), false, None, PriorityClass::Normal)]
// --- 1 nix-build passthrough ---
#[case::nix_build_dry_run_legacy("nix-build", &["--dry-run", "default.nix"], Expected::Passthrough, Some("default.nix"), false, None, PriorityClass::Normal)]
// --- 2 make passthroughs ---
#[case::make_n("make", &["-n", "all"], Expected::Passthrough, Some("all"), false, None, PriorityClass::Normal)]
#[case::make_dry_run("make", &["--dry-run", "test"], Expected::Passthrough, Some("test"), false, None, PriorityClass::Normal)]
// --- 2 pytest passthroughs ---
#[case::pytest_collect_only("pytest", &["--collect-only", "tests/"], Expected::Passthrough, Some("tests/"), false, None, PriorityClass::Normal)]
#[case::pytest_version("pytest", &["--version"], Expected::Passthrough, None, false, None, PriorityClass::Normal)]
// --- 2 nix former false-passthroughs ---
#[case::nix_log_format_max_jobs_build("nix", &["--log-format", "bar", "--max-jobs", "4", "build", ".#pkg"], Expected::Gate, Some("build"), false, None, PriorityClass::Normal)]
#[case::nix_eval_store_build("nix", &["--eval-store", "auto", "build", ".#pkg"], Expected::Gate, Some("build"), false, None, PriorityClass::Normal)]
// --- 12 nix realized-passthrough rejection / edge cases ---
#[case::nix_build_drv("nix", &["build", "{drv}"], Expected::Gate, Some("build"), true, None, PriorityClass::Batch)]
#[case::nix_build_drv_out_selector("nix", &["build", "{drv_out}"], Expected::Gate, Some("build"), true, None, PriorityClass::Batch)]
#[case::nix_build_rebuild_flag("nix", &["build", "--rebuild", "{realized_1}"], Expected::Gate, Some("build"), true, None, PriorityClass::Batch)]
#[case::nix_build_expr_flag("nix", &["build", "--expr", "1", "{realized_1}"], Expected::Gate, Some("build"), false, None, PriorityClass::Normal)]
#[case::nix_build_short_e_flag("nix", &["build", "-e", "1", "{realized_1}"], Expected::Gate, Some("build"), false, None, PriorityClass::Normal)]
#[case::nix_build_short_f_flag("nix", &["build", "-f", "default.nix", "{realized_1}"], Expected::Gate, Some("build"), false, None, PriorityClass::Normal)]
#[case::nix_build_file_flag("nix", &["build", "--file", "default.nix", "{realized_1}"], Expected::Gate, Some("build"), false, None, PriorityClass::Normal)]
#[case::nix_build_arg_flag("nix", &["build", "--arg", "x", "1", "{realized_1}"], Expected::Gate, Some("build"), false, None, PriorityClass::Normal)]
#[case::nix_build_argstr_flag("nix", &["build", "--argstr", "x", "foo", "{realized_1}"], Expected::Gate, Some("build"), false, None, PriorityClass::Normal)]
#[case::nix_build_override_input_flag("nix", &["build", "--override-input", "nixpkgs", "/tmp", "{realized_1}"], Expected::Gate, Some("build"), false, None, PriorityClass::Normal)]
#[case::nix_build_dangling_symlink("nix", &["build", "{dangling}"], Expected::Gate, Some("build"), true, None, PriorityClass::Batch)]
#[case::nix_build_9hop_symlink("nix", &["build", "{chain_9}"], Expected::Gate, Some("build"), true, None, PriorityClass::Batch)]
// --- 5 nix heavy / cycle / empty / direnv / double-dash ---
#[case::nix_build_symlink_cycle("nix", &["build", "{cycle}"], Expected::Gate, Some("build"), true, None, PriorityClass::Batch)]
#[case::nix_build_empty("nix", &["build"], Expected::Gate, Some("build"), false, None, PriorityClass::Normal)]
#[case::nix_build_direnv_flake_ref("nix", &["build", "--out-link", "{direnv_out_3}", ".#devShells"], Expected::Gate, Some("build"), true, None, PriorityClass::Batch)]
#[case::nix_build_ddash_dry_run("nix", &["build", ".#default", "--", "--dry-run"], Expected::Gate, Some("build"), false, None, PriorityClass::Normal)]
#[case::nix_option_flake_check("nix", &["--option", "warn-dirty", "false", "flake", "check"], Expected::Gate, Some("flake check"), false, None, PriorityClass::Normal)]
// --- 3 cargo heavy builds ---
#[case::cargo_nightly_pkg_build("cargo", &["+nightly", "-p", "foo", "build", "--release"], Expected::Gate, Some("build"), false, None, PriorityClass::Normal)]
#[case::cargo_test_lib("cargo", &["test", "--lib"], Expected::Gate, Some("test"), false, None, PriorityClass::Normal)]
#[case::cargo_nextest_run("cargo", &["nextest", "run"], Expected::Gate, Some("nextest run"), false, None, PriorityClass::Normal)]
// --- 2 npm heavy builds ---
#[case::npm_prefix_run_build("npm", &["--prefix", "web", "run", "build"], Expected::Gate, Some("run build"), false, None, PriorityClass::Normal)]
#[case::npm_dash_c_test("npm", &["-C", "app", "test"], Expected::Gate, Some("test"), false, None, PriorityClass::Normal)]
// --- 2 pnpm heavy builds ---
#[case::pnpm_filter_build("pnpm", &["--filter", "app", "build"], Expected::Gate, Some("build"), false, None, PriorityClass::Normal)]
#[case::pnpm_short_f_dir_run_typecheck("pnpm", &["-F", "core", "--dir", "packages", "run", "typecheck"], Expected::Gate, Some("run typecheck"), false, None, PriorityClass::Normal)]
// --- 1 nix-build heavy ---
#[case::nix_build_option_default("nix-build", &["--option", "warn-dirty", "false", "default.nix"], Expected::Gate, Some("default.nix"), false, None, PriorityClass::Normal)]
// --- 2 make heavy ---
#[case::make_dash_c_all("make", &["-C", "sub", "all"], Expected::Gate, Some("all"), false, None, PriorityClass::Normal)]
#[case::make_dash_f_build("make", &["-f", "Makefile.prod", "build"], Expected::Gate, Some("build"), false, None, PriorityClass::Normal)]
// --- 1 pytest heavy ---
#[case::pytest_k_smoke("pytest", &["-k", "smoke", "tests/"], Expected::Gate, Some("tests/"), false, None, PriorityClass::Normal)]
fn shim_e5_corpus_case(
    #[case] tool: &str,
    #[case] raw_args: &[&str],
    #[case] expected: Expected,
    #[case] expected_sub: Option<&str>,
    #[case] direnv_ctx: bool,
    #[case] expected_reason: Option<&str>,
    #[case] expected_priority: PriorityClass,
) {
    let fixtures = E5CorpusFixtures::new();
    let cfg = Config::default();
    let rule = cfg
        .shims
        .get(tool)
        .unwrap_or_else(|| panic!("missing default shim rule for {tool}"));

    let no_env = |_: &str| false;
    let direnv_env = |k: &str| k == "DIRENV_IN_ENVRC";
    let direnv_ancestors = ["nix".to_string(), "direnv".to_string()];

    let os_args: Vec<OsString> = raw_args.iter().map(|a| fixtures.expand_arg(a)).collect();
    let ctx = ShimClassifyContext {
        env_class: None,
        env_present: if direnv_ctx { &direnv_env } else { &no_env },
        ancestors: if direnv_ctx { &direnv_ancestors } else { &[] },
        is_interactive_tty: false,
        is_stderr_tty: false,
        cwd: Some(&fixtures.repo_dir),
        probe_path: &probe_fs_path,
        nix_store_prefix: &fixtures.store_prefix,
    };

    let res = classify_shim_invocation(tool, &os_args, rule, &ctx);
    let actual = match &res.decision {
        ShimDecision::Passthrough => Expected::Passthrough,
        ShimDecision::FastLane => Expected::FastLane,
        ShimDecision::Gate(_) => Expected::Gate,
    };

    assert_eq!(
        actual,
        expected,
        "decision mismatch for `{tool} {}` (got {:?}, reason={})",
        raw_args.join(" "),
        res.decision,
        res.reason
    );
    assert_eq!(
        res.subcommand.as_deref(),
        expected_sub,
        "subcommand mismatch for `{tool} {}`",
        raw_args.join(" ")
    );
    if let Some(reason) = expected_reason {
        assert_eq!(res.reason, reason);
    }
    assert_eq!(
        res.priority,
        expected_priority,
        "priority mismatch for `{tool} {}`",
        raw_args.join(" ")
    );
}

#[test]
fn shim_e5_corpus_boundary_checks_drv_symlink_and_mixed_targets_stay_gated() {
    let fixtures = E5CorpusFixtures::new();
    let cfg = Config::default();
    let nix_rule = &cfg.shims["nix"];
    let direnv_env = |k: &str| k == "DIRENV_IN_ENVRC";
    let direnv_ancestors = ["nix".to_string(), "direnv".to_string()];
    let ctx_direnv = ShimClassifyContext {
        env_class: None,
        env_present: &direnv_env,
        ancestors: &direnv_ancestors,
        is_interactive_tty: false,
        is_stderr_tty: false,
        cwd: Some(&fixtures.repo_dir),
        probe_path: &probe_fs_path,
        nix_store_prefix: &fixtures.store_prefix,
    };

    let drv_link_res = classify_shim_invocation(
        "nix",
        &[OsString::from("build"), OsString::from(&fixtures.drv_link)],
        nix_rule,
        &ctx_direnv,
    );
    assert!(matches!(drv_link_res.decision, ShimDecision::Gate(_)));
    assert_eq!(drv_link_res.priority, PriorityClass::Batch);

    let mixed_res = classify_shim_invocation(
        "nix",
        &[
            OsString::from("build"),
            OsString::from(&fixtures.realized_1),
            OsString::from(".#pkg"),
        ],
        nix_rule,
        &ctx_direnv,
    );
    assert!(matches!(mixed_res.decision, ShimDecision::Gate(_)));
    assert_eq!(mixed_res.priority, PriorityClass::Batch);
}

#[test]
fn shim_nix_print_dev_env_uses_fast_lane_and_direnv_stderr_tty_sets_priority() {
    let cfg = Config::default();
    let nix_rule = &cfg.shims["nix"];
    let direnv_env = |k: &str| k == "DIRENV_IN_ENVRC";
    let direnv_ancestors = ["nix".to_string(), "direnv".to_string()];
    let print_args: Vec<OsString> = [
        "print-dev-env",
        "--profile",
        "/repo/.direnv/flake-profile-1",
    ]
    .into_iter()
    .map(OsString::from)
    .collect();

    let tty_direnv_ctx = ShimClassifyContext {
        env_class: None,
        env_present: &direnv_env,
        ancestors: &direnv_ancestors,
        is_interactive_tty: false,
        is_stderr_tty: true,
        cwd: None,
        probe_path: &probe_fs_path,
        nix_store_prefix: Path::new(DEFAULT_NIX_STORE_PREFIX),
    };
    let tty_res = classify_shim_invocation("nix", &print_args, nix_rule, &tty_direnv_ctx);
    assert_eq!(tty_res.decision, ShimDecision::FastLane);
    assert_eq!(tty_res.priority, PriorityClass::Interactive);

    let headless_direnv_ctx = ShimClassifyContext {
        is_stderr_tty: false,
        ..tty_direnv_ctx
    };
    let headless_res = classify_shim_invocation("nix", &print_args, nix_rule, &headless_direnv_ctx);
    assert_eq!(headless_res.decision, ShimDecision::FastLane);
    assert_eq!(headless_res.priority, PriorityClass::Batch);

    // End-to-end: `nix print-dev-env` bypasses a saturated heavy slot via the bounded fast lane.
    let tmp = TempDir::new().unwrap();
    let tel = FakeTelemetry::nominal();
    let mut policy = fast_test_policy(1);
    policy.concurrency.fast_lane_max_slots = 2;
    let (paths, handle) =
        start_test_daemon_with_policy(&tmp, tel, policy, Duration::from_millis(25));

    let real_dir = tmp.path().join("real");
    fs::create_dir_all(&real_dir).unwrap();
    let real_nix = real_dir.join("nix");
    fs::write(&real_nix, include_str!("../fixtures/shims/fakenix.sh")).unwrap();
    fs::set_permissions(&real_nix, fs::Permissions::from_mode(0o755)).unwrap();
    let path_env = std::env::join_paths([&real_dir]).unwrap();

    let mut heavy = TestClient::connect_and_acquire(&paths.socket_path, "saturated-heavy-build");
    assert!(matches!(heavy.next_msg(), ServerMessage::Granted { .. }));

    let out = isolated_floodgate_cmd(tmp.path())
        .env("PATH", &path_env)
        .env("DIRENV_IN_ENVRC", "1")
        .env("FLOODGATE_NO_TASKPOLICY", "1")
        .args([
            "--socket",
            paths.socket_path.to_str().unwrap(),
            "--status-file",
            paths.status_file.to_str().unwrap(),
            "--jobserver-fifo",
            paths.jobserver_fifo.to_str().unwrap(),
            "shim",
            "nix",
            "--",
            "print-dev-env",
            "--profile",
            "/repo/.direnv/flake-profile-1",
        ])
        .output()
        .expect("run fast-lane nix print-dev-env shim");
    assert!(
        out.status.success(),
        "nix print-dev-env fast-lane shim failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("role=fast_lane"),
        "expected role=fast_lane bypass, got: {stdout}"
    );
    assert!(
        out.stderr.is_empty(),
        "fast-lane nix print-dev-env must not wait on saturated heavy slot, got stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    drop(heavy);
    handle.stop().unwrap();
}
