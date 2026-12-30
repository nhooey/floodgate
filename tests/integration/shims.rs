use crate::support::{FakeTelemetry, TestClient, start_test_daemon, wait_for_status};
use floodgate::config::Config;
use floodgate::core::{PriorityClass, ShimClassifyContext, ShimDecision, classify_shim_invocation};
use floodgate::protocol::ServerMessage;
use floodgate::shim::probe_fs_path;
use std::ffi::OsString;
use std::fs;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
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
    let active_out = Command::new(&shim_link)
        .env("PATH", &path_env)
        .env("FLOODGATE_ACTIVE", "1")
        .env_remove("FLOODGATE_DISABLE")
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
    let disabled_out = Command::new(&shim_link)
        .env("PATH", &path_env)
        .env_remove("FLOODGATE_ACTIVE")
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
    let non_heavy_out = Command::new(bin)
        .env("PATH", &path_env)
        .env_remove("FLOODGATE_ACTIVE")
        .env_remove("FLOODGATE_DISABLE")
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
    let loop_out = Command::new(&shim_link)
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
    let cargo_out = Command::new(bin)
        .env("PATH", &path_env)
        .env_remove("FLOODGATE_ACTIVE")
        .env_remove("FLOODGATE_DISABLE")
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
    let nix_out = Command::new(bin)
        .env("PATH", &path_env)
        .env_remove("FLOODGATE_ACTIVE")
        .env_remove("FLOODGATE_DISABLE")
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

    let symlink_out = Command::new(&cargo_shim)
        .env("PATH", &path_env)
        .env("XDG_CONFIG_HOME", tmp.path().join("xdg"))
        .env("FLOODGATE_SOCKET", &paths.socket_path)
        .env("FLOODGATE_STATUS_FILE", &paths.status_file)
        .env("FLOODGATE_JOBSERVER_FIFO", &paths.jobserver_fifo)
        .env("FLOODGATE_NO_TASKPOLICY", "1")
        .env_remove("FLOODGATE_ACTIVE")
        .env_remove("FLOODGATE_DISABLE")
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
        let out = Command::new(bin)
            .env("PATH", &path_env)
            .env_remove("FLOODGATE_ACTIVE")
            .env_remove("FLOODGATE_DISABLE")
            .env_remove("FLOODGATE_CLASS")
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
    let direnv_child = Command::new(bin)
        .env("PATH", &path_env)
        .env_remove("FLOODGATE_ACTIVE")
        .env_remove("FLOODGATE_DISABLE")
        .env_remove("FLOODGATE_CLASS")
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

    let pr_check = Command::new(bin)
        .env("PATH", &path_env)
        .env_remove("FLOODGATE_ACTIVE")
        .env_remove("FLOODGATE_DISABLE")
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
fn shim_e5_corpus_58_cases_real_filesystem_achieves_100_percent() {
    let tmp = TempDir::new().unwrap();
    let store_prefix = tmp.path().join("nix/store");
    let repo_dir = tmp.path().join("repo");
    let direnv_dir = repo_dir.join(".direnv");
    fs::create_dir_all(&store_prefix).unwrap();
    fs::create_dir_all(&direnv_dir).unwrap();

    // Realized store paths with valid 32-char nixbase32 hashes.
    let realized_1 = store_prefix.join("0123456789abcdfghijklmnpqrsvwxyz-devshell-env");
    let realized_2 = store_prefix.join("1123456789abcdfghijklmnpqrsvwxyz-extra-tool");
    let drv_path = store_prefix.join("2123456789abcdfghijklmnpqrsvwxyz-devshell.drv");
    fs::create_dir_all(&realized_1).unwrap();
    fs::create_dir_all(&realized_2).unwrap();
    fs::write(&drv_path, b"Derive([])").unwrap();

    let drv_out_selector = format!(
        "{}.drv^out",
        store_prefix
            .join("2123456789abcdfghijklmnpqrsvwxyz-devshell")
            .display()
    );

    // Real symlinks: 1-hop GC root, relative symlink, symlink to .drv, 8-hop chain, 9-hop chain,
    // dangling symlink, and 2-node symlink cycle.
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
    let realized_1_s = s(&realized_1);
    let realized_2_s = s(&realized_2);
    let drv_s = s(&drv_path);
    let gc_1_s = s(&gc_root_1hop);
    let rel_s = s(&rel_link);
    let chain_8_s = s(&chain_8hop);
    let chain_9_s = s(&chain_9hop);
    let dangling_s = s(&dangling);
    let cycle_s = s(&cycle_a);
    let direnv_out_1 = s(&direnv_dir.join("flake-profile-out-1"));
    let direnv_out_2 = s(&direnv_dir.join("flake-profile-out-2"));
    let direnv_out_3 = s(&direnv_dir.join("flake-profile-out-3"));

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Expected {
        Passthrough,
        FastLane,
        Gate,
    }

    struct Case<'a> {
        id: &'a str,
        tool: &'a str,
        args: Vec<String>,
        expected: Expected,
        expected_sub: Option<&'a str>,
        direnv_ctx: bool,
        expected_reason: Option<&'a str>,
    }

    let c = |id: &'static str,
             tool: &'static str,
             args: &[&str],
             expected: Expected,
             expected_sub: Option<&'static str>,
             direnv_ctx: bool,
             expected_reason: Option<&'static str>| Case {
        id,
        tool,
        args: args.iter().map(|v| (*v).to_string()).collect(),
        expected,
        expected_sub,
        direnv_ctx,
        expected_reason,
    };

    let cases: Vec<Case<'_>> = vec![
        // --- 5 nix-direnv / realized store-path GC-root passthroughs ---
        c(
            "direnv-realized-out-link",
            "nix",
            &["build", "--out-link", &direnv_out_1, &realized_1_s],
            Expected::Passthrough,
            Some("build"),
            true,
            Some("realized-store-path"),
        ),
        c(
            "direnv-gc-root-1hop",
            "nix",
            &["build", &gc_1_s],
            Expected::Passthrough,
            Some("build"),
            true,
            Some("realized-store-path"),
        ),
        c(
            "direnv-gc-root-8hop",
            "nix",
            &["build", &chain_8_s],
            Expected::Passthrough,
            Some("build"),
            true,
            Some("realized-store-path"),
        ),
        c(
            "direnv-realized-relative-symlink",
            "nix",
            &["build", "--no-link", "--print-out-paths", &rel_s],
            Expected::Passthrough,
            Some("build"),
            true,
            Some("realized-store-path"),
        ),
        c(
            "direnv-realized-multi-target-with-option",
            "nix",
            &[
                "--option",
                "warn-dirty",
                "false",
                "build",
                "--out-link",
                &direnv_out_2,
                &realized_1_s,
                &realized_2_s,
            ],
            Expected::Passthrough,
            Some("build"),
            true,
            Some("realized-store-path"),
        ),
        // --- 9 lightweight nix passthroughs ---
        c(
            "nix-eval",
            "nix",
            &["eval", ".#packages.aarch64-darwin.default.name"],
            Expected::Passthrough,
            Some("eval"),
            false,
            None,
        ),
        c(
            "nix-fmt",
            "nix",
            &["fmt"],
            Expected::Passthrough,
            Some("fmt"),
            false,
            None,
        ),
        c(
            "nix-flake-metadata",
            "nix",
            &["flake", "metadata"],
            Expected::Passthrough,
            Some("flake metadata"),
            false,
            None,
        ),
        c(
            "nix-flake-show-json",
            "nix",
            &["flake", "show", "--json"],
            Expected::Passthrough,
            Some("flake show"),
            false,
            None,
        ),
        c(
            "nix-develop-command",
            "nix",
            &["develop", ".#analysis", "--command", "cargo", "test"],
            Expected::Passthrough,
            Some("develop"),
            false,
            None,
        ),
        c(
            "nix-develop-short-c",
            "nix",
            &["develop", ".#analysis", "-c", "git", "status"],
            Expected::Passthrough,
            Some("develop"),
            false,
            None,
        ),
        c(
            "nix-shell-short-c",
            "nix",
            &["shell", "nixpkgs#jq", "-c", "jq", "."],
            Expected::Passthrough,
            Some("shell"),
            false,
            None,
        ),
        c(
            "nix-run-with-extra-experimental",
            "nix",
            &[
                "--extra-experimental-features",
                "nix-command flakes",
                "run",
                "nixpkgs#hello",
                "--",
                "--version",
            ],
            Expected::Passthrough,
            Some("run"),
            false,
            None,
        ),
        c(
            "nix-build-dry-run",
            "nix",
            &["build", "--dry-run", ".#default"],
            Expected::Passthrough,
            Some("build"),
            false,
            None,
        ),
        // --- 5 cargo fast-lane + passthrough ---
        c(
            "cargo-nightly-pkg-check",
            "cargo",
            &["+nightly", "-p", "foo", "check"],
            Expected::FastLane,
            Some("check"),
            false,
            None,
        ),
        c(
            "cargo-check-all-targets",
            "cargo",
            &["check", "--all-targets"],
            Expected::FastLane,
            Some("check"),
            false,
            None,
        ),
        c(
            "cargo-manifest-target-dir-check",
            "cargo",
            &[
                "--manifest-path",
                "Cargo.toml",
                "--target-dir",
                "target/x",
                "check",
            ],
            Expected::FastLane,
            Some("check"),
            false,
            None,
        ),
        c(
            "cargo-metadata",
            "cargo",
            &["metadata", "--format-version", "1"],
            Expected::Passthrough,
            Some("metadata"),
            false,
            None,
        ),
        c(
            "cargo-version",
            "cargo",
            &["--version"],
            Expected::Passthrough,
            None,
            false,
            None,
        ),
        // --- 2 npm passthroughs ---
        c(
            "npm-version",
            "npm",
            &["--version"],
            Expected::Passthrough,
            None,
            false,
            None,
        ),
        c(
            "npm-ls",
            "npm",
            &["ls", "--depth=0"],
            Expected::Passthrough,
            Some("ls"),
            false,
            None,
        ),
        // --- 2 pnpm passthroughs ---
        c(
            "pnpm-version",
            "pnpm",
            &["--version"],
            Expected::Passthrough,
            None,
            false,
            None,
        ),
        c(
            "pnpm-outdated",
            "pnpm",
            &["outdated"],
            Expected::Passthrough,
            Some("outdated"),
            false,
            None,
        ),
        // --- 1 nix-build passthrough ---
        c(
            "nix-build-dry-run",
            "nix-build",
            &["--dry-run", "default.nix"],
            Expected::Passthrough,
            Some("default.nix"),
            false,
            None,
        ),
        // --- 2 make passthroughs ---
        c(
            "make-n",
            "make",
            &["-n", "all"],
            Expected::Passthrough,
            Some("all"),
            false,
            None,
        ),
        c(
            "make-dry-run",
            "make",
            &["--dry-run", "test"],
            Expected::Passthrough,
            Some("test"),
            false,
            None,
        ),
        // --- 2 pytest passthroughs ---
        c(
            "pytest-collect-only",
            "pytest",
            &["--collect-only", "tests/"],
            Expected::Passthrough,
            Some("tests/"),
            false,
            None,
        ),
        c(
            "pytest-version",
            "pytest",
            &["--version"],
            Expected::Passthrough,
            None,
            false,
            None,
        ),
        // --- 2 nix former false-passthroughs ---
        c(
            "nix-log-format-max-jobs-build",
            "nix",
            &["--log-format", "bar", "--max-jobs", "4", "build", ".#pkg"],
            Expected::Gate,
            Some("build"),
            false,
            None,
        ),
        c(
            "nix-eval-store-build",
            "nix",
            &["--eval-store", "auto", "build", ".#pkg"],
            Expected::Gate,
            Some("build"),
            false,
            None,
        ),
        // --- 12 nix realized-passthrough rejection / edge cases ---
        c(
            "nix-build-drv",
            "nix",
            &["build", &drv_s],
            Expected::Gate,
            Some("build"),
            true,
            None,
        ),
        c(
            "nix-build-drv-out-selector",
            "nix",
            &["build", &drv_out_selector],
            Expected::Gate,
            Some("build"),
            true,
            None,
        ),
        c(
            "nix-build-rebuild-flag",
            "nix",
            &["build", "--rebuild", &realized_1_s],
            Expected::Gate,
            Some("build"),
            true,
            None,
        ),
        c(
            "nix-build-expr-flag",
            "nix",
            &["build", "--expr", "1", &realized_1_s],
            Expected::Gate,
            Some("build"),
            false,
            None,
        ),
        c(
            "nix-build-short-e-flag",
            "nix",
            &["build", "-e", "1", &realized_1_s],
            Expected::Gate,
            Some("build"),
            false,
            None,
        ),
        c(
            "nix-build-short-f-flag",
            "nix",
            &["build", "-f", "default.nix", &realized_1_s],
            Expected::Gate,
            Some("build"),
            false,
            None,
        ),
        c(
            "nix-build-file-flag",
            "nix",
            &["build", "--file", "default.nix", &realized_1_s],
            Expected::Gate,
            Some("build"),
            false,
            None,
        ),
        c(
            "nix-build-arg-flag",
            "nix",
            &["build", "--arg", "x", "1", &realized_1_s],
            Expected::Gate,
            Some("build"),
            false,
            None,
        ),
        c(
            "nix-build-argstr-flag",
            "nix",
            &["build", "--argstr", "x", "foo", &realized_1_s],
            Expected::Gate,
            Some("build"),
            false,
            None,
        ),
        c(
            "nix-build-override-input-flag",
            "nix",
            &[
                "build",
                "--override-input",
                "nixpkgs",
                "/tmp",
                &realized_1_s,
            ],
            Expected::Gate,
            Some("build"),
            false,
            None,
        ),
        c(
            "nix-build-dangling-symlink",
            "nix",
            &["build", &dangling_s],
            Expected::Gate,
            Some("build"),
            true,
            None,
        ),
        c(
            "nix-build-9hop-symlink",
            "nix",
            &["build", &chain_9_s],
            Expected::Gate,
            Some("build"),
            true,
            None,
        ),
        // --- 5 nix heavy / cycle / empty / direnv / double-dash ---
        c(
            "nix-build-symlink-cycle",
            "nix",
            &["build", &cycle_s],
            Expected::Gate,
            Some("build"),
            true,
            None,
        ),
        c(
            "nix-build-empty",
            "nix",
            &["build"],
            Expected::Gate,
            Some("build"),
            false,
            None,
        ),
        c(
            "nix-build-direnv-flake-ref",
            "nix",
            &["build", "--out-link", &direnv_out_3, ".#devShells"],
            Expected::Gate,
            Some("build"),
            true,
            None,
        ),
        c(
            "nix-build-ddash-dry-run",
            "nix",
            &["build", ".#default", "--", "--dry-run"],
            Expected::Gate,
            Some("build"),
            false,
            None,
        ),
        c(
            "nix-option-flake-check",
            "nix",
            &["--option", "warn-dirty", "false", "flake", "check"],
            Expected::Gate,
            Some("flake check"),
            false,
            None,
        ),
        // --- 3 cargo heavy builds ---
        c(
            "cargo-nightly-pkg-build",
            "cargo",
            &["+nightly", "-p", "foo", "build", "--release"],
            Expected::Gate,
            Some("build"),
            false,
            None,
        ),
        c(
            "cargo-test-lib",
            "cargo",
            &["test", "--lib"],
            Expected::Gate,
            Some("test"),
            false,
            None,
        ),
        c(
            "cargo-nextest-run",
            "cargo",
            &["nextest", "run"],
            Expected::Gate,
            Some("nextest run"),
            false,
            None,
        ),
        // --- 2 npm heavy builds ---
        c(
            "npm-prefix-run-build",
            "npm",
            &["--prefix", "web", "run", "build"],
            Expected::Gate,
            Some("run build"),
            false,
            None,
        ),
        c(
            "npm-dash-c-test",
            "npm",
            &["-C", "app", "test"],
            Expected::Gate,
            Some("test"),
            false,
            None,
        ),
        // --- 2 pnpm heavy builds ---
        c(
            "pnpm-filter-build",
            "pnpm",
            &["--filter", "app", "build"],
            Expected::Gate,
            Some("build"),
            false,
            None,
        ),
        c(
            "pnpm-short-f-dir-run-typecheck",
            "pnpm",
            &["-F", "core", "--dir", "packages", "run", "typecheck"],
            Expected::Gate,
            Some("run typecheck"),
            false,
            None,
        ),
        // --- 1 nix-build heavy ---
        c(
            "nix-build-option-default",
            "nix-build",
            &["--option", "warn-dirty", "false", "default.nix"],
            Expected::Gate,
            Some("default.nix"),
            false,
            None,
        ),
        // --- 2 make heavy ---
        c(
            "make-dash-c-all",
            "make",
            &["-C", "sub", "all"],
            Expected::Gate,
            Some("all"),
            false,
            None,
        ),
        c(
            "make-dash-f-build",
            "make",
            &["-f", "Makefile.prod", "build"],
            Expected::Gate,
            Some("build"),
            false,
            None,
        ),
        // --- 1 pytest heavy ---
        c(
            "pytest-k-smoke",
            "pytest",
            &["-k", "smoke", "tests/"],
            Expected::Gate,
            Some("tests/"),
            false,
            None,
        ),
    ];

    assert_eq!(cases.len(), 58, "E5 corpus must contain exactly 58 cases");

    let cfg = Config::default();
    let no_env = |_: &str| false;
    let direnv_env = |k: &str| k == "DIRENV_IN_ENVRC";
    let direnv_ancestors = vec!["nix".to_string(), "direnv".to_string()];

    let mut exact = 0usize;
    let mut pass_or_fast = 0usize;
    let mut gate_count = 0usize;
    let mut false_heavy = 0usize;
    let mut false_passthrough = 0usize;
    let mut direnv_stalls = 0usize;

    for case in &cases {
        let rule = cfg
            .shims
            .get(case.tool)
            .unwrap_or_else(|| panic!("missing default shim rule for {}", case.tool));
        let os_args: Vec<OsString> = case.args.iter().map(OsString::from).collect();
        let ctx = ShimClassifyContext {
            env_class: None,
            env_present: if case.direnv_ctx {
                &direnv_env
            } else {
                &no_env
            },
            ancestors: if case.direnv_ctx {
                &direnv_ancestors
            } else {
                &[]
            },
            is_interactive_tty: false,
            cwd: Some(&repo_dir),
            probe_path: &probe_fs_path,
            nix_store_prefix: &store_prefix,
        };

        let res = classify_shim_invocation(case.tool, &os_args, rule, &ctx);
        let actual = match &res.decision {
            ShimDecision::Passthrough => Expected::Passthrough,
            ShimDecision::FastLane => Expected::FastLane,
            ShimDecision::Gate(_) => Expected::Gate,
        };

        match case.expected {
            Expected::Passthrough | Expected::FastLane => {
                pass_or_fast += 1;
                if actual == Expected::Gate {
                    false_heavy += 1;
                    if case.direnv_ctx {
                        direnv_stalls += 1;
                    }
                }
            }
            Expected::Gate => {
                gate_count += 1;
                if actual != Expected::Gate {
                    false_passthrough += 1;
                }
            }
        }

        if actual == case.expected
            && res.subcommand.as_deref() == case.expected_sub
            && case
                .expected_reason
                .is_none_or(|reason| res.reason == reason)
        {
            exact += 1;
        } else {
            panic!(
                "case {} ({} {}) mismatch: expected {:?} sub={:?} reason={:?}, got {:?} sub={:?} reason={:?}",
                case.id,
                case.tool,
                case.args.join(" "),
                case.expected,
                case.expected_sub,
                case.expected_reason,
                res.decision,
                res.subcommand,
                res.reason
            );
        }

        // Verify unbuilt .direnv evaluation is still demoted to Batch while realized GC-root
        // passthroughs are never demoted.
        if case.id == "nix-build-direnv-flake-ref" {
            assert_eq!(res.priority, PriorityClass::Batch);
        }
        if case.expected_reason == Some("realized-store-path") {
            assert_eq!(res.priority, PriorityClass::Normal);
        }
    }

    assert_eq!(pass_or_fast, 28);
    assert_eq!(gate_count, 30);
    assert_eq!(exact, 58);
    assert_eq!(false_heavy, 0);
    assert_eq!(false_passthrough, 0);
    assert_eq!(direnv_stalls, 0);

    // Extra boundary check: symlink pointing to a `.drv` file and mixed realized + flake ref stay gated.
    let nix_rule = &cfg.shims["nix"];
    let ctx_direnv = ShimClassifyContext {
        env_class: None,
        env_present: &direnv_env,
        ancestors: &direnv_ancestors,
        is_interactive_tty: false,
        cwd: Some(&repo_dir),
        probe_path: &probe_fs_path,
        nix_store_prefix: &store_prefix,
    };
    let drv_link_res = classify_shim_invocation(
        "nix",
        &[OsString::from("build"), OsString::from(&drv_link)],
        nix_rule,
        &ctx_direnv,
    );
    assert!(matches!(drv_link_res.decision, ShimDecision::Gate(_)));

    let mixed_res = classify_shim_invocation(
        "nix",
        &[
            OsString::from("build"),
            OsString::from(&realized_1),
            OsString::from(".#pkg"),
        ],
        nix_rule,
        &ctx_direnv,
    );
    assert!(matches!(mixed_res.decision, ShimDecision::Gate(_)));
}
