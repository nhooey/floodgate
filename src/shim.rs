use crate::client::{
    DaemonStatusRead, ENV_ACTIVE, ENV_CLASS, ENV_TASK_EPOCH, RunOptions, ShimOverrides,
    exit_code_from_i32, read_status_with_tick, run_gated_command,
};
use crate::config::{APP_NAME, Config};
use crate::core::{
    DEFAULT_NIX_STORE_PREFIX, PathProbe, PriorityClass, ShimClassification, ShimClassifyContext,
    ShimDecision, ShimDryRunReport, ShimToolConfig, classify_shim_invocation,
    format_dry_run_report, parse_env_priority_class_opt, parse_tool_args,
};
pub use crate::core::{extract_tool_and_subcommand, parse_env_priority_class};
use crate::epoch::collect_ancestors;
use crate::paths::GatePaths;
use std::collections::BTreeMap;
use std::env;
use std::ffi::{OsStr, OsString};
use std::fs;
use std::io::{self, IsTerminal};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};
use std::time::Duration;

/// Environment variable that disables shim gating and forces immediate fast-path `execvp`.
pub const ENV_DISABLE: &str = "FLOODGATE_DISABLE";

/// Optional environment variable specifying a shim directory to skip during `PATH` lookup.
pub const ENV_SHIM_DIR: &str = "FLOODGATE_SHIM_DIR";

/// Options for explicit `floodgate shim <tool> -- <args...>` invocations.
#[derive(Debug, Default)]
pub struct ShimInvocationOptions<'a> {
    pub config_path: Option<&'a Path>,
    pub socket: Option<PathBuf>,
    pub status_file: Option<PathBuf>,
    pub jobserver_fifo: Option<PathBuf>,
}

/// Detect whether the process was invoked via a multi-call symlink (`basename(argv[0]) != "floodgate"`).
///
/// Returns `Some((tool_name, args))` preserving raw `OsString` arguments when invoked under
/// another name, or `None` for normal `floodgate` CLI invocations.
pub fn detect_multicall_invocation<I, S>(args: I) -> Option<(String, Vec<OsString>)>
where
    I: IntoIterator<Item = S>,
    S: Into<OsString>,
{
    let mut iter = args.into_iter();
    let argv0 = iter.next()?.into();
    let basename = Path::new(&argv0).file_name()?.to_str()?;
    if basename.is_empty() || basename == APP_NAME {
        return None;
    }
    let rest = iter.map(Into::into).collect();
    Some((basename.to_string(), rest))
}

/// Single-step filesystem probe injected into `crate::core::shim_classify::resolve_bounded_path`.
pub fn probe_fs_path(path: &Path) -> PathProbe {
    let Ok(meta) = fs::symlink_metadata(path) else {
        return PathProbe::Missing;
    };
    if meta.file_type().is_symlink() {
        match fs::read_link(path) {
            Ok(target) => PathProbe::Symlink(target),
            Err(_) => PathProbe::Missing,
        }
    } else {
        PathProbe::Realized
    }
}

/// Replace `${SLOTS}` placeholders in a template string with `slots`.
pub fn substitute_slots(template: &str, slots: usize) -> String {
    template.replace("${SLOTS}", &slots.to_string())
}

/// Expand per-tool environment overrides, substituting `${SLOTS}`.
pub fn resolve_tool_env(
    env: &BTreeMap<String, Option<String>>,
    slots: usize,
) -> Vec<(String, Option<String>)> {
    env.iter()
        .map(|(k, v)| (k.clone(), v.as_ref().map(|t| substitute_slots(t, slots))))
        .collect()
}

/// Expand per-tool extra arguments, substituting `${SLOTS}`.
pub fn resolve_tool_args(args: &[String], slots: usize) -> Vec<String> {
    args.iter().map(|t| substitute_slots(t, slots)).collect()
}

/// Merge `--jobserver-auth=fifo:<path>` into an existing `MAKEFLAGS` or `CARGO_MAKEFLAGS` value
/// without duplicating an existing `--jobserver-auth=` flag.
pub fn merge_jobserver_flag(existing: Option<&str>, fifo_path: &Path) -> String {
    let flag = format!("--jobserver-auth=fifo:{}", fifo_path.display());
    match existing.map(str::trim).filter(|s| !s.is_empty()) {
        Some(current) if current.contains("--jobserver-auth=") => current.to_string(),
        Some(current) => format!("{current} {flag}"),
        None => flag,
    }
}

/// Scan `path_env` for an executable named `tool`, skipping `shim_dir` and any entry whose
/// canonical path resolves to `current_exe`.
pub fn resolve_real_binary(
    tool: &str,
    path_env: &OsStr,
    current_exe: &Path,
    shim_dir: Option<&Path>,
) -> io::Result<PathBuf> {
    if tool.is_empty() || tool.contains('/') {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid shim tool name '{tool}'"),
        ));
    }

    let current_exe_canon =
        fs::canonicalize(current_exe).unwrap_or_else(|_| current_exe.to_path_buf());
    let shim_dir_canon = shim_dir.and_then(|dir| fs::canonicalize(dir).ok());

    for raw_dir in env::split_paths(path_env) {
        let dir = if raw_dir.as_os_str().is_empty() {
            PathBuf::from(".")
        } else {
            raw_dir
        };

        if let Some(ref sd) = shim_dir_canon {
            if let Ok(dir_canon) = fs::canonicalize(&dir) {
                if &dir_canon == sd {
                    continue;
                }
            }
        }

        let candidate = dir.join(tool);
        let Ok(meta) = fs::metadata(&candidate) else {
            continue;
        };
        if !meta.is_file() || (meta.permissions().mode() & 0o111) == 0 {
            continue;
        }

        let Ok(canon) = fs::canonicalize(&candidate) else {
            continue;
        };
        if canon == current_exe_canon {
            continue;
        }

        return Ok(candidate);
    }

    Err(io::Error::new(
        io::ErrorKind::NotFound,
        format!(
            "could not locate real executable '{tool}' in PATH (skipping {})",
            current_exe_canon.display()
        ),
    ))
}

/// Compute the effective slot count for `${SLOTS}` substitution from daemon status (if online)
/// or local CPU parallelism minus interactive reserve.
pub fn compute_effective_slots(paths: &GatePaths, config: &Config) -> usize {
    if let DaemonStatusRead::Online(snapshot) = read_status_with_tick(paths, config.sampling.tick) {
        return snapshot.jobserver.target.max(1);
    }
    let cpus = std::thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(1);
    cpus.saturating_sub(config.budget.interactive_reserve)
        .max(1)
}

fn classify_with_live_env(
    tool: &str,
    args: &[OsString],
    rule: &ShimToolConfig,
) -> ShimClassification {
    let env_class = env::var(ENV_CLASS).ok();
    let needs_ancestors = parse_env_priority_class_opt(env_class.as_deref()).is_none()
        && (rule.builtin_class_rules || rule.class_rules.iter().any(|r| !r.ancestors.is_empty()));
    let ancestors: Vec<String> = if needs_ancestors {
        collect_ancestors(std::process::id())
            .into_iter()
            .map(|a| a.comm)
            .collect()
    } else {
        Vec::new()
    };
    let env_present = |var: &str| env::var_os(var).is_some_and(|v| !v.is_empty());
    let is_stderr_tty = io::stderr().is_terminal();
    let is_interactive_tty = io::stdin().is_terminal() && is_stderr_tty;
    let cwd = env::current_dir().ok();
    let ctx = ShimClassifyContext {
        env_class: env_class.as_deref(),
        env_present: &env_present,
        ancestors: &ancestors,
        is_interactive_tty,
        is_stderr_tty,
        cwd: cwd.as_deref(),
        probe_path: &probe_fs_path,
        nix_store_prefix: Path::new(DEFAULT_NIX_STORE_PREFIX),
    };
    classify_shim_invocation(tool, args, rule, &ctx)
}

/// Evaluate the exact shim classifier against active config and environment and print the
/// diagnostic report without executing the wrapped tool or contacting the daemon.
pub fn run_shim_dry_run(
    tool: &str,
    args: &[OsString],
    config_path: Option<&Path>,
    json: bool,
) -> ExitCode {
    let report = if is_truthy_env(ENV_DISABLE) {
        let parsed = parse_tool_args(tool, args, &BTreeMap::new(), true);
        let priority = parse_env_priority_class_opt(env::var(ENV_CLASS).ok().as_deref())
            .unwrap_or(PriorityClass::Normal);
        ShimDryRunReport {
            decision: ShimDecision::Passthrough.as_str().to_string(),
            tool: parsed.tool.clone(),
            subcommand: parsed.normalized_subcommand(),
            priority,
            reason: format!("env-bypass:{ENV_DISABLE}"),
        }
    } else if is_truthy_env(ENV_ACTIVE) {
        let parsed = parse_tool_args(tool, args, &BTreeMap::new(), true);
        let priority = parse_env_priority_class_opt(env::var(ENV_CLASS).ok().as_deref())
            .unwrap_or(PriorityClass::Normal);
        ShimDryRunReport {
            decision: ShimDecision::Passthrough.as_str().to_string(),
            tool: parsed.tool.clone(),
            subcommand: parsed.normalized_subcommand(),
            priority,
            reason: format!("env-bypass:{ENV_ACTIVE}"),
        }
    } else {
        let config = match Config::load(config_path) {
            Ok(cfg) => cfg,
            Err(err) => {
                eprintln!("floodgate shim config error: {err}");
                return ExitCode::FAILURE;
            }
        };
        match config.shims.get(tool) {
            Some(rule) => classify_with_live_env(tool, args, rule).to_dry_run_report(),
            None => {
                let parsed = parse_tool_args(tool, args, &BTreeMap::new(), true);
                let priority = parse_env_priority_class_opt(env::var(ENV_CLASS).ok().as_deref())
                    .unwrap_or(PriorityClass::Normal);
                ShimDryRunReport {
                    decision: ShimDecision::Passthrough.as_str().to_string(),
                    tool: parsed.tool.clone(),
                    subcommand: parsed.normalized_subcommand(),
                    priority,
                    reason: "unconfigured-tool".to_string(),
                }
            }
        }
    };

    match format_dry_run_report(&report, json) {
        Ok(text) => {
            println!("{text}");
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("floodgate shim dry-run format error: {err}");
            ExitCode::FAILURE
        }
    }
}

/// Execute `floodgate` in multi-call shim mode for `tool` and `args`.
pub fn run_shim(tool: &str, args: &[OsString], opts: ShimInvocationOptions<'_>) -> ExitCode {
    let env_shim_dir = env::var_os(ENV_SHIM_DIR)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from);

    // Fast-path env bypass: zero config loading, zero daemon IPC.
    if is_truthy_env(ENV_ACTIVE) || is_truthy_env(ENV_DISABLE) {
        return resolve_and_exec_passthrough(tool, args, env_shim_dir.as_deref());
    }

    let config = Config::load(opts.config_path).unwrap_or_default();
    let effective_shim_dir = env_shim_dir.or_else(|| config.shim_dir.clone());

    let Some(rule) = config.shims.get(tool) else {
        return resolve_and_exec_passthrough(tool, args, effective_shim_dir.as_deref());
    };

    let classification = classify_with_live_env(tool, args, rule);
    let (class, fast_lane_hint) = match classification.decision {
        ShimDecision::Passthrough => {
            return resolve_and_exec_passthrough(tool, args, effective_shim_dir.as_deref());
        }
        ShimDecision::FastLane => (classification.priority, true),
        ShimDecision::Gate(spec) => (spec.priority, false),
    };

    let real_bin = match resolve_real_binary_from_env(tool, effective_shim_dir.as_deref()) {
        Ok(path) => path,
        Err(err) => {
            eprintln!("floodgate shim error: {err}");
            return ExitCode::from(127);
        }
    };

    let paths = GatePaths::resolve_with_runtime_dir(
        config.runtime_dir.clone(),
        opts.socket,
        opts.status_file,
        opts.jobserver_fifo,
    );

    let task_epoch_ms = env::var(ENV_TASK_EPOCH)
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok());
    let slots = compute_effective_slots(&paths, &config);

    let mut command = Vec::with_capacity(1 + args.len());
    command.push(real_bin.to_string_lossy().into_owned());
    command.extend(args.iter().map(|a| a.to_string_lossy().into_owned()));

    let run_opts = RunOptions {
        socket_path: paths.socket_path,
        command,
        arg0: Some(tool.to_string()),
        no_taskpolicy: false,
        class,
        task_epoch_ms,
        ancestor_stop_list: config.priority.effective_ancestor_stop_list(),
        shim_overrides: Some(ShimOverrides {
            env: rule.env.clone(),
            args: rule.args.clone(),
            slots,
            jobserver_fifo: rule.inject_jobserver.then_some(paths.jobserver_fifo),
        }),
        try_only: false,
        min_human_idle: Duration::ZERO,
        require_ac: false,
        headless_is_idle: true,
        skip_exit_zero: false,
        fast_lane_hint,
    };

    match run_gated_command(&run_opts) {
        Ok(code) => exit_code_from_i32(code),
        Err(err) => {
            eprintln!("floodgate shim error: {err}");
            ExitCode::FAILURE
        }
    }
}

fn is_truthy_env(var: &str) -> bool {
    env::var_os(var).is_some_and(|v| v == "1")
}

fn resolve_real_binary_from_env(tool: &str, shim_dir: Option<&Path>) -> io::Result<PathBuf> {
    let current_exe = env::current_exe()?;
    let path_env = env::var_os("PATH").unwrap_or_default();
    resolve_real_binary(tool, &path_env, &current_exe, shim_dir)
}

fn resolve_and_exec_passthrough(
    tool: &str,
    args: &[OsString],
    shim_dir: Option<&Path>,
) -> ExitCode {
    let real_bin = match resolve_real_binary_from_env(tool, shim_dir) {
        Ok(path) => path,
        Err(err) => {
            eprintln!("floodgate shim error: {err}");
            return ExitCode::from(127);
        }
    };

    let err = Command::new(&real_bin).arg0(tool).args(args).exec();
    eprintln!(
        "floodgate shim error: failed to exec {} as '{tool}': {err}",
        real_bin.display()
    );
    if err.kind() == io::ErrorKind::PermissionDenied {
        ExitCode::from(126)
    } else {
        ExitCode::from(127)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::{GateSpec, ShimClassRule, SubcommandPattern, resolve_bounded_path};
    use std::os::unix::fs::symlink;

    fn make_executable(path: &Path) {
        fs::write(path, include_str!("../tests/fixtures/shims/noop.sh")).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
    }

    fn os_args(xs: &[&str]) -> Vec<OsString> {
        xs.iter().map(OsString::from).collect()
    }

    #[test]
    fn detect_multicall_distinguishes_floodgate_from_tool_symlinks() {
        assert_eq!(detect_multicall_invocation(["floodgate", "status"]), None);
        assert_eq!(
            detect_multicall_invocation(["/usr/local/bin/floodgate", "run", "--", "true"]),
            None
        );
        assert_eq!(
            detect_multicall_invocation(["/opt/shims/cargo", "+nightly", "test", "--lib"]),
            Some(("cargo".to_string(), os_args(&["+nightly", "test", "--lib"])))
        );
        assert_eq!(
            detect_multicall_invocation(["nix", "--version"]),
            Some(("nix".to_string(), os_args(&["--version"])))
        );
    }

    #[test]
    fn substitute_slots_and_tool_resolvers_expand_templates() {
        assert_eq!(substitute_slots("${SLOTS}", 8), "8");
        assert_eq!(
            substitute_slots("-j${SLOTS} --threads=${SLOTS}", 6),
            "-j6 --threads=6"
        );

        let env_cfg = BTreeMap::from([
            (
                "RUST_TEST_THREADS".to_string(),
                Some("${SLOTS}".to_string()),
            ),
            ("CARGO_BUILD_JOBS".to_string(), None),
        ]);

        assert_eq!(
            resolve_tool_env(&env_cfg, 10),
            vec![
                ("CARGO_BUILD_JOBS".to_string(), None),
                ("RUST_TEST_THREADS".to_string(), Some("10".to_string())),
            ]
        );

        let args_cfg = vec!["-n".to_string(), "${SLOTS}".to_string()];
        assert_eq!(resolve_tool_args(&args_cfg, 8), vec!["-n", "8"]);
    }

    #[test]
    fn merge_jobserver_flag_appends_without_duplicating() {
        let fifo = Path::new("/tmp/rg/jobserver.fifo");
        assert_eq!(
            merge_jobserver_flag(None, fifo),
            "--jobserver-auth=fifo:/tmp/rg/jobserver.fifo"
        );
        assert_eq!(
            merge_jobserver_flag(Some("-s"), fifo),
            "-s --jobserver-auth=fifo:/tmp/rg/jobserver.fifo"
        );
        assert_eq!(
            merge_jobserver_flag(Some("-s --jobserver-auth=fifo:/other"), fifo),
            "-s --jobserver-auth=fifo:/other"
        );
    }

    #[test]
    fn resolve_real_binary_skips_current_exe_and_shim_dir_loops() {
        let tmp = tempfile::tempdir().unwrap();
        let bin_dir = tmp.path().join("bin");
        let shim_dir = tmp.path().join("shims");
        let extra_shim_dir = tmp.path().join("extra-shims");
        let real_dir = tmp.path().join("real");
        for d in [&bin_dir, &shim_dir, &extra_shim_dir, &real_dir] {
            fs::create_dir_all(d).unwrap();
        }

        let fake_rg = bin_dir.join("floodgate");
        make_executable(&fake_rg);

        symlink(&fake_rg, shim_dir.join("mytool")).unwrap();
        symlink(&fake_rg, extra_shim_dir.join("mytool")).unwrap();
        let real_tool = real_dir.join("mytool");
        make_executable(&real_tool);

        let path_env = env::join_paths([&shim_dir, &extra_shim_dir, &real_dir]).unwrap();
        let resolved = resolve_real_binary("mytool", &path_env, &fake_rg, Some(&shim_dir)).unwrap();
        assert_eq!(
            fs::canonicalize(&resolved).unwrap(),
            fs::canonicalize(&real_tool).unwrap()
        );

        let loop_only = env::join_paths([&shim_dir, &extra_shim_dir]).unwrap();
        let err = resolve_real_binary("mytool", &loop_only, &fake_rg, Some(&shim_dir)).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn probe_fs_path_resolves_real_symlinks_and_stops_at_8_hops() {
        let tmp = tempfile::tempdir().unwrap();
        let target = tmp.path().join("realized-target");
        fs::write(&target, b"ok").unwrap();

        let mut prev = target.clone();
        for idx in (0..9).rev() {
            let link = tmp.path().join(format!("link-{idx}"));
            symlink(&prev, &link).unwrap();
            prev = link;
        }

        // 8 hops (`link-1` -> ... -> `link-8` -> `realized-target`) succeeds.
        assert_eq!(
            resolve_bounded_path(&tmp.path().join("link-1"), None, probe_fs_path),
            Some(target.clone())
        );
        // 9 hops (`link-0` -> ... -> `realized-target`) fails cleanly.
        assert_eq!(
            resolve_bounded_path(&tmp.path().join("link-0"), None, probe_fs_path),
            None
        );
        // Dangling symlink fails cleanly.
        let dangling = tmp.path().join("dangling");
        symlink(tmp.path().join("does-not-exist"), &dangling).unwrap();
        assert_eq!(resolve_bounded_path(&dangling, None, probe_fs_path), None);
    }

    #[test]
    fn classify_shim_invocation_handles_priority_rules_and_tool_provenance() {
        let no_env = |_: &str| false;
        let direnv_env = |k: &str| k == "DIRENV_IN_ENVRC";
        let no_fs = |_: &Path| PathProbe::Missing;

        let rule = ShimToolConfig {
            subcommands: vec![
                SubcommandPattern::Single("build".to_string()),
                SubcommandPattern::Multi(vec!["flake".to_string(), "check".to_string()]),
            ],
            ..ShimToolConfig::default()
        };

        let ctx_direnv_headless = ShimClassifyContext {
            env_class: None,
            env_present: &direnv_env,
            ancestors: &[],
            is_interactive_tty: false,
            is_stderr_tty: false,
            cwd: None,
            probe_path: &no_fs,
            nix_store_prefix: Path::new(DEFAULT_NIX_STORE_PREFIX),
        };
        let res = classify_shim_invocation(
            "nix",
            &os_args(&["build", ".#default"]),
            &rule,
            &ctx_direnv_headless,
        );
        assert_eq!(
            res.decision,
            ShimDecision::Gate(GateSpec {
                priority: PriorityClass::Batch
            })
        );

        let ctx_direnv_tty = ShimClassifyContext {
            is_stderr_tty: true,
            ..ctx_direnv_headless
        };
        let res_tty = classify_shim_invocation(
            "nix",
            &os_args(&["build", ".#default"]),
            &rule,
            &ctx_direnv_tty,
        );
        assert_eq!(
            res_tty.decision,
            ShimDecision::Gate(GateSpec {
                priority: PriorityClass::Interactive
            })
        );

        let custom_rule = ShimToolConfig {
            class_rules: vec![ShimClassRule {
                class: PriorityClass::Interactive,
                subcommands: vec![SubcommandPattern::Multi(vec![
                    "flake".to_string(),
                    "check".to_string(),
                ])],
                args_contain: Vec::new(),
                ancestors: Vec::new(),
                env_present: Vec::new(),
                tty: None,
            }],
            ..rule
        };
        let ctx_agent = ShimClassifyContext::minimal(&no_env, &no_fs);
        let res_custom = classify_shim_invocation(
            "nix",
            &os_args(&["flake", "check"]),
            &custom_rule,
            &ctx_agent,
        );
        assert_eq!(
            res_custom.decision,
            ShimDecision::Gate(GateSpec {
                priority: PriorityClass::Interactive
            })
        );

        let nix_cmd: Vec<String> = [
            "/nix/var/nix/profiles/default/bin/nix",
            "--option",
            "max-jobs",
            "2",
            "flake",
            "check",
            ".",
        ]
        .iter()
        .map(|s| (*s).to_string())
        .collect();
        assert_eq!(
            extract_tool_and_subcommand(&nix_cmd, Some("nix")),
            (Some("nix".to_string()), Some("flake check".to_string()))
        );

        let cargo_cmd: Vec<String> = [
            "/usr/local/bin/cargo",
            "+nightly",
            "--manifest-path",
            "Cargo.toml",
            "nextest",
            "run",
        ]
        .iter()
        .map(|s| (*s).to_string())
        .collect();
        assert_eq!(
            extract_tool_and_subcommand(&cargo_cmd, None),
            (Some("cargo".to_string()), Some("nextest run".to_string()))
        );
    }
}
