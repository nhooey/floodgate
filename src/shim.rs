use crate::client::{
    DaemonStatusRead, ENV_ACTIVE, ENV_CLASS, ENV_TASK_EPOCH, RoleOverrides, RunOptions,
    exit_code_from_i32, read_status, run_gated_command,
};
use crate::config::{
    APP_NAME, Config, RoleArgsConfig, RoleEnvConfig, ShimClassRule, ShimToolConfig,
    SubcommandPattern,
};
use crate::core::PriorityClass;
use crate::epoch::{collect_ancestors, matches_stop_list};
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
/// Returns `Some((tool_name, args))` when invoked under another name, or `None` for normal
/// `floodgate` CLI invocations.
pub fn detect_multicall_invocation<I, S>(args: I) -> Option<(String, Vec<String>)>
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
    let rest = iter
        .map(|arg| arg.into().to_string_lossy().into_owned())
        .collect();
    Some((basename.to_string(), rest))
}

const CARGO_VALUE_FLAGS: &[(&str, usize)] = &[
    ("-C", 1),
    ("--manifest-path", 1),
    ("--target-dir", 1),
    ("--target", 1),
    ("-p", 1),
    ("--package", 1),
    ("--config", 1),
    ("--color", 1),
    ("-Z", 1),
];

/// Two-word subcommand leaders whose second positional token identifies the concrete action
/// (for example `nix flake check` or `cargo nextest run`).
const COMPOUND_SUBCOMMAND_LEADERS: &[(&str, &[&str])] = &[
    ("nix", &["flake", "store", "profile", "registry", "nar"]),
    ("cargo", &["nextest", "llvm-cov", "hack", "deny"]),
    ("git", &["worktree", "submodule", "stash", "remote"]),
];

/// Extract normalized `(tool, subcommand)` provenance fields from a command vector and optional
/// `argv[0]` shim name.
pub fn extract_tool_and_subcommand(
    command: &[String],
    arg0: Option<&str>,
) -> (Option<String>, Option<String>) {
    let raw_tool = arg0
        .filter(|s| !s.is_empty())
        .or_else(|| command.first().map(String::as_str));
    let Some(raw_tool) = raw_tool else {
        return (None, None);
    };
    let tool = Path::new(raw_tool)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or(raw_tool)
        .trim()
        .to_string();
    if tool.is_empty() {
        return (None, None);
    }

    let args = command.get(1..).unwrap_or(&[]);
    let value_flags: &[(&str, usize)] = match tool.as_str() {
        "nix" => NIX_VALUE_FLAGS,
        "nix-build" | "nix-shell" | "nix-instantiate" | "nix-env" => NIX_LEGACY_VALUE_FLAGS,
        "cargo" => CARGO_VALUE_FLAGS,
        _ => &[],
    };

    let mut positionals: Vec<&str> = Vec::new();
    let mut i = 0;
    while i < args.len() && positionals.len() < 2 {
        let token = args[i].as_str();
        if token == "--" {
            break;
        }
        if positionals.is_empty() && token.starts_with('+') {
            i += 1;
            continue;
        }
        if let Some((_, arity)) = value_flags.iter().find(|(flag, _)| *flag == token) {
            i += 1 + *arity;
            continue;
        }
        if token.starts_with('-') {
            i += 1;
            continue;
        }
        positionals.push(token);
        i += 1;
    }

    let subcommand = match positionals.as_slice() {
        [] => None,
        [first] => Some((*first).to_string()),
        [first, second, ..] => {
            let is_compound = COMPOUND_SUBCOMMAND_LEADERS
                .iter()
                .any(|(t, leaders)| *t == tool && leaders.contains(first));
            if is_compound {
                Some(format!("{first} {second}"))
            } else {
                Some((*first).to_string())
            }
        }
    };

    (Some(tool), subcommand)
}

/// Data-driven built-in lightweight passthrough definition for a well-known tool.
struct BuiltinToolPassthrough {
    tool: &'static str,
    value_flags: &'static [(&'static str, usize)],
    subcommands: &'static [&'static [&'static str]],
    flags: &'static [&'static str],
}

const NIX_VALUE_FLAGS: &[(&str, usize)] = &[
    ("--option", 2),
    ("--extra-experimental-features", 1),
    ("--experimental-features", 1),
    ("--override-input", 2),
    ("--inputs-from", 1),
    ("--arg", 2),
    ("--argstr", 2),
    ("--out-link", 1),
    ("-o", 1),
    ("-I", 1),
    ("--profile", 1),
    ("--file", 1),
    ("-f", 1),
];

const NIX_LEGACY_VALUE_FLAGS: &[(&str, usize)] = &[
    ("--option", 2),
    ("--out-link", 1),
    ("-o", 1),
    ("-I", 1),
    ("--arg", 2),
    ("--argstr", 2),
    ("-A", 1),
    ("--attr", 1),
];

const BUILTIN_TOOL_PASSTHROUGHS: &[BuiltinToolPassthrough] = &[
    BuiltinToolPassthrough {
        tool: "nix",
        value_flags: NIX_VALUE_FLAGS,
        subcommands: &[
            &["eval"],
            &["fmt"],
            &["flake", "metadata"],
            &["flake", "show"],
            &["flake", "info"],
            &["path-info"],
            &["search"],
            &["derivation", "show"],
            &["develop", "--command"],
            &["develop", "-c"],
            &["shell", "--command"],
            &["shell", "-c"],
            &["run"],
            &["help"],
        ],
        flags: &["--dry-run", "--version", "--help"],
    },
    BuiltinToolPassthrough {
        tool: "nix-build",
        value_flags: NIX_LEGACY_VALUE_FLAGS,
        subcommands: &[],
        flags: &["--dry-run", "--version", "--help"],
    },
    BuiltinToolPassthrough {
        tool: "nix-shell",
        value_flags: NIX_LEGACY_VALUE_FLAGS,
        subcommands: &[],
        flags: &["--dry-run", "--version", "--help"],
    },
    BuiltinToolPassthrough {
        tool: "cargo",
        value_flags: &[("-C", 1)],
        subcommands: &[],
        flags: &["--version", "-V", "--help", "-h"],
    },
];

const BUILTIN_BULK_ANCESTORS: &[&str] = &["direnv", "nix-direnv"];
const BUILTIN_BULK_ENV_VARS: &[&str] = &["DIRENV_IN_ENVRC"];
const BUILTIN_BULK_ARG_SUBSTRINGS: &[&str] = &["/.direnv/", ".direnv/"];

fn builtin_passthrough_for(tool: &str) -> Option<&'static BuiltinToolPassthrough> {
    BUILTIN_TOOL_PASSTHROUGHS
        .iter()
        .find(|entry| entry.tool == tool)
}

fn effective_value_flags(tool: &str, rule: &ShimToolConfig) -> BTreeMap<String, usize> {
    let mut flags = BTreeMap::new();
    if rule.builtin_passthrough {
        if let Some(builtin) = builtin_passthrough_for(tool) {
            for &(flag, arity) in builtin.value_flags {
                flags.insert(flag.to_string(), arity);
            }
        }
    }
    for (flag, &arity) in &rule.value_flags {
        flags.insert(flag.clone(), arity);
    }
    flags
}

/// Evaluate whether `args` (excluding `argv[0]`) match a configured shim rule's subcommands
/// or `match_all` setting.
///
/// Supports:
/// - `match_all: true` to gate every invocation of a tool.
/// - Leading value flags (`value_flags: { "--option": 2, "-C": 1 }`) and `--flag=value` forms.
/// - Leading `+...` tokens (such as toolchain selectors like `+nightly`) when `skip_plus_prefix` is true.
/// - Unknown leading boolean flags starting with `-`.
/// - Single-word, flag-style (e.g. `"--build"`), and multi-word (e.g. `["flake", "check"]`,
///   `["develop", "--command"]`) patterns.
pub fn matches_subcommands(args: &[String], rule: &ShimToolConfig) -> bool {
    if rule.match_all {
        return true;
    }
    matches_patterns(
        args,
        &rule.subcommands,
        rule.skip_plus_prefix,
        &rule.value_flags,
    )
}

/// Return `true` when `args` match any configured or built-in lightweight passthrough rule
/// for `tool`, meaning the shim should bypass the daemon and `execvp` immediately.
pub fn matches_passthrough(tool: &str, args: &[String], rule: &ShimToolConfig) -> bool {
    let value_flags = effective_value_flags(tool, rule);

    if matches_flags_before_ddash(args, &rule.passthrough_flags, &value_flags) {
        return true;
    }
    if matches_patterns(
        args,
        &rule.passthrough_subcommands,
        rule.skip_plus_prefix,
        &value_flags,
    ) {
        return true;
    }

    if rule.builtin_passthrough {
        if let Some(builtin) = builtin_passthrough_for(tool) {
            if matches_str_flags_before_ddash(args, builtin.flags, &value_flags) {
                return true;
            }
            if matches_static_patterns(
                args,
                builtin.subcommands,
                rule.skip_plus_prefix,
                &value_flags,
            ) {
                return true;
            }
        }
    }

    false
}

/// Complete shim gating predicate: returns `true` only when the invocation matches the rule's
/// gating patterns (or `match_all`) AND does not match any passthrough exemption.
pub fn should_gate_invocation(tool: &str, args: &[String], rule: &ShimToolConfig) -> bool {
    if matches_passthrough(tool, args, rule) {
        return false;
    }
    if rule.match_all {
        return true;
    }
    let value_flags = effective_value_flags(tool, rule);
    matches_patterns(args, &rule.subcommands, rule.skip_plus_prefix, &value_flags)
}

fn matches_patterns(
    args: &[String],
    patterns: &[SubcommandPattern],
    skip_plus_prefix: bool,
    value_flags: &BTreeMap<String, usize>,
) -> bool {
    if patterns.is_empty() {
        return false;
    }
    scan_leading_tokens(args, skip_plus_prefix, value_flags, |i| {
        patterns
            .iter()
            .any(|pat| pattern_matches_at(args, i, &pat.tokens(), skip_plus_prefix, value_flags))
    })
}

fn matches_static_patterns(
    args: &[String],
    patterns: &[&[&str]],
    skip_plus_prefix: bool,
    value_flags: &BTreeMap<String, usize>,
) -> bool {
    if patterns.is_empty() {
        return false;
    }
    scan_leading_tokens(args, skip_plus_prefix, value_flags, |i| {
        patterns
            .iter()
            .any(|pat| pattern_matches_at(args, i, pat, skip_plus_prefix, value_flags))
    })
}

fn scan_leading_tokens(
    args: &[String],
    skip_plus_prefix: bool,
    value_flags: &BTreeMap<String, usize>,
    mut check: impl FnMut(usize) -> bool,
) -> bool {
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];

        if check(i) {
            return true;
        }

        if arg == "--" {
            return false;
        }

        if skip_plus_prefix && is_plus_prefix_arg(arg) {
            i += 1;
            continue;
        }

        if let Some(skip) = leading_flag_skip(arg, value_flags) {
            i = i.saturating_add(skip);
            continue;
        }

        // First non-flag positional token did not match any configured subcommand.
        return false;
    }

    false
}

fn flag_token_matches(arg: &str, flag: &str) -> bool {
    arg == flag
        || (flag.starts_with("--")
            && arg
                .strip_prefix(flag)
                .is_some_and(|rest| rest.starts_with('=')))
}

fn matches_flags_before_ddash(
    args: &[String],
    flags: &[String],
    value_flags: &BTreeMap<String, usize>,
) -> bool {
    if flags.is_empty() {
        return false;
    }
    scan_flags_before_ddash(args, value_flags, |arg| {
        flags.iter().any(|f| flag_token_matches(arg, f))
    })
}

fn matches_str_flags_before_ddash(
    args: &[String],
    flags: &[&str],
    value_flags: &BTreeMap<String, usize>,
) -> bool {
    if flags.is_empty() {
        return false;
    }
    scan_flags_before_ddash(args, value_flags, |arg| {
        flags.iter().any(|f| flag_token_matches(arg, f))
    })
}

fn scan_flags_before_ddash(
    args: &[String],
    value_flags: &BTreeMap<String, usize>,
    mut check: impl FnMut(&str) -> bool,
) -> bool {
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        if arg == "--" {
            return false;
        }
        if check(arg) {
            return true;
        }
        if let Some(skip) = leading_flag_skip(arg, value_flags) {
            i = i.saturating_add(skip);
        } else {
            i += 1;
        }
    }
    false
}

fn pattern_matches_at(
    args: &[String],
    start: usize,
    pattern: &[&str],
    skip_plus_prefix: bool,
    value_flags: &BTreeMap<String, usize>,
) -> bool {
    let Some((&first, rest)) = pattern.split_first() else {
        return false;
    };
    if !flag_or_exact_match(args.get(start).map(String::as_str), first) {
        return false;
    }

    let mut i = start + 1;
    for &expected in rest {
        let expected_is_flag = expected.starts_with('-') && expected != "-";
        let mut matched = false;
        while i < args.len() {
            let arg = &args[i];
            if arg == "--" {
                return false;
            }
            if flag_or_exact_match(Some(arg.as_str()), expected) {
                i += 1;
                matched = true;
                break;
            }
            if skip_plus_prefix && is_plus_prefix_arg(arg) {
                i += 1;
                continue;
            }
            if let Some(skip) = leading_flag_skip(arg, value_flags) {
                i = i.saturating_add(skip);
                continue;
            }
            // When looking for a trailing flag token after a matched subcommand
            // (e.g. `nix develop .#analysis --command ...`), skip intervening positional args.
            if expected_is_flag {
                i += 1;
                continue;
            }
            return false;
        }
        if !matched {
            return false;
        }
    }

    true
}

fn flag_or_exact_match(arg: Option<&str>, expected: &str) -> bool {
    let Some(actual) = arg else {
        return false;
    };
    if expected.starts_with('-') && expected != "-" {
        flag_token_matches(actual, expected)
    } else {
        actual == expected
    }
}

/// Pure invocation context for shim priority-class resolution.
pub struct ShimInvocationContext<'a> {
    pub tool: &'a str,
    pub args: &'a [String],
    pub env_class: Option<&'a str>,
    pub env_present: &'a dyn Fn(&str) -> bool,
    pub ancestors: &'a [String],
    pub is_interactive_tty: bool,
}

fn args_before_ddash(args: &[String]) -> &[String] {
    match args.iter().position(|a| a == "--") {
        Some(idx) => &args[..idx],
        None => args,
    }
}

fn matches_class_rule(
    ctx: &ShimInvocationContext<'_>,
    class_rule: &ShimClassRule,
    skip_plus_prefix: bool,
    value_flags: &BTreeMap<String, usize>,
) -> bool {
    if !class_rule.subcommands.is_empty()
        && !matches_patterns(
            ctx.args,
            &class_rule.subcommands,
            skip_plus_prefix,
            value_flags,
        )
    {
        return false;
    }
    if !class_rule.args_contain.is_empty() {
        let visible_args = args_before_ddash(ctx.args);
        let matched = visible_args.iter().any(|arg| {
            class_rule
                .args_contain
                .iter()
                .any(|needle| arg.contains(needle.as_str()))
        });
        if !matched {
            return false;
        }
    }
    if !class_rule.ancestors.is_empty()
        && !ctx
            .ancestors
            .iter()
            .any(|comm| matches_stop_list(comm, &class_rule.ancestors))
    {
        return false;
    }
    if !class_rule.env_present.is_empty()
        && !class_rule
            .env_present
            .iter()
            .any(|var| (ctx.env_present)(var))
    {
        return false;
    }
    if let Some(expected_tty) = class_rule.tty {
        if ctx.is_interactive_tty != expected_tty {
            return false;
        }
    }
    true
}

fn is_builtin_bulk_invocation(ctx: &ShimInvocationContext<'_>) -> bool {
    let visible_args = args_before_ddash(ctx.args);
    if visible_args.iter().any(|arg| {
        arg == ".direnv"
            || BUILTIN_BULK_ARG_SUBSTRINGS
                .iter()
                .any(|needle| arg.contains(needle))
    }) {
        return true;
    }
    if BUILTIN_BULK_ENV_VARS
        .iter()
        .any(|var| (ctx.env_present)(var))
    {
        return true;
    }
    let bulk_ancestors: Vec<String> = BUILTIN_BULK_ANCESTORS
        .iter()
        .map(|s| (*s).to_string())
        .collect();
    ctx.ancestors
        .iter()
        .any(|comm| matches_stop_list(comm, &bulk_ancestors))
}

/// Resolve the effective [`PriorityClass`] for a shimmed invocation.
///
/// Precedence:
/// 1. Explicit `FLOODGATE_CLASS` environment variable.
/// 2. First matching user-configured rule in `rule.class_rules`.
/// 3. Built-in bulk/interactive rules (when `rule.builtin_class_rules` is true):
///    - Demote `.direnv` / `direnv` / `nix-direnv` automation to `PriorityClass::Batch`.
///    - Promote interactive TTY invocations to `PriorityClass::Interactive` when `rule.class` is `Normal`.
/// 4. Fallback to `rule.class`.
pub fn resolve_shim_priority_class(
    ctx: &ShimInvocationContext<'_>,
    rule: &ShimToolConfig,
) -> PriorityClass {
    if let Some(explicit) = parse_env_priority_class_opt(ctx.env_class) {
        return explicit;
    }

    let value_flags = effective_value_flags(ctx.tool, rule);
    for class_rule in &rule.class_rules {
        if matches_class_rule(ctx, class_rule, rule.skip_plus_prefix, &value_flags) {
            return class_rule.class;
        }
    }

    if rule.builtin_class_rules {
        if is_builtin_bulk_invocation(ctx) {
            return PriorityClass::Batch;
        }
        if rule.class == PriorityClass::Normal && ctx.is_interactive_tty {
            return PriorityClass::Interactive;
        }
    }

    rule.class
}

fn is_plus_prefix_arg(arg: &str) -> bool {
    arg.starts_with('+') && arg.len() > 1
}

fn leading_flag_skip(arg: &str, value_flags: &BTreeMap<String, usize>) -> Option<usize> {
    if !arg.starts_with('-') || arg == "-" {
        return None;
    }
    if arg.contains('=') {
        return Some(1);
    }
    if let Some(&arity) = value_flags.get(arg) {
        return Some(1 + arity);
    }
    Some(1)
}

/// Replace `${SLOTS}` placeholders in a template string with `slots`.
pub fn substitute_slots(template: &str, slots: usize) -> String {
    template.replace("${SLOTS}", &slots.to_string())
}

/// Expand per-role environment overrides for `role`, substituting `${SLOTS}`.
pub fn resolve_role_env(
    env_by_role: &RoleEnvConfig,
    role: &str,
    slots: usize,
) -> Vec<(String, Option<String>)> {
    let Some(map) = env_by_role.for_role(role) else {
        return Vec::new();
    };
    map.iter()
        .map(|(k, v)| (k.clone(), v.as_ref().map(|t| substitute_slots(t, slots))))
        .collect()
}

/// Expand per-role extra arguments for `role`, substituting `${SLOTS}`.
pub fn resolve_role_args(args_by_role: &RoleArgsConfig, role: &str, slots: usize) -> Vec<String> {
    let Some(args) = args_by_role.for_role(role) else {
        return Vec::new();
    };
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

fn parse_env_priority_class_opt(raw: Option<&str>) -> Option<PriorityClass> {
    match raw.map(str::trim).map(str::to_ascii_lowercase).as_deref() {
        Some("interactive") => Some(PriorityClass::Interactive),
        Some("normal") | Some("heavy") => Some(PriorityClass::Normal),
        Some("batch") | Some("bulk") | Some("low") => Some(PriorityClass::Batch),
        Some("idle") => Some(PriorityClass::Idle),
        _ => None,
    }
}

/// Parse an optional `FLOODGATE_CLASS` environment value, falling back to `default_class`.
pub fn parse_env_priority_class(raw: Option<&str>, default_class: PriorityClass) -> PriorityClass {
    parse_env_priority_class_opt(raw).unwrap_or(default_class)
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
    if let DaemonStatusRead::Online(snapshot) = read_status(paths) {
        return snapshot.jobserver.target.max(1);
    }
    let cpus = std::thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(1);
    cpus.saturating_sub(config.budget.effective_interactive_reserve())
        .max(1)
}

/// Execute `floodgate` in multi-call shim mode for `tool` and `args`.
pub fn run_shim(tool: &str, args: &[String], opts: ShimInvocationOptions<'_>) -> ExitCode {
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

    if !should_gate_invocation(tool, args, rule) {
        return resolve_and_exec_passthrough(tool, args, effective_shim_dir.as_deref());
    }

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
    let is_interactive_tty = io::stdin().is_terminal() && io::stderr().is_terminal();
    let ctx = ShimInvocationContext {
        tool,
        args,
        env_class: env_class.as_deref(),
        env_present: &env_present,
        ancestors: &ancestors,
        is_interactive_tty,
    };
    let class = resolve_shim_priority_class(&ctx, rule);
    let task_epoch_ms = env::var(ENV_TASK_EPOCH)
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok());
    let slots = compute_effective_slots(&paths, &config);

    let mut command = Vec::with_capacity(1 + args.len());
    command.push(real_bin.to_string_lossy().into_owned());
    command.extend(args.iter().cloned());

    let run_opts = RunOptions {
        socket_path: paths.socket_path,
        command,
        arg0: Some(tool.to_string()),
        no_taskpolicy: false,
        class,
        task_epoch_ms,
        ancestor_stop_list: config.priority.effective_ancestor_stop_list(),
        allow_backfill: rule.allow_backfill,
        role_overrides: Some(RoleOverrides {
            env_by_role: rule.env_by_role.clone(),
            args_by_role: rule.args_by_role.clone(),
            slots,
            jobserver_fifo: rule.inject_jobserver.then_some(paths.jobserver_fifo),
        }),
        try_only: false,
        min_human_idle: Duration::ZERO,
        require_ac: false,
        headless_is_idle: true,
        skip_exit_zero: false,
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

fn resolve_and_exec_passthrough(tool: &str, args: &[String], shim_dir: Option<&Path>) -> ExitCode {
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
    use crate::config::SubcommandPattern;
    use std::os::unix::fs::symlink;

    fn make_executable(path: &Path) {
        fs::write(path, include_str!("../tests/fixtures/shims/noop.sh")).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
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
            Some((
                "cargo".to_string(),
                vec![
                    "+nightly".to_string(),
                    "test".to_string(),
                    "--lib".to_string()
                ]
            ))
        );
        assert_eq!(
            detect_multicall_invocation(["nix", "--version"]),
            Some(("nix".to_string(), vec!["--version".to_string()]))
        );
    }

    #[test]
    fn matches_subcommands_skips_leading_value_flags_and_plus_prefixes() {
        let nix_rule = ShimToolConfig {
            subcommands: vec![
                SubcommandPattern::Single("build".to_string()),
                SubcommandPattern::Multi(vec!["flake".to_string(), "check".to_string()]),
            ],
            value_flags: BTreeMap::from([
                ("--option".to_string(), 2),
                ("--extra-experimental-features".to_string(), 1),
            ]),
            ..ShimToolConfig::default()
        };

        let s = |xs: &[&str]| xs.iter().map(|x| (*x).to_string()).collect::<Vec<_>>();

        assert!(matches_subcommands(&s(&["build"]), &nix_rule));
        assert!(matches_subcommands(
            &s(&["--option", "cores", "4", "build"]),
            &nix_rule
        ));
        assert!(matches_subcommands(
            &s(&["--option", "warn-dirty", "false", "flake", "check"]),
            &nix_rule
        ));
        assert!(matches_subcommands(
            &s(&["flake", "--impure", "check"]),
            &nix_rule
        ));
        assert!(matches_subcommands(
            &s(&["--extra-experimental-features=nix-command", "build"]),
            &nix_rule
        ));
        assert!(!matches_subcommands(&s(&["--version"]), &nix_rule));
        assert!(!matches_subcommands(&s(&["flake", "metadata"]), &nix_rule));
        assert!(!matches_subcommands(&s(&["eval", "build"]), &nix_rule));
        assert!(!matches_subcommands(&s(&["--", "build"]), &nix_rule));

        let cargo_rule = ShimToolConfig {
            subcommands: vec![
                SubcommandPattern::Single("build".to_string()),
                SubcommandPattern::Single("test".to_string()),
            ],
            value_flags: BTreeMap::from([("-C".to_string(), 1)]),
            ..ShimToolConfig::default()
        };
        assert!(matches_subcommands(&s(&["+nightly", "test"]), &cargo_rule));
        assert!(matches_subcommands(
            &s(&["+stable", "--offline", "-C", "dir", "build"]),
            &cargo_rule
        ));
        assert!(!matches_subcommands(
            &s(&["+nightly", "--version"]),
            &cargo_rule
        ));
        assert!(!matches_subcommands(
            &s(&["metadata", "--filter-platform", "build"]),
            &cargo_rule
        ));

        let cmake_rule = ShimToolConfig {
            subcommands: vec![SubcommandPattern::Single("--build".to_string())],
            value_flags: BTreeMap::from([("-S".to_string(), 1), ("-B".to_string(), 1)]),
            ..ShimToolConfig::default()
        };
        assert!(matches_subcommands(&s(&["--build", "out/"]), &cmake_rule));
        assert!(matches_subcommands(
            &s(&["-S", ".", "--build", "out/"]),
            &cmake_rule
        ));
        assert!(!matches_subcommands(&s(&["-B", "out/"]), &cmake_rule));

        let match_all_rule = ShimToolConfig {
            match_all: true,
            ..ShimToolConfig::default()
        };
        assert!(matches_subcommands(&s(&[]), &match_all_rule));
        assert!(matches_subcommands(&s(&["-j4", "all"]), &match_all_rule));
    }

    #[test]
    fn substitute_slots_and_role_resolvers_expand_templates() {
        assert_eq!(substitute_slots("${SLOTS}", 8), "8");
        assert_eq!(
            substitute_slots("-j${SLOTS} --threads=${SLOTS}", 6),
            "-j6 --threads=6"
        );

        let env_cfg = RoleEnvConfig {
            primary: BTreeMap::from([
                (
                    "RUST_TEST_THREADS".to_string(),
                    Some("${SLOTS}".to_string()),
                ),
                ("CARGO_BUILD_JOBS".to_string(), None),
            ]),
            backfill: BTreeMap::from([(
                "RUST_TEST_THREADS".to_string(),
                Some("${SLOTS}".to_string()),
            )]),
            direct: BTreeMap::new(),
        };

        assert_eq!(
            resolve_role_env(&env_cfg, "primary", 10),
            vec![
                ("CARGO_BUILD_JOBS".to_string(), None),
                ("RUST_TEST_THREADS".to_string(), Some("10".to_string())),
            ]
        );
        assert_eq!(
            resolve_role_env(&env_cfg, "backfill", 4),
            vec![("RUST_TEST_THREADS".to_string(), Some("4".to_string()))]
        );
        assert!(resolve_role_env(&env_cfg, "direct", 4).is_empty());

        let args_cfg = RoleArgsConfig {
            primary: vec!["-n".to_string(), "${SLOTS}".to_string()],
            backfill: vec!["-n".to_string(), "${SLOTS}".to_string()],
            direct: Vec::new(),
        };
        assert_eq!(resolve_role_args(&args_cfg, "primary", 8), vec!["-n", "8"]);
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

        // Symlink to floodgate inside shim_dir.
        symlink(&fake_rg, shim_dir.join("mytool")).unwrap();
        // Another symlink in an unconfigured dir still pointing to floodgate.
        symlink(&fake_rg, extra_shim_dir.join("mytool")).unwrap();
        // Real binary in real_dir.
        let real_tool = real_dir.join("mytool");
        make_executable(&real_tool);

        let path_env = env::join_paths([&shim_dir, &extra_shim_dir, &real_dir]).unwrap();
        let resolved = resolve_real_binary("mytool", &path_env, &fake_rg, Some(&shim_dir)).unwrap();
        assert_eq!(
            fs::canonicalize(&resolved).unwrap(),
            fs::canonicalize(&real_tool).unwrap()
        );

        // If PATH only contains shims, returns a clear NotFound error instead of looping.
        let loop_only = env::join_paths([&shim_dir, &extra_shim_dir]).unwrap();
        let err = resolve_real_binary("mytool", &loop_only, &fake_rg, Some(&shim_dir)).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn builtin_nix_passthrough_exempts_lightweight_commands_and_flags() {
        let s = |xs: &[&str]| xs.iter().map(|x| (*x).to_string()).collect::<Vec<_>>();

        // Typical user config gating `build`, `develop`, `flake check`, `run`, `fmt`, `eval`.
        let subcmd_rule = ShimToolConfig {
            subcommands: vec![
                SubcommandPattern::Single("build".to_string()),
                SubcommandPattern::Single("develop".to_string()),
                SubcommandPattern::Single("run".to_string()),
                SubcommandPattern::Single("fmt".to_string()),
                SubcommandPattern::Single("eval".to_string()),
                SubcommandPattern::Multi(vec!["flake".to_string(), "check".to_string()]),
            ],
            ..ShimToolConfig::default()
        };

        // Also verify `match_all: true` still exempts lightweight built-in commands.
        let match_all_rule = ShimToolConfig {
            match_all: true,
            ..ShimToolConfig::default()
        };

        for rule in [&subcmd_rule, &match_all_rule] {
            for exempt in [
                &["develop", "--command", "bb", "check"][..],
                &["develop", "-c", "git", "perf", "push"],
                &["develop", ".#analysis", "--command", "ast-grep"],
                &["develop", ".#default", "--impure", "-c", "true"],
                &[
                    "--option",
                    "warn-dirty",
                    "false",
                    "develop",
                    "--command",
                    "sh",
                ],
                &["shell", "nixpkgs#jq", "-c", "jq", "."],
                &["shell", "nixpkgs#jq", "--command", "jq", "."],
                &["run", ".#tool"],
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
                &[
                    "--extra-experimental-features",
                    "nix-command",
                    "eval",
                    "--raw",
                    ".#x",
                ],
                &["fmt"],
                &["fmt", "--", "--check"],
                &["flake", "metadata"],
                &["flake", "show", "--json"],
                &["flake", "info"],
                &["path-info", ".#default"],
                &["derivation", "show", ".#default"],
                &["build", "--dry-run", ".#default"],
                &["build", ".#default", "--dry-run"],
                &["flake", "check", "--dry-run"],
                &["--version"],
            ] {
                assert!(
                    !should_gate_invocation("nix", &s(exempt), rule),
                    "expected `nix {}` to pass through without gating",
                    exempt.join(" ")
                );
            }

            // Heavy Nix invocations MUST remain gated.
            for heavy in [
                &["build", ".#default"][..],
                &[
                    "build",
                    "--out-link",
                    "/repo/.direnv/flake-profile",
                    ".#dev",
                ],
                &["flake", "check"],
                &["develop"],
                &["develop", ".#analysis"],
                &["--option", "extra-arg", "--dry-run", "build", ".#default"],
                &["build", ".#default", "--", "--dry-run"],
            ] {
                assert!(
                    should_gate_invocation("nix", &s(heavy), rule),
                    "expected `nix {}` to be gated",
                    heavy.join(" ")
                );
            }
        }

        // Disabling `builtin_passthrough` lets explicit subcommands gate even `nix fmt`.
        let no_builtin = ShimToolConfig {
            builtin_passthrough: false,
            passthrough_flags: vec!["--custom-dry".to_string()],
            passthrough_subcommands: vec![SubcommandPattern::Multi(vec![
                "develop".to_string(),
                "--command".to_string(),
            ])],
            ..subcmd_rule
        };
        assert!(should_gate_invocation("nix", &s(&["fmt"]), &no_builtin));
        assert!(should_gate_invocation(
            "nix",
            &s(&["build", "--dry-run"]),
            &no_builtin
        ));
        assert!(!should_gate_invocation(
            "nix",
            &s(&["build", "--custom-dry"]),
            &no_builtin
        ));
        assert!(!should_gate_invocation(
            "nix",
            &s(&["develop", ".#dev", "--command", "true"]),
            &no_builtin
        ));
    }

    #[test]
    fn resolve_shim_priority_class_demotes_direnv_and_promotes_interactive_tty() {
        let s = |xs: &[&str]| xs.iter().map(|x| (*x).to_string()).collect::<Vec<_>>();
        let no_env = |_: &str| false;
        let direnv_env = |k: &str| k == "DIRENV_IN_ENVRC";

        let rule = ShimToolConfig {
            subcommands: vec![
                SubcommandPattern::Single("build".to_string()),
                SubcommandPattern::Multi(vec!["flake".to_string(), "check".to_string()]),
            ],
            ..ShimToolConfig::default()
        };

        // 1. `.direnv/` out-link argument demotes to Batch even when TTY is true.
        let direnv_args = s(&[
            "build",
            "--out-link",
            "/repo/.direnv/flake-profile-abc",
            ".#devShells",
        ]);
        let ctx_direnv_arg = ShimInvocationContext {
            tool: "nix",
            args: &direnv_args,
            env_class: None,
            env_present: &no_env,
            ancestors: &[],
            is_interactive_tty: true,
        };
        assert_eq!(
            resolve_shim_priority_class(&ctx_direnv_arg, &rule),
            PriorityClass::Batch
        );

        // 2. `DIRENV_IN_ENVRC` env var demotes to Batch.
        let build_args = s(&["build", ".#default"]);
        let ctx_direnv_env = ShimInvocationContext {
            tool: "nix",
            args: &build_args,
            env_class: None,
            env_present: &direnv_env,
            ancestors: &[],
            is_interactive_tty: true,
        };
        assert_eq!(
            resolve_shim_priority_class(&ctx_direnv_env, &rule),
            PriorityClass::Batch
        );

        // 3. `direnv` ancestor demotes to Batch.
        let direnv_ancestors = s(&["nix", "sh", "direnv", "zed"]);
        let ctx_direnv_ancestor = ShimInvocationContext {
            tool: "nix",
            args: &build_args,
            env_class: None,
            env_present: &no_env,
            ancestors: &direnv_ancestors,
            is_interactive_tty: false,
        };
        assert_eq!(
            resolve_shim_priority_class(&ctx_direnv_ancestor, &rule),
            PriorityClass::Batch
        );

        // 4. Interactive TTY without direnv signals promotes to Interactive.
        let check_args = s(&["flake", "check"]);
        let ctx_tty = ShimInvocationContext {
            tool: "nix",
            args: &check_args,
            env_class: None,
            env_present: &no_env,
            ancestors: &s(&["nix", "zsh"]),
            is_interactive_tty: true,
        };
        assert_eq!(
            resolve_shim_priority_class(&ctx_tty, &rule),
            PriorityClass::Interactive
        );

        // 5. Non-TTY non-direnv invocation (e.g., agent PR check) stays Normal (ahead of Batch).
        let ctx_agent = ShimInvocationContext {
            tool: "nix",
            args: &check_args,
            env_class: None,
            env_present: &no_env,
            ancestors: &s(&["nix", "sh"]),
            is_interactive_tty: false,
        };
        assert_eq!(
            resolve_shim_priority_class(&ctx_agent, &rule),
            PriorityClass::Normal
        );

        // 6. Explicit FLOODGATE_CLASS (including `bulk` alias) wins over everything.
        let ctx_env_override = ShimInvocationContext {
            tool: "nix",
            args: &check_args,
            env_class: Some("bulk"),
            env_present: &no_env,
            ancestors: &[],
            is_interactive_tty: true,
        };
        assert_eq!(
            resolve_shim_priority_class(&ctx_env_override, &rule),
            PriorityClass::Batch
        );

        // 7. Custom `class_rules` take precedence over built-in rules.
        let custom_rule = ShimToolConfig {
            class_rules: vec![
                ShimClassRule {
                    class: PriorityClass::Interactive,
                    subcommands: vec![SubcommandPattern::Multi(vec![
                        "flake".to_string(),
                        "check".to_string(),
                    ])],
                    args_contain: Vec::new(),
                    ancestors: Vec::new(),
                    env_present: Vec::new(),
                    tty: None,
                },
                ShimClassRule {
                    class: PriorityClass::Batch,
                    subcommands: Vec::new(),
                    args_contain: vec!["--bulk-tag".to_string()],
                    ancestors: Vec::new(),
                    env_present: Vec::new(),
                    tty: None,
                },
            ],
            ..rule
        };
        assert_eq!(
            resolve_shim_priority_class(&ctx_agent, &custom_rule),
            PriorityClass::Interactive
        );
    }

    #[test]
    fn extract_tool_and_subcommand_parses_nix_and_cargo_flags() {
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

        let simple_cmd: Vec<String> = ["cargo", "test", "--all-targets"]
            .iter()
            .map(|s| (*s).to_string())
            .collect();
        assert_eq!(
            extract_tool_and_subcommand(&simple_cmd, None),
            (Some("cargo".to_string()), Some("test".to_string()))
        );
    }
}
