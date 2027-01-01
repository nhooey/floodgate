//! Pure, single-pass foreign-tool argv scanner, `(flag, arity)` lookup tables,
//! realized Nix store-path validator, and `Passthrough | FastLane | Gate` decision table.
//!
//! This module contains zero filesystem, environment, process, or clock I/O; the thin
//! shell in `crate::shim` injects environment lookups and single-step path probes.

use crate::core::PriorityClass;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::fmt;
use std::path::{Component, Path, PathBuf};

/// Default Nix store root prefix used for realized store-path passthrough validation.
pub const DEFAULT_NIX_STORE_PREFIX: &str = "/nix/store";

/// Maximum number of symlink redirects followed when validating realized store paths.
pub const MAX_SYMLINK_HOPS: usize = 8;

const fn serde_true() -> bool {
    true
}

fn is_true(v: &bool) -> bool {
    *v
}

/// Subcommand trigger pattern for a shimmed tool: either a single token (`"build"`, `"--build"`)
/// or a multi-word sequence (`["flake", "check"]`, `["develop", "--command"]`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SubcommandPattern {
    Single(String),
    Multi(Vec<String>),
}

impl SubcommandPattern {
    /// Return the pattern tokens as a vector of string slices.
    pub fn tokens(&self) -> Vec<&str> {
        match self {
            Self::Single(s) => vec![s.as_str()],
            Self::Multi(items) => items.iter().map(String::as_str).collect(),
        }
    }

    /// Format the pattern tokens as a space-delimited label for match reasons.
    pub fn display_label(&self) -> String {
        match self {
            Self::Single(s) => s.clone(),
            Self::Multi(items) => items.join(" "),
        }
    }
}

/// Conditional priority-class override rule for a shimmed tool.
///
/// A rule matches when all specified predicates match (logical AND across fields, logical OR
/// within each list field). The first matching rule selects `class`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct ShimClassRule {
    /// Priority class assigned when this rule matches (`interactive`, `normal`, `batch`/`bulk`, `idle`).
    pub class: PriorityClass,

    /// Optional subcommand patterns that must match (any pattern satisfies).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub subcommands: Vec<SubcommandPattern>,

    /// Optional substrings that must appear in at least one argument before `--`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub args_contain: Vec<String>,

    /// Optional ancestor process names (normalized basename) where any match satisfies.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ancestors: Vec<String>,

    /// Optional environment variable names that must be set and non-empty (any match satisfies).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub env_present: Vec<String>,

    /// Optional interactive terminal requirement (`true` requires TTY, `false` requires non-TTY).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tty: Option<bool>,
}

impl ShimClassRule {
    pub fn has_predicate(&self) -> bool {
        !self.subcommands.is_empty()
            || !self.args_contain.is_empty()
            || !self.ancestors.is_empty()
            || !self.env_present.is_empty()
            || self.tty.is_some()
    }
}

/// Configuration for a single tool shimmed via `floodgate`'s multi-call `argv[0]` dispatcher.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct ShimToolConfig {
    /// Subcommand sequences that trigger heavy gating (e.g. `["build", ["flake", "check"]]`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub subcommands: Vec<SubcommandPattern>,

    /// Subcommand sequences routed to the bounded fast lane (e.g. `["check"]` for `cargo`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fast_lane_subcommands: Vec<SubcommandPattern>,

    /// Subcommand sequences that bypass gating immediately (overrides `fast_lane_subcommands`,
    /// `subcommands`, and `match_all`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub passthrough_subcommands: Vec<SubcommandPattern>,

    /// Flags (before `--`) that bypass gating immediately (e.g. `"--dry-run"`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub passthrough_flags: Vec<String>,

    /// Apply built-in lightweight passthrough rules (including realized `/nix/store/` `nix build`
    /// GC-root passthrough) for known tools (default: true).
    #[serde(default = "serde_true", skip_serializing_if = "is_true")]
    pub builtin_passthrough: bool,

    /// When true, gate every invocation of this tool regardless of arguments (except passthroughs
    /// and fast-lane subcommands).
    #[serde(default)]
    pub match_all: bool,

    /// Flags that consume a fixed number of following value tokens (`0`, `1`, or `2`, e.g.
    /// `{"--option": 2, "-C": 1}`). Merged on top of built-in tool flag arity tables.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub value_flags: BTreeMap<String, usize>,

    /// Skip leading `+...` tokens (such as Cargo toolchain selectors like `+nightly`).
    #[serde(default = "serde_true")]
    pub skip_plus_prefix: bool,

    /// Default priority class when `FLOODGATE_CLASS` is not set and no class rule matches.
    #[serde(default)]
    pub class: PriorityClass,

    /// Ordered priority-class override rules evaluated before built-in rules and `class`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub class_rules: Vec<ShimClassRule>,

    /// Apply built-in bulk/interactive priority rules (promote interactive TTY invocations and
    /// TTY-attached `direnv` runs to `interactive`, and demote headless `direnv` / `.direnv`
    /// automation to `batch`; default: true).
    #[serde(default = "serde_true", skip_serializing_if = "is_true")]
    pub builtin_class_rules: bool,

    /// Whether to inject GNU Make 4.4 FIFO jobserver flags (`MAKEFLAGS` / `CARGO_MAKEFLAGS`).
    #[serde(default)]
    pub inject_jobserver: bool,

    /// Per-tool environment variable overrides (`${SLOTS}` expanded; `null` unsets the variable).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, Option<String>>,

    /// Optional extra arguments appended when invoking this shimmed tool (`${SLOTS}` expanded).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub args: Vec<String>,
}

impl Default for ShimToolConfig {
    fn default() -> Self {
        Self {
            subcommands: Vec::new(),
            fast_lane_subcommands: Vec::new(),
            passthrough_subcommands: Vec::new(),
            passthrough_flags: Vec::new(),
            builtin_passthrough: true,
            match_all: false,
            value_flags: BTreeMap::new(),
            skip_plus_prefix: true,
            class: PriorityClass::Normal,
            class_rules: Vec::new(),
            builtin_class_rules: true,
            inject_jobserver: false,
            env: BTreeMap::new(),
            args: Vec::new(),
        }
    }
}

/// A parsed flag occurrence recorded during the single-pass argv scan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedFlag {
    /// Flag name with any `=value` suffix stripped (e.g. `"--log-format"`, `"-o"`).
    pub name: String,
    /// Value tokens consumed by this flag (empty for arity 0, 1 for `--flag=value` or arity 1,
    /// 2 for arity 2), preserving raw `OsString` bytes.
    pub values: Vec<OsString>,
    /// Number of positional tokens seen before this flag.
    pub after_positionals: usize,
}

/// Structured result of a single-pass scan over a foreign tool's `argv[1..]`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ParsedToolArgs {
    /// Normalized tool basename (e.g. `"nix"`, `"cargo"`).
    pub tool: String,
    /// Leading `+toolchain` selector if present (e.g. `"+nightly"`).
    pub plus_prefix: Option<OsString>,
    /// Flags encountered before `--`, in encounter order.
    pub flags: Vec<ParsedFlag>,
    /// Non-flag positional arguments encountered before `--`, preserving raw `OsString`s.
    pub positionals: Vec<OsString>,
    /// Whether a `--` end-of-options sentinel was encountered.
    pub saw_double_dash: bool,
    /// Raw arguments appearing after `--`, preserving raw `OsString`s.
    pub trailing_args: Vec<OsString>,
    /// All raw arguments appearing before `--` (including flag values), preserving raw `OsString`s.
    pub raw_before_ddash: Vec<OsString>,
}

impl ParsedToolArgs {
    /// Return positional argument at `index` as UTF-8 if valid.
    pub fn positional_str(&self, index: usize) -> Option<&str> {
        self.positionals.get(index).and_then(|s| s.to_str())
    }

    /// Return `true` if any flag before `--` has exact normalized name `flag`.
    pub fn has_flag(&self, flag: &str) -> bool {
        self.flags.iter().any(|f| f.name == flag)
    }

    /// Normalized subcommand provenance string derived from `tool` and `positionals`
    /// (joining compound subcommands such as `nix flake check`, `cargo nextest run`,
    /// or `npm run build`).
    pub fn normalized_subcommand(&self) -> Option<String> {
        let first = self.positional_str(0)?;
        if let Some(second) = self.positional_str(1) {
            let is_compound = COMPOUND_SUBCOMMAND_LEADERS
                .iter()
                .any(|(t, leaders)| *t == self.tool && leaders.contains(&first));
            if is_compound {
                return Some(format!("{first} {second}"));
            }
        }
        Some(first.to_string())
    }

    /// Match a subcommand/flag pattern against this single-pass parsed representation.
    pub fn matches_pattern_tokens(&self, pattern: &[&str]) -> bool {
        if pattern.is_empty() {
            return false;
        }
        let mut pos_idx = 0usize;
        for &expected in pattern {
            if is_flag_token(expected) {
                let flag_found = if pos_idx == 0 {
                    self.flags
                        .iter()
                        .any(|f| f.name == expected && f.after_positionals == 0)
                } else {
                    self.flags
                        .iter()
                        .any(|f| f.name == expected && f.after_positionals >= pos_idx)
                };
                if !flag_found {
                    return false;
                }
            } else {
                if self.positional_str(pos_idx) != Some(expected) {
                    return false;
                }
                pos_idx += 1;
            }
        }
        true
    }
}

/// Parameters for a heavy gated shim invocation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GateSpec {
    pub priority: PriorityClass,
}

/// Classification outcome for a shimmed tool invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShimDecision {
    /// Bypass daemon gating completely and `execvp` the real binary directly.
    Passthrough,
    /// Eligible for the bounded fast lane (short commands such as `cargo check`).
    FastLane,
    /// Acquire a heavy admission slot from the daemon.
    Gate(GateSpec),
}

impl ShimDecision {
    /// Stable lowercase identifier emitted by `floodgate shim --dry-run [--json]`.
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Passthrough => "passthrough",
            Self::FastLane => "fast-lane",
            Self::Gate(_) => "gate",
        }
    }
}

impl fmt::Display for ShimDecision {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Complete output of the single-pass shim classifier.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShimClassification {
    pub decision: ShimDecision,
    pub tool: String,
    pub subcommand: Option<String>,
    pub priority: PriorityClass,
    pub reason: String,
    pub parsed: ParsedToolArgs,
}

impl ShimClassification {
    /// Convert into the serializable dry-run diagnostic report.
    pub fn to_dry_run_report(&self) -> ShimDryRunReport {
        ShimDryRunReport {
            decision: self.decision.as_str().to_string(),
            tool: self.tool.clone(),
            subcommand: self.subcommand.clone(),
            priority: self.priority,
            reason: self.reason.clone(),
        }
    }
}

/// Serializable diagnostic output emitted by `floodgate shim <tool> --dry-run [--json]`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShimDryRunReport {
    pub decision: String,
    pub tool: String,
    pub subcommand: Option<String>,
    pub priority: PriorityClass,
    pub reason: String,
}

/// Format a [`ShimDryRunReport`] as either pretty JSON or key-value human output.
pub fn format_dry_run_report(
    report: &ShimDryRunReport,
    json: bool,
) -> Result<String, serde_json::Error> {
    if json {
        return serde_json::to_string_pretty(report);
    }
    let subcommand = report.subcommand.as_deref().unwrap_or("(none)");
    Ok(format!(
        "decision:   {}\ntool:       {}\nsubcommand: {}\npriority:   {}\nreason:     {}",
        report.decision, report.tool, subcommand, report.priority, report.reason
    ))
}

/// Single-step filesystem probe result injected from the shell for bounded symlink resolution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PathProbe {
    /// Path exists on disk and is a non-symlink entry (file, directory, etc.).
    Realized,
    /// Path is a symlink pointing to `target` (absolute or relative to the symlink's parent).
    Symlink(PathBuf),
    /// Path does not exist or cannot be inspected.
    Missing,
}

/// Pure invocation context supplied by the thin shell for shim classification.
pub struct ShimClassifyContext<'a> {
    pub env_class: Option<&'a str>,
    pub env_present: &'a dyn Fn(&str) -> bool,
    pub ancestors: &'a [String],
    pub is_interactive_tty: bool,
    pub is_stderr_tty: bool,
    pub cwd: Option<&'a Path>,
    pub probe_path: &'a dyn Fn(&Path) -> PathProbe,
    pub nix_store_prefix: &'a Path,
}

impl<'a> ShimClassifyContext<'a> {
    /// Convenience constructor using no env overrides, no ancestors, non-TTY, no realized paths,
    /// and `/nix/store` as the store prefix.
    pub fn minimal(
        env_present: &'a dyn Fn(&str) -> bool,
        probe_path: &'a dyn Fn(&Path) -> PathProbe,
    ) -> Self {
        Self {
            env_class: None,
            env_present,
            ancestors: &[],
            is_interactive_tty: false,
            is_stderr_tty: false,
            cwd: None,
            probe_path,
            nix_store_prefix: Path::new(DEFAULT_NIX_STORE_PREFIX),
        }
    }
}

/// Declarative per-tool `(flag, arity)` tables covering the 7 default tools and legacy Nix CLIs.
const NIX_FLAG_ARITIES: &[(&str, usize)] = &[
    // Arity 2
    ("--option", 2),
    ("--arg", 2),
    ("--argstr", 2),
    ("--override-input", 2),
    ("--override-flake", 2),
    // Arity 1
    ("--log-format", 1),
    ("--max-jobs", 1),
    ("-j", 1),
    ("--cores", 1),
    ("--eval-store", 1),
    ("--store", 1),
    ("--out-link", 1),
    ("-o", 1),
    ("-I", 1),
    ("--include", 1),
    ("--profile", 1),
    ("--file", 1),
    ("-f", 1),
    ("--expr", 1),
    ("-e", 1),
    ("--extra-experimental-features", 1),
    ("--experimental-features", 1),
    ("--inputs-from", 1),
    ("--update-input", 1),
    ("--system", 1),
    ("--builders", 1),
    ("--substituters", 1),
    ("--extra-substituters", 1),
    ("--access-tokens", 1),
    ("--attr", 1),
    ("-A", 1),
    ("--priority", 1),
    ("--timeout", 1),
    ("--max-silent-time", 1),
    ("--connect-timeout", 1),
    ("--stalled-download-timeout", 1),
    ("--min-free", 1),
    ("--max-free", 1),
    // Arity 0 (explicitly documented boolean flags)
    ("--dry-run", 0),
    ("--version", 0),
    ("--help", 0),
    ("-h", 0),
    ("--rebuild", 0),
    ("--impure", 0),
    ("--no-link", 0),
    ("--print-out-paths", 0),
    ("--json", 0),
    ("--raw", 0),
    ("--show-trace", 0),
    ("--print-build-logs", 0),
    ("-L", 0),
    ("--verbose", 0),
    ("-v", 0),
    ("--quiet", 0),
    ("--offline", 0),
    ("--refresh", 0),
    ("--keep-going", 0),
    ("-k", 0),
    ("--keep-failed", 0),
    ("-K", 0),
    ("--fallback", 0),
    ("--command", 0),
    ("-c", 0),
];

const NIX_LEGACY_FLAG_ARITIES: &[(&str, usize)] = &[
    ("--option", 2),
    ("--arg", 2),
    ("--argstr", 2),
    ("--out-link", 1),
    ("-o", 1),
    ("-I", 1),
    ("-A", 1),
    ("--attr", 1),
    ("--max-jobs", 1),
    ("-j", 1),
    ("--cores", 1),
    ("--log-format", 1),
    ("--eval-store", 1),
    ("--store", 1),
    ("--builders", 1),
    ("--substituters", 1),
    ("--timeout", 1),
    ("--max-silent-time", 1),
    ("-E", 1),
    ("--expr", 1),
    ("--add-root", 1),
    ("--dry-run", 0),
    ("--version", 0),
    ("--help", 0),
    ("--no-out-link", 0),
    ("--show-trace", 0),
    ("--check", 0),
    ("--repair", 0),
    ("--indirect", 0),
];

const CARGO_FLAG_ARITIES: &[(&str, usize)] = &[
    ("-C", 1),
    ("-p", 1),
    ("--package", 1),
    ("--manifest-path", 1),
    ("--target-dir", 1),
    ("--target", 1),
    ("--config", 1),
    ("--color", 1),
    ("-Z", 1),
    ("--profile", 1),
    ("--features", 1),
    ("-F", 1),
    ("--bin", 1),
    ("--example", 1),
    ("--test", 1),
    ("--bench", 1),
    ("--jobs", 1),
    ("-j", 1),
    ("--message-format", 1),
    ("--explain", 1),
    ("--toolchain", 1),
    ("--version", 0),
    ("-V", 0),
    ("--help", 0),
    ("-h", 0),
    ("--release", 0),
    ("--all-targets", 0),
    ("--all-features", 0),
    ("--no-default-features", 0),
    ("--workspace", 0),
    ("--lib", 0),
    ("--offline", 0),
    ("--frozen", 0),
    ("--locked", 0),
    ("--quiet", 0),
    ("-q", 0),
    ("--verbose", 0),
    ("-v", 0),
];

const NPM_FLAG_ARITIES: &[(&str, usize)] = &[
    ("--prefix", 1),
    ("-C", 1),
    ("--workspace", 1),
    ("-w", 1),
    ("--registry", 1),
    ("--cache", 1),
    ("--loglevel", 1),
    ("--userconfig", 1),
    ("--script-shell", 1),
    ("--omit", 1),
    ("--tag", 1),
    ("--otp", 1),
    ("--version", 0),
    ("-v", 0),
    ("--help", 0),
    ("-h", 0),
    ("--dry-run", 0),
    ("--workspaces", 0),
    ("--if-present", 0),
    ("--silent", 0),
    ("-s", 0),
    ("--json", 0),
];

const PNPM_FLAG_ARITIES: &[(&str, usize)] = &[
    ("--filter", 1),
    ("-F", 1),
    ("--filter-prod", 1),
    ("--dir", 1),
    ("-C", 1),
    ("--workspace-concurrency", 1),
    ("--reporter", 1),
    ("--loglevel", 1),
    ("--config", 1),
    ("--store-dir", 1),
    ("--version", 0),
    ("-v", 0),
    ("--help", 0),
    ("-h", 0),
    ("--dry-run", 0),
    ("-r", 0),
    ("--recursive", 0),
    ("--parallel", 0),
    ("--workspace-root", 0),
    ("-w", 0),
    ("--offline", 0),
    ("--frozen-lockfile", 0),
    ("--if-present", 0),
    ("--silent", 0),
    ("-s", 0),
];

const MAKE_FLAG_ARITIES: &[(&str, usize)] = &[
    ("-C", 1),
    ("--directory", 1),
    ("-f", 1),
    ("--file", 1),
    ("--makefile", 1),
    ("-I", 1),
    ("--include-dir", 1),
    ("-l", 1),
    ("--load-average", 1),
    ("--max-load", 1),
    ("-o", 1),
    ("--old-file", 1),
    ("--assume-old", 1),
    ("-W", 1),
    ("--what-if", 1),
    ("--new-file", 1),
    ("--assume-new", 1),
    ("--eval", 1),
    ("-O", 1),
    ("--output-sync", 1),
    ("--jobserver-auth", 1),
    ("-n", 0),
    ("--just-print", 0),
    ("--dry-run", 0),
    ("--recon", 0),
    ("-q", 0),
    ("--question", 0),
    ("-v", 0),
    ("--version", 0),
    ("-h", 0),
    ("--help", 0),
    ("-j", 0),
    ("--jobs", 0),
    ("-s", 0),
    ("--silent", 0),
    ("--quiet", 0),
    ("-k", 0),
    ("--keep-going", 0),
    ("-B", 0),
    ("--always-make", 0),
];

const PYTEST_FLAG_ARITIES: &[(&str, usize)] = &[
    ("-k", 1),
    ("-m", 1),
    ("-c", 1),
    ("-o", 1),
    ("--override-ini", 1),
    ("-n", 1),
    ("--numprocesses", 1),
    ("--rootdir", 1),
    ("--basetemp", 1),
    ("--junitxml", 1),
    ("--cov", 1),
    ("--cov-report", 1),
    ("--maxfail", 1),
    ("--tb", 1),
    ("--capture", 1),
    ("--log-level", 1),
    ("--log-cli-level", 1),
    ("--durations", 1),
    ("--ignore", 1),
    ("--ignore-glob", 1),
    ("--deselect", 1),
    ("-W", 1),
    ("--pythonwarnings", 1),
    ("-p", 1),
    ("--confcutdir", 1),
    ("--dist", 1),
    ("--collect-only", 0),
    ("--co", 0),
    ("--version", 0),
    ("-V", 0),
    ("--help", 0),
    ("-h", 0),
    ("--markers", 0),
    ("--fixtures", 0),
    ("--fixtures-per-test", 0),
    ("--setup-plan", 0),
    ("--setup-only", 0),
    ("-q", 0),
    ("--quiet", 0),
    ("-v", 0),
    ("--verbose", 0),
    ("-x", 0),
    ("--exitfirst", 0),
    ("-s", 0),
];

/// Two-word subcommand leaders whose second positional token identifies the concrete action
/// (for example `nix flake check`, `cargo nextest run`, or `npm run build`).
const COMPOUND_SUBCOMMAND_LEADERS: &[(&str, &[&str])] = &[
    (
        "nix",
        &["flake", "store", "profile", "registry", "nar", "derivation"],
    ),
    ("cargo", &["nextest", "llvm-cov", "hack", "deny"]),
    ("npm", &["run", "run-script"]),
    ("pnpm", &["run", "exec", "dlx", "store"]),
    ("git", &["worktree", "submodule", "stash", "remote"]),
];

/// Data-driven built-in lightweight passthrough definition for well-known tools.
struct BuiltinToolPassthrough {
    tool: &'static str,
    subcommands: &'static [&'static [&'static str]],
    flags: &'static [&'static str],
}

const BUILTIN_TOOL_PASSTHROUGHS: &[BuiltinToolPassthrough] = &[
    BuiltinToolPassthrough {
        tool: "nix",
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
        subcommands: &[],
        flags: &["--dry-run", "--version", "--help"],
    },
    BuiltinToolPassthrough {
        tool: "nix-shell",
        subcommands: &[],
        flags: &["--dry-run", "--version", "--help"],
    },
    BuiltinToolPassthrough {
        tool: "cargo",
        subcommands: &[],
        flags: &["--version", "-V", "--help", "-h"],
    },
    BuiltinToolPassthrough {
        tool: "npm",
        subcommands: &[],
        flags: &["--version", "-v", "--help", "-h", "--dry-run"],
    },
    BuiltinToolPassthrough {
        tool: "pnpm",
        subcommands: &[],
        flags: &["--version", "-v", "--help", "-h", "--dry-run"],
    },
    BuiltinToolPassthrough {
        tool: "make",
        subcommands: &[],
        flags: &[
            "-n",
            "--dry-run",
            "--just-print",
            "--recon",
            "-q",
            "--question",
            "--version",
            "-v",
            "--help",
            "-h",
        ],
    },
    BuiltinToolPassthrough {
        tool: "pytest",
        subcommands: &[],
        flags: &[
            "--collect-only",
            "--co",
            "--version",
            "-V",
            "--help",
            "-h",
            "--markers",
            "--fixtures",
            "--setup-plan",
        ],
    },
];

/// Flags on `nix build` that force evaluation or rebuilding even when a realized store path is
/// present as a positional argument.
const NIX_BUILD_FORCING_FLAGS: &[&str] = &[
    "--rebuild",
    "--expr",
    "-e",
    "-f",
    "--file",
    "--arg",
    "--argstr",
    "--override-input",
];

const BUILTIN_DIRENV_ANCESTORS: &[&str] = &["direnv", "nix-direnv"];
const BUILTIN_DIRENV_ENV_VARS: &[&str] = &["DIRENV_IN_ENVRC"];
const BUILTIN_BULK_ARG_SUBSTRINGS: &[&str] = &["/.direnv/", ".direnv/"];

/// Return the built-in `(flag, arity)` table for a normalized tool name.
pub fn builtin_flag_arities(tool: &str) -> &'static [(&'static str, usize)] {
    match tool {
        "nix" => NIX_FLAG_ARITIES,
        "nix-build" | "nix-shell" | "nix-instantiate" | "nix-env" => NIX_LEGACY_FLAG_ARITIES,
        "cargo" => CARGO_FLAG_ARITIES,
        "npm" => NPM_FLAG_ARITIES,
        "pnpm" => PNPM_FLAG_ARITIES,
        "make" | "gmake" => MAKE_FLAG_ARITIES,
        "pytest" => PYTEST_FLAG_ARITIES,
        _ => &[],
    }
}

fn builtin_passthrough_for(tool: &str) -> Option<&'static BuiltinToolPassthrough> {
    BUILTIN_TOOL_PASSTHROUGHS
        .iter()
        .find(|entry| entry.tool == tool)
}

fn lookup_flag_arity(tool: &str, flag: &str, extra_value_flags: &BTreeMap<String, usize>) -> usize {
    if let Some(&arity) = extra_value_flags.get(flag) {
        return arity;
    }
    builtin_flag_arities(tool)
        .iter()
        .find_map(|&(f, arity)| (f == flag).then_some(arity))
        .unwrap_or(0)
}

fn is_flag_token(token: &str) -> bool {
    token.starts_with('-') && token != "-"
}

fn is_plus_prefix_token(token: &str) -> bool {
    token.starts_with('+') && token.len() > 1
}

fn normalize_tool_name(raw: &str) -> String {
    Path::new(raw)
        .file_name()
        .and_then(OsStr::to_str)
        .unwrap_or(raw)
        .trim()
        .to_string()
}

/// Scan `args` (`argv[1..]`) in a single pass using the tool's declarative `(flag, arity)` table
/// merged with `extra_value_flags`.
///
/// Preserves raw `OsString` arguments across `positionals`, `flags[..].values`, `trailing_args`,
/// and `raw_before_ddash`.
pub fn parse_tool_args(
    tool: &str,
    args: &[OsString],
    extra_value_flags: &BTreeMap<String, usize>,
    skip_plus_prefix: bool,
) -> ParsedToolArgs {
    let norm_tool = normalize_tool_name(tool);
    let mut parsed = ParsedToolArgs {
        tool: norm_tool.clone(),
        ..ParsedToolArgs::default()
    };

    let mut i = 0usize;
    while i < args.len() {
        let raw = &args[i];
        if raw == "--" {
            parsed.saw_double_dash = true;
            parsed.trailing_args.extend_from_slice(&args[i + 1..]);
            break;
        }

        parsed.raw_before_ddash.push(raw.clone());

        if let Some(token) = raw.to_str() {
            if skip_plus_prefix && parsed.positionals.is_empty() && is_plus_prefix_token(token) {
                if parsed.plus_prefix.is_none() {
                    parsed.plus_prefix = Some(raw.clone());
                }
                i += 1;
                continue;
            }

            if is_flag_token(token) {
                if token.starts_with("--") {
                    if let Some((name, val)) = token.split_once('=') {
                        parsed.flags.push(ParsedFlag {
                            name: name.to_string(),
                            values: vec![OsString::from(val)],
                            after_positionals: parsed.positionals.len(),
                        });
                        i += 1;
                        continue;
                    }
                }

                let arity = lookup_flag_arity(&norm_tool, token, extra_value_flags);
                let end = i.saturating_add(1).saturating_add(arity).min(args.len());
                let mut values = Vec::with_capacity(end.saturating_sub(i + 1));
                for val in &args[i + 1..end] {
                    parsed.raw_before_ddash.push(val.clone());
                    values.push(val.clone());
                }
                parsed.flags.push(ParsedFlag {
                    name: token.to_string(),
                    values,
                    after_positionals: parsed.positionals.len(),
                });
                i = end;
                continue;
            }
        } else {
            // Non-UTF-8 token: check whether it starts with `--name=<non-utf8>` using safe encoded bytes.
            let bytes = raw.as_encoded_bytes();
            if bytes.starts_with(b"--") {
                if let Some(eq_idx) = bytes.iter().position(|&b| b == b'=') {
                    if let Ok(name) = std::str::from_utf8(&bytes[..eq_idx]) {
                        parsed.flags.push(ParsedFlag {
                            name: name.to_string(),
                            values: vec![raw.clone()],
                            after_positionals: parsed.positionals.len(),
                        });
                        i += 1;
                        continue;
                    }
                }
            }
        }

        parsed.positionals.push(raw.clone());
        i += 1;
    }

    parsed
}

/// Extract normalized `(tool, subcommand)` provenance fields from a command vector (`argv[0..]`)
/// and optional `argv[0]` shim name using the single-pass scanner.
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
    let tool = normalize_tool_name(raw_tool);
    if tool.is_empty() {
        return (None, None);
    }

    let os_args: Vec<OsString> = command
        .get(1..)
        .unwrap_or(&[])
        .iter()
        .map(OsString::from)
        .collect();
    let parsed = parse_tool_args(&tool, &os_args, &BTreeMap::new(), true);
    let subcommand = parsed.normalized_subcommand();
    (Some(tool), subcommand)
}

/// Return `true` when `b` belongs to the 32-character Nix base32 alphabet
/// (`0123456789abcdfghijklmnpqrsvwxyz` — lowercase digits and letters excluding `e`, `o`, `t`, `u`).
const fn is_nixbase32_byte(b: u8) -> bool {
    matches!(
        b,
        b'0'..=b'9' | b'a'..=b'd' | b'f'..=b'n' | b'p'..=b's' | b'v'..=b'z'
    )
}

fn is_valid_nixbase32_store_entry(entry: &str) -> bool {
    if entry.len() < 34 {
        return false;
    }
    let bytes = entry.as_bytes();
    if bytes[32] != b'-' {
        return false;
    }
    if !bytes[..32].iter().all(|&b| is_nixbase32_byte(b)) {
        return false;
    }
    let name = &entry[33..];
    if name.is_empty() || name.starts_with('.') || name.ends_with(".drv") || name.contains(".drv^")
    {
        return false;
    }
    name.bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.' | b'_' | b'?' | b'='))
}

/// Return `true` when `path` is a valid realized `/nix/store/<32-nixbase32>-<name>` path
/// (rejecting `.drv` suffixes, `.drv^` output selectors, invalid base32 chars, and subpaths).
pub fn is_nixbase32_store_path(path: &str) -> bool {
    is_nixbase32_store_path_in(Path::new(path), Path::new(DEFAULT_NIX_STORE_PREFIX))
}

/// Pure store-path validator parameterized by `store_prefix` (defaults to `/nix/store` in
/// production; accepts a temp store root in real-filesystem integration tests).
pub fn is_nixbase32_store_path_in(path: &Path, store_prefix: &Path) -> bool {
    let Some(raw) = path.to_str() else {
        return false;
    };
    if raw.ends_with(".drv") || raw.contains(".drv^") {
        return false;
    }
    let Ok(rel) = path.strip_prefix(store_prefix) else {
        return false;
    };
    let mut comps = rel.components();
    let Some(Component::Normal(entry_os)) = comps.next() else {
        return false;
    };
    if comps.next().is_some() {
        return false;
    }
    let Some(entry) = entry_os.to_str() else {
        return false;
    };
    is_valid_nixbase32_store_entry(entry)
}

/// Pure lexical path normalization collapsing `.` and `..` without touching the filesystem.
fn normalize_lexical_path(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::Prefix(p) => out.push(p.as_os_str()),
            Component::RootDir => out.push(comp.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                if matches!(out.components().next_back(), Some(Component::Normal(_))) {
                    out.pop();
                } else if !out.has_root() {
                    out.push(comp.as_os_str());
                }
            }
            Component::Normal(seg) => out.push(seg),
        }
    }
    out
}

/// Pure bounded symlink resolver following at most [`MAX_SYMLINK_HOPS`] (8) redirects.
///
/// Relative starting paths are anchored against `cwd` when supplied; relative symlink targets
/// are resolved against the symlink's parent directory. Returns `Some(final_path)` only when
/// a non-symlink realized entry is reached within 8 hops; returns `None` on missing/dangling
/// paths or cycles/chains exceeding 8 hops.
pub fn resolve_bounded_path<F>(start: &Path, cwd: Option<&Path>, mut probe: F) -> Option<PathBuf>
where
    F: FnMut(&Path) -> PathProbe,
{
    let initial = if start.is_absolute() {
        normalize_lexical_path(start)
    } else if let Some(base) = cwd {
        normalize_lexical_path(&base.join(start))
    } else {
        normalize_lexical_path(start)
    };

    let mut current = initial;
    for hop in 0..=MAX_SYMLINK_HOPS {
        match probe(&current) {
            PathProbe::Realized => return Some(current),
            PathProbe::Missing => return None,
            PathProbe::Symlink(target) => {
                if hop == MAX_SYMLINK_HOPS {
                    return None;
                }
                let next = if target.is_absolute() {
                    target
                } else {
                    current
                        .parent()
                        .map_or_else(|| target.clone(), |p| p.join(&target))
                };
                current = normalize_lexical_path(&next);
            }
        }
    }
    None
}

fn is_realized_nix_build_passthrough(
    parsed: &ParsedToolArgs,
    ctx: &ShimClassifyContext<'_>,
) -> bool {
    if parsed.tool != "nix" || parsed.positional_str(0) != Some("build") {
        return false;
    }

    // Any build-forcing flag disables realized store-path passthrough.
    if parsed
        .flags
        .iter()
        .any(|f| NIX_BUILD_FORCING_FLAGS.contains(&f.name.as_str()))
    {
        return false;
    }

    // Targets are all positionals after `build` plus any trailing installables after `--`.
    let targets: Vec<&OsStr> = parsed
        .positionals
        .iter()
        .skip(1)
        .chain(parsed.trailing_args.iter())
        .map(OsString::as_os_str)
        .collect();
    if targets.is_empty() {
        return false;
    }

    targets.into_iter().all(|target| {
        if let Some(s) = target.to_str() {
            if s.ends_with(".drv") || s.contains(".drv^") {
                return false;
            }
        }
        resolve_bounded_path(Path::new(target), ctx.cwd, ctx.probe_path)
            .is_some_and(|resolved| is_nixbase32_store_path_in(&resolved, ctx.nix_store_prefix))
    })
}

/// Parse an optional `FLOODGATE_CLASS` environment value.
pub fn parse_env_priority_class_opt(raw: Option<&str>) -> Option<PriorityClass> {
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

fn normalize_process_name(raw: &str) -> String {
    let trimmed = raw.trim();
    let base = trimmed.rsplit('/').next().unwrap_or(trimmed);
    base.trim_start_matches('-').to_ascii_lowercase()
}

fn matches_ancestor_list(comm: &str, list: &[String]) -> bool {
    let needle = normalize_process_name(comm);
    if needle.is_empty() {
        return false;
    }
    list.iter()
        .any(|entry| normalize_process_name(entry) == needle)
}

fn matches_class_rule(
    parsed: &ParsedToolArgs,
    ctx: &ShimClassifyContext<'_>,
    class_rule: &ShimClassRule,
) -> bool {
    if !class_rule.subcommands.is_empty()
        && !class_rule
            .subcommands
            .iter()
            .any(|pat| parsed.matches_pattern_tokens(&pat.tokens()))
    {
        return false;
    }
    if !class_rule.args_contain.is_empty() {
        let matched = parsed.raw_before_ddash.iter().any(|arg| {
            let text = arg.to_string_lossy();
            class_rule
                .args_contain
                .iter()
                .any(|needle| text.contains(needle.as_str()))
        });
        if !matched {
            return false;
        }
    }
    if !class_rule.ancestors.is_empty()
        && !ctx
            .ancestors
            .iter()
            .any(|comm| matches_ancestor_list(comm, &class_rule.ancestors))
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

fn is_builtin_direnv_context(ctx: &ShimClassifyContext<'_>) -> bool {
    BUILTIN_DIRENV_ENV_VARS
        .iter()
        .any(|var| (ctx.env_present)(var))
        || ctx.ancestors.iter().any(|comm| {
            let needle = normalize_process_name(comm);
            BUILTIN_DIRENV_ANCESTORS.contains(&needle.as_str())
        })
}

fn has_builtin_bulk_arg(parsed: &ParsedToolArgs) -> bool {
    parsed.raw_before_ddash.iter().any(|arg| {
        let text = arg.to_string_lossy();
        text == ".direnv"
            || BUILTIN_BULK_ARG_SUBSTRINGS
                .iter()
                .any(|needle| text.contains(needle))
    })
}

/// Resolve priority class from already-parsed args and invocation context.
pub fn resolve_priority_class(
    parsed: &ParsedToolArgs,
    ctx: &ShimClassifyContext<'_>,
    rule: &ShimToolConfig,
) -> PriorityClass {
    if let Some(explicit) = parse_env_priority_class_opt(ctx.env_class) {
        return explicit;
    }
    for class_rule in &rule.class_rules {
        if matches_class_rule(parsed, ctx, class_rule) {
            return class_rule.class;
        }
    }
    if rule.builtin_class_rules {
        if is_builtin_direnv_context(ctx) {
            return if ctx.is_stderr_tty {
                if rule.class == PriorityClass::Normal {
                    PriorityClass::Interactive
                } else {
                    rule.class
                }
            } else {
                PriorityClass::Batch
            };
        }
        if has_builtin_bulk_arg(parsed) {
            return PriorityClass::Batch;
        }
        if rule.class == PriorityClass::Normal && ctx.is_interactive_tty {
            return PriorityClass::Interactive;
        }
    }
    rule.class
}

/// Single-pass shim classifier mapping `(tool, args, rule, ctx)` through the pure decision table
/// to [`ShimClassification`].
///
/// Precedence:
/// 1. Configured `passthrough_flags` -> `Passthrough`
/// 2. Configured `passthrough_subcommands` -> `Passthrough`
/// 3. Built-in tool `flags` / `subcommands` (when `rule.builtin_passthrough` is true) -> `Passthrough`
/// 4. Realized `/nix/store/<32-nixbase32>-<name>` `nix build` targets (when `rule.builtin_passthrough`
///    is true, positionals are non-empty, and no build-forcing flags are set) -> `Passthrough`
///    (`reason = "realized-store-path"`, never demoted to `Batch`)
/// 5. Configured `fast_lane_subcommands` -> `FastLane`
/// 6. Configured `subcommands` or `match_all` -> `Gate(GateSpec)`
/// 7. Fallback -> `Passthrough` (`reason = "unmatched-subcommand"`)
pub fn classify_shim_invocation(
    tool: &str,
    args: &[OsString],
    rule: &ShimToolConfig,
    ctx: &ShimClassifyContext<'_>,
) -> ShimClassification {
    let parsed = parse_tool_args(tool, args, &rule.value_flags, rule.skip_plus_prefix);
    let norm_tool = parsed.tool.clone();
    let subcommand = parsed.normalized_subcommand();

    let passthrough = |reason: String| {
        let priority = parse_env_priority_class_opt(ctx.env_class).unwrap_or(rule.class);
        ShimClassification {
            decision: ShimDecision::Passthrough,
            tool: norm_tool.clone(),
            subcommand: subcommand.clone(),
            priority,
            reason,
            parsed: parsed.clone(),
        }
    };

    // 1. Configured passthrough flags.
    if let Some(flag) = rule.passthrough_flags.iter().find(|f| parsed.has_flag(f)) {
        return passthrough(format!("passthrough-flag:{flag}"));
    }

    // 2. Configured passthrough subcommands.
    if let Some(pat) = rule
        .passthrough_subcommands
        .iter()
        .find(|p| parsed.matches_pattern_tokens(&p.tokens()))
    {
        return passthrough(format!("passthrough-subcommand:{}", pat.display_label()));
    }

    // 3. Built-in tool passthrough flags and subcommands.
    if rule.builtin_passthrough {
        if let Some(builtin) = builtin_passthrough_for(&norm_tool) {
            if let Some(&flag) = builtin.flags.iter().find(|&&f| parsed.has_flag(f)) {
                return passthrough(format!("builtin-passthrough-flag:{flag}"));
            }
            if let Some(&pat) = builtin
                .subcommands
                .iter()
                .find(|&&p| parsed.matches_pattern_tokens(p))
            {
                return passthrough(format!("builtin-passthrough-subcommand:{}", pat.join(" ")));
            }
        }

        // 4. Realized local `/nix/store/` GC-root passthrough for `nix build`.
        if is_realized_nix_build_passthrough(&parsed, ctx) {
            return passthrough("realized-store-path".to_string());
        }
    }

    // 5. Configured fast-lane subcommands.
    if let Some(pat) = rule
        .fast_lane_subcommands
        .iter()
        .find(|p| parsed.matches_pattern_tokens(&p.tokens()))
    {
        let priority = resolve_priority_class(&parsed, ctx, rule);
        return ShimClassification {
            decision: ShimDecision::FastLane,
            tool: norm_tool,
            subcommand,
            priority,
            reason: format!("fast-lane-subcommand:{}", pat.display_label()),
            parsed,
        };
    }

    // 6. Configured heavy subcommands or `match_all`.
    if let Some(pat) = rule
        .subcommands
        .iter()
        .find(|p| parsed.matches_pattern_tokens(&p.tokens()))
    {
        let priority = resolve_priority_class(&parsed, ctx, rule);
        return ShimClassification {
            decision: ShimDecision::Gate(GateSpec { priority }),
            tool: norm_tool,
            subcommand,
            priority,
            reason: format!("gated-subcommand:{}", pat.display_label()),
            parsed,
        };
    }

    if rule.match_all {
        let priority = resolve_priority_class(&parsed, ctx, rule);
        return ShimClassification {
            decision: ShimDecision::Gate(GateSpec { priority }),
            tool: norm_tool,
            subcommand,
            priority,
            reason: "match-all".to_string(),
            parsed,
        };
    }

    // 7. Unmatched subcommand passes through without gating.
    passthrough("unmatched-subcommand".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn os_args(xs: &[&str]) -> Vec<OsString> {
        xs.iter().map(OsString::from).collect()
    }

    fn no_env(_: &str) -> bool {
        false
    }

    fn missing_probe(_: &Path) -> PathProbe {
        PathProbe::Missing
    }

    #[test]
    fn single_pass_scanner_handles_arity_0_1_2_equals_ddash_and_plus_prefix() {
        let empty = BTreeMap::new();

        // Arity 2 (--option), arity 1 (--log-format, --max-jobs), arity 0 (--impure), --flag=value.
        let parsed = parse_tool_args(
            "nix",
            &os_args(&[
                "--option",
                "warn-dirty",
                "false",
                "--log-format",
                "bar",
                "--max-jobs=4",
                "--impure",
                "build",
                ".#pkg",
                "--",
                "--dry-run",
            ]),
            &empty,
            false,
        );
        assert_eq!(parsed.tool, "nix");
        assert_eq!(parsed.positionals, os_args(&["build", ".#pkg"]));
        assert_eq!(parsed.normalized_subcommand().as_deref(), Some("build"));
        assert!(parsed.saw_double_dash);
        assert_eq!(parsed.trailing_args, os_args(&["--dry-run"]));
        assert!(!parsed.has_flag("--dry-run"));
        assert!(parsed.has_flag("--option"));
        assert!(parsed.has_flag("--log-format"));
        assert!(parsed.has_flag("--max-jobs"));
        assert!(parsed.has_flag("--impure"));
        assert_eq!(parsed.flags[0].values, os_args(&["warn-dirty", "false"]));
        assert_eq!(parsed.flags[1].values, os_args(&["bar"]));
        assert_eq!(parsed.flags[2].values, os_args(&["4"]));
        assert!(parsed.flags[3].values.is_empty());

        // Cargo +toolchain prefix and arity-1 flags before subcommand.
        let cargo = parse_tool_args(
            "cargo",
            &os_args(&["+nightly", "-p", "foo", "--target-dir", "target/x", "check"]),
            &empty,
            true,
        );
        assert_eq!(cargo.plus_prefix, Some(OsString::from("+nightly")));
        assert_eq!(cargo.positionals, os_args(&["check"]));
        assert_eq!(cargo.normalized_subcommand().as_deref(), Some("check"));

        // `--` stops scanning before any positional.
        let stopped = parse_tool_args("nix", &os_args(&["--", "build"]), &empty, false);
        assert!(stopped.positionals.is_empty());
        assert_eq!(stopped.trailing_args, os_args(&["build"]));
    }

    #[cfg(unix)]
    #[test]
    fn single_pass_scanner_preserves_non_utf8_osstrings_losslessly() {
        use std::os::unix::ffi::OsStringExt;

        let raw_non_utf8 = OsString::from_vec(vec![b'/', b't', b'm', b'p', b'/', 0xff, 0xfe]);
        let args = vec![
            OsString::from("build"),
            OsString::from("--out-link"),
            raw_non_utf8.clone(),
            raw_non_utf8.clone(),
            OsString::from("--"),
            raw_non_utf8.clone(),
        ];
        let parsed = parse_tool_args("nix", &args, &BTreeMap::new(), false);
        assert_eq!(parsed.positionals.len(), 2);
        assert_eq!(parsed.positionals[0], OsString::from("build"));
        assert_eq!(parsed.positionals[1], raw_non_utf8);
        assert_eq!(parsed.flags[0].name, "--out-link");
        assert_eq!(parsed.flags[0].values, vec![raw_non_utf8.clone()]);
        assert_eq!(parsed.trailing_args, vec![raw_non_utf8]);
    }

    #[test]
    fn baseline_four_false_passthroughs_and_fast_lane_classify_accurately() {
        let ctx = ShimClassifyContext::minimal(&no_env, &missing_probe);

        let nix_rule = ShimToolConfig {
            subcommands: vec![
                SubcommandPattern::Single("build".to_string()),
                SubcommandPattern::Single("develop".to_string()),
                SubcommandPattern::Multi(vec!["flake".to_string(), "check".to_string()]),
            ],
            skip_plus_prefix: false,
            ..ShimToolConfig::default()
        };

        // Former false passthrough #1: nix --log-format bar --max-jobs 4 build .#pkg
        let r1 = classify_shim_invocation(
            "nix",
            &os_args(&["--log-format", "bar", "--max-jobs", "4", "build", ".#pkg"]),
            &nix_rule,
            &ctx,
        );
        assert_eq!(
            r1.decision,
            ShimDecision::Gate(GateSpec {
                priority: PriorityClass::Normal
            })
        );
        assert_eq!(r1.tool, "nix");
        assert_eq!(r1.subcommand.as_deref(), Some("build"));

        // Former false passthrough #2: nix --eval-store auto build .#pkg
        let r2 = classify_shim_invocation(
            "nix",
            &os_args(&["--eval-store", "auto", "build", ".#pkg"]),
            &nix_rule,
            &ctx,
        );
        assert!(matches!(r2.decision, ShimDecision::Gate(_)));
        assert_eq!(r2.subcommand.as_deref(), Some("build"));

        // Former false passthrough #3: npm --prefix web run build
        let npm_rule = ShimToolConfig {
            subcommands: vec![SubcommandPattern::Multi(vec![
                "run".to_string(),
                "build".to_string(),
            ])],
            ..ShimToolConfig::default()
        };
        let r3 = classify_shim_invocation(
            "npm",
            &os_args(&["--prefix", "web", "run", "build"]),
            &npm_rule,
            &ctx,
        );
        assert!(matches!(r3.decision, ShimDecision::Gate(_)));
        assert_eq!(r3.tool, "npm");
        assert_eq!(r3.subcommand.as_deref(), Some("run build"));

        // Former false passthrough #4: pnpm --filter app build
        let pnpm_rule = ShimToolConfig {
            subcommands: vec![SubcommandPattern::Single("build".to_string())],
            ..ShimToolConfig::default()
        };
        let r4 = classify_shim_invocation(
            "pnpm",
            &os_args(&["--filter", "app", "build"]),
            &pnpm_rule,
            &ctx,
        );
        assert!(matches!(r4.decision, ShimDecision::Gate(_)));
        assert_eq!(r4.tool, "pnpm");
        assert_eq!(r4.subcommand.as_deref(), Some("build"));

        // Former fast-lane false heavy: cargo +nightly -p foo check
        let cargo_rule = ShimToolConfig {
            subcommands: vec![
                SubcommandPattern::Single("build".to_string()),
                SubcommandPattern::Single("test".to_string()),
            ],
            fast_lane_subcommands: vec![SubcommandPattern::Single("check".to_string())],
            ..ShimToolConfig::default()
        };
        let r5 = classify_shim_invocation(
            "cargo",
            &os_args(&["+nightly", "-p", "foo", "check"]),
            &cargo_rule,
            &ctx,
        );
        assert_eq!(r5.decision, ShimDecision::FastLane);
        assert_eq!(r5.tool, "cargo");
        assert_eq!(r5.subcommand.as_deref(), Some("check"));

        // Multi-word passthroughs: nix develop --command and nix flake metadata.
        let r6 = classify_shim_invocation(
            "nix",
            &os_args(&["develop", ".#analysis", "--command", "cargo", "test"]),
            &nix_rule,
            &ctx,
        );
        assert_eq!(r6.decision, ShimDecision::Passthrough);

        let r7 = classify_shim_invocation("nix", &os_args(&["flake", "metadata"]), &nix_rule, &ctx);
        assert_eq!(r7.decision, ShimDecision::Passthrough);
        assert_eq!(r7.subcommand.as_deref(), Some("flake metadata"));
    }

    #[test]
    fn nixbase32_store_path_validator_enforces_alphabet_length_and_drv_rejection() {
        // Exact 32-char nixbase32 alphabet.
        assert!(is_nixbase32_store_path(
            "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-hello-2.12.1"
        ));
        assert!(is_nixbase32_store_path(
            "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-devshell-env/"
        ));

        // Reject forbidden letters e, o, t, u and uppercase.
        for bad_char in ['e', 'o', 't', 'u', 'A', 'Z', '_'] {
            let hash: String = std::iter::repeat_n(bad_char, 32).collect();
            let path = format!("/nix/store/{hash}-pkg");
            assert!(!is_nixbase32_store_path(&path), "should reject {path}");
        }

        // Reject wrong length, missing name, .drv, .drv^out, subpaths, non-store prefixes.
        for rejected in [
            "/nix/store/0123456789abcdfghijklmnpqrsvwxy-short",
            "/nix/store/0123456789abcdfghijklmnpqrsvwxyz0-long",
            "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-",
            "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-hello.drv",
            "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-hello.drv^out",
            "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-hello.drv^dev,out",
            "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-hello/bin/hello",
            "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-.hidden",
            "/tmp/nix/store/0123456789abcdfghijklmnpqrsvwxyz-hello",
            ".#default",
            "nixpkgs#hello",
        ] {
            assert!(
                !is_nixbase32_store_path(rejected),
                "should reject {rejected}"
            );
        }
    }

    #[test]
    fn bounded_symlink_walk_accepts_8_hops_and_rejects_9_hops_and_cycles() {
        let realized = PathBuf::from("/nix/store/0123456789abcdfghijklmnpqrsvwxyz-devshell");
        let mut fs_map: BTreeMap<PathBuf, PathProbe> = BTreeMap::new();
        fs_map.insert(realized.clone(), PathProbe::Realized);

        // Build chain link0 -> link1 -> ... -> link8 -> realized (9 links total).
        // link1 -> ... -> link8 -> realized is 8 hops; link0 -> ... -> link8 -> realized is 9 hops.
        for idx in 0..8 {
            fs_map.insert(
                PathBuf::from(format!("/tmp/link{idx}")),
                PathProbe::Symlink(PathBuf::from(format!("/tmp/link{}", idx + 1))),
            );
        }
        fs_map.insert(
            PathBuf::from("/tmp/link8"),
            PathProbe::Symlink(realized.clone()),
        );

        // 2-node cycle.
        fs_map.insert(
            PathBuf::from("/tmp/cycle-a"),
            PathProbe::Symlink(PathBuf::from("/tmp/cycle-b")),
        );
        fs_map.insert(
            PathBuf::from("/tmp/cycle-b"),
            PathProbe::Symlink(PathBuf::from("/tmp/cycle-a")),
        );

        let probe = |p: &Path| fs_map.get(p).cloned().unwrap_or(PathProbe::Missing);

        // 0 hops (direct realized path)
        assert_eq!(
            resolve_bounded_path(&realized, None, probe),
            Some(realized.clone())
        );
        // 1 hop
        assert_eq!(
            resolve_bounded_path(Path::new("/tmp/link8"), None, probe),
            Some(realized.clone())
        );
        // Exactly 8 hops
        assert_eq!(
            resolve_bounded_path(Path::new("/tmp/link1"), None, probe),
            Some(realized)
        );
        // 9 hops -> rejected
        assert_eq!(
            resolve_bounded_path(Path::new("/tmp/link0"), None, probe),
            None
        );
        // Cycle -> rejected
        assert_eq!(
            resolve_bounded_path(Path::new("/tmp/cycle-a"), None, probe),
            None
        );
    }

    #[test]
    fn nix_build_realized_store_path_passthrough_and_build_forcing_flags() {
        let realized = "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-devshell";
        let drv = "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-devshell.drv";
        let gc_root = "/repo/.direnv/flake-profile-1";

        let mut fs_map: BTreeMap<PathBuf, PathProbe> = BTreeMap::new();
        fs_map.insert(PathBuf::from(realized), PathProbe::Realized);
        fs_map.insert(PathBuf::from(drv), PathProbe::Realized);
        fs_map.insert(
            PathBuf::from(gc_root),
            PathProbe::Symlink(PathBuf::from(realized)),
        );

        let probe = |p: &Path| fs_map.get(p).cloned().unwrap_or(PathProbe::Missing);
        let direnv_env = |k: &str| k == "DIRENV_IN_ENVRC";
        let ancestors = vec!["nix".to_string(), "direnv".to_string()];

        let ctx = ShimClassifyContext {
            env_class: None,
            env_present: &direnv_env,
            ancestors: &ancestors,
            is_interactive_tty: false,
            is_stderr_tty: false,
            cwd: Some(Path::new("/repo")),
            probe_path: &probe,
            nix_store_prefix: Path::new(DEFAULT_NIX_STORE_PREFIX),
        };
        let nix_rule = ShimToolConfig {
            subcommands: vec![SubcommandPattern::Single("build".to_string())],
            skip_plus_prefix: false,
            ..ShimToolConfig::default()
        };

        // Realized store path with --out-link .direnv/... passes through and is NOT Batch.
        let pass = classify_shim_invocation(
            "nix",
            &os_args(&[
                "build",
                "--out-link",
                "/repo/.direnv/flake-profile-2",
                realized,
            ]),
            &nix_rule,
            &ctx,
        );
        assert_eq!(pass.decision, ShimDecision::Passthrough);
        assert_eq!(pass.reason, "realized-store-path");
        assert_eq!(pass.priority, PriorityClass::Normal);

        // Symlinked GC root target passes through.
        let pass_link =
            classify_shim_invocation("nix", &os_args(&["build", gc_root]), &nix_rule, &ctx);
        assert_eq!(pass_link.decision, ShimDecision::Passthrough);
        assert_eq!(pass_link.reason, "realized-store-path");

        // Unbuilt .direnv evaluation remains Gate with Batch demotion.
        let gated_direnv = classify_shim_invocation(
            "nix",
            &os_args(&[
                "build",
                "--out-link",
                "/repo/.direnv/flake-profile-2",
                ".#devShells",
            ]),
            &nix_rule,
            &ctx,
        );
        assert_eq!(
            gated_direnv.decision,
            ShimDecision::Gate(GateSpec {
                priority: PriorityClass::Batch
            })
        );

        // Every build-forcing flag forces Gate even on a realized store path.
        for args in [
            &["build", "--rebuild", realized][..],
            &["build", "--expr", "1", realized],
            &["build", "-e", "1", realized],
            &["build", "-f", "default.nix", realized],
            &["build", "--file", "default.nix", realized],
            &["build", "--arg", "x", "1", realized],
            &["build", "--argstr", "x", "1", realized],
            &["build", "--override-input", "nixpkgs", "/tmp", realized],
            &["build", drv],
            &[
                "build",
                "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-devshell.drv^out",
            ],
            &["build"],
        ] {
            let res = classify_shim_invocation("nix", &os_args(args), &nix_rule, &ctx);
            assert!(
                matches!(res.decision, ShimDecision::Gate(_)),
                "expected Gate for `nix {}`, got {:?}",
                args.join(" "),
                res.decision
            );
        }
    }

    #[test]
    fn decision_table_covers_all_seven_default_tools_and_dry_run_formatting() {
        struct ToolCase<'a> {
            tool: &'a str,
            rule: ShimToolConfig,
            args: &'a [&'a str],
            expected_decision: &'a str,
            expected_sub: Option<&'a str>,
        }

        let ctx = ShimClassifyContext::minimal(&no_env, &missing_probe);
        let cases = [
            ToolCase {
                tool: "nix",
                rule: ShimToolConfig {
                    subcommands: vec![SubcommandPattern::Single("build".to_string())],
                    skip_plus_prefix: false,
                    ..ShimToolConfig::default()
                },
                args: &["--option", "warn-dirty", "false", "build", ".#pkg"],
                expected_decision: "gate",
                expected_sub: Some("build"),
            },
            ToolCase {
                tool: "cargo",
                rule: ShimToolConfig {
                    subcommands: vec![SubcommandPattern::Single("build".to_string())],
                    fast_lane_subcommands: vec![SubcommandPattern::Single("check".to_string())],
                    ..ShimToolConfig::default()
                },
                args: &["+nightly", "-p", "foo", "check"],
                expected_decision: "fast-lane",
                expected_sub: Some("check"),
            },
            ToolCase {
                tool: "npm",
                rule: ShimToolConfig {
                    subcommands: vec![SubcommandPattern::Multi(vec![
                        "run".to_string(),
                        "build".to_string(),
                    ])],
                    skip_plus_prefix: false,
                    ..ShimToolConfig::default()
                },
                args: &["-C", "web", "run", "build"],
                expected_decision: "gate",
                expected_sub: Some("run build"),
            },
            ToolCase {
                tool: "pnpm",
                rule: ShimToolConfig {
                    subcommands: vec![SubcommandPattern::Single("build".to_string())],
                    skip_plus_prefix: false,
                    ..ShimToolConfig::default()
                },
                args: &["-F", "app", "--dir", "packages", "build"],
                expected_decision: "gate",
                expected_sub: Some("build"),
            },
            ToolCase {
                tool: "nix-build",
                rule: ShimToolConfig {
                    match_all: true,
                    skip_plus_prefix: false,
                    ..ShimToolConfig::default()
                },
                args: &["--dry-run", "default.nix"],
                expected_decision: "passthrough",
                expected_sub: Some("default.nix"),
            },
            ToolCase {
                tool: "make",
                rule: ShimToolConfig {
                    match_all: true,
                    skip_plus_prefix: false,
                    ..ShimToolConfig::default()
                },
                args: &["-C", "sub", "all"],
                expected_decision: "gate",
                expected_sub: Some("all"),
            },
            ToolCase {
                tool: "pytest",
                rule: ShimToolConfig {
                    match_all: true,
                    skip_plus_prefix: false,
                    ..ShimToolConfig::default()
                },
                args: &["--collect-only", "tests/"],
                expected_decision: "passthrough",
                expected_sub: Some("tests/"),
            },
        ];

        for case in &cases {
            let res = classify_shim_invocation(case.tool, &os_args(case.args), &case.rule, &ctx);
            assert_eq!(
                res.decision.as_str(),
                case.expected_decision,
                "tool={} args={:?}",
                case.tool,
                case.args
            );
            assert_eq!(res.tool, case.tool);
            assert_eq!(res.subcommand.as_deref(), case.expected_sub);
            assert!(!res.reason.is_empty());

            let report = res.to_dry_run_report();
            let json = format_dry_run_report(&report, true).unwrap();
            let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
            assert_eq!(parsed["decision"], case.expected_decision);
            assert_eq!(parsed["tool"], case.tool);

            let human = format_dry_run_report(&report, false).unwrap();
            assert!(human.contains(&format!("decision:   {}", case.expected_decision)));
            assert!(human.contains(&format!("tool:       {}", case.tool)));
        }
    }

    #[test]
    fn direnv_tty_priority_and_nix_print_dev_env_fast_lane_classification() {
        let no_env = |_: &str| false;
        let direnv_env = |k: &str| k == "DIRENV_IN_ENVRC";
        let direnv_ancestors = ["nix".to_string(), "direnv".to_string()];
        let nix_direnv_ancestors = ["bash".to_string(), "nix-direnv".to_string()];

        let nix_rule = ShimToolConfig {
            subcommands: vec![
                SubcommandPattern::Single("build".to_string()),
                SubcommandPattern::Single("develop".to_string()),
            ],
            fast_lane_subcommands: vec![SubcommandPattern::Single("print-dev-env".to_string())],
            skip_plus_prefix: false,
            ..ShimToolConfig::default()
        };

        let print_dev_env_args = os_args(&[
            "--option",
            "warn-dirty",
            "false",
            "print-dev-env",
            "--profile",
            "/repo/.direnv/flake-profile-1",
            ".#devShells.aarch64-darwin.default",
        ]);
        let direnv_build_args = os_args(&[
            "build",
            "--out-link",
            "/repo/.direnv/flake-profile-1",
            ".#devShells",
        ]);

        // 1. TTY-attached direnv (`stdin` non-TTY, `stderr` TTY) via DIRENV_IN_ENVRC,
        // `direnv` ancestor, or `nix-direnv` ancestor classifies as Interactive even when
        // `.direnv/` paths appear in argv.
        for (label, env_fn, ancestors) in [
            (
                "DIRENV_IN_ENVRC",
                &direnv_env as &dyn Fn(&str) -> bool,
                &[][..],
            ),
            (
                "direnv ancestor",
                &no_env as &dyn Fn(&str) -> bool,
                &direnv_ancestors[..],
            ),
            (
                "nix-direnv ancestor",
                &no_env as &dyn Fn(&str) -> bool,
                &nix_direnv_ancestors[..],
            ),
        ] {
            let tty_ctx = ShimClassifyContext {
                env_class: None,
                env_present: env_fn,
                ancestors,
                is_interactive_tty: false,
                is_stderr_tty: true,
                cwd: None,
                probe_path: &missing_probe,
                nix_store_prefix: Path::new(DEFAULT_NIX_STORE_PREFIX),
            };

            let fast = classify_shim_invocation("nix", &print_dev_env_args, &nix_rule, &tty_ctx);
            assert_eq!(fast.decision, ShimDecision::FastLane, "{label}");
            assert_eq!(fast.subcommand.as_deref(), Some("print-dev-env"), "{label}");
            assert_eq!(fast.priority, PriorityClass::Interactive, "{label}");
            assert_eq!(fast.reason, "fast-lane-subcommand:print-dev-env", "{label}");

            let gated = classify_shim_invocation("nix", &direnv_build_args, &nix_rule, &tty_ctx);
            assert_eq!(
                gated.decision,
                ShimDecision::Gate(GateSpec {
                    priority: PriorityClass::Interactive,
                }),
                "{label}"
            );
            assert_eq!(gated.priority, PriorityClass::Interactive, "{label}");

            // 2. Headless/subagent direnv (`!is_stderr_tty`) remains Batch for both fast-lane
            // and heavy-gated invocations.
            let headless_ctx = ShimClassifyContext {
                is_stderr_tty: false,
                ..tty_ctx
            };
            let fast_headless =
                classify_shim_invocation("nix", &print_dev_env_args, &nix_rule, &headless_ctx);
            assert_eq!(fast_headless.decision, ShimDecision::FastLane, "{label}");
            assert_eq!(fast_headless.priority, PriorityClass::Batch, "{label}");

            let gated_headless =
                classify_shim_invocation("nix", &direnv_build_args, &nix_rule, &headless_ctx);
            assert_eq!(
                gated_headless.decision,
                ShimDecision::Gate(GateSpec {
                    priority: PriorityClass::Batch,
                }),
                "{label}"
            );
        }

        // 3. Non-direnv invocation with stdin non-TTY and stderr TTY stays Normal (no false
        // interactive promotion for piped commands).
        let piped_stderr_tty = ShimClassifyContext {
            env_class: None,
            env_present: &no_env,
            ancestors: &[],
            is_interactive_tty: false,
            is_stderr_tty: true,
            cwd: None,
            probe_path: &missing_probe,
            nix_store_prefix: Path::new(DEFAULT_NIX_STORE_PREFIX),
        };
        let piped_build = classify_shim_invocation(
            "nix",
            &os_args(&["build", ".#pkg"]),
            &nix_rule,
            &piped_stderr_tty,
        );
        assert_eq!(
            piped_build.decision,
            ShimDecision::Gate(GateSpec {
                priority: PriorityClass::Normal,
            })
        );
        let piped_print_dev_env = classify_shim_invocation(
            "nix",
            &os_args(&["print-dev-env"]),
            &nix_rule,
            &piped_stderr_tty,
        );
        assert_eq!(piped_print_dev_env.decision, ShimDecision::FastLane);
        assert_eq!(piped_print_dev_env.priority, PriorityClass::Normal);

        // 4. Explicit FLOODGATE_CLASS still takes precedence over TTY-attached direnv.
        let override_ctx = ShimClassifyContext {
            env_class: Some("batch"),
            env_present: &direnv_env,
            ancestors: &direnv_ancestors,
            is_interactive_tty: false,
            is_stderr_tty: true,
            cwd: None,
            probe_path: &missing_probe,
            nix_store_prefix: Path::new(DEFAULT_NIX_STORE_PREFIX),
        };
        let overridden =
            classify_shim_invocation("nix", &print_dev_env_args, &nix_rule, &override_ctx);
        assert_eq!(overridden.decision, ShimDecision::FastLane);
        assert_eq!(overridden.priority, PriorityClass::Batch);
    }
}
