//! Pure, single-pass foreign-tool argv scanner, `(flag, arity)` lookup tables,
//! realized Nix store-path validator, and `Passthrough | FastLane | Gate` decision table.
//!
//! This module contains zero filesystem, environment, process, or clock I/O; the thin
//! shell in `crate::shim` injects environment lookups and single-step path probes.

mod argv;
mod store_path;
mod tables;

pub use argv::{ParsedFlag, ParsedToolArgs, extract_tool_and_subcommand, parse_tool_args};
pub use store_path::{
    DEFAULT_NIX_STORE_PREFIX, MAX_SYMLINK_HOPS, PathProbe, is_nixbase32_store_path,
    is_nixbase32_store_path_in, resolve_bounded_path,
};
pub use tables::builtin_flag_arities;

use crate::core::PriorityClass;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fmt;
use std::path::Path;
use store_path::is_realized_nix_build_passthrough;
use tables::builtin_passthrough_for;

const fn serde_true() -> bool {
    true
}

fn is_true(v: &bool) -> bool {
    *v
}

const BUILTIN_DIRENV_ANCESTORS: &[&str] = &["direnv", "nix-direnv"];
const BUILTIN_DIRENV_ENV_VARS: &[&str] = &["DIRENV_IN_ENVRC"];
const BUILTIN_BULK_ARG_SUBSTRINGS: &[&str] = &["/.direnv/", ".direnv/"];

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
pub(super) fn os_args(xs: &[&str]) -> Vec<OsString> {
    xs.iter().map(OsString::from).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn no_env(_: &str) -> bool {
        false
    }

    fn missing_probe(_: &Path) -> PathProbe {
        PathProbe::Missing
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
