use crate::core::{
    BackfillPolicyConfig, Band, BudgetPolicyConfig, DEFAULT_OPAQUE_WORKER_TOOLS, DecompressBands,
    EventsPolicyConfig, HealthPolicyConfig, HysteresisConfig, HysteresisDurations,
    LegacyStaticConfig, LegacyStaticThresholds, MemoryPolicyConfig, PolicyConfig, PressureState,
    PriorityClass, PriorityPolicyConfig, QosTier, SamplingConfig, StarvationConfig,
    StateBudgetPolicy, SupervisorPolicyConfig, SwapHeadroomBands, SwapinBands, SwapoutBands,
    ThermalPolicyConfig,
};
use cli_plugin_config::{LoadSpec, Loaded, NamedYaml};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::time::Duration;

pub const APP_NAME: &str = "floodgate";
pub const CONFIG_SCHEMA_VERSION: u32 = 1;

/// Default process names recognized as potential GNU Make FIFO jobserver token holders.
pub const DEFAULT_BUILD_PROCESS_NAMES: &[&str] = &[
    "cargo", "rustc", "make", "gmake", "ninja", "cc1", "cc1plus", "clang", "clang++", "ld", "lld",
];

fn default_build_process_names() -> Vec<String> {
    DEFAULT_BUILD_PROCESS_NAMES
        .iter()
        .map(|s| (*s).to_string())
        .collect()
}

fn default_interactive_reserve() -> usize {
    2
}

/// Errors returned while loading or validating a YAML configuration file.
#[derive(Debug)]
pub enum ConfigError {
    Loader(cli_plugin_config::ConfigError),
    Yaml(serde_yaml_ng::Error),
    Validation(String),
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Loader(err) => write!(f, "{err}"),
            Self::Yaml(err) => write!(f, "invalid YAML config: {err}"),
            Self::Validation(msg) => write!(f, "invalid config: {msg}"),
        }
    }
}

impl std::error::Error for ConfigError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Loader(err) => Some(err),
            Self::Yaml(err) => Some(err),
            Self::Validation(_) => None,
        }
    }
}

impl From<cli_plugin_config::ConfigError> for ConfigError {
    fn from(value: cli_plugin_config::ConfigError) -> Self {
        Self::Loader(value)
    }
}

impl From<serde_yaml_ng::Error> for ConfigError {
    fn from(value: serde_yaml_ng::Error) -> Self {
        Self::Yaml(value)
    }
}

/// Resolve the default YAML config file path:
/// `$XDG_CONFIG_HOME/floodgate/config.yaml`, falling back to `~/.config/floodgate/config.yaml`.
pub fn default_config_path() -> Result<PathBuf, ConfigError> {
    cli_plugin_config::xdg_config_path(APP_NAME).map_err(ConfigError::from)
}

fn default_schema_version() -> u32 {
    CONFIG_SCHEMA_VERSION
}

fn default_tick() -> Duration {
    Duration::from_secs(1)
}

fn default_rate_window() -> Duration {
    Duration::from_secs(15)
}

fn default_warmup() -> Duration {
    Duration::from_secs(5)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SamplingSection {
    #[serde(with = "humantime_serde")]
    pub tick: Duration,
    #[serde(alias = "rate-window", with = "humantime_serde")]
    pub rate_window: Duration,
    #[serde(with = "humantime_serde")]
    pub warmup: Duration,
}

impl Default for SamplingSection {
    fn default() -> Self {
        Self {
            tick: default_tick(),
            rate_window: default_rate_window(),
            warmup: default_warmup(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct KernelLevelSection {
    pub warning: PressureState,
    pub critical: PressureState,
}

impl Default for KernelLevelSection {
    fn default() -> Self {
        Self {
            warning: PressureState::Elevated,
            critical: PressureState::Critical,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BandSpec {
    pub enter: f64,
    pub exit: f64,
}

impl From<BandSpec> for Band {
    fn from(value: BandSpec) -> Self {
        Self {
            enter: value.enter,
            exit: value.exit,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SwapinSection {
    pub elevated: BandSpec,
    pub pressured: BandSpec,
    pub critical: BandSpec,
}

impl Default for SwapinSection {
    fn default() -> Self {
        Self {
            elevated: BandSpec {
                enter: 4.0,
                exit: 1.0,
            },
            pressured: BandSpec {
                enter: 32.0,
                exit: 8.0,
            },
            critical: BandSpec {
                enter: 128.0,
                exit: 32.0,
            },
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SwapoutSection {
    pub elevated: BandSpec,
    pub pressured: BandSpec,
}

impl Default for SwapoutSection {
    fn default() -> Self {
        Self {
            elevated: BandSpec {
                enter: 16.0,
                exit: 4.0,
            },
            pressured: BandSpec {
                enter: 96.0,
                exit: 24.0,
            },
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SwapHeadroomSection {
    pub pressured: BandSpec,
    pub critical: BandSpec,
}

impl Default for SwapHeadroomSection {
    fn default() -> Self {
        Self {
            pressured: BandSpec {
                enter: 16.0,
                exit: 24.0,
            },
            critical: BandSpec {
                enter: 6.0,
                exit: 10.0,
            },
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DecompressSection {
    pub elevated: Option<BandSpec>,
    pub pressured: Option<BandSpec>,
    pub critical: Option<BandSpec>,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LegacyThresholdSpec {
    pub elevated: f64,
    pub pressured: f64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LegacyStaticSection {
    #[serde(alias = "compressor-ratio")]
    pub compressor_ratio: Option<LegacyThresholdSpec>,
    #[serde(alias = "swap-used-gib")]
    pub swap_used_gib: Option<LegacyThresholdSpec>,
}

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MemorySection {
    #[serde(alias = "kernel-level")]
    pub kernel_level: KernelLevelSection,
    #[serde(alias = "swapin-mib-per-s")]
    pub swapin_mib_per_s: SwapinSection,
    #[serde(alias = "swapout-mib-per-s")]
    pub swapout_mib_per_s: SwapoutSection,
    #[serde(alias = "swap-headroom-gib")]
    pub swap_headroom_gib: SwapHeadroomSection,
    #[serde(alias = "decompress-mib-per-s")]
    pub decompress_mib_per_s: Option<DecompressSection>,
    #[serde(alias = "legacy-static")]
    pub legacy_static: LegacyStaticSection,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ThermalSection {
    pub fair: PressureState,
    pub serious: PressureState,
    pub critical: PressureState,
}

impl Default for ThermalSection {
    fn default() -> Self {
        Self {
            fair: PressureState::Elevated,
            serious: PressureState::Pressured,
            critical: PressureState::Critical,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct EscalateDurationsSection {
    #[serde(with = "humantime_serde")]
    pub elevated: Duration,
    #[serde(with = "humantime_serde")]
    pub pressured: Duration,
    #[serde(with = "humantime_serde")]
    pub critical: Duration,
}

impl Default for EscalateDurationsSection {
    fn default() -> Self {
        Self {
            elevated: Duration::from_secs(3),
            pressured: Duration::from_secs(5),
            critical: Duration::from_secs(0),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RelaxDurationsSection {
    #[serde(with = "humantime_serde")]
    pub elevated: Duration,
    #[serde(with = "humantime_serde")]
    pub pressured: Duration,
    #[serde(with = "humantime_serde")]
    pub critical: Duration,
}

impl Default for RelaxDurationsSection {
    fn default() -> Self {
        Self {
            elevated: Duration::from_secs(30),
            pressured: Duration::from_secs(60),
            critical: Duration::from_secs(30),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct HysteresisSection {
    #[serde(alias = "escalate-after")]
    pub escalate_after: EscalateDurationsSection,
    #[serde(alias = "relax-after")]
    pub relax_after: RelaxDurationsSection,
}

/// Per-state resource budget configuration.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StateBudget {
    #[serde(default, alias = "heavy-slots")]
    pub heavy_slots: usize,
    #[serde(
        default,
        alias = "jobserver-fraction",
        skip_serializing_if = "Option::is_none"
    )]
    pub jobserver_fraction: Option<f64>,
    #[serde(
        default,
        alias = "jobserver-tokens",
        skip_serializing_if = "Option::is_none"
    )]
    pub jobserver_tokens: Option<usize>,
    #[serde(default = "default_background_qos")]
    pub qos: QosTier,
}

fn default_default_qos() -> QosTier {
    QosTier::Default
}

fn is_true(v: &bool) -> bool {
    *v
}

fn default_background_qos() -> QosTier {
    QosTier::Background
}

impl From<StateBudget> for StateBudgetPolicy {
    fn from(value: StateBudget) -> Self {
        Self {
            heavy_slots: value.heavy_slots,
            jobserver_fraction: value.jobserver_fraction,
            jobserver_tokens: value.jobserver_tokens,
            qos: value.qos,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct BudgetSection {
    #[serde(default = "default_interactive_reserve", alias = "interactive-reserve")]
    pub interactive_reserve: usize,
    #[serde(
        default,
        alias = "interactive-pcore-reserve",
        skip_serializing_if = "Option::is_none"
    )]
    pub interactive_pcore_reserve: Option<usize>,
    pub normal: StateBudget,
    pub elevated: StateBudget,
    pub pressured: StateBudget,
    pub critical: StateBudget,
}

impl BudgetSection {
    /// Resolve the effective interactive core reserve, honoring the deprecated
    /// `interactive_pcore_reserve` field when explicitly provided.
    pub fn effective_interactive_reserve(&self) -> usize {
        self.interactive_pcore_reserve
            .unwrap_or(self.interactive_reserve)
    }
}

impl Default for BudgetSection {
    fn default() -> Self {
        Self {
            interactive_reserve: default_interactive_reserve(),
            interactive_pcore_reserve: None,
            normal: StateBudget {
                heavy_slots: 2,
                jobserver_fraction: Some(1.0),
                jobserver_tokens: None,
                qos: QosTier::Default,
            },
            elevated: StateBudget {
                heavy_slots: 1,
                jobserver_fraction: Some(0.5),
                jobserver_tokens: None,
                qos: QosTier::Utility,
            },
            pressured: StateBudget {
                heavy_slots: 0,
                jobserver_fraction: Some(0.34),
                jobserver_tokens: None,
                qos: QosTier::Background,
            },
            critical: StateBudget {
                heavy_slots: 0,
                jobserver_fraction: None,
                jobserver_tokens: Some(1),
                qos: QosTier::Background,
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StarvationSection {
    #[serde(alias = "max-wait", with = "humantime_serde")]
    pub max_wait: Duration,
    #[serde(alias = "trickle-slots")]
    pub trickle_slots: usize,
    pub states: Vec<PressureState>,
}

impl Default for StarvationSection {
    fn default() -> Self {
        Self {
            max_wait: Duration::from_secs(10 * 60),
            trickle_slots: 1,
            states: vec![PressureState::Pressured],
        }
    }
}

/// Generic default process names where task-epoch ancestor walks stop.
pub const DEFAULT_ANCESTOR_STOP_LIST: &[&str] = &[
    "launchd", "systemd", "init", "login", "sshd", "tmux", "screen", "zsh", "bash", "fish", "sh",
    "dash",
];

fn default_ancestor_stop_list() -> Vec<String> {
    DEFAULT_ANCESTOR_STOP_LIST
        .iter()
        .map(|s| (*s).to_string())
        .collect()
}

fn default_aging_enabled() -> bool {
    true
}

fn default_aging_interval() -> Duration {
    Duration::from_secs(10 * 60)
}

fn default_max_aging_promotions() -> u8 {
    2
}

/// Priority scheduling, task-epoch ancestor stop list, and anti-starvation aging configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PrioritySection {
    #[serde(default = "default_ancestor_stop_list", alias = "ancestor-stop-list")]
    pub ancestor_stop_list: Vec<String>,
    #[serde(
        default,
        alias = "extra-ancestor-stop-list",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub extra_ancestor_stop_list: Vec<String>,
    #[serde(default = "default_aging_enabled", alias = "aging-enabled")]
    pub aging_enabled: bool,
    #[serde(
        default = "default_aging_interval",
        alias = "aging-interval",
        with = "humantime_serde"
    )]
    pub aging_interval: Duration,
    #[serde(
        default = "default_max_aging_promotions",
        alias = "max-aging-promotions"
    )]
    pub max_aging_promotions: u8,
}

impl PrioritySection {
    /// Combined ancestor stop list (`ancestor_stop_list` plus `extra_ancestor_stop_list`).
    pub fn effective_ancestor_stop_list(&self) -> Vec<String> {
        let mut combined = self.ancestor_stop_list.clone();
        combined.extend(self.extra_ancestor_stop_list.iter().cloned());
        combined
    }
}

impl Default for PrioritySection {
    fn default() -> Self {
        Self {
            ancestor_stop_list: default_ancestor_stop_list(),
            extra_ancestor_stop_list: Vec::new(),
            aging_enabled: default_aging_enabled(),
            aging_interval: default_aging_interval(),
            max_aging_promotions: default_max_aging_promotions(),
        }
    }
}

fn default_true() -> bool {
    true
}

fn default_primary_slots() -> usize {
    1
}

fn default_backfill_slots() -> usize {
    1
}

fn default_max_cpu_utilization() -> f64 {
    0.70
}

fn default_cpu_dwell() -> Duration {
    Duration::from_secs(4)
}

fn default_min_available_memory_pct() -> f64 {
    25.0
}

fn default_min_swap_headroom_gib() -> f64 {
    24.0
}

/// Configuration for two-role primary + hysteresis-gated backfill scheduling.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct BackfillSection {
    #[serde(default = "default_primary_slots", alias = "primary-slots")]
    pub primary_slots: usize,
    #[serde(default = "default_backfill_slots", alias = "backfill-slots")]
    pub backfill_slots: usize,
    #[serde(default = "default_max_cpu_utilization", alias = "max-cpu-utilization")]
    pub max_cpu_utilization: f64,
    #[serde(
        default = "default_cpu_dwell",
        alias = "cpu-dwell",
        with = "humantime_serde"
    )]
    pub cpu_dwell: Duration,
    #[serde(
        default = "default_min_available_memory_pct",
        alias = "min-available-memory-pct"
    )]
    pub min_available_memory_pct: f64,
    #[serde(
        default = "default_min_swap_headroom_gib",
        alias = "min-swap-headroom-gib"
    )]
    pub min_swap_headroom_gib: f64,
    #[serde(default = "default_default_qos")]
    pub qos: QosTier,
}

impl Default for BackfillSection {
    fn default() -> Self {
        Self {
            primary_slots: default_primary_slots(),
            backfill_slots: default_backfill_slots(),
            max_cpu_utilization: default_max_cpu_utilization(),
            cpu_dwell: default_cpu_dwell(),
            min_available_memory_pct: default_min_available_memory_pct(),
            min_swap_headroom_gib: default_min_swap_headroom_gib(),
            qos: default_default_qos(),
        }
    }
}

/// Subcommand trigger pattern for a shimmed tool: either a single token (`"build"`, `"--build"`)
/// or a multi-word sequence (`["flake", "check"]`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SubcommandPattern {
    Single(String),
    Multi(Vec<String>),
}

impl SubcommandPattern {
    /// Return the pattern tokens as a slice of string slices.
    pub fn tokens(&self) -> Vec<&str> {
        match self {
            Self::Single(s) => vec![s.as_str()],
            Self::Multi(items) => items.iter().map(String::as_str).collect(),
        }
    }
}

/// Per-role environment variable overrides for a shimmed tool.
///
/// Values support `${SLOTS}` template substitution; `None` (`null` in YAML) unsets the variable
/// in the child process.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RoleEnvConfig {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub primary: BTreeMap<String, Option<String>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub backfill: BTreeMap<String, Option<String>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub direct: BTreeMap<String, Option<String>>,
}

impl RoleEnvConfig {
    pub fn is_empty(&self) -> bool {
        self.primary.is_empty() && self.backfill.is_empty() && self.direct.is_empty()
    }

    pub fn for_role(&self, role: &str) -> Option<&BTreeMap<String, Option<String>>> {
        match role {
            "primary" => Some(&self.primary),
            "backfill" => Some(&self.backfill),
            "direct" => Some(&self.direct),
            _ => None,
        }
    }
}

/// Optional per-role extra arguments appended when invoking a gated shimmed tool.
///
/// Values support `${SLOTS}` template substitution.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RoleArgsConfig {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub primary: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub backfill: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub direct: Vec<String>,
}

impl RoleArgsConfig {
    pub fn is_empty(&self) -> bool {
        self.primary.is_empty() && self.backfill.is_empty() && self.direct.is_empty()
    }

    pub fn for_role(&self, role: &str) -> Option<&[String]> {
        match role {
            "primary" => Some(&self.primary),
            "backfill" => Some(&self.backfill),
            "direct" => Some(&self.direct),
            _ => None,
        }
    }
}

/// Conditional priority-class override rule for a shimmed tool.
///
/// A rule matches when all specified predicates match (logical AND across fields, logical OR
/// within each list field). The first matching rule selects `class`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShimClassRule {
    /// Priority class assigned when this rule matches (`interactive`, `normal`, `batch`/`bulk`, `idle`).
    pub class: PriorityClass,

    /// Optional subcommand patterns that must match (any pattern satisfies).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub subcommands: Vec<SubcommandPattern>,

    /// Optional substrings that must appear in at least one argument before `--`.
    #[serde(default, alias = "args-contain", skip_serializing_if = "Vec::is_empty")]
    pub args_contain: Vec<String>,

    /// Optional ancestor process names (normalized basename) where any match satisfies.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ancestors: Vec<String>,

    /// Optional environment variable names that must be set and non-empty (any match satisfies).
    #[serde(default, alias = "env-present", skip_serializing_if = "Vec::is_empty")]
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
#[serde(default, deny_unknown_fields)]
pub struct ShimToolConfig {
    /// Subcommand sequences that trigger gating (e.g. `["build", ["flake", "check"]]`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub subcommands: Vec<SubcommandPattern>,

    /// Subcommand sequences that bypass gating immediately (overrides `subcommands` and `match_all`).
    #[serde(
        default,
        alias = "passthrough-subcommands",
        alias = "exclude_subcommands",
        alias = "exclude-subcommands",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub passthrough_subcommands: Vec<SubcommandPattern>,

    /// Flags (before `--`) that bypass gating immediately (e.g. `"--dry-run"`).
    #[serde(
        default,
        alias = "passthrough-flags",
        alias = "exclude_flags",
        alias = "exclude-flags",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub passthrough_flags: Vec<String>,

    /// Apply built-in lightweight passthrough rules for known tools such as `nix` (default: true).
    #[serde(
        default = "default_true",
        alias = "builtin-passthrough",
        skip_serializing_if = "is_true"
    )]
    pub builtin_passthrough: bool,

    /// When true, gate every invocation of this tool regardless of arguments (except passthroughs).
    #[serde(default, alias = "match-all")]
    pub match_all: bool,

    /// Leading flags that consume a fixed number of following value tokens before the subcommand
    /// (e.g. `{"--option": 2, "-C": 1}`).
    #[serde(
        default,
        alias = "value-flags",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub value_flags: BTreeMap<String, usize>,

    /// Skip leading `+...` tokens (such as toolchain selectors like `+nightly`) before matching.
    #[serde(default = "default_true", alias = "skip-plus-prefix")]
    pub skip_plus_prefix: bool,

    /// Default priority class when `FLOODGATE_CLASS` is not set and no class rule matches.
    #[serde(default)]
    pub class: PriorityClass,

    /// Ordered priority-class override rules evaluated before built-in rules and `class`.
    #[serde(default, alias = "class-rules", skip_serializing_if = "Vec::is_empty")]
    pub class_rules: Vec<ShimClassRule>,

    /// Apply built-in bulk/interactive priority rules (demote `.direnv` / `direnv` builds to
    /// `batch` and promote interactive TTY invocations to `interactive`; default: true).
    #[serde(
        default = "default_true",
        alias = "builtin-class-rules",
        skip_serializing_if = "is_true"
    )]
    pub builtin_class_rules: bool,

    /// Whether this tool is eligible for backfill admission (default: true).
    #[serde(default = "default_true", alias = "allow-backfill")]
    pub allow_backfill: bool,

    /// Whether to inject GNU Make 4.4 FIFO jobserver flags (`MAKEFLAGS` / `CARGO_MAKEFLAGS`).
    #[serde(default, alias = "inject-jobserver")]
    pub inject_jobserver: bool,

    /// Per-role environment variable overrides (`primary`, `backfill`, `direct`).
    #[serde(
        default,
        alias = "env-by-role",
        skip_serializing_if = "RoleEnvConfig::is_empty"
    )]
    pub env_by_role: RoleEnvConfig,

    /// Optional per-role extra arguments (`primary`, `backfill`, `direct`).
    #[serde(
        default,
        alias = "args-by-role",
        skip_serializing_if = "RoleArgsConfig::is_empty"
    )]
    pub args_by_role: RoleArgsConfig,
}

impl Default for ShimToolConfig {
    fn default() -> Self {
        Self {
            subcommands: Vec::new(),
            passthrough_subcommands: Vec::new(),
            passthrough_flags: Vec::new(),
            builtin_passthrough: true,
            match_all: false,
            value_flags: BTreeMap::new(),
            skip_plus_prefix: true,
            class: PriorityClass::Normal,
            class_rules: Vec::new(),
            builtin_class_rules: true,
            allow_backfill: true,
            inject_jobserver: false,
            env_by_role: RoleEnvConfig::default(),
            args_by_role: RoleArgsConfig::default(),
        }
    }
}

fn default_opaque_worker_tools() -> Vec<String> {
    DEFAULT_OPAQUE_WORKER_TOOLS
        .iter()
        .map(|s| (*s).to_string())
        .collect()
}

fn default_health_sample_interval() -> Duration {
    Duration::from_secs(5)
}

fn default_stall_cpu_threshold_pct() -> f64 {
    2.0
}

fn default_stall_after() -> Duration {
    Duration::from_secs(300)
}

/// Configuration for per-holder local process-tree health sampling and stall classification.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct HealthSection {
    #[serde(
        with = "humantime_serde",
        default = "default_health_sample_interval",
        alias = "sample-interval"
    )]
    pub sample_interval: Duration,
    #[serde(
        default = "default_stall_cpu_threshold_pct",
        alias = "stall-cpu-threshold-pct"
    )]
    pub stall_cpu_threshold_pct: f64,
    #[serde(
        with = "humantime_serde",
        default = "default_stall_after",
        alias = "stall-after"
    )]
    pub stall_after: Duration,
    #[serde(default = "default_opaque_worker_tools", alias = "opaque-worker-tools")]
    pub opaque_worker_tools: Vec<String>,
}

impl Default for HealthSection {
    fn default() -> Self {
        Self {
            sample_interval: default_health_sample_interval(),
            stall_cpu_threshold_pct: default_stall_cpu_threshold_pct(),
            stall_after: default_stall_after(),
            opaque_worker_tools: default_opaque_worker_tools(),
        }
    }
}

fn default_event_ring_capacity() -> usize {
    EventsPolicyConfig::default().ring_capacity
}

fn default_max_subscribers() -> usize {
    EventsPolicyConfig::default().max_subscribers
}

fn default_queue_wait_exceeded_after() -> Duration {
    Duration::from_millis(EventsPolicyConfig::default().queue_wait_exceeded_after_ms)
}

fn default_queue_depth_threshold() -> usize {
    EventsPolicyConfig::default().queue_depth_threshold
}

/// Configuration for the daemon event ring buffer, subscriber cap, and alert thresholds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct EventsSection {
    #[serde(
        default = "default_event_ring_capacity",
        alias = "ring-capacity",
        alias = "event_ring_capacity",
        alias = "event-ring-capacity"
    )]
    pub ring_capacity: usize,
    #[serde(default = "default_max_subscribers", alias = "max-subscribers")]
    pub max_subscribers: usize,
    #[serde(
        with = "humantime_serde",
        default = "default_queue_wait_exceeded_after",
        alias = "queue-wait-exceeded-after"
    )]
    pub queue_wait_exceeded_after: Duration,
    #[serde(
        default = "default_queue_depth_threshold",
        alias = "queue-depth-threshold"
    )]
    pub queue_depth_threshold: usize,
}

impl Default for EventsSection {
    fn default() -> Self {
        Self {
            ring_capacity: default_event_ring_capacity(),
            max_subscribers: default_max_subscribers(),
            queue_wait_exceeded_after: default_queue_wait_exceeded_after(),
            queue_depth_threshold: default_queue_depth_threshold(),
        }
    }
}

fn default_override_ttl() -> Duration {
    Duration::from_secs(15 * 60)
}

fn default_max_override_ttl() -> Duration {
    Duration::from_secs(60 * 60)
}

/// Configuration for supervisor override lease TTL defaults and maximum bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SupervisorSection {
    #[serde(
        with = "humantime_serde",
        default = "default_override_ttl",
        alias = "default-override-ttl"
    )]
    pub default_override_ttl: Duration,
    #[serde(
        with = "humantime_serde",
        default = "default_max_override_ttl",
        alias = "max-override-ttl"
    )]
    pub max_override_ttl: Duration,
}

impl Default for SupervisorSection {
    fn default() -> Self {
        Self {
            default_override_ttl: default_override_ttl(),
            max_override_ttl: default_max_override_ttl(),
        }
    }
}

/// Top-level YAML configuration for `floodgate`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    #[serde(default = "default_schema_version", alias = "schema-version")]
    pub schema_version: u32,
    #[serde(
        default,
        alias = "runtime-dir",
        skip_serializing_if = "Option::is_none"
    )]
    pub runtime_dir: Option<PathBuf>,
    #[serde(default, alias = "shim-dir", skip_serializing_if = "Option::is_none")]
    pub shim_dir: Option<PathBuf>,
    #[serde(default = "default_build_process_names", alias = "build-process-names")]
    pub build_process_names: Vec<String>,
    pub sampling: SamplingSection,
    pub memory: MemorySection,
    pub thermal: ThermalSection,
    pub hysteresis: HysteresisSection,
    pub budget: BudgetSection,
    pub backfill: BackfillSection,
    pub starvation: StarvationSection,
    pub priority: PrioritySection,
    #[serde(default)]
    pub health: HealthSection,
    #[serde(default)]
    pub events: EventsSection,
    #[serde(default)]
    pub supervisor: SupervisorSection,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub shims: BTreeMap<String, ShimToolConfig>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            schema_version: CONFIG_SCHEMA_VERSION,
            runtime_dir: None,
            shim_dir: None,
            build_process_names: default_build_process_names(),
            sampling: SamplingSection::default(),
            memory: MemorySection::default(),
            thermal: ThermalSection::default(),
            hysteresis: HysteresisSection::default(),
            budget: BudgetSection::default(),
            backfill: BackfillSection::default(),
            starvation: StarvationSection::default(),
            priority: PrioritySection::default(),
            health: HealthSection::default(),
            events: EventsSection::default(),
            supervisor: SupervisorSection::default(),
            shims: BTreeMap::new(),
        }
    }
}

impl Config {
    /// Load and validate YAML configuration via `cli-plugin-config`.
    ///
    /// - If `path` is `Some(p)`, the file must exist and be valid YAML.
    /// - If `path` is `None`, loads `$XDG_CONFIG_HOME/floodgate/config.yaml` (or
    ///   `~/.config/floodgate/config.yaml`) if present, otherwise uses defaults.
    /// - Applies `FLOODGATE__*` environment variable overrides on top of file values.
    pub fn load(path: Option<&Path>) -> Result<Self, ConfigError> {
        let loaded: Loaded<Self> = cli_plugin_config::load_xdg(APP_NAME, "{}", path, None, &[])?;
        loaded.value.validate()?;
        if loaded.value.budget.interactive_pcore_reserve.is_some() {
            eprintln!(
                "floodgate: warning: budget.interactive_pcore_reserve is deprecated; use budget.interactive_reserve"
            );
        }
        Ok(loaded.value)
    }

    /// Pure layered configuration loader for deterministic testing without host filesystem
    /// or `std::env` access.
    pub fn load_from(
        user_yaml: Option<NamedYaml<'_>>,
        env_vars: &BTreeMap<String, String>,
    ) -> Result<Self, ConfigError> {
        let mut spec = LoadSpec::new(APP_NAME, "{}", env_vars, &[]);
        spec.user_yaml = user_yaml;
        let loaded: Loaded<Self> = cli_plugin_config::load_from(&spec)?;
        loaded.value.validate()?;
        Ok(loaded.value)
    }

    /// Parse and validate YAML (including valid JSON, which is a YAML 1.2 subset).
    pub fn from_yaml_str(raw: &str) -> Result<Self, ConfigError> {
        Self::load_from(
            Some(NamedYaml {
                label: "inline",
                yaml: raw,
            }),
            &BTreeMap::new(),
        )
    }

    /// Serialize this configuration to YAML.
    pub fn to_yaml_string(&self) -> Result<String, ConfigError> {
        Ok(serde_yaml_ng::to_string(self)?)
    }

    /// Validate schema version, hysteresis band directions, budget fractions, and starvation rules.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.schema_version != CONFIG_SCHEMA_VERSION {
            return Err(ConfigError::Validation(format!(
                "unsupported schema_version {} (expected {CONFIG_SCHEMA_VERSION})",
                self.schema_version
            )));
        }

        if self.sampling.tick < Duration::from_millis(100) {
            return Err(ConfigError::Validation(
                "sampling.tick must be at least 100ms".to_string(),
            ));
        }

        // Higher-is-worse bands: exit must be strictly below enter (on the relaxing side).
        validate_upper_band(
            "memory.swapin_mib_per_s.elevated",
            self.memory.swapin_mib_per_s.elevated,
        )?;
        validate_upper_band(
            "memory.swapin_mib_per_s.pressured",
            self.memory.swapin_mib_per_s.pressured,
        )?;
        validate_upper_band(
            "memory.swapin_mib_per_s.critical",
            self.memory.swapin_mib_per_s.critical,
        )?;
        if self.memory.swapin_mib_per_s.elevated.enter
            > self.memory.swapin_mib_per_s.pressured.enter
            || self.memory.swapin_mib_per_s.pressured.enter
                > self.memory.swapin_mib_per_s.critical.enter
        {
            return Err(ConfigError::Validation(
                "memory.swapin_mib_per_s enter thresholds must satisfy elevated <= pressured <= critical"
                    .to_string(),
            ));
        }

        validate_upper_band(
            "memory.swapout_mib_per_s.elevated",
            self.memory.swapout_mib_per_s.elevated,
        )?;
        validate_upper_band(
            "memory.swapout_mib_per_s.pressured",
            self.memory.swapout_mib_per_s.pressured,
        )?;
        if self.memory.swapout_mib_per_s.elevated.enter
            > self.memory.swapout_mib_per_s.pressured.enter
        {
            return Err(ConfigError::Validation(
                "memory.swapout_mib_per_s enter thresholds must satisfy elevated <= pressured"
                    .to_string(),
            ));
        }

        // Lower-is-worse bands (swap headroom): exit must be strictly above enter.
        validate_lower_band(
            "memory.swap_headroom_gib.pressured",
            self.memory.swap_headroom_gib.pressured,
        )?;
        validate_lower_band(
            "memory.swap_headroom_gib.critical",
            self.memory.swap_headroom_gib.critical,
        )?;
        if self.memory.swap_headroom_gib.critical.enter
            > self.memory.swap_headroom_gib.pressured.enter
        {
            return Err(ConfigError::Validation(
                "memory.swap_headroom_gib enter thresholds must satisfy critical <= pressured"
                    .to_string(),
            ));
        }

        if let Some(decomp) = self.memory.decompress_mib_per_s {
            if let Some(b) = decomp.elevated {
                validate_upper_band("memory.decompress_mib_per_s.elevated", b)?;
            }
            if let Some(b) = decomp.pressured {
                validate_upper_band("memory.decompress_mib_per_s.pressured", b)?;
            }
            if let Some(b) = decomp.critical {
                validate_upper_band("memory.decompress_mib_per_s.critical", b)?;
            }
        }

        if let Some(comp) = self.memory.legacy_static.compressor_ratio {
            if comp.elevated < 0.0 || comp.elevated > comp.pressured {
                return Err(ConfigError::Validation(
                    "memory.legacy_static.compressor_ratio must satisfy 0 <= elevated <= pressured"
                        .to_string(),
                ));
            }
        }
        if let Some(swap) = self.memory.legacy_static.swap_used_gib {
            if swap.elevated < 0.0 || swap.elevated > swap.pressured {
                return Err(ConfigError::Validation(
                    "memory.legacy_static.swap_used_gib must satisfy 0 <= elevated <= pressured"
                        .to_string(),
                ));
            }
        }

        validate_state_budget("budget.normal", self.budget.normal)?;
        validate_state_budget("budget.elevated", self.budget.elevated)?;
        validate_state_budget("budget.pressured", self.budget.pressured)?;
        validate_state_budget("budget.critical", self.budget.critical)?;

        validate_backfill(self.backfill)?;
        validate_health(&self.health)?;
        validate_events(&self.events)?;
        validate_supervisor(&self.supervisor)?;

        if self.starvation.states.contains(&PressureState::Critical) {
            return Err(ConfigError::Validation(
                "starvation.states must not include critical".to_string(),
            ));
        }

        validate_shims(&self.shims)?;

        Ok(())
    }

    /// Apply explicit command-line flag overrides on top of YAML config values.
    pub fn apply_cli_overrides(
        &mut self,
        heavy_slots: Option<usize>,
        interactive_reserve: Option<usize>,
        tick_ms: Option<u64>,
    ) {
        if let Some(slots) = heavy_slots {
            self.budget.normal.heavy_slots = slots;
        }
        if let Some(reserve) = interactive_reserve {
            self.budget.interactive_reserve = reserve;
            self.budget.interactive_pcore_reserve = None;
        }
        if let Some(ms) = tick_ms {
            self.sampling.tick = Duration::from_millis(ms.max(100));
        }
    }

    /// Convert into the runtime `PolicyConfig` consumed by the controller and daemon.
    pub fn to_policy_config(&self) -> PolicyConfig {
        PolicyConfig {
            interactive_reserve: self.budget.effective_interactive_reserve(),
            budget: BudgetPolicyConfig {
                normal: self.budget.normal.into(),
                elevated: self.budget.elevated.into(),
                pressured: self.budget.pressured.into(),
                critical: self.budget.critical.into(),
            },
            sampling: SamplingConfig {
                rate_window_ms: self.sampling.rate_window.as_millis() as u64,
                warmup_ms: self.sampling.warmup.as_millis() as u64,
            },
            memory: MemoryPolicyConfig {
                kernel_warning_state: self.memory.kernel_level.warning,
                kernel_critical_state: self.memory.kernel_level.critical,
                swapin_mib_per_s: SwapinBands {
                    elevated: self.memory.swapin_mib_per_s.elevated.into(),
                    pressured: self.memory.swapin_mib_per_s.pressured.into(),
                    critical: self.memory.swapin_mib_per_s.critical.into(),
                },
                swapout_mib_per_s: SwapoutBands {
                    elevated: self.memory.swapout_mib_per_s.elevated.into(),
                    pressured: self.memory.swapout_mib_per_s.pressured.into(),
                },
                swap_headroom_gib: SwapHeadroomBands {
                    pressured: self.memory.swap_headroom_gib.pressured.into(),
                    critical: self.memory.swap_headroom_gib.critical.into(),
                },
                decompress_mib_per_s: self.memory.decompress_mib_per_s.map(|d| DecompressBands {
                    elevated: d.elevated.map(Into::into),
                    pressured: d.pressured.map(Into::into),
                    critical: d.critical.map(Into::into),
                }),
                legacy_static: LegacyStaticConfig {
                    compressor_ratio: self.memory.legacy_static.compressor_ratio.map(|t| {
                        LegacyStaticThresholds {
                            elevated: t.elevated,
                            pressured: t.pressured,
                        }
                    }),
                    swap_used_gib: self.memory.legacy_static.swap_used_gib.map(|t| {
                        LegacyStaticThresholds {
                            elevated: t.elevated,
                            pressured: t.pressured,
                        }
                    }),
                },
            },
            thermal: ThermalPolicyConfig {
                fair: self.thermal.fair,
                serious: self.thermal.serious,
                critical: self.thermal.critical,
            },
            hysteresis: HysteresisConfig {
                escalate_after: HysteresisDurations {
                    elevated_ms: self.hysteresis.escalate_after.elevated.as_millis() as u64,
                    pressured_ms: self.hysteresis.escalate_after.pressured.as_millis() as u64,
                    critical_ms: self.hysteresis.escalate_after.critical.as_millis() as u64,
                },
                relax_after: HysteresisDurations {
                    elevated_ms: self.hysteresis.relax_after.elevated.as_millis() as u64,
                    pressured_ms: self.hysteresis.relax_after.pressured.as_millis() as u64,
                    critical_ms: self.hysteresis.relax_after.critical.as_millis() as u64,
                },
            },
            starvation: StarvationConfig {
                max_wait_ms: self.starvation.max_wait.as_millis() as u64,
                trickle_slots: self.starvation.trickle_slots,
                allow_in_pressured: self.starvation.states.contains(&PressureState::Pressured),
            },
            priority: PriorityPolicyConfig {
                aging_enabled: self.priority.aging_enabled,
                aging_interval_ms: self.priority.aging_interval.as_millis() as u64,
                max_aging_promotions: self.priority.max_aging_promotions,
            },
            backfill: BackfillPolicyConfig {
                primary_slots: self.backfill.primary_slots,
                backfill_slots: self.backfill.backfill_slots,
                max_cpu_utilization: self.backfill.max_cpu_utilization,
                cpu_dwell_ms: self.backfill.cpu_dwell.as_millis() as u64,
                min_available_memory_pct: self.backfill.min_available_memory_pct,
                min_swap_headroom_gib: self.backfill.min_swap_headroom_gib,
                qos: self.backfill.qos,
            },
            health: HealthPolicyConfig {
                sample_interval_ms: self.health.sample_interval.as_millis() as u64,
                stall_cpu_threshold_pct: self.health.stall_cpu_threshold_pct,
                stall_after_ms: self.health.stall_after.as_millis() as u64,
                opaque_worker_tools: self.health.opaque_worker_tools.clone(),
            },
            events: EventsPolicyConfig {
                ring_capacity: self.events.ring_capacity,
                max_subscribers: self.events.max_subscribers,
                queue_wait_exceeded_after_ms: self.events.queue_wait_exceeded_after.as_millis()
                    as u64,
                queue_depth_threshold: self.events.queue_depth_threshold,
            },
            supervisor: SupervisorPolicyConfig {
                default_override_ttl_ms: self.supervisor.default_override_ttl.as_millis() as u64,
                max_override_ttl_ms: self.supervisor.max_override_ttl.as_millis() as u64,
            },
        }
    }
}

fn validate_supervisor(supervisor: &SupervisorSection) -> Result<(), ConfigError> {
    if supervisor.max_override_ttl < Duration::from_secs(1) {
        return Err(ConfigError::Validation(
            "supervisor.max_override_ttl must be at least 1s".to_string(),
        ));
    }
    if supervisor.default_override_ttl < Duration::from_secs(1) {
        return Err(ConfigError::Validation(
            "supervisor.default_override_ttl must be at least 1s".to_string(),
        ));
    }
    if supervisor.default_override_ttl > supervisor.max_override_ttl {
        return Err(ConfigError::Validation(
            "supervisor.default_override_ttl must not exceed supervisor.max_override_ttl"
                .to_string(),
        ));
    }
    Ok(())
}

fn validate_events(events: &EventsSection) -> Result<(), ConfigError> {
    if events.ring_capacity < 16 {
        return Err(ConfigError::Validation(
            "events.ring_capacity must be at least 16".to_string(),
        ));
    }
    if events.max_subscribers == 0 {
        return Err(ConfigError::Validation(
            "events.max_subscribers must be at least 1".to_string(),
        ));
    }
    if events.queue_depth_threshold == 0 {
        return Err(ConfigError::Validation(
            "events.queue_depth_threshold must be at least 1".to_string(),
        ));
    }
    Ok(())
}

fn validate_health(health: &HealthSection) -> Result<(), ConfigError> {
    if health.sample_interval < Duration::from_millis(100) {
        return Err(ConfigError::Validation(
            "health.sample_interval must be at least 100ms".to_string(),
        ));
    }
    if !health.stall_cpu_threshold_pct.is_finite()
        || health.stall_cpu_threshold_pct < 0.0
        || health.stall_cpu_threshold_pct > 100.0
    {
        return Err(ConfigError::Validation(format!(
            "health.stall_cpu_threshold_pct ({}) must be in [0.0, 100.0]",
            health.stall_cpu_threshold_pct
        )));
    }
    Ok(())
}

fn validate_upper_band(name: &str, band: BandSpec) -> Result<(), ConfigError> {
    if !band.enter.is_finite()
        || !band.exit.is_finite()
        || band.exit < 0.0
        || band.exit >= band.enter
    {
        return Err(ConfigError::Validation(format!(
            "{name}: exit ({}) must be >= 0 and strictly less than enter ({})",
            band.exit, band.enter
        )));
    }
    Ok(())
}

fn validate_lower_band(name: &str, band: BandSpec) -> Result<(), ConfigError> {
    if !band.enter.is_finite()
        || !band.exit.is_finite()
        || band.enter < 0.0
        || band.exit <= band.enter
    {
        return Err(ConfigError::Validation(format!(
            "{name}: exit ({}) must be strictly greater than enter ({})",
            band.exit, band.enter
        )));
    }
    Ok(())
}

fn validate_backfill(backfill: BackfillSection) -> Result<(), ConfigError> {
    if !backfill.max_cpu_utilization.is_finite()
        || backfill.max_cpu_utilization <= 0.0
        || backfill.max_cpu_utilization > 1.0
    {
        return Err(ConfigError::Validation(format!(
            "backfill.max_cpu_utilization ({}) must be in (0.0, 1.0]",
            backfill.max_cpu_utilization
        )));
    }
    if !backfill.min_available_memory_pct.is_finite()
        || backfill.min_available_memory_pct < 0.0
        || backfill.min_available_memory_pct > 100.0
    {
        return Err(ConfigError::Validation(format!(
            "backfill.min_available_memory_pct ({}) must be in [0.0, 100.0]",
            backfill.min_available_memory_pct
        )));
    }
    if !backfill.min_swap_headroom_gib.is_finite() || backfill.min_swap_headroom_gib < 0.0 {
        return Err(ConfigError::Validation(format!(
            "backfill.min_swap_headroom_gib ({}) must be >= 0.0",
            backfill.min_swap_headroom_gib
        )));
    }
    Ok(())
}

fn validate_state_budget(name: &str, budget: StateBudget) -> Result<(), ConfigError> {
    if let Some(frac) = budget.jobserver_fraction {
        if !frac.is_finite() || frac <= 0.0 || frac > 1.0 {
            return Err(ConfigError::Validation(format!(
                "{name}.jobserver_fraction ({frac}) must be in (0.0, 1.0]"
            )));
        }
    }
    if let Some(tokens) = budget.jobserver_tokens {
        if tokens == 0 {
            return Err(ConfigError::Validation(format!(
                "{name}.jobserver_tokens must be >= 1"
            )));
        }
    }
    Ok(())
}

fn validate_shims(shims: &BTreeMap<String, ShimToolConfig>) -> Result<(), ConfigError> {
    for (tool, rule) in shims {
        if tool.is_empty() || tool.contains('/') || tool.contains('\0') {
            return Err(ConfigError::Validation(format!(
                "shims.{tool}: tool name must be a non-empty basename without '/'"
            )));
        }
        if tool == APP_NAME {
            return Err(ConfigError::Validation(format!(
                "shims.{tool}: cannot define a shim rule for '{APP_NAME}' itself"
            )));
        }
        if !rule.match_all && rule.subcommands.is_empty() {
            return Err(ConfigError::Validation(format!(
                "shims.{tool}: must set match_all: true or declare at least one subcommand"
            )));
        }
        for (idx, pat) in rule.subcommands.iter().enumerate() {
            let tokens = pat.tokens();
            if tokens.is_empty() || tokens.iter().any(|t| t.is_empty()) {
                return Err(ConfigError::Validation(format!(
                    "shims.{tool}.subcommands[{idx}]: pattern must contain only non-empty tokens"
                )));
            }
        }
        for (idx, pat) in rule.passthrough_subcommands.iter().enumerate() {
            let tokens = pat.tokens();
            if tokens.is_empty() || tokens.iter().any(|t| t.is_empty()) {
                return Err(ConfigError::Validation(format!(
                    "shims.{tool}.passthrough_subcommands[{idx}]: pattern must contain only non-empty tokens"
                )));
            }
        }
        for (idx, flag) in rule.passthrough_flags.iter().enumerate() {
            if flag.is_empty() || !flag.starts_with('-') {
                return Err(ConfigError::Validation(format!(
                    "shims.{tool}.passthrough_flags[{idx}]: flag '{flag}' must start with '-'"
                )));
            }
        }
        for (idx, class_rule) in rule.class_rules.iter().enumerate() {
            if !class_rule.has_predicate() {
                return Err(ConfigError::Validation(format!(
                    "shims.{tool}.class_rules[{idx}]: rule must specify at least one predicate (subcommands, args_contain, ancestors, env_present, or tty)"
                )));
            }
            for (p_idx, pat) in class_rule.subcommands.iter().enumerate() {
                let tokens = pat.tokens();
                if tokens.is_empty() || tokens.iter().any(|t| t.is_empty()) {
                    return Err(ConfigError::Validation(format!(
                        "shims.{tool}.class_rules[{idx}].subcommands[{p_idx}]: pattern must contain only non-empty tokens"
                    )));
                }
            }
            if class_rule.args_contain.iter().any(String::is_empty) {
                return Err(ConfigError::Validation(format!(
                    "shims.{tool}.class_rules[{idx}].args_contain: substrings must be non-empty"
                )));
            }
            if class_rule.ancestors.iter().any(String::is_empty) {
                return Err(ConfigError::Validation(format!(
                    "shims.{tool}.class_rules[{idx}].ancestors: process names must be non-empty"
                )));
            }
            if class_rule
                .env_present
                .iter()
                .any(|k| k.is_empty() || k.contains('=') || k.contains('\0'))
            {
                return Err(ConfigError::Validation(format!(
                    "shims.{tool}.class_rules[{idx}].env_present: invalid environment variable name"
                )));
            }
        }
        for flag in rule.value_flags.keys() {
            if flag.is_empty() || !flag.starts_with('-') {
                return Err(ConfigError::Validation(format!(
                    "shims.{tool}.value_flags.{flag}: flag name must start with '-'"
                )));
            }
        }
        for (role_name, env_map) in [
            ("primary", &rule.env_by_role.primary),
            ("backfill", &rule.env_by_role.backfill),
            ("direct", &rule.env_by_role.direct),
        ] {
            for key in env_map.keys() {
                if key.is_empty() || key.contains('=') || key.contains('\0') {
                    return Err(ConfigError::Validation(format!(
                        "shims.{tool}.env_by_role.{role_name}.{key}: invalid environment variable name"
                    )));
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_rejects_unknown_keys_and_inverted_bands() {
        let unknown_top = "unknown_key: true\n";
        assert!(Config::from_yaml_str(unknown_top).is_err());

        let unknown_nested = "memory:\n  bogus_threshold: 42\n";
        assert!(Config::from_yaml_str(unknown_nested).is_err());

        // Inverted higher-is-worse band (exit >= enter):
        let inverted_swapin = r#"
memory:
  swapin_mib_per_s:
    pressured: { enter: 16, exit: 32 }
"#;
        assert!(Config::from_yaml_str(inverted_swapin).is_err());

        // Inverted lower-is-worse band (headroom exit <= enter):
        let inverted_headroom = r#"
memory:
  swap_headroom_gib:
    pressured: { enter: 24, exit: 16 }
"#;
        assert!(Config::from_yaml_str(inverted_headroom).is_err());

        // Starvation trickle in critical is forbidden:
        let critical_trickle = r#"
starvation:
  states: [pressured, critical]
"#;
        assert!(Config::from_yaml_str(critical_trickle).is_err());
    }

    #[test]
    fn config_json_is_valid_yaml() {
        let json = r#"{
  "schema_version": 1,
  "sampling": { "tick": "2s", "rate_window": "20s", "warmup": "10s" },
  "budget": { "interactive_pcore_reserve": 3 },
  "starvation": { "max_wait": "15m", "trickle_slots": 1, "states": ["pressured"] }
}"#;
        let cfg = Config::from_yaml_str(json).expect("valid JSON should parse as YAML 1.2");
        assert_eq!(cfg.sampling.tick, Duration::from_secs(2));
        assert_eq!(cfg.sampling.rate_window, Duration::from_secs(20));
        assert_eq!(cfg.sampling.warmup, Duration::from_secs(10));
        assert_eq!(cfg.budget.effective_interactive_reserve(), 3);
        assert_eq!(cfg.starvation.max_wait, Duration::from_secs(15 * 60));
    }

    #[test]
    fn cli_overrides_take_precedence_over_yaml() {
        let yaml = r#"
sampling:
  tick: 2s
budget:
  interactive_pcore_reserve: 3
  normal:
    heavy_slots: 4
    jobserver_fraction: 1.0
    qos: utility
"#;
        let mut cfg = Config::from_yaml_str(yaml).unwrap();
        assert_eq!(cfg.budget.normal.heavy_slots, 4);
        assert_eq!(cfg.budget.effective_interactive_reserve(), 3);
        assert_eq!(cfg.sampling.tick, Duration::from_secs(2));

        // Unset CLI options preserve YAML values:
        cfg.apply_cli_overrides(None, None, None);
        assert_eq!(cfg.budget.normal.heavy_slots, 4);
        assert_eq!(cfg.budget.effective_interactive_reserve(), 3);
        assert_eq!(cfg.sampling.tick, Duration::from_secs(2));

        // Explicit CLI options override YAML values:
        cfg.apply_cli_overrides(Some(1), Some(4), Some(500));
        assert_eq!(cfg.budget.normal.heavy_slots, 1);
        assert_eq!(cfg.budget.effective_interactive_reserve(), 4);
        assert_eq!(cfg.sampling.tick, Duration::from_millis(500));
    }

    #[test]
    fn config_print_default_round_trips() {
        let default_cfg = Config::default();
        let yaml = default_cfg
            .to_yaml_string()
            .expect("default config should serialize to YAML");
        let parsed = Config::from_yaml_str(&yaml).expect("printed default YAML should round-trip");
        assert_eq!(parsed, default_cfg);

        // Empty YAML document also yields Config::default().
        let empty = Config::from_yaml_str("{}\n").expect("empty mapping should use defaults");
        assert_eq!(empty, default_cfg);
    }

    #[test]
    fn env_overrides_apply_on_top_of_yaml_and_preserve_humantime_bands() {
        let yaml = include_str!("../tests/fixtures/config/env-override-base.yaml");
        let env = BTreeMap::from([
            ("FLOODGATE__SAMPLING__TICK".to_string(), "3s".to_string()),
            (
                "FLOODGATE__SAMPLING__RATE_WINDOW".to_string(),
                "20s".to_string(),
            ),
            (
                "FLOODGATE__BUDGET__INTERACTIVE_PCORE_RESERVE".to_string(),
                "4".to_string(),
            ),
            (
                "FLOODGATE__STARVATION__MAX_WAIT".to_string(),
                "15m".to_string(),
            ),
            (
                "FLOODGATE__THERMAL__FAIR".to_string(),
                "pressured".to_string(),
            ),
        ]);

        let cfg = Config::load_from(
            Some(NamedYaml {
                label: "user: test.yaml",
                yaml,
            }),
            &env,
        )
        .expect("layered YAML + FLOODGATE__* env should load");

        assert_eq!(cfg.sampling.tick, Duration::from_secs(3));
        assert_eq!(cfg.sampling.rate_window, Duration::from_secs(20));
        assert_eq!(cfg.sampling.warmup, Duration::from_secs(5));
        assert_eq!(cfg.memory.swapin_mib_per_s.elevated.enter, 6.0);
        assert_eq!(cfg.memory.swapin_mib_per_s.elevated.exit, 2.0);
        assert_eq!(
            cfg.hysteresis.escalate_after.elevated,
            Duration::from_secs(4)
        );
        assert_eq!(cfg.budget.effective_interactive_reserve(), 4);
        assert_eq!(cfg.starvation.max_wait, Duration::from_secs(15 * 60));
        assert_eq!(cfg.thermal.fair, PressureState::Pressured);
    }

    #[test]
    fn to_policy_config_propagates_all_state_budgets_and_runtime_fields() {
        let yaml = r#"
runtime_dir: /tmp/floodgate-test
build_process_names: [cargo, rustc, bazel]
budget:
  interactive_reserve: 1
  normal:
    heavy_slots: 1
    jobserver_fraction: 0.9
    qos: utility
  elevated:
    heavy_slots: 1
    jobserver_fraction: 0.6
    qos: utility
  pressured:
    heavy_slots: 0
    jobserver_tokens: 3
    qos: background
  critical:
    heavy_slots: 0
    jobserver_tokens: 2
    qos: background
"#;
        let cfg = Config::from_yaml_str(yaml).expect("valid YAML should load");
        assert_eq!(cfg.runtime_dir, Some(PathBuf::from("/tmp/floodgate-test")));
        assert_eq!(cfg.build_process_names, vec!["cargo", "rustc", "bazel"]);

        let policy = cfg.to_policy_config();
        assert_eq!(policy.interactive_reserve, 1);
        assert_eq!(policy.budget.normal.heavy_slots, 1);
        assert_eq!(policy.budget.normal.jobserver_fraction, Some(0.9));
        assert_eq!(policy.budget.normal.qos, QosTier::Utility);
        assert_eq!(policy.budget.elevated.heavy_slots, 1);
        assert_eq!(policy.budget.elevated.jobserver_fraction, Some(0.6));
        assert_eq!(policy.budget.elevated.qos, QosTier::Utility);
        assert_eq!(policy.budget.pressured.heavy_slots, 0);
        assert_eq!(policy.budget.pressured.jobserver_tokens, Some(3));
        assert_eq!(policy.budget.pressured.qos, QosTier::Background);
        assert_eq!(policy.budget.critical.heavy_slots, 0);
        assert_eq!(policy.budget.critical.jobserver_tokens, Some(2));
        assert_eq!(policy.budget.critical.qos, QosTier::Background);
    }

    #[test]
    fn rejects_duplicate_yaml_keys_and_multi_document_streams() {
        let dup = include_str!("../tests/fixtures/config/duplicate-keys.yaml");
        assert!(Config::from_yaml_str(dup).is_err());

        let multi = include_str!("../tests/fixtures/config/multi-document.yaml");
        assert!(Config::from_yaml_str(multi).is_err());
    }

    #[test]
    fn default_config_path_uses_posix_xdg() {
        let path = default_config_path().expect("XDG config path should resolve");
        assert!(path.ends_with("floodgate/config.yaml"));
        assert!(!path.to_string_lossy().contains("Application Support"));
    }

    #[test]
    fn priority_section_parses_stop_list_and_aging_policy() {
        let yaml = r#"
schema_version: 1
priority:
  ancestor_stop_list:
    - launchd
    - zsh
  extra_ancestor_stop_list:
    - custom-runner
  aging_enabled: true
  aging_interval: 45s
  max_aging_promotions: 3
"#;
        let cfg = Config::from_yaml_str(yaml).expect("priority YAML should load");
        assert_eq!(
            cfg.priority.effective_ancestor_stop_list(),
            vec!["launchd", "zsh", "custom-runner"]
        );
        let policy = cfg.to_policy_config();
        assert!(policy.priority.aging_enabled);
        assert_eq!(policy.priority.aging_interval_ms, 45_000);
        assert_eq!(policy.priority.max_aging_promotions, 3);
    }

    #[test]
    fn shims_section_defaults_empty_and_validates_rules() {
        let default_cfg = Config::default();
        assert!(default_cfg.shims.is_empty());

        let yaml = include_str!("../tests/fixtures/config/shims-valid.yaml");
        let cfg = Config::from_yaml_str(yaml).expect("valid shims YAML should load");
        assert_eq!(cfg.shim_dir, Some(PathBuf::from("/tmp/rg-shims")));
        assert_eq!(cfg.shims.len(), 3);
        let nix_rule = &cfg.shims["my-nix"];
        assert!(!nix_rule.allow_backfill);
        assert!(!nix_rule.inject_jobserver);
        assert_eq!(nix_rule.value_flags.get("--option"), Some(&2));
        let cargo_rule = &cfg.shims["my-cargo"];
        assert!(cargo_rule.allow_backfill);
        assert!(cargo_rule.inject_jobserver);
        assert_eq!(
            cargo_rule.env_by_role.primary.get("CARGO_BUILD_JOBS"),
            Some(&None)
        );
        assert!(cfg.shims["my-make"].match_all);

        // Round-trip through YAML.
        let serialized = cfg.to_yaml_string().unwrap();
        let reparsed = Config::from_yaml_str(&serialized).unwrap();
        assert_eq!(reparsed, cfg);

        // Invalid rules are rejected.
        for (name, raw) in [
            (
                "shims-invalid-empty-rule.yaml",
                include_str!("../tests/fixtures/config/shims-invalid-empty-rule.yaml"),
            ),
            (
                "shims-invalid-self-name.yaml",
                include_str!("../tests/fixtures/config/shims-invalid-self-name.yaml"),
            ),
            (
                "shims-invalid-slash-name.yaml",
                include_str!("../tests/fixtures/config/shims-invalid-slash-name.yaml"),
            ),
            (
                "shims-invalid-value-flag.yaml",
                include_str!("../tests/fixtures/config/shims-invalid-value-flag.yaml"),
            ),
            (
                "shims-invalid-empty-subcommand.yaml",
                include_str!("../tests/fixtures/config/shims-invalid-empty-subcommand.yaml"),
            ),
            (
                "shims-invalid-env-key.yaml",
                include_str!("../tests/fixtures/config/shims-invalid-env-key.yaml"),
            ),
        ] {
            assert!(
                matches!(Config::from_yaml_str(raw), Err(ConfigError::Validation(_))),
                "expected invalid fixture {name} to be rejected"
            );
        }
    }

    #[test]
    fn config_validates_passthrough_class_rules_and_backfill_qos() {
        let yaml = include_str!("../tests/fixtures/config/shims-priority-and-passthrough.yaml");
        let cfg = Config::from_yaml_str(yaml).expect("valid priority/passthrough YAML should load");
        assert_eq!(cfg.budget.normal.qos, QosTier::Default);
        assert_eq!(cfg.budget.elevated.qos, QosTier::Utility);
        assert_eq!(cfg.backfill.qos, QosTier::Default);
        let nix_rule = &cfg.shims["nix"];
        assert_eq!(nix_rule.passthrough_flags, vec!["--dry-run"]);
        assert_eq!(nix_rule.passthrough_subcommands.len(), 2);
        assert_eq!(nix_rule.class_rules.len(), 2);
        assert_eq!(nix_rule.class_rules[0].class, PriorityClass::Batch);
        assert_eq!(nix_rule.class_rules[1].class, PriorityClass::Interactive);

        // Round-trip through YAML.
        let serialized = cfg.to_yaml_string().unwrap();
        let reparsed = Config::from_yaml_str(&serialized).unwrap();
        assert_eq!(reparsed, cfg);

        // Reject invalid passthrough flag (missing leading '-') and empty class_rule predicate.
        let bad_flag = "shims:\n  nix:\n    match_all: true\n    passthrough_flags: [dry-run]\n";
        assert!(Config::from_yaml_str(bad_flag).is_err());

        let empty_class_rule =
            "shims:\n  nix:\n    match_all: true\n    class_rules:\n      - class: bulk\n";
        assert!(Config::from_yaml_str(empty_class_rule).is_err());
    }
}
