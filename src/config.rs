use crate::core::{
    Band, BudgetPolicyConfig, EventsPolicyConfig, HealthPolicyConfig, HysteresisConfig,
    MemoryPolicyConfig, PolicyConfig, PressureState, PriorityClass, PriorityPolicyConfig,
    SamplingConfig, StarvationConfig, StateBudgetPolicy, SupervisorPolicyConfig,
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

/// Tracked default configuration embedded directly from `config/defaults.yaml`.
pub const DEFAULTS_YAML: &str = include_str!("../config/defaults.yaml");

const fn serde_true() -> bool {
    true
}

fn is_true(v: &bool) -> bool {
    *v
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
    crate::paths::xdg_config_path(APP_NAME)
        .map_err(|err| ConfigError::Loader(cli_plugin_config::ConfigError::Xdg(err.to_string())))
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
    /// Subcommand sequences that trigger gating (e.g. `["build", ["flake", "check"]]`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub subcommands: Vec<SubcommandPattern>,

    /// Subcommand sequences that bypass gating immediately (overrides `subcommands` and `match_all`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub passthrough_subcommands: Vec<SubcommandPattern>,

    /// Flags (before `--`) that bypass gating immediately (e.g. `"--dry-run"`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub passthrough_flags: Vec<String>,

    /// Apply built-in lightweight passthrough rules for known tools such as `nix` (default: true).
    #[serde(default = "serde_true", skip_serializing_if = "is_true")]
    pub builtin_passthrough: bool,

    /// When true, gate every invocation of this tool regardless of arguments (except passthroughs).
    #[serde(default)]
    pub match_all: bool,

    /// Leading flags that consume a fixed number of following value tokens before the subcommand
    /// (e.g. `{"--option": 2, "-C": 1}`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub value_flags: BTreeMap<String, usize>,

    /// Skip leading `+...` tokens (such as toolchain selectors like `+nightly`) before matching.
    #[serde(default = "serde_true")]
    pub skip_plus_prefix: bool,

    /// Default priority class when `FLOODGATE_CLASS` is not set and no class rule matches.
    #[serde(default)]
    pub class: PriorityClass,

    /// Ordered priority-class override rules evaluated before built-in rules and `class`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub class_rules: Vec<ShimClassRule>,

    /// Apply built-in bulk/interactive priority rules (demote `.direnv` / `direnv` builds to
    /// `batch` and promote interactive TTY invocations to `interactive`; default: true).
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

/// Top-level YAML configuration for `floodgate`, deserialized directly from `config/defaults.yaml`
/// merged with user overrides and `FLOODGATE__*` environment variables via `cli-plugin-config`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct Config {
    pub schema_version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_dir: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shim_dir: Option<PathBuf>,
    pub build_process_names: Vec<String>,
    pub sampling: SamplingConfig,
    pub memory: MemoryPolicyConfig,
    pub thermal: ThermalPolicyConfig,
    pub hysteresis: HysteresisConfig,
    pub budget: BudgetPolicyConfig,
    pub starvation: StarvationConfig,
    pub priority: PriorityPolicyConfig,
    pub health: HealthPolicyConfig,
    pub events: EventsPolicyConfig,
    pub supervisor: SupervisorPolicyConfig,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub shims: BTreeMap<String, ShimToolConfig>,
}

impl Default for Config {
    fn default() -> Self {
        Self::from_defaults()
    }
}

impl Default for PolicyConfig {
    fn default() -> Self {
        Config::from_defaults().into_policy()
    }
}

impl Default for PriorityPolicyConfig {
    fn default() -> Self {
        Config::from_defaults().priority
    }
}

impl Default for HealthPolicyConfig {
    fn default() -> Self {
        Config::from_defaults().health
    }
}

impl Default for EventsPolicyConfig {
    fn default() -> Self {
        Config::from_defaults().events
    }
}

impl Config {
    /// Parse the embedded `config/defaults.yaml` without reading user files or environment vars.
    pub fn from_defaults() -> Self {
        Self::load_from(None, &BTreeMap::new())
            .expect("embedded config/defaults.yaml must deserialize and validate")
    }

    /// Load and validate YAML configuration via `cli-plugin-config`, preserving provenance metadata.
    ///
    /// - If `path` is `Some(p)`, the file must exist and be valid YAML.
    /// - If `path` is `None`, loads `$XDG_CONFIG_HOME/floodgate/config.yaml` (or
    ///   `~/.config/floodgate/config.yaml`) if present, otherwise uses embedded defaults.
    /// - Applies `FLOODGATE__*` environment variable overrides on top of file values.
    pub fn load_loaded(path: Option<&Path>) -> Result<Loaded<Self>, ConfigError> {
        let loaded: Loaded<Self> =
            cli_plugin_config::load_xdg(APP_NAME, DEFAULTS_YAML, path, None, &[])?;
        loaded.value.validate()?;
        Ok(loaded)
    }

    /// Load and validate YAML configuration via `cli-plugin-config`.
    pub fn load(path: Option<&Path>) -> Result<Self, ConfigError> {
        Self::load_loaded(path).map(|loaded| loaded.value)
    }

    /// Pure layered configuration loader returning provenance metadata alongside the typed value.
    pub fn load_from_loaded(
        user_yaml: Option<NamedYaml<'_>>,
        env_vars: &BTreeMap<String, String>,
    ) -> Result<Loaded<Self>, ConfigError> {
        let mut spec = LoadSpec::new(APP_NAME, DEFAULTS_YAML, env_vars, &[]);
        spec.user_yaml = user_yaml;
        let loaded: Loaded<Self> = cli_plugin_config::load_from(&spec)?;
        loaded.value.validate()?;
        Ok(loaded)
    }

    /// Pure layered configuration loader for deterministic testing without host filesystem
    /// or `std::env` access.
    pub fn load_from(
        user_yaml: Option<NamedYaml<'_>>,
        env_vars: &BTreeMap<String, String>,
    ) -> Result<Self, ConfigError> {
        Self::load_from_loaded(user_yaml, env_vars).map(|loaded| loaded.value)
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

    /// Bundle the unified policy structs directly into a [`PolicyConfig`].
    pub fn policy(&self) -> PolicyConfig {
        PolicyConfig {
            sampling: self.sampling,
            memory: self.memory,
            thermal: self.thermal,
            hysteresis: self.hysteresis,
            budget: self.budget,
            starvation: self.starvation.clone(),
            priority: self.priority.clone(),
            health: self.health.clone(),
            events: self.events,
            supervisor: self.supervisor,
        }
    }

    /// Consume `self` into its [`PolicyConfig`] without cloning.
    pub fn into_policy(self) -> PolicyConfig {
        PolicyConfig {
            sampling: self.sampling,
            memory: self.memory,
            thermal: self.thermal,
            hysteresis: self.hysteresis,
            budget: self.budget,
            starvation: self.starvation,
            priority: self.priority,
            health: self.health,
            events: self.events,
            supervisor: self.supervisor,
        }
    }

    /// Validate schema version, hysteresis band directions, budget fractions, and starvation rules.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.schema_version != CONFIG_SCHEMA_VERSION {
            return Err(ConfigError::Validation(format!(
                "unsupported schema-version {} (expected {CONFIG_SCHEMA_VERSION})",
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
            "memory.swapin-mib-per-s.elevated",
            self.memory.swapin_mib_per_s.elevated,
        )?;
        validate_upper_band(
            "memory.swapin-mib-per-s.pressured",
            self.memory.swapin_mib_per_s.pressured,
        )?;
        validate_upper_band(
            "memory.swapin-mib-per-s.critical",
            self.memory.swapin_mib_per_s.critical,
        )?;
        if self.memory.swapin_mib_per_s.elevated.enter
            > self.memory.swapin_mib_per_s.pressured.enter
            || self.memory.swapin_mib_per_s.pressured.enter
                > self.memory.swapin_mib_per_s.critical.enter
        {
            return Err(ConfigError::Validation(
                "memory.swapin-mib-per-s enter thresholds must satisfy elevated <= pressured <= critical"
                    .to_string(),
            ));
        }

        validate_upper_band(
            "memory.swapout-mib-per-s.elevated",
            self.memory.swapout_mib_per_s.elevated,
        )?;
        validate_upper_band(
            "memory.swapout-mib-per-s.pressured",
            self.memory.swapout_mib_per_s.pressured,
        )?;
        if self.memory.swapout_mib_per_s.elevated.enter
            > self.memory.swapout_mib_per_s.pressured.enter
        {
            return Err(ConfigError::Validation(
                "memory.swapout-mib-per-s enter thresholds must satisfy elevated <= pressured"
                    .to_string(),
            ));
        }

        // Lower-is-worse bands (swap headroom): exit must be strictly above enter.
        validate_lower_band(
            "memory.swap-headroom-gib.pressured",
            self.memory.swap_headroom_gib.pressured,
        )?;
        validate_lower_band(
            "memory.swap-headroom-gib.critical",
            self.memory.swap_headroom_gib.critical,
        )?;
        if self.memory.swap_headroom_gib.critical.enter
            > self.memory.swap_headroom_gib.pressured.enter
        {
            return Err(ConfigError::Validation(
                "memory.swap-headroom-gib enter thresholds must satisfy critical <= pressured"
                    .to_string(),
            ));
        }

        if let Some(decomp) = self.memory.decompress_mib_per_s {
            if let Some(b) = decomp.elevated {
                validate_upper_band("memory.decompress-mib-per-s.elevated", b)?;
            }
            if let Some(b) = decomp.pressured {
                validate_upper_band("memory.decompress-mib-per-s.pressured", b)?;
            }
            if let Some(b) = decomp.critical {
                validate_upper_band("memory.decompress-mib-per-s.critical", b)?;
            }
        }

        validate_state_budget("budget.normal", self.budget.normal)?;
        validate_state_budget("budget.elevated", self.budget.elevated)?;
        validate_state_budget("budget.pressured", self.budget.pressured)?;
        validate_state_budget("budget.critical", self.budget.critical)?;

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
        }
        if let Some(ms) = tick_ms {
            self.sampling.tick = Duration::from_millis(ms.max(100));
        }
    }
}

fn validate_supervisor(supervisor: &SupervisorPolicyConfig) -> Result<(), ConfigError> {
    if supervisor.max_override_ttl < Duration::from_secs(1) {
        return Err(ConfigError::Validation(
            "supervisor.max-override-ttl must be at least 1s".to_string(),
        ));
    }
    if supervisor.default_override_ttl < Duration::from_secs(1) {
        return Err(ConfigError::Validation(
            "supervisor.default-override-ttl must be at least 1s".to_string(),
        ));
    }
    if supervisor.default_override_ttl > supervisor.max_override_ttl {
        return Err(ConfigError::Validation(
            "supervisor.default-override-ttl must not exceed supervisor.max-override-ttl"
                .to_string(),
        ));
    }
    Ok(())
}

fn validate_events(events: &EventsPolicyConfig) -> Result<(), ConfigError> {
    if events.ring_capacity < 16 {
        return Err(ConfigError::Validation(
            "events.ring-capacity must be at least 16".to_string(),
        ));
    }
    if events.max_subscribers == 0 {
        return Err(ConfigError::Validation(
            "events.max-subscribers must be at least 1".to_string(),
        ));
    }
    if events.queue_depth_threshold == 0 {
        return Err(ConfigError::Validation(
            "events.queue-depth-threshold must be at least 1".to_string(),
        ));
    }
    Ok(())
}

fn validate_health(health: &HealthPolicyConfig) -> Result<(), ConfigError> {
    if health.sample_interval < Duration::from_millis(100) {
        return Err(ConfigError::Validation(
            "health.sample-interval must be at least 100ms".to_string(),
        ));
    }
    if !health.stall_cpu_threshold_pct.is_finite()
        || health.stall_cpu_threshold_pct < 0.0
        || health.stall_cpu_threshold_pct > 100.0
    {
        return Err(ConfigError::Validation(format!(
            "health.stall-cpu-threshold-pct ({}) must be in [0.0, 100.0]",
            health.stall_cpu_threshold_pct
        )));
    }
    Ok(())
}

fn validate_upper_band(name: &str, band: Band) -> Result<(), ConfigError> {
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

fn validate_lower_band(name: &str, band: Band) -> Result<(), ConfigError> {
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

fn validate_state_budget(name: &str, budget: StateBudgetPolicy) -> Result<(), ConfigError> {
    if let Some(frac) = budget.jobserver_fraction {
        if !frac.is_finite() || frac <= 0.0 || frac > 1.0 {
            return Err(ConfigError::Validation(format!(
                "{name}.jobserver-fraction ({frac}) must be in (0.0, 1.0]"
            )));
        }
    }
    if let Some(tokens) = budget.jobserver_tokens {
        if tokens == 0 {
            return Err(ConfigError::Validation(format!(
                "{name}.jobserver-tokens must be >= 1"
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
                "shims.{tool}: must set match-all: true or declare at least one subcommand"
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
                    "shims.{tool}.passthrough-subcommands[{idx}]: pattern must contain only non-empty tokens"
                )));
            }
        }
        for (idx, flag) in rule.passthrough_flags.iter().enumerate() {
            if flag.is_empty() || !flag.starts_with('-') {
                return Err(ConfigError::Validation(format!(
                    "shims.{tool}.passthrough-flags[{idx}]: flag '{flag}' must start with '-'"
                )));
            }
        }
        for (idx, class_rule) in rule.class_rules.iter().enumerate() {
            if !class_rule.has_predicate() {
                return Err(ConfigError::Validation(format!(
                    "shims.{tool}.class-rules[{idx}]: rule must specify at least one predicate (subcommands, args-contain, ancestors, env-present, or tty)"
                )));
            }
            for (p_idx, pat) in class_rule.subcommands.iter().enumerate() {
                let tokens = pat.tokens();
                if tokens.is_empty() || tokens.iter().any(|t| t.is_empty()) {
                    return Err(ConfigError::Validation(format!(
                        "shims.{tool}.class-rules[{idx}].subcommands[{p_idx}]: pattern must contain only non-empty tokens"
                    )));
                }
            }
            if class_rule.args_contain.iter().any(String::is_empty) {
                return Err(ConfigError::Validation(format!(
                    "shims.{tool}.class-rules[{idx}].args-contain: substrings must be non-empty"
                )));
            }
            if class_rule.ancestors.iter().any(String::is_empty) {
                return Err(ConfigError::Validation(format!(
                    "shims.{tool}.class-rules[{idx}].ancestors: process names must be non-empty"
                )));
            }
            if class_rule
                .env_present
                .iter()
                .any(|k| k.is_empty() || k.contains('=') || k.contains('\0'))
            {
                return Err(ConfigError::Validation(format!(
                    "shims.{tool}.class-rules[{idx}].env-present: invalid environment variable name"
                )));
            }
        }
        for flag in rule.value_flags.keys() {
            if flag.is_empty() || !flag.starts_with('-') {
                return Err(ConfigError::Validation(format!(
                    "shims.{tool}.value-flags.{flag}: flag name must start with '-'"
                )));
            }
        }
        for key in rule.env.keys() {
            if key.is_empty() || key.contains('=') || key.contains('\0') {
                return Err(ConfigError::Validation(format!(
                    "shims.{tool}.env.{key}: invalid environment variable name"
                )));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::QosTier;

    #[test]
    fn config_rejects_unknown_keys_and_inverted_bands() {
        let unknown_top = "unknown-key: true\n";
        assert!(Config::from_yaml_str(unknown_top).is_err());

        let unknown_nested = "memory:\n  bogus-threshold: 42\n";
        assert!(Config::from_yaml_str(unknown_nested).is_err());

        // Inverted higher-is-worse band (exit >= enter):
        let inverted_swapin = r#"
memory:
  swapin-mib-per-s:
    pressured: { enter: 16, exit: 32 }
"#;
        assert!(Config::from_yaml_str(inverted_swapin).is_err());

        // Inverted lower-is-worse band (headroom exit <= enter):
        let inverted_headroom = r#"
memory:
  swap-headroom-gib:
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
  "schema-version": 1,
  "sampling": { "tick": "2s", "rate-window": "20s", "warmup": "10s" },
  "budget": { "interactive-reserve": 3 },
  "starvation": { "max-wait": "15m", "trickle-slots": 1, "states": ["pressured"] }
}"#;
        let cfg = Config::from_yaml_str(json).expect("valid JSON should parse as YAML 1.2");
        assert_eq!(cfg.sampling.tick, Duration::from_secs(2));
        assert_eq!(cfg.sampling.rate_window, Duration::from_secs(20));
        assert_eq!(cfg.sampling.warmup, Duration::from_secs(10));
        assert_eq!(cfg.budget.interactive_reserve, 3);
        assert_eq!(cfg.starvation.max_wait, Duration::from_secs(15 * 60));
    }

    #[test]
    fn cli_overrides_take_precedence_over_yaml() {
        let yaml = r#"
sampling:
  tick: 2s
budget:
  interactive-reserve: 3
  normal:
    heavy-slots: 4
    jobserver-fraction: 1.0
    qos: utility
"#;
        let mut cfg = Config::from_yaml_str(yaml).unwrap();
        assert_eq!(cfg.budget.normal.heavy_slots, 4);
        assert_eq!(cfg.budget.interactive_reserve, 3);
        assert_eq!(cfg.sampling.tick, Duration::from_secs(2));

        // Unset CLI options preserve YAML values:
        cfg.apply_cli_overrides(None, None, None);
        assert_eq!(cfg.budget.normal.heavy_slots, 4);
        assert_eq!(cfg.budget.interactive_reserve, 3);
        assert_eq!(cfg.sampling.tick, Duration::from_secs(2));

        // Explicit CLI options override YAML values:
        cfg.apply_cli_overrides(Some(1), Some(4), Some(500));
        assert_eq!(cfg.budget.normal.heavy_slots, 1);
        assert_eq!(cfg.budget.interactive_reserve, 4);
        assert_eq!(cfg.sampling.tick, Duration::from_millis(500));
    }

    #[test]
    fn embedded_defaults_round_trip_and_carry_defaults_provenance() {
        let loaded = Config::load_from_loaded(None, &BTreeMap::new())
            .expect("embedded defaults should load");
        assert_eq!(
            loaded.provenance("sampling.tick").as_deref(),
            Some("defaults")
        );
        assert_eq!(
            loaded.provenance("budget.interactive-reserve").as_deref(),
            Some("defaults")
        );

        let annotated = loaded
            .render_annotated_yaml()
            .expect("annotated YAML should render");
        assert!(annotated.contains("# defaults"), "annotated:\n{annotated}");

        let reparsed = Config::from_yaml_str(&annotated).expect("annotated YAML should round-trip");
        assert_eq!(reparsed, loaded.value);

        // Empty YAML document also yields Config::default().
        let empty = Config::from_yaml_str("{}\n").expect("empty mapping should use defaults");
        assert_eq!(empty, loaded.value);

        // Serialized Config also round-trips cleanly.
        let yaml = loaded.value.to_yaml_string().expect("serialize defaults");
        let reparsed_plain = Config::from_yaml_str(&yaml).expect("plain YAML should round-trip");
        assert_eq!(reparsed_plain, loaded.value);
    }

    #[test]
    fn env_overrides_apply_on_top_of_yaml_with_provenance() {
        let yaml = include_str!("../tests/fixtures/config/env-override-base.yaml");
        let env = BTreeMap::from([
            ("FLOODGATE__SAMPLING__TICK".to_string(), "3s".to_string()),
            (
                "FLOODGATE__SAMPLING__RATE_WINDOW".to_string(),
                "20s".to_string(),
            ),
            (
                "FLOODGATE__BUDGET__INTERACTIVE_RESERVE".to_string(),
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

        let loaded = Config::load_from_loaded(
            Some(NamedYaml {
                label: "user: test.yaml",
                yaml,
            }),
            &env,
        )
        .expect("layered YAML + FLOODGATE__* env should load");

        let cfg = &loaded.value;
        assert_eq!(cfg.sampling.tick, Duration::from_secs(3));
        assert_eq!(cfg.sampling.rate_window, Duration::from_secs(20));
        assert_eq!(cfg.sampling.warmup, Duration::from_secs(5));
        assert_eq!(cfg.memory.swapin_mib_per_s.elevated.enter, 6.0);
        assert_eq!(cfg.memory.swapin_mib_per_s.elevated.exit, 2.0);
        assert_eq!(
            cfg.hysteresis.escalate_after.elevated,
            Duration::from_secs(4)
        );
        assert_eq!(cfg.budget.interactive_reserve, 4);
        assert_eq!(cfg.starvation.max_wait, Duration::from_secs(15 * 60));
        assert_eq!(cfg.thermal.fair, PressureState::Pressured);

        assert_eq!(
            loaded.provenance("sampling.tick").as_deref(),
            Some("env: FLOODGATE__SAMPLING__TICK")
        );
        assert_eq!(
            loaded
                .provenance("hysteresis.escalate-after.elevated")
                .as_deref(),
            Some("user: test.yaml")
        );
        assert_eq!(
            loaded.provenance("sampling.warmup").as_deref(),
            Some("defaults")
        );
    }

    #[test]
    fn policy_preserves_all_state_budgets_and_runtime_fields() {
        let yaml = r#"
runtime-dir: /tmp/floodgate-test
build-process-names: [cargo, rustc, bazel]
budget:
  interactive-reserve: 1
  normal:
    heavy-slots: 1
    jobserver-fraction: 0.9
    qos: utility
  elevated:
    heavy-slots: 1
    jobserver-fraction: 0.6
    qos: utility
  pressured:
    heavy-slots: 0
    jobserver-tokens: 3
    qos: background
  critical:
    heavy-slots: 0
    jobserver-tokens: 2
    qos: background
"#;
        let cfg = Config::from_yaml_str(yaml).expect("valid YAML should load");
        assert_eq!(cfg.runtime_dir, Some(PathBuf::from("/tmp/floodgate-test")));
        assert_eq!(cfg.build_process_names, vec!["cargo", "rustc", "bazel"]);

        let policy = cfg.policy();
        assert_eq!(policy.budget.interactive_reserve, 1);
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
schema-version: 1
priority:
  ancestor-stop-list:
    - launchd
    - zsh
  extra-ancestor-stop-list:
    - custom-runner
  aging-enabled: true
  aging-interval: 45s
  max-aging-promotions: 3
"#;
        let cfg = Config::from_yaml_str(yaml).expect("priority YAML should load");
        assert_eq!(
            cfg.priority.effective_ancestor_stop_list(),
            vec!["launchd", "zsh", "custom-runner"]
        );
        let policy = cfg.policy();
        assert!(policy.priority.aging_enabled);
        assert_eq!(policy.priority.aging_interval_ms(), 45_000);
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
        assert!(!nix_rule.inject_jobserver);
        assert_eq!(nix_rule.value_flags.get("--option"), Some(&2));
        let cargo_rule = &cfg.shims["my-cargo"];
        assert!(cargo_rule.inject_jobserver);
        assert_eq!(cargo_rule.env.get("CARGO_BUILD_JOBS"), Some(&None));
        assert_eq!(cargo_rule.args, vec!["--color=never"]);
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
    fn config_validates_passthrough_and_class_rules() {
        let yaml = include_str!("../tests/fixtures/config/shims-priority-and-passthrough.yaml");
        let cfg = Config::from_yaml_str(yaml).expect("valid priority/passthrough YAML should load");
        assert_eq!(cfg.budget.normal.qos, QosTier::Default);
        assert_eq!(cfg.budget.elevated.qos, QosTier::Utility);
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

        // Reject invalid passthrough flag (missing leading '-') and empty class-rule predicate.
        let bad_flag = "shims:\n  nix:\n    match-all: true\n    passthrough-flags: [dry-run]\n";
        assert!(Config::from_yaml_str(bad_flag).is_err());

        let empty_class_rule =
            "shims:\n  nix:\n    match-all: true\n    class-rules:\n      - class: bulk\n";
        assert!(Config::from_yaml_str(empty_class_rule).is_err());
    }
}
