mod validate;

use crate::core::{
    BudgetPolicyConfig, ConcurrencyConfig, EventsPolicyConfig, HealthPolicyConfig,
    HysteresisConfig, MemoryPolicyConfig, PolicyConfig, PriorityPolicyConfig, SamplingConfig,
    StarvationConfig, SupervisorPolicyConfig, ThermalPolicyConfig,
};
pub use crate::core::{ShimClassRule, ShimToolConfig, SubcommandPattern};
use cli_plugin_config::{LoadSpec, Loaded, NamedYaml};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::time::Duration;

pub const APP_NAME: &str = "floodgate";
pub const CONFIG_SCHEMA_VERSION: u32 = 1;

/// Tracked default configuration embedded directly from `config/defaults.yaml`.
pub const DEFAULTS_YAML: &str = include_str!("../../config/defaults.yaml");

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
    pub concurrency: ConcurrencyConfig,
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
            concurrency: self.concurrency,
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
            concurrency: self.concurrency,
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
        validate::validate_config(self)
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
            let capped = slots.max(1);
            self.concurrency.max_slots = capped;
            self.concurrency.min_slots = self.concurrency.min_slots.min(capped).max(1);
        }
        if let Some(reserve) = interactive_reserve {
            self.budget.interactive_reserve = reserve;
        }
        if let Some(ms) = tick_ms {
            self.sampling.tick = Duration::from_millis(ms.max(100));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::{PressureState, QosTier};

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
        let yaml = include_str!("../../tests/fixtures/config/env-override-base.yaml");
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
        let dup = include_str!("../../tests/fixtures/config/duplicate-keys.yaml");
        assert!(Config::from_yaml_str(dup).is_err());

        let multi = include_str!("../../tests/fixtures/config/multi-document.yaml");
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
}
