mod drain;
mod state;

pub use drain::{
    DrainItemOutcome, DrainItemResult, DrainReport, FloodgateExecutor, GateRunOutcome,
    IdleTaskExecutor, InsideGateExecutor, PlannedWorkItem, WorkItemKind, drain_due_work,
    format_drain_report, plan_due_work,
};
pub use state::{
    LoadedTicket, MaintenanceStatus, QueueTicketStatus, RecurringTaskStatus, available_disk_gib,
    compute_status, enqueue_ticket, format_maintenance_status, load_queue_tickets, load_stamps,
    now_secs, queue_dir, read_stamp, stamp_path, stamps_dir, write_stamp_atomic,
};

use cli_plugin_config::{EnvKeyCase, LoadSpec, Loaded, NamedYaml};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;

pub const MAINTENANCE_APP_NAME: &str = "idle-maintenance";
pub const IR_SCHEMA_VERSION: u32 = 1;

/// Tracked default configuration embedded directly from `config/idle-maintenance.default.yaml`.
pub const MAINTENANCE_DEFAULTS_YAML: &str =
    include_str!("../../config/idle-maintenance.default.yaml");

/// Errors returned while loading, validating, or running Cleanup IR tasks.
#[derive(Debug)]
pub enum MaintenanceError {
    Loader(cli_plugin_config::ConfigError),
    Yaml(serde_yaml_ng::Error),
    Io(io::Error),
    Validation(String),
}

impl fmt::Display for MaintenanceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Loader(err) => write!(f, "{err}"),
            Self::Yaml(err) => write!(f, "invalid YAML: {err}"),
            Self::Io(err) => write!(f, "I/O error: {err}"),
            Self::Validation(msg) => write!(f, "invalid maintenance config: {msg}"),
        }
    }
}

impl std::error::Error for MaintenanceError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Loader(err) => Some(err),
            Self::Yaml(err) => Some(err),
            Self::Io(err) => Some(err),
            Self::Validation(_) => None,
        }
    }
}

impl From<cli_plugin_config::ConfigError> for MaintenanceError {
    fn from(value: cli_plugin_config::ConfigError) -> Self {
        Self::Loader(value)
    }
}

impl From<serde_yaml_ng::Error> for MaintenanceError {
    fn from(value: serde_yaml_ng::Error) -> Self {
        Self::Yaml(value)
    }
}

impl From<io::Error> for MaintenanceError {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}

fn default_ticket_schema_version() -> u32 {
    IR_SCHEMA_VERSION
}

fn default_priority() -> i32 {
    100
}

/// Settings forwarded to `floodgate run --class idle --try`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GateSettings {
    #[serde(alias = "floodgate-bin")]
    pub floodgate_bin: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub socket: Option<PathBuf>,
    #[serde(alias = "status-file", skip_serializing_if = "Option::is_none")]
    pub status_file: Option<PathBuf>,
    #[serde(alias = "min-human-idle", with = "humantime_serde")]
    pub min_human_idle: Duration,
    #[serde(alias = "require-ac")]
    pub require_ac: bool,
    #[serde(alias = "headless-is-idle")]
    pub headless_is_idle: bool,
    #[serde(alias = "no-taskpolicy")]
    pub no_taskpolicy: bool,
}

impl Default for GateSettings {
    fn default() -> Self {
        MaintenanceConfig::from_defaults().gate
    }
}

/// Declarative recurring task entry in the Cleanup IR.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecurringTask {
    pub id: String,
    pub command: Vec<String>,
    #[serde(default = "default_priority")]
    pub priority: i32,
    #[serde(alias = "min-interval", with = "humantime_serde")]
    pub min_interval: Duration,
    #[serde(
        default,
        alias = "low-disk-interval",
        with = "humantime_serde::option",
        skip_serializing_if = "Option::is_none"
    )]
    pub low_disk_interval: Option<Duration>,
    #[serde(
        default,
        alias = "low-disk-threshold-gib",
        skip_serializing_if = "Option::is_none"
    )]
    pub low_disk_threshold_gib: Option<f64>,
    #[serde(
        default,
        with = "humantime_serde::option",
        skip_serializing_if = "Option::is_none"
    )]
    pub timeout: Option<Duration>,
    #[serde(
        default,
        alias = "working-dir",
        skip_serializing_if = "Option::is_none"
    )]
    pub working_dir: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// Top-level versioned YAML Cleanup IR configuration.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaintenanceConfig {
    #[serde(alias = "schema-version")]
    pub schema_version: u32,
    #[serde(alias = "state-dir", skip_serializing_if = "Option::is_none")]
    pub state_dir: Option<PathBuf>,
    #[serde(alias = "disk-check-path")]
    pub disk_check_path: PathBuf,
    #[serde(
        alias = "low-disk-threshold-gib",
        skip_serializing_if = "Option::is_none"
    )]
    pub low_disk_threshold_gib: Option<f64>,
    pub gate: GateSettings,
    pub tasks: Vec<RecurringTask>,
}

impl Default for MaintenanceConfig {
    fn default() -> Self {
        Self::from_defaults()
    }
}

impl MaintenanceConfig {
    /// Parse the embedded `config/idle-maintenance.default.yaml` without reading user files or
    /// environment variables.
    #[must_use]
    pub fn from_defaults() -> Self {
        Self::load_from(None, &BTreeMap::new())
            .expect("embedded config/idle-maintenance.default.yaml must deserialize and validate")
    }

    /// Load and validate Cleanup IR YAML via `cli-plugin-config`, preserving provenance metadata.
    ///
    /// - If `path` is `Some(p)`, the file must exist and be valid YAML.
    /// - If `path` is `None`, loads `$XDG_CONFIG_HOME/idle-maintenance/config.yaml` (or
    ///   `~/.config/idle-maintenance/config.yaml`) if present, otherwise uses embedded defaults.
    /// - Applies `IDLE_MAINTENANCE__*` environment variable overrides and `cli_sets`
    ///   (`key.path=yaml_value`) on top of file values.
    ///
    /// # Errors
    /// Returns [`MaintenanceError::Loader`] if XDG path resolution, file reading, or layered YAML
    /// parsing/extraction fails, or [`MaintenanceError::Validation`] if semantic validation fails.
    pub fn load_loaded(
        path: Option<&Path>,
        cli_sets: &[String],
    ) -> Result<Loaded<Self>, MaintenanceError> {
        let user_path = match path {
            Some(p) => p.to_path_buf(),
            None => cli_plugin_config::xdg_config_path(MAINTENANCE_APP_NAME)?,
        };

        let user_owned = match fs::read_to_string(&user_path) {
            Ok(contents) => Some((format!("user: {}", user_path.display()), contents)),
            Err(err) if path.is_none() && err.kind() == io::ErrorKind::NotFound => None,
            Err(source) => {
                return Err(cli_plugin_config::ConfigError::Io {
                    path: user_path,
                    source,
                }
                .into());
            }
        };

        let env_vars: BTreeMap<String, String> = std::env::vars().collect();
        let user_yaml = user_owned.as_ref().map(|(label, yaml)| NamedYaml {
            label: label.as_str(),
            yaml: yaml.as_str(),
        });
        Self::load_from_loaded(user_yaml, &env_vars, cli_sets)
    }

    /// Load and validate Cleanup IR YAML via `cli-plugin-config`.
    ///
    /// # Errors
    /// Returns [`MaintenanceError`] if loading, parsing, or validation fails.
    pub fn load(path: Option<&Path>) -> Result<Self, MaintenanceError> {
        Self::load_loaded(path, &[]).map(|loaded| loaded.value)
    }

    /// Pure layered configuration loader returning provenance metadata alongside the typed value.
    ///
    /// # Errors
    /// Returns [`MaintenanceError::Loader`] on YAML syntax, duplicate-key, multi-document, secret,
    /// CLI override, or schema errors, or [`MaintenanceError::Validation`] on semantic errors.
    pub fn load_from_loaded(
        user_yaml: Option<NamedYaml<'_>>,
        env_vars: &BTreeMap<String, String>,
        cli_sets: &[String],
    ) -> Result<Loaded<Self>, MaintenanceError> {
        let base_spec = LoadSpec::new(
            MAINTENANCE_APP_NAME,
            MAINTENANCE_DEFAULTS_YAML,
            env_vars,
            cli_sets,
        )
        .with_env_key_case(EnvKeyCase::SnakeCase);
        let spec = match user_yaml {
            Some(user) => base_spec.with_user_yaml(user),
            None => base_spec,
        };
        let loaded: Loaded<Self> = cli_plugin_config::load_from(&spec)?;
        loaded.value.validate()?;
        Ok(loaded)
    }

    /// Pure layered configuration loader for deterministic testing without host filesystem
    /// or `std::env` access.
    ///
    /// # Errors
    /// Returns [`MaintenanceError`] if layered parsing or semantic validation fails.
    pub fn load_from(
        user_yaml: Option<NamedYaml<'_>>,
        env_vars: &BTreeMap<String, String>,
    ) -> Result<Self, MaintenanceError> {
        Self::load_from_loaded(user_yaml, env_vars, &[]).map(|loaded| loaded.value)
    }

    /// Parse and validate YAML layered on top of `MAINTENANCE_DEFAULTS_YAML`.
    ///
    /// # Errors
    /// Returns [`MaintenanceError`] if parsing or validation fails.
    pub fn from_yaml_str(raw: &str) -> Result<Self, MaintenanceError> {
        Self::load_from(
            Some(NamedYaml {
                label: "inline",
                yaml: raw,
            }),
            &BTreeMap::new(),
        )
    }

    /// Render the effective merged configuration as YAML with `# <origin>` provenance comments.
    ///
    /// Works around `cli-plugin-config::format_yaml_leaf` formatting `Value::Dict` elements inside
    /// `Value::Array` as `{}` by serializing non-empty `tasks` via `serde_yaml_ng` under the
    /// recorded `tasks` provenance label.
    ///
    /// # Errors
    /// Returns [`MaintenanceError::Loader`] if the merged value tree cannot be extracted, or
    /// [`MaintenanceError::Yaml`] if serializing `tasks` fails.
    pub fn render_annotated_yaml(loaded: &Loaded<Self>) -> Result<String, MaintenanceError> {
        let rendered = loaded.render_annotated_yaml()?;
        if loaded.value.tasks.is_empty() {
            return Ok(rendered);
        }
        let origin = loaded
            .provenance("tasks")
            .unwrap_or_else(|| "unknown".to_string());
        let tasks_yaml = serde_yaml_ng::to_string(&loaded.value.tasks)?;
        Ok(splice_rendered_tasks(&rendered, &origin, &tasks_yaml))
    }

    /// Load and validate a specific YAML file from disk without host env overrides.
    pub fn load_file(path: &Path) -> Result<Self, MaintenanceError> {
        let yaml = fs::read_to_string(path)?;
        let label = path.to_string_lossy();
        Self::load_from(
            Some(NamedYaml {
                label: &label,
                yaml: &yaml,
            }),
            &BTreeMap::new(),
        )
    }

    /// Serialize this configuration to YAML.
    pub fn to_yaml_string(&self) -> Result<String, MaintenanceError> {
        Ok(serde_yaml_ng::to_string(self)?)
    }

    /// Resolve effective state directory (`state_dir` override, `$XDG_STATE_HOME/idle-maintenance`,
    /// or `~/.local/state/idle-maintenance`) via [`crate::paths::xdg_state_dir`].
    pub fn resolve_state_dir(&self, cli_override: Option<&Path>) -> PathBuf {
        if let Some(p) = cli_override {
            return p.to_path_buf();
        }
        if let Some(ref p) = self.state_dir {
            return p.clone();
        }
        crate::paths::xdg_state_dir(MAINTENANCE_APP_NAME)
    }

    /// Validate schema version, unique task IDs, commands, intervals, and thresholds.
    pub fn validate(&self) -> Result<(), MaintenanceError> {
        if self.schema_version != IR_SCHEMA_VERSION {
            return Err(MaintenanceError::Validation(format!(
                "unsupported schema_version {} (expected {IR_SCHEMA_VERSION})",
                self.schema_version
            )));
        }
        if self.disk_check_path.as_os_str().is_empty()
            || self
                .disk_check_path
                .to_str()
                .is_some_and(|raw| raw.trim().is_empty())
        {
            return Err(MaintenanceError::Validation(
                "disk_check_path must not be empty".to_string(),
            ));
        }
        if let Some(thresh) = self.low_disk_threshold_gib {
            if !thresh.is_finite() || thresh <= 0.0 {
                return Err(MaintenanceError::Validation(format!(
                    "low_disk_threshold_gib ({thresh}) must be finite and > 0"
                )));
            }
        }
        if self.gate.floodgate_bin.trim().is_empty() {
            return Err(MaintenanceError::Validation(
                "gate.floodgate_bin must not be empty".to_string(),
            ));
        }

        let mut seen_ids = HashSet::new();
        for task in &self.tasks {
            validate_id(&task.id)?;
            if !seen_ids.insert(task.id.as_str()) {
                return Err(MaintenanceError::Validation(format!(
                    "duplicate task id '{}'",
                    task.id
                )));
            }
            validate_command(&task.id, &task.command)?;
            if task.min_interval.is_zero() {
                return Err(MaintenanceError::Validation(format!(
                    "task '{}': min_interval must be > 0",
                    task.id
                )));
            }
            if let Some(thresh) = task.low_disk_threshold_gib {
                if !thresh.is_finite() || thresh <= 0.0 {
                    return Err(MaintenanceError::Validation(format!(
                        "task '{}': low_disk_threshold_gib ({thresh}) must be finite and > 0",
                        task.id
                    )));
                }
            }
            if let Some(low_iv) = task.low_disk_interval {
                if low_iv.is_zero() {
                    return Err(MaintenanceError::Validation(format!(
                        "task '{}': low_disk_interval must be > 0",
                        task.id
                    )));
                }
                if low_iv > task.min_interval {
                    return Err(MaintenanceError::Validation(format!(
                        "task '{}': low_disk_interval must be <= min_interval",
                        task.id
                    )));
                }
                if task
                    .low_disk_threshold_gib
                    .or(self.low_disk_threshold_gib)
                    .is_none()
                {
                    return Err(MaintenanceError::Validation(format!(
                        "task '{}': low_disk_interval requires low_disk_threshold_gib on the task or top-level config",
                        task.id
                    )));
                }
            }
            if let Some(timeout) = task.timeout {
                if timeout.is_zero() {
                    return Err(MaintenanceError::Validation(format!(
                        "task '{}': timeout must be > 0",
                        task.id
                    )));
                }
            }
        }
        Ok(())
    }
}

/// Dynamic one-off ticket stored under `<state_dir>/queue.d/*.yaml`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueueTicket {
    #[serde(default = "default_ticket_schema_version", alias = "schema-version")]
    pub schema_version: u32,
    pub id: String,
    pub command: Vec<String>,
    #[serde(default = "default_priority")]
    pub priority: i32,
    #[serde(default, alias = "created-at-secs")]
    pub created_at_secs: u64,
    #[serde(
        default,
        with = "humantime_serde::option",
        skip_serializing_if = "Option::is_none"
    )]
    pub timeout: Option<Duration>,
    #[serde(
        default,
        alias = "working-dir",
        skip_serializing_if = "Option::is_none"
    )]
    pub working_dir: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

impl QueueTicket {
    pub fn validate(&self) -> Result<(), MaintenanceError> {
        if self.schema_version != IR_SCHEMA_VERSION {
            return Err(MaintenanceError::Validation(format!(
                "unsupported ticket schema_version {} (expected {IR_SCHEMA_VERSION})",
                self.schema_version
            )));
        }
        validate_id(&self.id)?;
        validate_command(&self.id, &self.command)?;
        if let Some(timeout) = self.timeout {
            if timeout.is_zero() {
                return Err(MaintenanceError::Validation(format!(
                    "ticket '{}': timeout must be > 0",
                    self.id
                )));
            }
        }
        Ok(())
    }

    pub fn load_file(path: &Path) -> Result<Self, MaintenanceError> {
        let raw = fs::read_to_string(path)?;
        let ticket: Self = serde_yaml_ng::from_str(&raw)?;
        ticket.validate()?;
        Ok(ticket)
    }

    pub fn to_yaml_string(&self) -> Result<String, MaintenanceError> {
        Ok(serde_yaml_ng::to_string(self)?)
    }
}

fn splice_rendered_tasks(rendered: &str, origin: &str, tasks_yaml: &str) -> String {
    let indented_tasks: String = tasks_yaml
        .lines()
        .map(|line| {
            if line.is_empty() {
                "\n".to_string()
            } else {
                format!("  {line}\n")
            }
        })
        .collect();
    rendered
        .lines()
        .map(|line| {
            if line.starts_with("tasks: [") {
                format!("tasks:  # {origin}\n{indented_tasks}")
            } else {
                format!("{line}\n")
            }
        })
        .collect()
}

fn validate_id(id: &str) -> Result<(), MaintenanceError> {
    if id.is_empty()
        || id == "."
        || id == ".."
        || !id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.')
    {
        return Err(MaintenanceError::Validation(format!(
            "invalid id '{id}': must be non-empty ASCII [A-Za-z0-9._-]"
        )));
    }
    Ok(())
}

fn validate_command(id: &str, command: &[String]) -> Result<(), MaintenanceError> {
    if command.is_empty() || command[0].trim().is_empty() {
        return Err(MaintenanceError::Validation(format!(
            "item '{id}': command must be a non-empty argv array"
        )));
    }
    Ok(())
}

#[cfg(test)]
pub(super) fn fixtures_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/maintenance")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn embedded_defaults_parse_validate_and_carry_defaults_provenance() {
        let loaded = MaintenanceConfig::load_from_loaded(None, &BTreeMap::new(), &[])
            .expect("embedded idle-maintenance defaults should load");
        let cfg = &loaded.value;
        assert_eq!(*cfg, MaintenanceConfig::default());
        assert_eq!(cfg.gate, GateSettings::default());
        assert_eq!(cfg.schema_version, IR_SCHEMA_VERSION);
        assert_eq!(cfg.state_dir, None);
        assert_eq!(cfg.disk_check_path, PathBuf::from("/"));
        assert_eq!(cfg.low_disk_threshold_gib, None);
        assert_eq!(cfg.gate.floodgate_bin, "floodgate");
        assert_eq!(cfg.gate.socket, None);
        assert_eq!(cfg.gate.status_file, None);
        assert_eq!(cfg.gate.min_human_idle, Duration::from_secs(10 * 60));
        assert!(!cfg.gate.require_ac);
        assert!(cfg.gate.headless_is_idle);
        assert!(!cfg.gate.no_taskpolicy);
        assert!(cfg.tasks.is_empty());

        for key in [
            "schema_version",
            "state_dir",
            "disk_check_path",
            "low_disk_threshold_gib",
            "gate.floodgate_bin",
            "gate.socket",
            "gate.status_file",
            "gate.min_human_idle",
            "gate.require_ac",
            "gate.headless_is_idle",
            "gate.no_taskpolicy",
            "tasks",
        ] {
            assert_eq!(
                loaded.provenance(key).as_deref(),
                Some("defaults"),
                "expected defaults provenance for `{key}`"
            );
        }

        let annotated = MaintenanceConfig::render_annotated_yaml(&loaded)
            .expect("annotated YAML should render");
        assert!(annotated.contains("# defaults"), "annotated:\n{annotated}");
        let reparsed =
            MaintenanceConfig::from_yaml_str(&annotated).expect("annotated YAML should round-trip");
        assert_eq!(reparsed, *cfg);

        let empty =
            MaintenanceConfig::from_yaml_str("{}\n").expect("empty mapping should yield defaults");
        assert_eq!(empty, *cfg);

        // Every setting key in config/idle-maintenance.default.yaml carries an immediately
        // preceding comment explaining its behavior, allowed values, and unit.
        let mut prev_was_comment = false;
        for (idx, line) in MAINTENANCE_DEFAULTS_YAML.lines().enumerate() {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                prev_was_comment = false;
                continue;
            }
            if trimmed.starts_with('#') {
                prev_was_comment = true;
                continue;
            }
            assert!(
                prev_was_comment,
                "config/idle-maintenance.default.yaml line {} (`{trimmed}`) is missing a preceding comment",
                idx + 1
            );
            prev_was_comment = false;
        }
    }

    #[test]
    fn render_annotated_yaml_preserves_tasks_and_round_trips() {
        let yaml = include_str!("../../tests/fixtures/maintenance/valid-ir.yaml");
        let loaded = MaintenanceConfig::load_from_loaded(
            Some(NamedYaml {
                label: "user: valid-ir.yaml",
                yaml,
            }),
            &BTreeMap::new(),
            &[],
        )
        .expect("valid-ir.yaml should load");

        let annotated = MaintenanceConfig::render_annotated_yaml(&loaded)
            .expect("annotated YAML with tasks should render");
        assert!(
            annotated.contains("tasks:  # user: valid-ir.yaml\n"),
            "expected tasks provenance comment:\n{annotated}"
        );
        assert!(
            !annotated.contains("tasks: [{}"),
            "expected full serialized task entries instead of empty dicts:\n{annotated}"
        );
        let reparsed = MaintenanceConfig::from_yaml_str(&annotated)
            .expect("annotated YAML with tasks should round-trip");
        assert_eq!(reparsed, loaded.value);
    }

    #[test]
    fn cli_plugin_config_array_of_dicts_workaround_canary() {
        let yaml = include_str!("../../tests/fixtures/maintenance/valid-ir.yaml");
        let loaded = MaintenanceConfig::load_from_loaded(
            Some(NamedYaml {
                label: "user: valid-ir.yaml",
                yaml,
            }),
            &BTreeMap::new(),
            &[],
        )
        .expect("valid-ir.yaml should load");

        let raw_upstream = loaded
            .render_annotated_yaml()
            .expect("upstream render_annotated_yaml should succeed");
        assert!(
            MaintenanceConfig::from_yaml_str(&raw_upstream).is_err(),
            "upstream cli-plugin-config now renders Value::Dict items inside Value::Array cleanly; \
             retire MaintenanceConfig::render_annotated_yaml and splice_rendered_tasks in \
             src/maintenance/mod.rs, delegate directly to loaded.render_annotated_yaml() in \
             src/bin/idle-maintenance.rs, and remove this canary test"
        );
    }

    #[test]
    fn list_replacement_explicit_null_unset_and_empty_disk_check_path() {
        let yaml = include_str!("../../tests/fixtures/maintenance/valid-ir.yaml");
        let env_vars = BTreeMap::from([
            (
                "IDLE_MAINTENANCE__LOW_DISK_THRESHOLD_GIB".to_string(),
                "null".to_string(),
            ),
            ("IDLE_MAINTENANCE__TASKS".to_string(), "[]".to_string()),
        ]);
        let loaded = MaintenanceConfig::load_from_loaded(
            Some(NamedYaml {
                label: "user: valid-ir.yaml",
                yaml,
            }),
            &env_vars,
            &[],
        )
        .expect("higher layer null unset and list replacement should succeed");

        assert_eq!(loaded.value.low_disk_threshold_gib, None);
        assert!(loaded.value.tasks.is_empty());
        assert_eq!(
            loaded.provenance("low_disk_threshold_gib").as_deref(),
            Some("env: IDLE_MAINTENANCE__LOW_DISK_THRESHOLD_GIB")
        );
        assert_eq!(
            loaded.provenance("tasks").as_deref(),
            Some("env: IDLE_MAINTENANCE__TASKS")
        );

        assert!(MaintenanceConfig::from_yaml_str("disk_check_path: \"\"\n").is_err());
        assert!(MaintenanceConfig::from_yaml_str("disk_check_path: \"   \"\n").is_err());
    }

    #[test]
    fn sparse_user_env_and_cli_overrides_merge_with_provenance() {
        let user_yaml = include_str!("../../tests/fixtures/maintenance/sparse-override.yaml");
        let env_vars = BTreeMap::from([
            (
                "IDLE_MAINTENANCE__GATE__MIN_HUMAN_IDLE".to_string(),
                "15m".to_string(),
            ),
            (
                "IDLE_MAINTENANCE__GATE__NO_TASKPOLICY".to_string(),
                "true".to_string(),
            ),
            (
                "IDLE_MAINTENANCE__STATE_DIR".to_string(),
                "/var/lib/idle-maint".to_string(),
            ),
        ]);
        let cli_sets = vec![
            r#"gate.socket="/run/floodgate/custom.sock""#.to_string(),
            r#"gate.status_file="/run/floodgate/status.json""#.to_string(),
            r#"gate.floodgate_bin="/usr/local/bin/floodgate""#.to_string(),
        ];

        let loaded = MaintenanceConfig::load_from_loaded(
            Some(NamedYaml {
                label: "user: sparse-override.yaml",
                yaml: user_yaml,
            }),
            &env_vars,
            &cli_sets,
        )
        .expect("layered maintenance config should load");

        let cfg = &loaded.value;
        assert_eq!(cfg.schema_version, 1);
        assert_eq!(cfg.state_dir, Some(PathBuf::from("/var/lib/idle-maint")));
        assert_eq!(cfg.disk_check_path, PathBuf::from("/var"));
        assert_eq!(cfg.low_disk_threshold_gib, Some(42.5));
        assert_eq!(cfg.gate.floodgate_bin, "/usr/local/bin/floodgate");
        assert_eq!(
            cfg.gate.socket,
            Some(PathBuf::from("/run/floodgate/custom.sock"))
        );
        assert_eq!(
            cfg.gate.status_file,
            Some(PathBuf::from("/run/floodgate/status.json"))
        );
        assert_eq!(cfg.gate.min_human_idle, Duration::from_secs(15 * 60));
        assert!(cfg.gate.require_ac);
        assert!(cfg.gate.headless_is_idle);
        assert!(cfg.gate.no_taskpolicy);
        assert!(cfg.tasks.is_empty());

        assert_eq!(
            loaded.provenance("schema_version").as_deref(),
            Some("defaults")
        );
        assert_eq!(
            loaded.provenance("gate.headless_is_idle").as_deref(),
            Some("defaults")
        );
        assert_eq!(
            loaded.provenance("disk_check_path").as_deref(),
            Some("user: sparse-override.yaml")
        );
        assert_eq!(
            loaded.provenance("low_disk_threshold_gib").as_deref(),
            Some("user: sparse-override.yaml")
        );
        assert_eq!(
            loaded.provenance("gate.require_ac").as_deref(),
            Some("user: sparse-override.yaml")
        );
        assert_eq!(
            loaded.provenance("gate.min_human_idle").as_deref(),
            Some("env: IDLE_MAINTENANCE__GATE__MIN_HUMAN_IDLE")
        );
        assert_eq!(
            loaded.provenance("gate.no_taskpolicy").as_deref(),
            Some("env: IDLE_MAINTENANCE__GATE__NO_TASKPOLICY")
        );
        assert_eq!(
            loaded.provenance("state_dir").as_deref(),
            Some("env: IDLE_MAINTENANCE__STATE_DIR")
        );
        assert_eq!(
            loaded.provenance("gate.socket").as_deref(),
            Some("cli: --set")
        );
        assert_eq!(
            loaded.provenance("gate.status_file").as_deref(),
            Some("cli: --set")
        );
        assert_eq!(
            loaded.provenance("gate.floodgate_bin").as_deref(),
            Some("cli: --set")
        );

        let annotated = MaintenanceConfig::render_annotated_yaml(&loaded)
            .expect("annotated YAML should render");
        assert!(annotated.contains("# defaults"), "annotated:\n{annotated}");
        assert!(
            annotated.contains("# user: sparse-override.yaml"),
            "annotated:\n{annotated}"
        );
        assert!(
            annotated.contains("# env: IDLE_MAINTENANCE__GATE__MIN_HUMAN_IDLE"),
            "annotated:\n{annotated}"
        );
        assert!(
            annotated.contains("# cli: --set"),
            "annotated:\n{annotated}"
        );
        let reparsed =
            MaintenanceConfig::from_yaml_str(&annotated).expect("annotated YAML should round-trip");
        assert_eq!(reparsed, *cfg);
    }

    #[test]
    fn loads_valid_ir_fixture_and_rejects_invalid_fixtures() {
        let dir = fixtures_dir();
        let cfg = MaintenanceConfig::load_file(&dir.join("valid-ir.yaml"))
            .expect("valid-ir.yaml should load");
        assert_eq!(cfg.schema_version, 1);
        assert_eq!(cfg.low_disk_threshold_gib, Some(50.0));
        assert_eq!(cfg.tasks.len(), 3);
        assert_eq!(cfg.gate.min_human_idle, Duration::from_secs(10 * 60));
        assert!(cfg.gate.require_ac);

        assert!(MaintenanceConfig::load_file(&dir.join("invalid-unknown-field.yaml")).is_err());
        assert!(MaintenanceConfig::load_file(&dir.join("invalid-duplicate-id.yaml")).is_err());
        assert!(
            MaintenanceConfig::load_file(&dir.join("invalid-low-disk-no-threshold.yaml")).is_err()
        );
        assert!(MaintenanceConfig::load_file(&dir.join("invalid-duplicate-key.yaml")).is_err());
        assert!(MaintenanceConfig::load_file(&dir.join("invalid-multi-document.yaml")).is_err());
        assert!(QueueTicket::load_file(&dir.join("queue.d/003-invalid-empty-cmd.yaml")).is_err());
    }
}
