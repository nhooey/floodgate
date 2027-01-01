use super::{APP_NAME, CONFIG_SCHEMA_VERSION, Config, ConfigError};
use crate::core::{
    Band, ConcurrencyConfig, EventsPolicyConfig, HealthPolicyConfig, PressureState, ShimToolConfig,
    StateBudgetPolicy, SupervisorPolicyConfig,
};
use std::collections::BTreeMap;
use std::time::Duration;

pub(super) fn validate_config(cfg: &Config) -> Result<(), ConfigError> {
    if cfg.schema_version != CONFIG_SCHEMA_VERSION {
        return Err(ConfigError::Validation(format!(
            "unsupported schema-version {} (expected {CONFIG_SCHEMA_VERSION})",
            cfg.schema_version
        )));
    }

    if cfg.sampling.tick < Duration::from_millis(100) {
        return Err(ConfigError::Validation(
            "sampling.tick must be at least 100ms".to_string(),
        ));
    }

    validate_concurrency(&cfg.concurrency)?;

    // Higher-is-worse bands: exit must be strictly below enter (on the relaxing side).
    validate_upper_band(
        "memory.swapin-mib-per-s.elevated",
        cfg.memory.swapin_mib_per_s.elevated,
    )?;
    validate_upper_band(
        "memory.swapin-mib-per-s.pressured",
        cfg.memory.swapin_mib_per_s.pressured,
    )?;
    validate_upper_band(
        "memory.swapin-mib-per-s.critical",
        cfg.memory.swapin_mib_per_s.critical,
    )?;
    if cfg.memory.swapin_mib_per_s.elevated.enter > cfg.memory.swapin_mib_per_s.pressured.enter
        || cfg.memory.swapin_mib_per_s.pressured.enter > cfg.memory.swapin_mib_per_s.critical.enter
    {
        return Err(ConfigError::Validation(
            "memory.swapin-mib-per-s enter thresholds must satisfy elevated <= pressured <= critical"
                .to_string(),
        ));
    }

    validate_upper_band(
        "memory.swapout-mib-per-s.elevated",
        cfg.memory.swapout_mib_per_s.elevated,
    )?;
    validate_upper_band(
        "memory.swapout-mib-per-s.pressured",
        cfg.memory.swapout_mib_per_s.pressured,
    )?;
    if cfg.memory.swapout_mib_per_s.elevated.enter > cfg.memory.swapout_mib_per_s.pressured.enter {
        return Err(ConfigError::Validation(
            "memory.swapout-mib-per-s enter thresholds must satisfy elevated <= pressured"
                .to_string(),
        ));
    }

    // Lower-is-worse bands (swap headroom): exit must be strictly above enter.
    validate_lower_band(
        "memory.swap-headroom-gib.pressured",
        cfg.memory.swap_headroom_gib.pressured,
    )?;
    validate_lower_band(
        "memory.swap-headroom-gib.critical",
        cfg.memory.swap_headroom_gib.critical,
    )?;
    if cfg.memory.swap_headroom_gib.critical.enter > cfg.memory.swap_headroom_gib.pressured.enter {
        return Err(ConfigError::Validation(
            "memory.swap-headroom-gib enter thresholds must satisfy critical <= pressured"
                .to_string(),
        ));
    }

    if let Some(decomp) = cfg.memory.decompress_mib_per_s {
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

    validate_state_budget("budget.normal", cfg.budget.normal)?;
    validate_state_budget("budget.elevated", cfg.budget.elevated)?;
    validate_state_budget("budget.pressured", cfg.budget.pressured)?;
    validate_state_budget("budget.critical", cfg.budget.critical)?;

    validate_health(&cfg.health)?;
    validate_events(&cfg.events)?;
    validate_supervisor(&cfg.supervisor)?;

    if cfg.starvation.states.contains(&PressureState::Critical) {
        return Err(ConfigError::Validation(
            "starvation.states must not include critical".to_string(),
        ));
    }

    validate_shims(&cfg.shims)?;

    Ok(())
}

fn validate_concurrency(concurrency: &ConcurrencyConfig) -> Result<(), ConfigError> {
    if concurrency.min_slots < 1 {
        return Err(ConfigError::Validation(
            "concurrency.min-slots must be at least 1".to_string(),
        ));
    }
    if concurrency.max_slots < concurrency.min_slots {
        return Err(ConfigError::Validation(format!(
            "concurrency.max-slots ({}) must be >= concurrency.min-slots ({})",
            concurrency.max_slots, concurrency.min_slots
        )));
    }
    if !concurrency.expand_cpu_max.is_finite()
        || !concurrency.shrink_cpu_min.is_finite()
        || concurrency.expand_cpu_max < 0.0
        || concurrency.expand_cpu_max >= concurrency.shrink_cpu_min
        || concurrency.shrink_cpu_min > 100.0
    {
        return Err(ConfigError::Validation(format!(
            "concurrency CPU thresholds must satisfy 0 <= expand-cpu-max ({}) < shrink-cpu-min ({}) <= 100",
            concurrency.expand_cpu_max, concurrency.shrink_cpu_min
        )));
    }
    if !concurrency.hold_avail_mem_max.is_finite()
        || !concurrency.expand_avail_mem_min.is_finite()
        || concurrency.hold_avail_mem_max < 0.0
        || concurrency.hold_avail_mem_max >= concurrency.expand_avail_mem_min
        || concurrency.expand_avail_mem_min > 100.0
    {
        return Err(ConfigError::Validation(format!(
            "concurrency memory thresholds must satisfy 0 <= hold-avail-mem-max ({}) < expand-avail-mem-min ({}) <= 100",
            concurrency.hold_avail_mem_max, concurrency.expand_avail_mem_min
        )));
    }
    if !concurrency.hold_swapout_mib_per_s.is_finite() || concurrency.hold_swapout_mib_per_s <= 0.0
    {
        return Err(ConfigError::Validation(format!(
            "concurrency.hold-swapout-mib-per-s ({}) must be finite and > 0",
            concurrency.hold_swapout_mib_per_s
        )));
    }
    if !concurrency.opaque_worker_cpu_max.is_finite()
        || concurrency.opaque_worker_cpu_max < 0.0
        || concurrency.opaque_worker_cpu_max > 100.0
    {
        return Err(ConfigError::Validation(format!(
            "concurrency.opaque-worker-cpu-max ({}) must be in [0.0, 100.0]",
            concurrency.opaque_worker_cpu_max
        )));
    }
    if concurrency.eta_window == 0 {
        return Err(ConfigError::Validation(
            "concurrency.eta-window must be at least 1".to_string(),
        ));
    }
    if !concurrency.eta_decay.is_finite()
        || concurrency.eta_decay <= 0.0
        || concurrency.eta_decay > 1.0
    {
        return Err(ConfigError::Validation(format!(
            "concurrency.eta-decay ({}) must be in (0.0, 1.0]",
            concurrency.eta_decay
        )));
    }
    if concurrency.drr_quantum == 0 {
        return Err(ConfigError::Validation(
            "concurrency.drr-quantum must be at least 1".to_string(),
        ));
    }
    Ok(())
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
        if !rule.match_all && rule.subcommands.is_empty() && rule.fast_lane_subcommands.is_empty() {
            return Err(ConfigError::Validation(format!(
                "shims.{tool}: must set match-all: true or declare at least one subcommand or fast-lane-subcommand"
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
        for (idx, pat) in rule.fast_lane_subcommands.iter().enumerate() {
            let tokens = pat.tokens();
            if tokens.is_empty() || tokens.iter().any(|t| t.is_empty()) {
                return Err(ConfigError::Validation(format!(
                    "shims.{tool}.fast-lane-subcommands[{idx}]: pattern must contain only non-empty tokens"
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
    use crate::config::SubcommandPattern;
    use crate::core::{PriorityClass, QosTier};
    use std::path::PathBuf;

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
    fn shims_section_defaults_cover_builtin_tools_and_validate_rules() {
        let default_cfg = Config::default();
        for tool in ["nix", "cargo", "npm", "pnpm", "nix-build", "make", "pytest"] {
            assert!(
                default_cfg.shims.contains_key(tool),
                "expected default shim entry for {tool}"
            );
        }
        assert!(
            default_cfg.shims["cargo"]
                .fast_lane_subcommands
                .contains(&SubcommandPattern::Single("check".to_string()))
        );
        assert!(
            default_cfg.shims["nix"]
                .fast_lane_subcommands
                .contains(&SubcommandPattern::Single("print-dev-env".to_string()))
        );
        assert!(
            !default_cfg.shims["nix"]
                .subcommands
                .contains(&SubcommandPattern::Single("print-dev-env".to_string()))
        );

        let yaml = include_str!("../../tests/fixtures/config/shims-valid.yaml");
        let cfg = Config::from_yaml_str(yaml).expect("valid shims YAML should load");
        assert_eq!(cfg.shim_dir, Some(PathBuf::from("/tmp/rg-shims")));
        assert_eq!(cfg.shims.len(), default_cfg.shims.len() + 3);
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

        // Invalid fast-lane subcommand with empty token is rejected.
        let bad_fast_lane = "shims:\n  custom:\n    fast-lane-subcommands: [\"\"]\n";
        assert!(matches!(
            Config::from_yaml_str(bad_fast_lane),
            Err(ConfigError::Validation(_))
        ));

        // Invalid rules are rejected.
        for (name, raw) in [
            (
                "shims-invalid-empty-rule.yaml",
                include_str!("../../tests/fixtures/config/shims-invalid-empty-rule.yaml"),
            ),
            (
                "shims-invalid-self-name.yaml",
                include_str!("../../tests/fixtures/config/shims-invalid-self-name.yaml"),
            ),
            (
                "shims-invalid-slash-name.yaml",
                include_str!("../../tests/fixtures/config/shims-invalid-slash-name.yaml"),
            ),
            (
                "shims-invalid-value-flag.yaml",
                include_str!("../../tests/fixtures/config/shims-invalid-value-flag.yaml"),
            ),
            (
                "shims-invalid-empty-subcommand.yaml",
                include_str!("../../tests/fixtures/config/shims-invalid-empty-subcommand.yaml"),
            ),
            (
                "shims-invalid-env-key.yaml",
                include_str!("../../tests/fixtures/config/shims-invalid-env-key.yaml"),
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
        let yaml = include_str!("../../tests/fixtures/config/shims-priority-and-passthrough.yaml");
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

    #[test]
    fn concurrency_defaults_and_bounds_validation() {
        let cfg = Config::default();
        assert_eq!(cfg.concurrency.min_slots, 1);
        assert_eq!(cfg.concurrency.max_slots, 4);
        assert_eq!(cfg.concurrency.launch_cooldown, Duration::from_secs(5));
        assert_eq!(cfg.concurrency.expand_cpu_max, 60.0);
        assert_eq!(cfg.concurrency.shrink_cpu_min, 90.0);
        assert_eq!(cfg.concurrency.expand_avail_mem_min, 35.0);
        assert_eq!(cfg.concurrency.hold_avail_mem_max, 20.0);
        assert_eq!(cfg.concurrency.hold_swapout_mib_per_s, 16.0);
        assert_eq!(cfg.concurrency.expand_dwell, Duration::from_secs(5));
        assert_eq!(cfg.concurrency.shrink_dwell, Duration::from_secs(3));
        assert_eq!(cfg.concurrency.recovery_dwell, Duration::from_secs(5));
        assert_eq!(cfg.concurrency.opaque_worker_cpu_max, 15.0);

        for bad in [
            "concurrency:\n  min-slots: 0\n",
            "concurrency:\n  min-slots: 4\n  max-slots: 2\n",
            "concurrency:\n  expand-cpu-max: 90\n  shrink-cpu-min: 90\n",
            "concurrency:\n  shrink-cpu-min: 101\n",
            "concurrency:\n  hold-avail-mem-max: 35\n  expand-avail-mem-min: 35\n",
            "concurrency:\n  expand-avail-mem-min: 105\n",
            "concurrency:\n  hold-swapout-mib-per-s: 0\n",
            "concurrency:\n  opaque-worker-cpu-max: 120\n",
            "concurrency:\n  unknown-field: 1\n",
        ] {
            assert!(
                Config::from_yaml_str(bad).is_err(),
                "expected invalid concurrency config to fail:\n{bad}"
            );
        }
    }
}
