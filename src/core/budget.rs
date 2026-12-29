use super::pressure::ControllerState;
use super::types::{HardwareTopology, PolicyConfig, PressureState, PriorityClass, QosTier};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

/// A single TTL-leased supervisor override entry with attribution and expiry timestamp.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OverrideLease<T> {
    pub value: T,
    #[serde(default)]
    pub actor: String,
    #[serde(default)]
    pub reason: String,
    pub expires_at_ms: u64,
}

/// Summary of an expired lease pruned by [`PolicyOverrideSet::prune_expired`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpiredOverride {
    pub field: String,
    pub actor: String,
    pub reason: String,
}

/// Pure patch applied by [`PolicyOverrideSet::apply_overrides`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OverridePatch {
    pub heavy_slots: Option<usize>,
    pub primary_slots: Option<usize>,
    pub backfill_slots: Option<usize>,
    pub jobserver_tokens: Option<usize>,
    pub pause_classes: Vec<PriorityClass>,
    pub resume_classes: Vec<PriorityClass>,
    pub reset_all: bool,
    pub ttl_ms: Option<u64>,
    pub actor: String,
    pub reason: String,
}

/// TTL-leased dynamic supervisor overrides covering slot caps, jobserver tokens, and per-class
/// admission pauses. Overrides can tighten or pause admissions but never weaken `pressured` or
/// `critical` safety holds.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicyOverrideSet {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub heavy_slots: Option<OverrideLease<usize>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub primary_slots: Option<OverrideLease<usize>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backfill_slots: Option<OverrideLease<usize>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jobserver_tokens: Option<OverrideLease<usize>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub pause_classes: BTreeMap<PriorityClass, OverrideLease<()>>,
}

impl PolicyOverrideSet {
    pub fn is_empty(&self) -> bool {
        self.heavy_slots.is_none()
            && self.primary_slots.is_none()
            && self.backfill_slots.is_none()
            && self.jobserver_tokens.is_none()
            && self.pause_classes.is_empty()
    }

    pub fn heavy_slots_value(&self) -> Option<usize> {
        self.heavy_slots.as_ref().map(|l| l.value)
    }

    pub fn jobserver_tokens_value(&self) -> Option<usize> {
        self.jobserver_tokens.as_ref().map(|l| l.value)
    }

    pub fn paused_class_set(&self) -> BTreeSet<PriorityClass> {
        self.pause_classes.keys().copied().collect()
    }

    /// Pure transition: remove every lease whose `expires_at_ms <= now_ms`, returning the
    /// pruned override set and the list of expired leases for audit events.
    pub fn prune_expired(&self, now_ms: u64) -> (Self, Vec<ExpiredOverride>) {
        let mut next = self.clone();
        let mut expired = Vec::new();

        if let Some(lease) = &next.heavy_slots {
            if lease.expires_at_ms <= now_ms {
                expired.push(ExpiredOverride {
                    field: "heavy_slots".to_string(),
                    actor: lease.actor.clone(),
                    reason: lease.reason.clone(),
                });
                next.heavy_slots = None;
            }
        }
        if let Some(lease) = &next.primary_slots {
            if lease.expires_at_ms <= now_ms {
                expired.push(ExpiredOverride {
                    field: "primary_slots".to_string(),
                    actor: lease.actor.clone(),
                    reason: lease.reason.clone(),
                });
                next.primary_slots = None;
            }
        }
        if let Some(lease) = &next.backfill_slots {
            if lease.expires_at_ms <= now_ms {
                expired.push(ExpiredOverride {
                    field: "backfill_slots".to_string(),
                    actor: lease.actor.clone(),
                    reason: lease.reason.clone(),
                });
                next.backfill_slots = None;
            }
        }
        if let Some(lease) = &next.jobserver_tokens {
            if lease.expires_at_ms <= now_ms {
                expired.push(ExpiredOverride {
                    field: "jobserver_tokens".to_string(),
                    actor: lease.actor.clone(),
                    reason: lease.reason.clone(),
                });
                next.jobserver_tokens = None;
            }
        }

        let expired_classes: Vec<(PriorityClass, String, String)> = next
            .pause_classes
            .iter()
            .filter(|(_, lease)| lease.expires_at_ms <= now_ms)
            .map(|(class, lease)| (*class, lease.actor.clone(), lease.reason.clone()))
            .collect();
        for (class, actor, reason) in expired_classes {
            next.pause_classes.remove(&class);
            expired.push(ExpiredOverride {
                field: format!("pause:{class}"),
                actor,
                reason,
            });
        }

        (next, expired)
    }

    /// Pure transition: apply an [`OverridePatch`] at `now_ms`, clamping the lease TTL to
    /// `[1ms, max_ttl_ms]` (defaulting to `default_ttl_ms` when omitted).
    pub fn apply_overrides(
        &self,
        patch: &OverridePatch,
        now_ms: u64,
        default_ttl_ms: u64,
        max_ttl_ms: u64,
    ) -> Self {
        let mut next = if patch.reset_all {
            Self::default()
        } else {
            self.clone()
        };

        let cap_ttl = max_ttl_ms.max(1);
        let effective_ttl = patch.ttl_ms.unwrap_or(default_ttl_ms).clamp(1, cap_ttl);
        let expires_at_ms = now_ms.saturating_add(effective_ttl);
        let actor = if patch.actor.trim().is_empty() {
            "cli".to_string()
        } else {
            patch.actor.trim().to_string()
        };
        let reason = patch.reason.trim().to_string();

        if let Some(value) = patch.heavy_slots {
            next.heavy_slots = Some(OverrideLease {
                value,
                actor: actor.clone(),
                reason: reason.clone(),
                expires_at_ms,
            });
        }
        if let Some(value) = patch.primary_slots {
            next.primary_slots = Some(OverrideLease {
                value,
                actor: actor.clone(),
                reason: reason.clone(),
                expires_at_ms,
            });
        }
        if let Some(value) = patch.backfill_slots {
            next.backfill_slots = Some(OverrideLease {
                value,
                actor: actor.clone(),
                reason: reason.clone(),
                expires_at_ms,
            });
        }
        if let Some(value) = patch.jobserver_tokens {
            next.jobserver_tokens = Some(OverrideLease {
                value,
                actor: actor.clone(),
                reason: reason.clone(),
                expires_at_ms,
            });
        }
        for &class in &patch.pause_classes {
            next.pause_classes.insert(
                class,
                OverrideLease {
                    value: (),
                    actor: actor.clone(),
                    reason: reason.clone(),
                    expires_at_ms,
                },
            );
        }
        for &class in &patch.resume_classes {
            next.pause_classes.remove(&class);
        }

        next
    }
}

/// Validate that a supervisor override patch does not attempt to raise slot or token caps above
/// the current baseline safety limits while the host is in `Pressured` or `Critical` state.
pub fn validate_override_safety(
    patch: &OverridePatch,
    topology: &HardwareTopology,
    controller: &ControllerState,
    policy: &PolicyConfig,
) -> Result<(), String> {
    if !matches!(
        controller.state,
        PressureState::Pressured | PressureState::Critical
    ) {
        return Ok(());
    }
    let state_budget = policy.budget.for_state(controller.state);
    let base_tokens = topology
        .total_cores()
        .saturating_sub(policy.interactive_reserve)
        .max(1);
    let safety_tokens = state_budget.resolve_tokens(base_tokens);
    let safety_slots = state_budget.heavy_slots;

    if let Some(req) = patch.heavy_slots {
        if req > safety_slots {
            return Err(format!(
                "cannot set heavy_slots={req} above safety limit {safety_slots} while pressure state is {}",
                controller.state
            ));
        }
    }
    if let Some(req) = patch.primary_slots {
        if req > safety_slots {
            return Err(format!(
                "cannot set primary_slots={req} above safety limit {safety_slots} while pressure state is {}",
                controller.state
            ));
        }
    }
    if let Some(req) = patch.backfill_slots {
        if req > 0 {
            return Err(format!(
                "cannot set backfill_slots={req} while pressure state is {}",
                controller.state
            ));
        }
    }
    if let Some(req) = patch.jobserver_tokens {
        if req > safety_tokens {
            return Err(format!(
                "cannot set jobserver_tokens={req} above safety limit {safety_tokens} while pressure state is {}",
                controller.state
            ));
        }
    }
    Ok(())
}

/// Structured explanation for why new heavy-command admissions are held.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AdmissionBlockReason {
    Warmup {
        remaining_ms: u64,
    },
    PressureHold {
        state: PressureState,
        detail: String,
    },
    SupervisorHold,
}

impl fmt::Display for AdmissionBlockReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Warmup { remaining_ms } => {
                let secs = (*remaining_ms as f64 / 1000.0).ceil() as u64;
                write!(f, "warming up rate telemetry ({secs}s remaining)")
            }
            Self::PressureHold { state, detail } => {
                if detail.is_empty() {
                    write!(f, "pressure state {state}")
                } else {
                    write!(f, "{detail}")
                }
            }
            Self::SupervisorHold => write!(f, "held by supervisor cap override (0 slots)"),
        }
    }
}

/// Pure resource budget derived from topology, controller state, policy, and supervisor overrides.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceBudget {
    pub heavy_slot_limit: usize,
    pub primary_slot_limit: usize,
    pub backfill_slot_limit: usize,
    pub jobserver_token_target: usize,
    pub primary_fifo_tokens: usize,
    pub backfill_fifo_tokens: usize,
    pub recommended_qos: QosTier,
    pub backfill_qos: QosTier,
    pub admission_block_reason: Option<AdmissionBlockReason>,
    pub backfill_block_reason: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub paused_classes: BTreeSet<PriorityClass>,
}

/// Pure function computing the current resource budget from controller state, policy, and
/// TTL-leased supervisor overrides.
pub fn compute_budget(
    topology: &HardwareTopology,
    controller: &ControllerState,
    policy: &PolicyConfig,
    overrides: &PolicyOverrideSet,
    active_holders: usize,
    queue_head_wait_ms: Option<u64>,
) -> ResourceBudget {
    let base_tokens = topology
        .total_cores()
        .saturating_sub(policy.interactive_reserve)
        .max(1);

    let warmup_remaining = controller.warmup_remaining_ms(policy);
    let state_budget = policy.budget.for_state(controller.state);
    let pressure_tokens = state_budget.resolve_tokens(base_tokens);
    let state_qos = state_budget.qos;

    let (mut pressure_heavy_slots, mut block_reason) = if warmup_remaining > 0 {
        (
            0,
            Some(AdmissionBlockReason::Warmup {
                remaining_ms: warmup_remaining,
            }),
        )
    } else if state_budget.heavy_slots == 0 && controller.state != PressureState::Normal {
        let detail = format_pressure_detail(controller, policy);
        (
            0,
            Some(AdmissionBlockReason::PressureHold {
                state: controller.state,
                detail,
            }),
        )
    } else {
        (state_budget.heavy_slots, None)
    };

    // Starvation trickle: allow 1 slot in Pressured when 0 active holders and queue head waited >= max_wait.
    // Never trickles in Critical or during warmup.
    if warmup_remaining == 0
        && controller.state == PressureState::Pressured
        && policy.starvation.allow_in_pressured
        && active_holders == 0
        && queue_head_wait_ms.is_some_and(|w| w >= policy.starvation.max_wait_ms)
    {
        pressure_heavy_slots = policy.starvation.trickle_slots.max(1);
        block_reason = None;
    }

    // Apply supervisor override: never weakens a safety hold, can tighten ceiling.
    let heavy_slot_limit = match overrides.heavy_slots_value() {
        Some(0) => {
            if block_reason.is_none() {
                block_reason = Some(AdmissionBlockReason::SupervisorHold);
            }
            0
        }
        Some(override_slots) => {
            if block_reason.is_some() {
                0
            } else {
                override_slots.min(pressure_heavy_slots)
            }
        }
        None => pressure_heavy_slots,
    };

    let jobserver_token_target = match overrides.jobserver_tokens_value() {
        Some(override_tokens) => override_tokens.max(1).min(pressure_tokens),
        None => pressure_tokens,
    };

    let recommended_qos = state_qos;
    let backfill_qos = state_qos.max(policy.backfill.qos);

    let baseline_primary = if heavy_slot_limit == 0 {
        0
    } else if controller.state == PressureState::Normal {
        policy.backfill.primary_slots.min(heavy_slot_limit).max(1)
    } else {
        heavy_slot_limit
    };
    let primary_slot_limit = match overrides.primary_slots.as_ref().map(|l| l.value) {
        Some(req) if heavy_slot_limit > 0 => {
            if matches!(
                controller.state,
                PressureState::Pressured | PressureState::Critical
            ) {
                req.min(baseline_primary)
            } else {
                req.min(heavy_slot_limit)
            }
        }
        Some(_) => 0,
        None => baseline_primary,
    };

    let backfill_capacity = heavy_slot_limit.saturating_sub(primary_slot_limit);
    let configured_backfill = match overrides.backfill_slots.as_ref().map(|l| l.value) {
        Some(req) => req.min(policy.backfill.backfill_slots),
        None => policy.backfill.backfill_slots,
    };
    let (backfill_slot_limit, backfill_block_reason) =
        if backfill_capacity == 0 || configured_backfill == 0 {
            (0, None)
        } else {
            match controller.backfill_eligible(policy) {
                Ok(()) => (configured_backfill.min(backfill_capacity), None),
                Err(reason) => (0, Some(reason.to_string())),
            }
        };

    let primary_fifo_tokens = jobserver_token_target.saturating_sub(1).max(1);
    let backfill_fifo_tokens = if controller.state == PressureState::Normal {
        let e_base = topology.efficiency_cores.saturating_sub(1).max(1);
        let base = match backfill_qos {
            QosTier::Background => e_base,
            QosTier::Default | QosTier::Utility => {
                let half_target = (jobserver_token_target / 2).max(1);
                half_target.max(e_base).min(primary_fifo_tokens)
            }
        };
        match overrides.jobserver_tokens_value() {
            Some(override_tokens) => override_tokens.saturating_sub(1).max(1).min(base),
            None => base,
        }
    } else {
        1
    };

    ResourceBudget {
        heavy_slot_limit,
        primary_slot_limit,
        backfill_slot_limit,
        jobserver_token_target,
        primary_fifo_tokens,
        backfill_fifo_tokens,
        recommended_qos,
        backfill_qos,
        admission_block_reason: block_reason,
        backfill_block_reason,
        paused_classes: overrides.paused_class_set(),
    }
}

fn format_pressure_detail(controller: &ControllerState, cfg: &PolicyConfig) -> String {
    let reasons = controller.reasons(cfg);
    let reason_part = if reasons.is_empty() {
        format!("pressure state {}", controller.state)
    } else {
        reasons.join(", ")
    };
    match controller.exit_condition(cfg) {
        Some(exit) => format!("{reason_part}; {exit}"),
        None => reason_part,
    }
}

#[cfg(test)]
mod tests {
    use super::super::pressure::{ControllerState, step};
    use super::super::test_helpers::*;
    use super::super::types::{
        BudgetPolicyConfig, HysteresisDurations, MemoryPressure, StateBudgetPolicy, ThermalState,
    };
    use super::*;

    #[test]
    fn nominal_budget_uses_default_slots_and_total_cores_minus_reserve() {
        let topo = sample_topology();
        let cfg = PolicyConfig::default();
        let snap0 = nominal_telemetry(0);
        let ctrl = ControllerState::new(&snap0, &topo, &cfg);
        let (ctrl, _) = advance_seconds(ctrl, snap0, &topo, &cfg, 5, 0, 0);

        let budget = compute_budget(&topo, &ctrl, &cfg, &PolicyOverrideSet::default(), 0, None);
        assert_eq!(ctrl.state, PressureState::Normal);
        assert_eq!(budget.heavy_slot_limit, 2);
        // 8 P-cores + 4 E-cores = 12 total - 2 interactive_reserve = 10 tokens.
        assert_eq!(budget.jobserver_token_target, 10);
        assert_eq!(budget.recommended_qos, QosTier::Default);
        assert_eq!(budget.backfill_qos, QosTier::Default);
        assert_eq!(budget.admission_block_reason, None);
    }

    #[test]
    fn starvation_trickle_after_max_wait_not_in_critical() {
        let topo = sample_topology();
        let cfg = PolicyConfig::default();
        let mut snap = nominal_telemetry(0);
        snap.thermal_state = ThermalState::Serious; // maps to Pressured

        let ctrl = ControllerState::new(&snap, &topo, &cfg);
        let (ctrl, _) = advance_seconds(ctrl, snap, &topo, &cfg, 6, 0, 0);
        assert_eq!(ctrl.state, PressureState::Pressured);

        // Before max_wait: held at 0 slots.
        let b_before = compute_budget(
            &topo,
            &ctrl,
            &cfg,
            &PolicyOverrideSet::default(),
            0,
            Some(60_000),
        );
        assert_eq!(b_before.heavy_slot_limit, 0);

        // After 10m with 0 active holders: trickle 1 slot.
        let b_trickle = compute_budget(
            &topo,
            &ctrl,
            &cfg,
            &PolicyOverrideSet::default(),
            0,
            Some(600_000),
        );
        assert_eq!(b_trickle.heavy_slot_limit, 1);
        assert_eq!(b_trickle.admission_block_reason, None);

        // With 1 active holder already running: back to 0 (no second trickle).
        let b_busy = compute_budget(
            &topo,
            &ctrl,
            &cfg,
            &PolicyOverrideSet::default(),
            1,
            Some(600_000),
        );
        assert_eq!(b_busy.heavy_slot_limit, 0);

        // In Critical: NEVER trickles even after 10m with 0 active holders.
        let mut crit_snap = nominal_telemetry(7_000);
        crit_snap.memory_pressure = MemoryPressure::Critical;
        let crit_ctrl = step(&ctrl, &crit_snap, &topo, &cfg);
        assert_eq!(crit_ctrl.state, PressureState::Critical);
        let b_crit = compute_budget(
            &topo,
            &crit_ctrl,
            &cfg,
            &PolicyOverrideSet::default(),
            0,
            Some(900_000),
        );
        assert_eq!(b_crit.heavy_slot_limit, 0);
    }

    #[test]
    fn thermal_states_steer_qos_and_hold_admissions_at_serious() {
        let topo = sample_topology();
        let mut cfg = PolicyConfig::default();
        cfg.sampling.warmup_ms = 0;
        cfg.backfill.cpu_dwell_ms = 0;
        cfg.hysteresis.escalate_after = HysteresisDurations {
            elevated_ms: 0,
            pressured_ms: 0,
            critical_ms: 0,
        };

        let mut fair = nominal_telemetry(1_000);
        fair.thermal_state = ThermalState::Fair;
        let ctrl_fair = ControllerState::new(&fair, &topo, &cfg);
        let b_fair = compute_budget(
            &topo,
            &ctrl_fair,
            &cfg,
            &PolicyOverrideSet::default(),
            0,
            None,
        );
        assert_eq!(ctrl_fair.state, PressureState::Elevated);
        assert_eq!(b_fair.heavy_slot_limit, 1);
        assert_eq!(b_fair.recommended_qos, QosTier::Utility);

        let mut serious = nominal_telemetry(1_000);
        serious.thermal_state = ThermalState::Serious;
        let ctrl_serious = ControllerState::new(&serious, &topo, &cfg);
        let b_serious = compute_budget(
            &topo,
            &ctrl_serious,
            &cfg,
            &PolicyOverrideSet::default(),
            0,
            None,
        );
        assert_eq!(ctrl_serious.state, PressureState::Pressured);
        assert_eq!(b_serious.heavy_slot_limit, 0);
        // floor(10 * 0.34) = 3 tokens.
        assert_eq!(b_serious.jobserver_token_target, 3);
        assert!(matches!(
            b_serious.admission_block_reason,
            Some(AdmissionBlockReason::PressureHold {
                state: PressureState::Pressured,
                ..
            })
        ));
    }

    #[test]
    fn supervisor_cap_override_tightens_but_cannot_bypass_safety_hold() {
        let topo = sample_topology();
        let mut cfg = PolicyConfig::default();
        cfg.sampling.warmup_ms = 0;
        cfg.backfill.cpu_dwell_ms = 0;
        cfg.hysteresis.escalate_after = HysteresisDurations {
            elevated_ms: 0,
            pressured_ms: 0,
            critical_ms: 0,
        };
        let patch = OverridePatch {
            heavy_slots: Some(1),
            jobserver_tokens: Some(4),
            ttl_ms: Some(60_000),
            actor: "supervisor".to_string(),
            reason: "limit burst".to_string(),
            ..OverridePatch::default()
        };
        let overrides =
            PolicyOverrideSet::default().apply_overrides(&patch, 1_000, 900_000, 3_600_000);

        let ctrl_nom = ControllerState::new(&nominal_telemetry(1_000), &topo, &cfg);
        let b_nom = compute_budget(&topo, &ctrl_nom, &cfg, &overrides, 0, None);
        assert_eq!(b_nom.heavy_slot_limit, 1);
        assert_eq!(b_nom.jobserver_token_target, 4);

        let mut serious = nominal_telemetry(1_000);
        serious.thermal_state = ThermalState::Serious;
        let ctrl_press = ControllerState::new(&serious, &topo, &cfg);
        let b_press = compute_budget(&topo, &ctrl_press, &cfg, &overrides, 0, None);
        assert_eq!(b_press.heavy_slot_limit, 0);
        assert_eq!(b_press.jobserver_token_target, 3);

        // validate_override_safety explicitly rejects attempts to raise caps above safety limits
        // in Pressured or Critical states.
        assert!(validate_override_safety(&patch, &topo, &ctrl_press, &cfg).is_err());

        let mut crit = nominal_telemetry(1_000);
        crit.memory_pressure = MemoryPressure::Critical;
        let ctrl_crit = ControllerState::new(&crit, &topo, &cfg);
        assert!(validate_override_safety(&patch, &topo, &ctrl_crit, &cfg).is_err());
    }

    #[test]
    fn override_leases_clamp_ttl_and_prune_on_expiry() {
        let patch = OverridePatch {
            heavy_slots: Some(1),
            backfill_slots: Some(0),
            pause_classes: vec![PriorityClass::Batch],
            ttl_ms: Some(9_999_999),
            actor: "agent".to_string(),
            reason: "direnv storm".to_string(),
            ..OverridePatch::default()
        };
        // Max TTL clamps requested 9_999_999ms to 30_000ms.
        let active = PolicyOverrideSet::default().apply_overrides(&patch, 10_000, 15_000, 30_000);
        assert_eq!(active.heavy_slots.as_ref().unwrap().expires_at_ms, 40_000);
        assert_eq!(
            active.pause_classes[&PriorityClass::Batch].expires_at_ms,
            40_000
        );

        let (still_active, expired_before) = active.prune_expired(39_999);
        assert!(expired_before.is_empty());
        assert_eq!(still_active, active);

        let (pruned, expired_at) = active.prune_expired(40_000);
        assert!(pruned.is_empty());
        let fields: Vec<&str> = expired_at.iter().map(|e| e.field.as_str()).collect();
        assert_eq!(fields, vec!["heavy_slots", "backfill_slots", "pause:batch"]);
    }

    #[test]
    fn high_load_avg_does_not_force_background_qos_under_normal_pressure() {
        let topo = sample_topology();
        let mut cfg = PolicyConfig::default();
        cfg.sampling.warmup_ms = 0;

        let mut snap = nominal_telemetry(1_000);
        snap.load_avg_1m = 14.5; // Well above perf_cores (8) and total_cores (12).
        let ctrl = ControllerState::new(&snap, &topo, &cfg);
        assert_eq!(ctrl.state, PressureState::Normal);

        let budget = compute_budget(&topo, &ctrl, &cfg, &PolicyOverrideSet::default(), 0, None);
        assert_eq!(budget.recommended_qos, QosTier::Default);
    }

    #[test]
    fn compute_budget_honors_custom_per_state_budgets() {
        let topo = sample_topology(); // 8P + 4E = 12 cores
        let mut cfg = PolicyConfig::default();
        cfg.sampling.warmup_ms = 0;
        cfg.interactive_reserve = 1; // base_tokens = 11
        cfg.hysteresis.escalate_after = HysteresisDurations {
            elevated_ms: 0,
            pressured_ms: 0,
            critical_ms: 0,
        };
        cfg.budget = BudgetPolicyConfig {
            normal: StateBudgetPolicy {
                heavy_slots: 1,
                jobserver_fraction: Some(0.9),
                jobserver_tokens: None,
                qos: QosTier::Utility,
            },
            elevated: StateBudgetPolicy {
                heavy_slots: 2,
                jobserver_fraction: Some(0.75),
                jobserver_tokens: None,
                qos: QosTier::Utility,
            },
            pressured: StateBudgetPolicy {
                heavy_slots: 0,
                jobserver_fraction: None,
                jobserver_tokens: Some(4),
                qos: QosTier::Background,
            },
            critical: StateBudgetPolicy {
                heavy_slots: 0,
                jobserver_fraction: None,
                jobserver_tokens: Some(2),
                qos: QosTier::Background,
            },
        };

        let ctrl_norm = ControllerState::new(&nominal_telemetry(1_000), &topo, &cfg);
        let b_norm = compute_budget(
            &topo,
            &ctrl_norm,
            &cfg,
            &PolicyOverrideSet::default(),
            0,
            None,
        );
        assert_eq!(b_norm.heavy_slot_limit, 1);
        assert_eq!(b_norm.jobserver_token_target, 9); // floor(11 * 0.9)
        assert_eq!(b_norm.recommended_qos, QosTier::Utility);

        let mut fair = nominal_telemetry(1_000);
        fair.thermal_state = ThermalState::Fair;
        let ctrl_elev = ControllerState::new(&fair, &topo, &cfg);
        let b_elev = compute_budget(
            &topo,
            &ctrl_elev,
            &cfg,
            &PolicyOverrideSet::default(),
            0,
            None,
        );
        assert_eq!(b_elev.heavy_slot_limit, 2);
        assert_eq!(b_elev.jobserver_token_target, 8); // floor(11 * 0.75)
        assert_eq!(b_elev.recommended_qos, QosTier::Utility);

        let mut serious = nominal_telemetry(1_000);
        serious.thermal_state = ThermalState::Serious;
        let ctrl_press = ControllerState::new(&serious, &topo, &cfg);
        let b_press = compute_budget(
            &topo,
            &ctrl_press,
            &cfg,
            &PolicyOverrideSet::default(),
            0,
            None,
        );
        assert_eq!(b_press.heavy_slot_limit, 0);
        assert_eq!(b_press.jobserver_token_target, 4);
        assert_eq!(b_press.recommended_qos, QosTier::Background);

        let mut crit = nominal_telemetry(1_000);
        crit.memory_pressure = MemoryPressure::Critical;
        let ctrl_crit = ControllerState::new(&crit, &topo, &cfg);
        let b_crit = compute_budget(
            &topo,
            &ctrl_crit,
            &cfg,
            &PolicyOverrideSet::default(),
            0,
            None,
        );
        assert_eq!(b_crit.heavy_slot_limit, 0);
        assert_eq!(b_crit.jobserver_token_target, 2);
        assert_eq!(b_crit.recommended_qos, QosTier::Background);
    }
}
