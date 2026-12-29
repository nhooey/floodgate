use super::pressure::ControllerState;
use super::types::{HardwareTopology, PolicyConfig, PressureState, QosTier};
use serde::{Deserialize, Serialize};
use std::fmt;

/// Dynamic cap overrides applied at runtime (e.g. by `wave-supervisor`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapOverride {
    pub heavy_slots: Option<usize>,
    pub jobserver_tokens: Option<usize>,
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
}

/// Pure function computing the current resource budget from controller state and policy.
pub fn compute_budget(
    topology: &HardwareTopology,
    controller: &ControllerState,
    policy: &PolicyConfig,
    cap_override: &CapOverride,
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
    let heavy_slot_limit = match cap_override.heavy_slots {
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

    let jobserver_token_target = match cap_override.jobserver_tokens {
        Some(override_tokens) => override_tokens.max(1).min(pressure_tokens),
        None => pressure_tokens,
    };

    let recommended_qos = state_qos;
    let backfill_qos = state_qos.max(policy.backfill.qos);

    let primary_slot_limit = if heavy_slot_limit == 0 {
        0
    } else if controller.state == PressureState::Normal {
        policy.backfill.primary_slots.min(heavy_slot_limit).max(1)
    } else {
        heavy_slot_limit
    };

    let backfill_capacity = heavy_slot_limit.saturating_sub(primary_slot_limit);
    let (backfill_slot_limit, backfill_block_reason) =
        if backfill_capacity == 0 || policy.backfill.backfill_slots == 0 {
            (0, None)
        } else {
            match controller.backfill_eligible(policy) {
                Ok(()) => (policy.backfill.backfill_slots.min(backfill_capacity), None),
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
        match cap_override.jobserver_tokens {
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

        let budget = compute_budget(&topo, &ctrl, &cfg, &CapOverride::default(), 0, None);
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
        let b_before = compute_budget(&topo, &ctrl, &cfg, &CapOverride::default(), 0, Some(60_000));
        assert_eq!(b_before.heavy_slot_limit, 0);

        // After 10m with 0 active holders: trickle 1 slot.
        let b_trickle = compute_budget(
            &topo,
            &ctrl,
            &cfg,
            &CapOverride::default(),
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
            &CapOverride::default(),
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
            &CapOverride::default(),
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
        let b_fair = compute_budget(&topo, &ctrl_fair, &cfg, &CapOverride::default(), 0, None);
        assert_eq!(ctrl_fair.state, PressureState::Elevated);
        assert_eq!(b_fair.heavy_slot_limit, 1);
        assert_eq!(b_fair.recommended_qos, QosTier::Utility);

        let mut serious = nominal_telemetry(1_000);
        serious.thermal_state = ThermalState::Serious;
        let ctrl_serious = ControllerState::new(&serious, &topo, &cfg);
        let b_serious =
            compute_budget(&topo, &ctrl_serious, &cfg, &CapOverride::default(), 0, None);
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
        let cap = CapOverride {
            heavy_slots: Some(1),
            jobserver_tokens: Some(4),
        };

        let ctrl_nom = ControllerState::new(&nominal_telemetry(1_000), &topo, &cfg);
        let b_nom = compute_budget(&topo, &ctrl_nom, &cfg, &cap, 0, None);
        assert_eq!(b_nom.heavy_slot_limit, 1);
        assert_eq!(b_nom.jobserver_token_target, 4);

        let mut serious = nominal_telemetry(1_000);
        serious.thermal_state = ThermalState::Serious;
        let ctrl_press = ControllerState::new(&serious, &topo, &cfg);
        let b_press = compute_budget(&topo, &ctrl_press, &cfg, &cap, 0, None);
        assert_eq!(b_press.heavy_slot_limit, 0);
        assert_eq!(b_press.jobserver_token_target, 3);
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

        let budget = compute_budget(&topo, &ctrl, &cfg, &CapOverride::default(), 0, None);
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
        let b_norm = compute_budget(&topo, &ctrl_norm, &cfg, &CapOverride::default(), 0, None);
        assert_eq!(b_norm.heavy_slot_limit, 1);
        assert_eq!(b_norm.jobserver_token_target, 9); // floor(11 * 0.9)
        assert_eq!(b_norm.recommended_qos, QosTier::Utility);

        let mut fair = nominal_telemetry(1_000);
        fair.thermal_state = ThermalState::Fair;
        let ctrl_elev = ControllerState::new(&fair, &topo, &cfg);
        let b_elev = compute_budget(&topo, &ctrl_elev, &cfg, &CapOverride::default(), 0, None);
        assert_eq!(b_elev.heavy_slot_limit, 2);
        assert_eq!(b_elev.jobserver_token_target, 8); // floor(11 * 0.75)
        assert_eq!(b_elev.recommended_qos, QosTier::Utility);

        let mut serious = nominal_telemetry(1_000);
        serious.thermal_state = ThermalState::Serious;
        let ctrl_press = ControllerState::new(&serious, &topo, &cfg);
        let b_press = compute_budget(&topo, &ctrl_press, &cfg, &CapOverride::default(), 0, None);
        assert_eq!(b_press.heavy_slot_limit, 0);
        assert_eq!(b_press.jobserver_token_target, 4);
        assert_eq!(b_press.recommended_qos, QosTier::Background);

        let mut crit = nominal_telemetry(1_000);
        crit.thermal_state = ThermalState::Critical;
        let ctrl_crit = ControllerState::new(&crit, &topo, &cfg);
        let b_crit = compute_budget(&topo, &ctrl_crit, &cfg, &CapOverride::default(), 0, None);
        assert_eq!(b_crit.heavy_slot_limit, 0);
        assert_eq!(b_crit.jobserver_token_target, 2);
        assert_eq!(b_crit.recommended_qos, QosTier::Background);
    }
}
