use super::{GateEvent, GateState, Holder, QueuedRequest};
use crate::core::budget::{AdmissionBlockReason, ResourceBudget};
use crate::core::duration::duration_key;
use crate::core::types::{AdmissionHoldReason, PressureState, PriorityPolicyConfig, SlotRole};
use serde::{Deserialize, Serialize};
use std::fmt;

/// Reason why the bounded fast lane is temporarily paused from admitting new bypass jobs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FastLanePauseReason {
    Disabled,
    CriticalPressure,
    HeavyStarvation,
}

impl fmt::Display for FastLanePauseReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Disabled => write!(f, "fast lane disabled"),
            Self::CriticalPressure => write!(f, "critical host pressure"),
            Self::HeavyStarvation => write!(f, "heavy waiter starvation ceiling exceeded"),
        }
    }
}

/// Record emitted when a fast-lane holder exceeds `fast_lane_demote_after` and moves into heavy accounting.
#[derive(Debug, Clone, PartialEq)]
pub struct DemotedHolder {
    pub holder: Holder,
    pub key: String,
    pub elapsed_ms: u64,
    pub demote_after_ms: u64,
}

impl GateState {
    /// Check whether the bounded fast lane is currently paused by anti-starvation or critical pressure.
    pub fn fast_lane_pause_reason(
        &self,
        budget: &ResourceBudget,
        now_ms: u64,
    ) -> Option<FastLanePauseReason> {
        if budget.fast_lane_max_slots == 0 {
            return Some(FastLanePauseReason::Disabled);
        }
        let critical_hold = budget
            .hold_reason
            .is_some_and(AdmissionHoldReason::is_critical)
            || matches!(
                budget.admission_block_reason,
                Some(AdmissionBlockReason::PressureHold {
                    state: PressureState::Critical,
                    ..
                })
            );
        if critical_hold {
            return Some(FastLanePauseReason::CriticalPressure);
        }
        if budget.fast_lane_starvation_ceiling_ms > 0
            && self
                .unpaused_queue_head_wait_ms(now_ms, &budget.paused_classes)
                .is_some_and(|wait| wait >= budget.fast_lane_starvation_ceiling_ms)
        {
            return Some(FastLanePauseReason::HeavyStarvation);
        }
        None
    }

    /// Check whether `req` is eligible for fast-lane admission (not paused, not denylisted,
    /// and either hinted by the shim or backed by weighted `p80 < fast_lane_threshold`).
    pub fn is_fast_lane_eligible(&self, req: &QueuedRequest, budget: &ResourceBudget) -> bool {
        if budget.paused_classes.contains(&req.priority_class) {
            return false;
        }
        let key = duration_key(&req.provenance, &req.command);
        if self.fast_lane_denylist.contains(&key) {
            return false;
        }
        if req.fast_lane_hint {
            return true;
        }
        budget.fast_lane_threshold_ms > 0
            && self
                .duration_estimator
                .decayed_p80_ms(&key)
                .is_some_and(|p80| p80 < budget.fast_lane_threshold_ms)
    }

    /// Pure transition: demote any fast-lane holder whose elapsed runtime meets or exceeds
    /// `budget.fast_lane_demote_after_ms` into heavy slot accounting, denylisting its
    /// `(tool, subcommand)` key until recent weighted `p80` drops below `fast_lane_threshold_ms`.
    pub fn demote_expired_fast_lane(
        &self,
        budget: &ResourceBudget,
        now_ms: u64,
        priority: &PriorityPolicyConfig,
        opaque_worker_tools: &[String],
    ) -> (Self, Vec<DemotedHolder>, Vec<GateEvent>) {
        if budget.fast_lane_demote_after_ms == 0 || self.fast_lane_holders.is_empty() {
            return (self.clone(), Vec::new(), Vec::new());
        }
        let mut next = self.clone();
        let mut kept = Vec::with_capacity(next.fast_lane_holders.len());
        let mut demoted = Vec::new();
        for mut holder in next.fast_lane_holders.drain(..) {
            let elapsed_ms = now_ms.saturating_sub(holder.acquired_at_ms);
            if elapsed_ms >= budget.fast_lane_demote_after_ms {
                let key = duration_key(&holder.provenance, &holder.command);
                next.fast_lane_denylist.insert(key.clone());
                holder.role = SlotRole::Primary;
                next.active_holders.push(holder.clone());
                demoted.push(DemotedHolder {
                    holder,
                    key,
                    elapsed_ms,
                    demote_after_ms: budget.fast_lane_demote_after_ms,
                });
            } else {
                kept.push(holder);
            }
        }
        next.fast_lane_holders = kept;
        if demoted.is_empty() {
            return (next, demoted, Vec::new());
        }
        let (admitted_state, mut events) =
            next.drain_admissible(budget, now_ms, priority, opaque_worker_tools);
        if !admitted_state.queue.is_empty() {
            events.extend(admitted_state.queued_notifications(budget, now_ms));
        }
        (admitted_state, demoted, events)
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::test_budget;
    use super::*;
    use crate::core::types::{JobProvenance, PriorityClass};

    fn policy_default() -> PriorityPolicyConfig {
        PriorityPolicyConfig::default()
    }

    #[test]
    fn fast_lane_bypasses_saturated_heavy_demotes_at_10s_denylists_and_recovers() {
        let priority = PriorityPolicyConfig::default();
        let opaque: &[String] = &[];
        let mut budget = test_budget(1);
        budget.fast_lane_max_slots = 2;
        budget.fast_lane_threshold_ms = 5_000;
        budget.fast_lane_demote_after_ms = 10_000;
        budget.fast_lane_starvation_ceiling_ms = 60_000;

        let prov = |tool: &str, sub: &str| JobProvenance {
            tool: Some(tool.to_string()),
            subcommand: Some(sub.to_string()),
            ..JobProvenance::default()
        };

        // Fill the single heavy slot.
        let (state, ev_heavy) = GateState::new().enqueue(
            QueuedRequest {
                id: 1,
                pid: 100,
                command: "cargo build".to_string(),
                enqueued_at_ms: 1_000,
                priority_class: PriorityClass::Normal,
                provenance: prov("cargo", "build"),
                ..QueuedRequest::default()
            },
            &budget,
            1_000,
            &priority,
            opaque,
        );
        assert!(matches!(
            ev_heavy.as_slice(),
            [GateEvent::Grant {
                id: 1,
                role: SlotRole::Primary,
                ..
            }]
        ));

        // Short hinted job enters fast lane immediately even while heavy slot is saturated.
        let (state, ev_fast) = state.enqueue(
            QueuedRequest {
                id: 2,
                pid: 101,
                command: "cargo check".to_string(),
                enqueued_at_ms: 2_000,
                priority_class: PriorityClass::Normal,
                provenance: prov("cargo", "check"),
                fast_lane_hint: true,
                ..QueuedRequest::default()
            },
            &budget,
            2_000,
            &priority,
            opaque,
        );
        assert!(matches!(
            ev_fast.as_slice(),
            [GateEvent::Grant {
                id: 2,
                role: SlotRole::FastLane,
                ..
            }]
        ));
        assert_eq!(state.fast_lane_holders.len(), 1);
        assert_eq!(state.active_holders.len(), 1);

        // Before 10s (t=11_999): still in fast lane.
        let (state, demoted_early, _) =
            state.demote_expired_fast_lane(&budget, 11_999, &priority, opaque);
        assert!(demoted_early.is_empty());
        assert_eq!(state.fast_lane_holders.len(), 1);

        // At 10s (t=12_000): demotes into heavy accounting, frees fast lane, and denylists key.
        let (state, demoted, _) =
            state.demote_expired_fast_lane(&budget, 12_000, &priority, opaque);
        assert_eq!(demoted.len(), 1);
        assert_eq!(demoted[0].holder.id, 2);
        assert_eq!(demoted[0].holder.role, SlotRole::Primary);
        assert_eq!(demoted[0].key, "cargo:check");
        assert_eq!(state.fast_lane_holders.len(), 0);
        assert_eq!(state.active_holders.len(), 2);
        assert!(state.fast_lane_denylist.contains("cargo:check"));

        // Second `cargo:check` while denylisted queues behind heavy slots even with fast_lane_hint.
        let (state, ev_denied) = state.enqueue(
            QueuedRequest {
                id: 3,
                pid: 102,
                command: "cargo check".to_string(),
                enqueued_at_ms: 12_500,
                priority_class: PriorityClass::Normal,
                provenance: prov("cargo", "check"),
                fast_lane_hint: true,
                ..QueuedRequest::default()
            },
            &budget,
            12_500,
            &priority,
            opaque,
        );
        assert!(matches!(
            ev_denied.as_slice(),
            [GateEvent::NotifyQueued { id: 3, .. }]
        ));

        // Release both heavy holders (#1 and demoted #2, which ran 15s total) and queued #3.
        let (state, _) = state.release(1, &budget, 13_000, &priority, opaque);
        let (state, _) = state.release(2, &budget, 17_000, &priority, opaque);
        let (state, _) = state.release(3, &budget, 18_000, &priority, opaque);
        assert!(state.fast_lane_denylist.contains("cargo:check"));
        assert!(state.active_holders.is_empty());

        // Complete enough fast `cargo:check` runs (2s each) to pull weighted p80 below 5s and clear denylist.
        let mut cur = state;
        for i in 0..4u64 {
            let start = 20_000 + i * 5_000;
            let (s, _) = cur.enqueue(
                QueuedRequest {
                    id: 10 + i,
                    pid: 200 + i as u32,
                    command: "cargo check".to_string(),
                    enqueued_at_ms: start,
                    provenance: prov("cargo", "check"),
                    ..QueuedRequest::default()
                },
                &budget,
                start,
                &policy_default(),
                opaque,
            );
            let (s, _) = s.release(10 + i, &budget, start + 2_000, &policy_default(), opaque);
            cur = s;
        }
        assert!(
            !cur.fast_lane_denylist.contains("cargo:check"),
            "expected cargo:check to recover from denylist after fast runs"
        );
        // Also ensure historical fast p80 admits without explicit hint.
        let (cur, _) = cur.enqueue(
            QueuedRequest {
                id: 50,
                pid: 500,
                command: "cargo build".to_string(),
                enqueued_at_ms: 45_000,
                provenance: prov("cargo", "build"),
                ..QueuedRequest::default()
            },
            &budget,
            45_000,
            &priority,
            opaque,
        );
        let (_, ev_hist) = cur.enqueue(
            QueuedRequest {
                id: 51,
                pid: 501,
                command: "cargo check".to_string(),
                enqueued_at_ms: 45_500,
                provenance: prov("cargo", "check"),
                ..QueuedRequest::default()
            },
            &budget,
            45_500,
            &priority,
            opaque,
        );
        assert!(matches!(
            ev_hist.as_slice(),
            [GateEvent::Grant {
                id: 51,
                role: SlotRole::FastLane,
                ..
            }]
        ));
    }

    #[test]
    fn fast_lane_pauses_under_critical_pressure_or_heavy_starvation() {
        let priority = PriorityPolicyConfig::default();
        let opaque: &[String] = &[];
        let mut budget = test_budget(1);
        budget.fast_lane_max_slots = 2;
        budget.fast_lane_starvation_ceiling_ms = 60_000;

        let prov_check = || JobProvenance {
            tool: Some("cargo".to_string()),
            subcommand: Some("check".to_string()),
            ..JobProvenance::default()
        };

        // 1. Critical pressure pauses fast lane.
        let mut crit_budget = budget.clone();
        crit_budget.heavy_slot_limit = 0;
        crit_budget.hold_reason = Some(AdmissionHoldReason::MemoryPressureCritical);
        let state = GateState::new();
        assert_eq!(
            state.fast_lane_pause_reason(&crit_budget, 1_000),
            Some(FastLanePauseReason::CriticalPressure)
        );
        let (_, ev_crit) = state.enqueue(
            QueuedRequest {
                id: 1,
                pid: 1,
                command: "cargo check".to_string(),
                enqueued_at_ms: 1_000,
                provenance: prov_check(),
                fast_lane_hint: true,
                ..QueuedRequest::default()
            },
            &crit_budget,
            1_000,
            &priority,
            opaque,
        );
        assert!(matches!(
            ev_crit.as_slice(),
            [GateEvent::NotifyQueued { id: 1, .. }]
        ));

        // 2. Non-critical Warning hold still allows fast lane bypass.
        let mut warn_budget = budget.clone();
        warn_budget.heavy_slot_limit = 0;
        warn_budget.hold_reason = Some(AdmissionHoldReason::MemoryPressureWarning);
        assert_eq!(state.fast_lane_pause_reason(&warn_budget, 1_000), None);
        let (_, ev_warn) = state.enqueue(
            QueuedRequest {
                id: 2,
                pid: 2,
                command: "cargo check".to_string(),
                enqueued_at_ms: 1_000,
                provenance: prov_check(),
                fast_lane_hint: true,
                ..QueuedRequest::default()
            },
            &warn_budget,
            1_000,
            &priority,
            opaque,
        );
        assert!(matches!(
            ev_warn.as_slice(),
            [GateEvent::Grant {
                id: 2,
                role: SlotRole::FastLane,
                ..
            }]
        ));

        // 3. Oldest heavy waiter >= starvation ceiling pauses fast lane.
        let (state, _) = GateState::new().enqueue(
            QueuedRequest {
                id: 10,
                pid: 10,
                command: "heavy-holder".to_string(),
                enqueued_at_ms: 1_000,
                ..QueuedRequest::default()
            },
            &budget,
            1_000,
            &priority,
            opaque,
        );
        let (state, _) = state.enqueue(
            QueuedRequest {
                id: 11,
                pid: 11,
                command: "starved-heavy".to_string(),
                enqueued_at_ms: 1_000,
                ..QueuedRequest::default()
            },
            &budget,
            1_000,
            &priority,
            opaque,
        );
        assert_eq!(
            state.fast_lane_pause_reason(&budget, 61_000),
            Some(FastLanePauseReason::HeavyStarvation)
        );
        let (state, ev_starved) = state.enqueue(
            QueuedRequest {
                id: 12,
                pid: 12,
                command: "cargo check".to_string(),
                enqueued_at_ms: 61_000,
                provenance: prov_check(),
                fast_lane_hint: true,
                ..QueuedRequest::default()
            },
            &budget,
            61_000,
            &priority,
            opaque,
        );
        assert!(matches!(
            ev_starved.as_slice(),
            [GateEvent::NotifyQueued { id: 12, .. }]
        ));
        assert!(state.fast_lane_holders.is_empty());
    }
}
