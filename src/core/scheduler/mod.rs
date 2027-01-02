mod controls;
mod drr;
mod fast_lane;
mod health;

pub use drr::{RepoFairnessState, effective_priority_rank, queue_sort_key};
pub use fast_lane::{DemotedHolder, FastLanePauseReason};
pub use health::{compute_queue_block_reason, format_wait_reason, update_holder_health};

use super::budget::{PolicyOverrideSet, ResourceBudget};
use super::duration::{DurationEstimator, duration_key};
use super::types::{
    HolderHealth, HolderStallState, JobProvenance, PriorityClass, PriorityPolicyConfig, QosTier,
    QueueBlockReason, SlotRole, WorkerVisibility, classify_worker_visibility,
};
use drr::active_repo_counts;
use health::count_same_location_waiters;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// An active heavy-command slot holder.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Holder {
    pub id: u64,
    pub pid: u32,
    pub command: String,
    pub acquired_at_ms: u64,
    pub qos: QosTier,
    #[serde(default)]
    pub role: SlotRole,
    #[serde(default)]
    pub priority_class: PriorityClass,
    #[serde(default)]
    pub task_epoch_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_pid: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fifo_path: Option<String>,
    #[serde(default, skip_serializing_if = "JobProvenance::is_empty")]
    pub provenance: JobProvenance,
    #[serde(default)]
    pub health: HolderHealth,
}

/// A queued command admission request ordered by priority class, task epoch, enqueue time, and ID.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueuedRequest {
    pub id: u64,
    pub pid: u32,
    pub command: String,
    pub enqueued_at_ms: u64,
    #[serde(default)]
    pub priority_class: PriorityClass,
    #[serde(default)]
    pub task_epoch_ms: u64,
    #[serde(default, skip_serializing_if = "JobProvenance::is_empty")]
    pub provenance: JobProvenance,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked_by: Option<QueueBlockReason>,
    #[serde(default)]
    pub fast_lane_hint: bool,
}

/// Compact snapshot of an active slot holder reported to queued clients.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HolderSummary {
    pub id: u64,
    pub pid: u32,
    pub role: SlotRole,
    pub qos: QosTier,
    #[serde(default)]
    pub priority_class: PriorityClass,
    pub command: String,
    pub elapsed_ms: u64,
    #[serde(default, skip_serializing_if = "JobProvenance::is_empty")]
    pub provenance: JobProvenance,
}

/// Outbound events produced by pure state transitions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateEvent {
    Grant {
        id: u64,
        role: SlotRole,
        qos: QosTier,
        active_slots: usize,
        slot_limit: usize,
        fifo_tokens: usize,
    },
    NotifyQueued {
        id: u64,
        position: usize,
        queue_len: usize,
        priority_class: PriorityClass,
        active_slots: usize,
        slot_limit: usize,
        reason: String,
        blocked_by: QueueBlockReason,
        holders: Vec<HolderSummary>,
        estimated_wait_ms: Option<u64>,
    },
    CancelQueued {
        id: u64,
        reason: String,
    },
}

/// Immutable priority-queued admission state, bounded fast lane, DRR fairness, and idle lease.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct GateState {
    pub active_holders: Vec<Holder>,
    pub fast_lane_holders: Vec<Holder>,
    pub queue: Vec<QueuedRequest>,
    pub overrides: PolicyOverrideSet,
    pub active_idle_holder: Option<Holder>,
    pub duration_estimator: DurationEstimator,
    pub fast_lane_denylist: BTreeSet<String>,
    pub last_heavy_grant_at_ms: Option<u64>,
    pub drr_service_seq: u64,
    pub repo_fairness: BTreeMap<String, RepoFairnessState>,
}

impl GateState {
    pub fn new() -> Self {
        Self::default()
    }

    /// Construct a [`GateState`] whose [`DurationEstimator`] uses explicit config bounds.
    pub fn with_estimator(eta_window: usize, eta_decay: f64) -> Self {
        Self {
            duration_estimator: DurationEstimator::new(eta_window, eta_decay),
            ..Self::default()
        }
    }

    /// Remaining launch cooldown in milliseconds before another heavy job may be admitted.
    pub fn launch_cooldown_remaining_ms(&self, now_ms: u64, launch_cooldown_ms: u64) -> u64 {
        if launch_cooldown_ms == 0 {
            return 0;
        }
        self.last_heavy_grant_at_ms.map_or(0, |last| {
            launch_cooldown_ms.saturating_sub(now_ms.saturating_sub(last))
        })
    }

    /// Oldest wait time (ms) among unpaused queued requests (honoring `overrides.paused_classes`).
    pub fn queue_head_wait_ms(&self, now_ms: u64) -> Option<u64> {
        let paused = self.overrides.paused_class_set();
        self.unpaused_queue_head_wait_ms(now_ms, &paused)
    }

    /// Oldest wait time (ms) among queued requests whose priority class is not in `paused_classes`.
    pub fn unpaused_queue_head_wait_ms(
        &self,
        now_ms: u64,
        paused_classes: &BTreeSet<PriorityClass>,
    ) -> Option<u64> {
        self.queue
            .iter()
            .filter(|req| !paused_classes.contains(&req.priority_class))
            .map(|req| now_ms.saturating_sub(req.enqueued_at_ms))
            .max()
    }

    /// Return the first active heavy, fast-lane, or idle slot holder whose `pid` or `child_pid`
    /// appears in `ancestor_pids` (ignoring PID `<= 1`).
    ///
    /// Prevents nested self-deadlocks when a gated process tree strips `FLOODGATE_ACTIVE`
    /// before invoking a child command.
    pub fn find_ancestor_holder(&self, ancestor_pids: &[u32]) -> Option<&Holder> {
        if ancestor_pids.is_empty() {
            return None;
        }
        self.active_holders
            .iter()
            .chain(self.fast_lane_holders.iter())
            .chain(self.active_idle_holder.iter())
            .find(|holder| {
                (holder.pid > 1 && ancestor_pids.contains(&holder.pid))
                    || holder
                        .child_pid
                        .is_some_and(|cpid| cpid > 1 && ancestor_pids.contains(&cpid))
            })
    }

    /// Compact active-holder summaries ordered by acquisition time (oldest first).
    pub fn holder_summaries(&self, now_ms: u64) -> Vec<HolderSummary> {
        let mut summaries: Vec<HolderSummary> = self
            .active_holders
            .iter()
            .map(|h| HolderSummary {
                id: h.id,
                pid: h.pid,
                role: h.role,
                qos: h.qos,
                priority_class: h.priority_class,
                command: h.command.clone(),
                elapsed_ms: now_ms.saturating_sub(h.acquired_at_ms),
                provenance: h.provenance.clone(),
            })
            .collect();
        summaries.sort_by_key(|s| (std::cmp::Reverse(s.elapsed_ms), s.id));
        summaries
    }

    fn record_completion(&mut self, key: String, duration_ms: u64, fast_lane_threshold_ms: u64) {
        self.duration_estimator.record(key.clone(), duration_ms);
        if self.fast_lane_denylist.contains(&key)
            && fast_lane_threshold_ms > 0
            && self
                .duration_estimator
                .decayed_p80_ms(&key)
                .is_some_and(|p80| p80 < fast_lane_threshold_ms)
        {
            self.fast_lane_denylist.remove(&key);
        }
    }

    /// Pure transition: enqueue a new client request using explicit clock, priority, and opaque-worker rules.
    pub fn enqueue(
        &self,
        req: QueuedRequest,
        budget: &ResourceBudget,
        now_ms: u64,
        priority: &PriorityPolicyConfig,
        opaque_worker_tools: &[String],
    ) -> (Self, Vec<GateEvent>) {
        let req_id = req.id;
        let mut next = self.clone();
        next.queue.push(req);
        let (admitted_state, mut events) =
            next.drain_admissible(budget, now_ms, priority, opaque_worker_tools);

        if let Some(pos) = admitted_state.queue.iter().position(|q| q.id == req_id) {
            let already_notified = events
                .iter()
                .any(|e| matches!(e, GateEvent::NotifyQueued { id, .. } if *id == req_id));
            if !already_notified {
                let queued_req = &admitted_state.queue[pos];
                let blocked_by = queued_req.blocked_by.unwrap_or(QueueBlockReason::SlotsFull);
                let cooldown_rem =
                    admitted_state.launch_cooldown_remaining_ms(now_ms, budget.launch_cooldown_ms);
                events.push(GateEvent::NotifyQueued {
                    id: req_id,
                    position: pos + 1,
                    queue_len: admitted_state.queue.len(),
                    priority_class: queued_req.priority_class,
                    active_slots: admitted_state.active_holders.len(),
                    slot_limit: budget.heavy_slot_limit,
                    reason: format_wait_reason(
                        admitted_state.active_holders.len(),
                        budget.heavy_slot_limit,
                        budget.admission_block_reason.as_ref(),
                        cooldown_rem,
                    ),
                    blocked_by,
                    holders: admitted_state.holder_summaries(now_ms),
                    estimated_wait_ms: admitted_state.estimate_wait_ms(pos, budget, now_ms),
                });
            }
        }

        (admitted_state, events)
    }

    /// Pure transition: release a client (heavy holder, fast-lane holder, idle lease holder,
    /// or queued waiter) using explicit clock, priority, and opaque-worker rules.
    pub fn release(
        &self,
        id: u64,
        budget: &ResourceBudget,
        now_ms: u64,
        priority: &PriorityPolicyConfig,
        opaque_worker_tools: &[String],
    ) -> (Self, Vec<GateEvent>) {
        let mut next = self.clone();
        let removed_holder = if let Some(idx) = next.active_holders.iter().position(|h| h.id == id)
        {
            let removed = next.active_holders.remove(idx);
            let dur = now_ms.saturating_sub(removed.acquired_at_ms);
            if now_ms > removed.acquired_at_ms {
                let key = duration_key(&removed.provenance, &removed.command);
                next.record_completion(key, dur, budget.fast_lane_threshold_ms);
            }
            true
        } else {
            false
        };

        let removed_fast = if let Some(idx) = next.fast_lane_holders.iter().position(|h| h.id == id)
        {
            let removed = next.fast_lane_holders.remove(idx);
            let dur = now_ms.saturating_sub(removed.acquired_at_ms);
            if now_ms > removed.acquired_at_ms {
                let key = duration_key(&removed.provenance, &removed.command);
                next.record_completion(key, dur, budget.fast_lane_threshold_ms);
            }
            true
        } else {
            false
        };

        let removed_idle = if next.active_idle_holder.as_ref().is_some_and(|h| h.id == id) {
            next.active_idle_holder = None;
            true
        } else {
            false
        };

        let removed_queued = if let Some(idx) = next.queue.iter().position(|q| q.id == id) {
            next.queue.remove(idx);
            true
        } else {
            false
        };

        if !removed_holder && !removed_fast && !removed_idle && !removed_queued {
            return (next, Vec::new());
        }

        let (admitted_state, mut events) =
            next.drain_admissible(budget, now_ms, priority, opaque_worker_tools);

        if !admitted_state.queue.is_empty() {
            events.extend(admitted_state.queued_notifications(budget, now_ms));
        }

        (admitted_state, events)
    }

    /// Pure transition: apply an updated resource budget (telemetry tick or pressure change).
    /// Never evicts active holders; admits queued clients in priority order if slots opened.
    pub fn on_budget_update(
        &self,
        prev_budget: Option<&ResourceBudget>,
        budget: &ResourceBudget,
        now_ms: u64,
        priority: &PriorityPolicyConfig,
        opaque_worker_tools: &[String],
    ) -> (Self, Vec<GateEvent>) {
        let (admitted_state, mut events) =
            self.clone()
                .drain_admissible(budget, now_ms, priority, opaque_worker_tools);

        let budget_changed = prev_budget.is_none_or(|prev| {
            prev.heavy_slot_limit != budget.heavy_slot_limit
                || prev.admission_block_reason != budget.admission_block_reason
                || prev.paused_classes != budget.paused_classes
        });

        let queue_affecting_event = events.iter().any(|e| matches!(e, GateEvent::Grant { .. }));

        if (queue_affecting_event || budget_changed) && !admitted_state.queue.is_empty() {
            events.extend(admitted_state.queued_notifications(budget, now_ms));
        }

        (admitted_state, events)
    }

    fn make_holder(
        req: QueuedRequest,
        acquired_at_ms: u64,
        qos: QosTier,
        role: SlotRole,
        opaque_worker_tools: &[String],
    ) -> Holder {
        let visibility =
            classify_worker_visibility(req.provenance.tool.as_deref(), opaque_worker_tools);
        let stall_state = if visibility == WorkerVisibility::OpaqueWorker {
            HolderStallState::Opaque
        } else {
            HolderStallState::Active
        };
        Holder {
            id: req.id,
            pid: req.pid,
            command: req.command,
            acquired_at_ms,
            qos,
            role,
            priority_class: req.priority_class,
            task_epoch_ms: req.task_epoch_ms,
            child_pid: None,
            fifo_path: None,
            provenance: req.provenance,
            health: HolderHealth {
                wait_ms: acquired_at_ms.saturating_sub(req.enqueued_at_ms),
                worker_visibility: visibility,
                stall_state,
                ..HolderHealth::default()
            },
        }
    }

    pub(super) fn drain_admissible(
        mut self,
        budget: &ResourceBudget,
        now_ms: u64,
        priority: &PriorityPolicyConfig,
        opaque_worker_tools: &[String],
    ) -> (Self, Vec<GateEvent>) {
        let mut events = Vec::new();

        // 1. Admit eligible queued jobs into the bounded fast lane when anti-starvation and
        //    critical-pressure guards are clear. Fast-lane grants never consume heavy slots or
        //    trigger heavy launch cooldown / DRR service sequence updates.
        while self.fast_lane_holders.len() < budget.fast_lane_max_slots
            && self.fast_lane_pause_reason(budget, now_ms).is_none()
        {
            let best_fast_idx = self
                .queue
                .iter()
                .enumerate()
                .filter(|(_, req)| self.is_fast_lane_eligible(req, budget))
                .min_by_key(|(_, req)| queue_sort_key(req, now_ms, priority))
                .map(|(idx, _)| idx);
            let Some(idx) = best_fast_idx else {
                break;
            };
            let req = self.queue.remove(idx);
            let acquired_at_ms = now_ms.max(req.enqueued_at_ms);
            let holder = Self::make_holder(
                req,
                acquired_at_ms,
                QosTier::Default,
                SlotRole::FastLane,
                opaque_worker_tools,
            );
            let id = holder.id;
            self.fast_lane_holders.push(holder);
            events.push(GateEvent::Grant {
                id,
                role: SlotRole::FastLane,
                qos: QosTier::Default,
                active_slots: self.fast_lane_holders.len(),
                slot_limit: budget.fast_lane_max_slots,
                fifo_tokens: budget.fifo_tokens,
            });
        }

        // 2. Admit non-paused queued jobs into available heavy slots using soft per-repo
        //    anti-overlap and Deficit Round-Robin (`DRR`) within each aged priority tier,
        //    pausing further admissions until `launch_cooldown` elapses after each heavy grant.
        while self.active_holders.len() < budget.heavy_slot_limit {
            if self.launch_cooldown_remaining_ms(now_ms, budget.launch_cooldown_ms) > 0 {
                break;
            }
            let active_by_repo = active_repo_counts(&self.active_holders);
            let best_idx = self
                .queue
                .iter()
                .enumerate()
                .filter(|(_, req)| !budget.paused_classes.contains(&req.priority_class))
                .min_by_key(|(_, req)| {
                    self.heavy_selection_key(req, &active_by_repo, now_ms, priority)
                })
                .map(|(idx, _)| idx);
            let Some(idx) = best_idx else {
                break;
            };
            let req = self.queue.remove(idx);
            let acquired_at_ms = now_ms.max(req.enqueued_at_ms);
            let holder = Self::make_holder(
                req,
                acquired_at_ms,
                budget.recommended_qos,
                SlotRole::Primary,
                opaque_worker_tools,
            );
            self.record_heavy_repo_service(&holder.provenance, budget.drr_quantum);
            let id = holder.id;
            self.active_holders.push(holder);
            self.last_heavy_grant_at_ms = Some(acquired_at_ms);
            events.push(GateEvent::Grant {
                id,
                role: SlotRole::Primary,
                qos: budget.recommended_qos,
                active_slots: self.active_holders.len(),
                slot_limit: budget.heavy_slot_limit,
                fifo_tokens: budget.fifo_tokens,
            });
        }

        // 3. Keep remaining queue deterministically ordered by priority tier, soft anti-overlap,
        //    and DRR fairness so reported positions reflect the next selection order.
        let active_refs = active_repo_counts(&self.active_holders);
        let sort_keys: Vec<(u8, u8, u8, u64, u64, u64)> = self
            .queue
            .iter()
            .map(|req| self.heavy_selection_key(req, &active_refs, now_ms, priority))
            .collect();
        let mut order: Vec<usize> = (0..self.queue.len()).collect();
        order.sort_by_key(|&i| sort_keys[i]);
        let old_queue = std::mem::take(&mut self.queue);
        let mut slots: Vec<Option<QueuedRequest>> = old_queue.into_iter().map(Some).collect();
        self.queue = order.into_iter().filter_map(|i| slots[i].take()).collect();

        // 4. Stamp per-waiter QueueBlockReason and refresh same-repo contention counts.
        let slots_available = self.active_holders.len() < budget.heavy_slot_limit;
        let cooldown_rem = self.launch_cooldown_remaining_ms(now_ms, budget.launch_cooldown_ms);
        for req in &mut self.queue {
            let class_paused = budget.paused_classes.contains(&req.priority_class);
            req.blocked_by = Some(compute_queue_block_reason(
                budget,
                class_paused,
                slots_available,
                cooldown_rem,
            ));
        }
        let queue_snapshot = self.queue.clone();
        for holder in self
            .active_holders
            .iter_mut()
            .chain(self.fast_lane_holders.iter_mut())
        {
            let same_repo = count_same_location_waiters(holder, &queue_snapshot);
            holder.health.same_repo_waiters = same_repo;
            if let HolderStallState::Stalled { idle_for_ms, .. } = holder.health.stall_state {
                holder.health.stall_state = HolderStallState::Stalled {
                    idle_for_ms,
                    same_repo_waiters: same_repo,
                };
            }
        }

        (self, events)
    }

    pub(super) fn queued_notifications(
        &self,
        budget: &ResourceBudget,
        now_ms: u64,
    ) -> Vec<GateEvent> {
        let cooldown_rem = self.launch_cooldown_remaining_ms(now_ms, budget.launch_cooldown_ms);
        let reason = format_wait_reason(
            self.active_holders.len(),
            budget.heavy_slot_limit,
            budget.admission_block_reason.as_ref(),
            cooldown_rem,
        );
        let holders = self.holder_summaries(now_ms);
        let queue_len = self.queue.len();
        self.queue
            .iter()
            .enumerate()
            .map(|(idx, req)| {
                let blocked_by = req.blocked_by.unwrap_or(QueueBlockReason::SlotsFull);
                let per_req_reason = if blocked_by == QueueBlockReason::ClassPaused {
                    format!("class {} paused by supervisor", req.priority_class)
                } else {
                    reason.clone()
                };
                GateEvent::NotifyQueued {
                    id: req.id,
                    position: idx + 1,
                    queue_len,
                    priority_class: req.priority_class,
                    active_slots: self.active_holders.len(),
                    slot_limit: budget.heavy_slot_limit,
                    reason: per_req_reason,
                    blocked_by,
                    holders: holders.clone(),
                    estimated_wait_ms: self.estimate_wait_ms(idx, budget, now_ms),
                }
            })
            .collect()
    }
}

/// Pure jobserver pool delta calculation: positive means add tokens, negative means drain tokens.
pub fn compute_jobserver_delta(current_pool_size: usize, target_tokens: usize) -> isize {
    target_tokens as isize - current_pool_size as isize
}

/// Pure leaked-token calculation: if no active build processes exist and fewer tokens are readable
/// in the FIFO than `pool_size`, returns how many tokens leaked and should be replenished.
pub fn compute_leaked_tokens(
    pool_size: usize,
    readable_tokens: usize,
    active_build_processes: usize,
) -> usize {
    if active_build_processes == 0 && readable_tokens < pool_size {
        pool_size - readable_tokens
    } else {
        0
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::core::budget::compute_budget;
    use crate::core::pressure::ControllerState;
    use crate::core::test_helpers::*;
    use crate::core::types::{HysteresisDurations, PolicyConfig, ThermalState};
    use std::time::Duration;

    pub(super) fn test_budget(heavy_slot_limit: usize) -> ResourceBudget {
        ResourceBudget {
            heavy_slot_limit,
            target_limit: heavy_slot_limit,
            launch_cooldown_ms: 0,
            hold_reason: None,
            jobserver_token_target: 6,
            fifo_tokens: 5,
            recommended_qos: QosTier::Default,
            admission_block_reason: None,
            paused_classes: std::collections::BTreeSet::new(),
            eta_default_duration_ms: 0,
            fast_lane_max_slots: 0,
            fast_lane_threshold_ms: 5_000,
            fast_lane_demote_after_ms: 10_000,
            fast_lane_starvation_ceiling_ms: 60_000,
            drr_quantum: 1,
        }
    }

    #[test]
    fn fifo_ordering_and_no_starvation_under_pressure() {
        let topo = sample_topology();
        let mut cfg = PolicyConfig::default();
        cfg.sampling.warmup = Duration::ZERO;
        cfg.hysteresis.escalate_after = HysteresisDurations::ZERO;
        cfg.concurrency.min_slots = 2;
        cfg.concurrency.max_slots = 2;
        cfg.concurrency.launch_cooldown = Duration::ZERO;
        let priority = &cfg.priority;
        let opaque = &cfg.health.opaque_worker_tools;

        let nom_ctrl = ControllerState::new(&nominal_telemetry(1_000), &topo, &cfg);
        let nom_budget = compute_budget(
            &topo,
            &nom_ctrl,
            &cfg,
            &PolicyOverrideSet::default(),
            0,
            None,
        );

        let mut press_tel = nominal_telemetry(2_000);
        press_tel.thermal_state = ThermalState::Serious;
        let press_ctrl = ControllerState::new(&press_tel, &topo, &cfg);
        let press_budget = compute_budget(
            &topo,
            &press_ctrl,
            &cfg,
            &PolicyOverrideSet::default(),
            0,
            None,
        );

        let state = GateState::new();
        let req = |id: u64| QueuedRequest {
            id,
            pid: 1000 + id as u32,
            command: format!("cmd-{id}"),
            enqueued_at_ms: id * 100,
            priority_class: PriorityClass::Normal,
            task_epoch_ms: id * 100,
            ..QueuedRequest::default()
        };

        let (state, ev1) = state.enqueue(req(1), &nom_budget, 100, priority, opaque);
        assert!(matches!(ev1.as_slice(), [GateEvent::Grant { id: 1, .. }]));
        let (state, ev2) = state.enqueue(req(2), &nom_budget, 200, priority, opaque);
        assert!(matches!(ev2.as_slice(), [GateEvent::Grant { id: 2, .. }]));
        let (state, ev3) = state.enqueue(req(3), &nom_budget, 300, priority, opaque);
        assert!(matches!(
            ev3.as_slice(),
            [GateEvent::NotifyQueued {
                id: 3,
                position: 1,
                ..
            }]
        ));
        let (state, ev4) = state.enqueue(req(4), &nom_budget, 400, priority, opaque);
        assert!(matches!(
            ev4.as_slice(),
            [GateEvent::NotifyQueued {
                id: 4,
                position: 2,
                ..
            }]
        ));

        let (state, ev_press) =
            state.on_budget_update(Some(&nom_budget), &press_budget, 500, priority, opaque);
        assert_eq!(state.active_holders.len(), 2);
        assert_eq!(
            ev_press
                .iter()
                .filter(|e| matches!(e, GateEvent::NotifyQueued { .. }))
                .count(),
            2
        );

        let (state, ev_rel1) = state.release(1, &press_budget, 600, priority, opaque);
        assert_eq!(state.active_holders.len(), 1);
        assert_eq!(state.active_holders[0].id, 2);
        assert!(!ev_rel1.iter().any(|e| matches!(e, GateEvent::Grant { .. })));

        let (state, ev_clear) =
            state.on_budget_update(Some(&press_budget), &nom_budget, 700, priority, opaque);
        assert_eq!(state.active_holders.len(), 2);
        assert_eq!(state.active_holders[1].id, 3);
        assert!(
            ev_clear
                .iter()
                .any(|e| matches!(e, GateEvent::Grant { id: 3, .. }))
        );
        assert!(ev_clear.iter().any(|e| matches!(
            e,
            GateEvent::NotifyQueued {
                id: 4,
                position: 1,
                ..
            }
        )));

        let (state, _) = state.release(4, &nom_budget, 800, priority, opaque);
        assert!(state.queue.is_empty());
    }

    #[test]
    fn jobserver_delta_and_leak_recovery_math() {
        assert_eq!(compute_jobserver_delta(4, 6), 2);
        assert_eq!(compute_jobserver_delta(6, 2), -4);
        assert_eq!(compute_leaked_tokens(6, 3, 0), 3);
        assert_eq!(compute_leaked_tokens(6, 3, 2), 0);
        assert_eq!(compute_leaked_tokens(6, 6, 0), 0);
    }

    #[test]
    fn find_ancestor_holder_detects_active_heavy_and_idle_ancestors() {
        let mut state = GateState::new();
        state.active_holders.push(Holder {
            id: 42,
            pid: 16_368,
            command: "nix run ...".to_string(),
            acquired_at_ms: 1_000,
            qos: QosTier::Default,
            role: SlotRole::Primary,
            priority_class: PriorityClass::Interactive,
            task_epoch_ms: 1_000,
            child_pid: Some(16_369),
            fifo_path: None,
            ..Holder::default()
        });
        state.active_idle_holder = Some(Holder {
            id: 99,
            pid: 20_000,
            command: "idle-maint".to_string(),
            acquired_at_ms: 2_000,
            qos: QosTier::Background,
            role: SlotRole::Idle,
            priority_class: PriorityClass::Idle,
            task_epoch_ms: 2_000,
            child_pid: Some(20_001),
            fifo_path: None,
            ..Holder::default()
        });

        // Matches outer wrapper PID, direct child PID, and idle holder PID.
        assert_eq!(
            state.find_ancestor_holder(&[16_368, 500, 1]).map(|h| h.id),
            Some(42)
        );
        assert_eq!(
            state
                .find_ancestor_holder(&[16_369, 16_368, 500])
                .map(|h| h.id),
            Some(42)
        );
        assert_eq!(
            state
                .find_ancestor_holder(&[20_001, 20_000, 1])
                .map(|h| h.id),
            Some(99)
        );

        // Unrelated ancestor chain or empty list returns None.
        assert_eq!(state.find_ancestor_holder(&[30_000, 500, 1]), None);
        assert_eq!(state.find_ancestor_holder(&[]), None);
    }

    #[test]
    fn wire_json_without_optional_provenance_or_health_deserializes() {
        let holder_json = r#"{
            "id": 7,
            "pid": 1234,
            "command": "cargo test",
            "acquired_at_ms": 5000,
            "qos": "default"
        }"#;
        let holder: Holder = serde_json::from_str(holder_json).unwrap();
        assert_eq!(holder.id, 7);
        assert!(holder.provenance.is_empty());
        assert_eq!(holder.health.wait_ms, 0);
        assert_eq!(
            holder.health.worker_visibility,
            WorkerVisibility::LocalSubtree
        );
        assert_eq!(holder.health.stall_state, HolderStallState::Active);

        let queued_json = r#"{
            "id": 8,
            "pid": 2345,
            "command": "nix build",
            "enqueued_at_ms": 6000
        }"#;
        let req: QueuedRequest = serde_json::from_str(queued_json).unwrap();
        assert_eq!(req.id, 8);
        assert!(req.provenance.is_empty());
        assert_eq!(req.blocked_by, None);
    }

    #[test]
    fn launch_cooldown_paces_heavy_grants_and_admits_when_elapsed() {
        let priority = PriorityPolicyConfig::default();
        let opaque: &[String] = &[];
        let mut budget = test_budget(4);
        budget.launch_cooldown_ms = 5_000;

        let req = |id: u64, ts: u64| QueuedRequest {
            id,
            pid: 5000 + id as u32,
            command: format!("cargo build #{id}"),
            enqueued_at_ms: ts,
            priority_class: PriorityClass::Normal,
            task_epoch_ms: ts,
            ..QueuedRequest::default()
        };

        let state = GateState::new();
        // First job granted immediately at t = 1_000.
        let (state, ev1) = state.enqueue(req(1, 1_000), &budget, 1_000, &priority, opaque);
        assert!(matches!(ev1.as_slice(), [GateEvent::Grant { id: 1, .. }]));
        assert_eq!(state.last_heavy_grant_at_ms, Some(1_000));
        assert_eq!(state.launch_cooldown_remaining_ms(1_000, 5_000), 5_000);

        // Second job arriving at t = 1_500 is queued with LaunchCooldown even though slots < 4.
        let (state, ev2) = state.enqueue(req(2, 1_500), &budget, 1_500, &priority, opaque);
        assert!(matches!(
            ev2.as_slice(),
            [GateEvent::NotifyQueued {
                id: 2,
                blocked_by: QueueBlockReason::LaunchCooldown,
                ..
            }]
        ));
        assert_eq!(state.active_holders.len(), 1);
        assert_eq!(state.queue.len(), 1);

        // Ticks before t = 6_000 keep waiter queued.
        let (state, ev_early) =
            state.on_budget_update(Some(&budget), &budget, 5_999, &priority, opaque);
        assert!(ev_early.is_empty());
        assert_eq!(state.active_holders.len(), 1);
        assert_eq!(state.launch_cooldown_remaining_ms(5_999, 5_000), 1);

        // Tick at t = 6_000 (exact 5s cooldown elapsed): admits job #2 cleanly even with identical budget!
        let (state, ev_ready) =
            state.on_budget_update(Some(&budget), &budget, 6_000, &priority, opaque);
        assert!(matches!(
            ev_ready.as_slice(),
            [GateEvent::Grant { id: 2, .. }]
        ));
        assert_eq!(state.active_holders.len(), 2);
        assert_eq!(state.last_heavy_grant_at_ms, Some(6_000));
    }
}
