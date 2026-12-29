use super::budget::{AdmissionBlockReason, PolicyOverrideSet, ResourceBudget};
use super::idle_gate::{IdleAdmissionRequest, IdleDenialReason, evaluate_idle_admission};
use super::types::{
    DEFAULT_OPAQUE_WORKER_TOOLS, HealthPolicyConfig, HolderHealth, HolderStallState, JobProvenance,
    PressureState, PriorityClass, PriorityPolicyConfig, ProcessTreeMetrics, QosTier,
    QueueBlockReason, SlotRole, WorkerVisibility, classify_worker_visibility, default_true,
};
use crate::idle::IdleTelemetrySnapshot;
use serde::{Deserialize, Serialize};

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
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueuedRequest {
    pub id: u64,
    pub pid: u32,
    pub command: String,
    pub enqueued_at_ms: u64,
    #[serde(default)]
    pub priority_class: PriorityClass,
    #[serde(default)]
    pub task_epoch_ms: u64,
    #[serde(default = "default_true")]
    pub allow_backfill: bool,
    #[serde(default, skip_serializing_if = "JobProvenance::is_empty")]
    pub provenance: JobProvenance,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked_by: Option<QueueBlockReason>,
}

impl Default for QueuedRequest {
    fn default() -> Self {
        Self {
            id: 0,
            pid: 0,
            command: String::new(),
            enqueued_at_ms: 0,
            priority_class: PriorityClass::default(),
            task_epoch_ms: 0,
            allow_backfill: true,
            provenance: JobProvenance::default(),
            blocked_by: None,
        }
    }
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

/// Effective priority rank after applying configurable anti-starvation aging.
///
/// `PriorityClass::Interactive` (rank 0) is a protected express lane: lower classes can age up
/// to `PriorityClass::Normal` (rank 1) so bulk jobs never starve behind endless normal work,
/// but aged background work never overtakes interactive commands.
pub fn effective_priority_rank(
    req: &QueuedRequest,
    now_ms: u64,
    policy: &PriorityPolicyConfig,
) -> u8 {
    let base_rank = req.priority_class.rank();
    if base_rank == PriorityClass::Interactive.rank()
        || !policy.aging_enabled
        || policy.aging_interval_ms == 0
        || policy.max_aging_promotions == 0
    {
        return base_rank;
    }
    let wait_ms = now_ms.saturating_sub(req.enqueued_at_ms);
    let promotions =
        (wait_ms / policy.aging_interval_ms).min(u64::from(policy.max_aging_promotions)) as u8;
    base_rank
        .saturating_sub(promotions)
        .max(PriorityClass::Normal.rank())
}

/// Deterministic priority queue sort key: `(effective_class_rank, task_epoch_ms, enqueued_at_ms, id)`.
pub fn queue_sort_key(
    req: &QueuedRequest,
    now_ms: u64,
    policy: &PriorityPolicyConfig,
) -> (u8, u64, u64, u64) {
    (
        effective_priority_rank(req, now_ms, policy),
        req.task_epoch_ms,
        req.enqueued_at_ms,
        req.id,
    )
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
    Promote {
        id: u64,
        pid: u32,
        child_pid: Option<u32>,
        qos: QosTier,
        fifo_tokens: usize,
    },
    SetBackgroundQos {
        id: u64,
        pid: u32,
        child_pid: Option<u32>,
        background: bool,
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

/// Compute the typed reason why a specific queued waiter cannot start under `budget`.
pub fn compute_queue_block_reason(
    req: &QueuedRequest,
    budget: &ResourceBudget,
    active_primary: usize,
    active_total: usize,
    class_paused: bool,
) -> QueueBlockReason {
    if class_paused {
        return QueueBlockReason::ClassPaused;
    }
    match budget.admission_block_reason.as_ref() {
        Some(AdmissionBlockReason::Warmup { .. }) => QueueBlockReason::Warmup,
        Some(AdmissionBlockReason::PressureHold { .. }) => QueueBlockReason::PressureHold,
        Some(AdmissionBlockReason::SupervisorHold) => QueueBlockReason::SupervisorCap,
        None => {
            if !req.allow_backfill
                && active_primary >= budget.primary_slot_limit
                && budget.backfill_slot_limit > 0
                && active_total < budget.heavy_slot_limit
            {
                QueueBlockReason::PrimaryFullBackfillDisallowed
            } else {
                QueueBlockReason::SlotsFull
            }
        }
    }
}

/// Pure update of a holder's live CPU/RSS health and stall classification from a new subtree sample.
///
/// Holders marked [`WorkerVisibility::OpaqueWorker`] (such as `nix`, `docker`, `bazel`, and
/// `sccache`) keep advisory local metrics but never transition to CPU-idle stalled states because
/// their real build work executes in external daemons outside the client PID subtree.
pub fn update_holder_health(
    prev: &HolderHealth,
    sample: ProcessTreeMetrics,
    policy: &HealthPolicyConfig,
    same_repo_waiters: usize,
) -> HolderHealth {
    let mut next = prev.clone();
    next.same_repo_waiters = same_repo_waiters;
    next.rss_bytes = Some(sample.rss_bytes);
    next.peak_rss_bytes = Some(
        prev.peak_rss_bytes
            .map_or(sample.rss_bytes, |peak| peak.max(sample.rss_bytes)),
    );
    next.process_count = Some(sample.process_count);

    let (cpu_pct, counter_regressed) = match prev.last_cpu_sample {
        Some((prev_ts_ms, prev_cpu_ns)) if sample.sample_ts_ms > prev_ts_ms => {
            if let Some(delta_cpu_ns) = sample.total_cpu_ns.checked_sub(prev_cpu_ns) {
                let delta_wall_ns =
                    u128::from(sample.sample_ts_ms - prev_ts_ms).saturating_mul(1_000_000);
                let pct = if delta_wall_ns == 0 {
                    0.0
                } else {
                    (u128::from(delta_cpu_ns) as f64 / delta_wall_ns as f64) * 100.0
                };
                (Some(pct), false)
            } else {
                // Subtree cumulative CPU dropped when a busy child exited and was reaped.
                (None, true)
            }
        }
        _ => (prev.cpu_pct, false),
    };

    next.cpu_pct = cpu_pct;
    next.last_cpu_sample = Some((sample.sample_ts_ms, sample.total_cpu_ns));

    if next.worker_visibility == WorkerVisibility::OpaqueWorker {
        next.cpu_idle_since_ms = None;
        next.stall_state = HolderStallState::Opaque;
        return next;
    }

    if counter_regressed {
        next.cpu_idle_since_ms = None;
        next.stall_state = HolderStallState::Active;
        return next;
    }

    match cpu_pct {
        Some(pct) if pct < policy.stall_cpu_threshold_pct => {
            let idle_since = prev.cpu_idle_since_ms.unwrap_or(sample.sample_ts_ms);
            let idle_for_ms = sample.sample_ts_ms.saturating_sub(idle_since);
            next.cpu_idle_since_ms = Some(idle_since);
            next.stall_state = if idle_for_ms >= policy.stall_after_ms {
                HolderStallState::Stalled {
                    idle_for_ms,
                    same_repo_waiters,
                }
            } else {
                HolderStallState::IdleLocal { idle_for_ms }
            };
        }
        _ => {
            next.cpu_idle_since_ms = None;
            next.stall_state = HolderStallState::Active;
        }
    }

    next
}

fn count_same_location_waiters(holder: &Holder, queue: &[QueuedRequest]) -> usize {
    let Some(loc) = holder.provenance.location_key() else {
        return 0;
    };
    queue
        .iter()
        .filter(|q| q.provenance.location_key() == Some(loc))
        .count()
}

fn default_opaque_worker_tools() -> Vec<String> {
    DEFAULT_OPAQUE_WORKER_TOOLS
        .iter()
        .map(|s| (*s).to_string())
        .collect()
}

const MAX_DURATION_SAMPLES: usize = 16;

/// Immutable priority-queued admission state and single-flight idle-class lease.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct GateState {
    pub active_holders: Vec<Holder>,
    pub queue: Vec<QueuedRequest>,
    pub overrides: PolicyOverrideSet,
    pub active_idle_holder: Option<Holder>,
    pub recent_durations_ms: Vec<u64>,
}

impl GateState {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn queue_head_wait_ms(&self, now_ms: u64) -> Option<u64> {
        self.queue
            .iter()
            .map(|req| now_ms.saturating_sub(req.enqueued_at_ms))
            .max()
    }

    /// Return the first active heavy or idle slot holder whose `pid` or `child_pid` appears
    /// in `ancestor_pids` (ignoring PID `<= 1`).
    ///
    /// Prevents nested self-deadlocks when a gated process tree strips `FLOODGATE_ACTIVE`
    /// before invoking a child command.
    pub fn find_ancestor_holder(&self, ancestor_pids: &[u32]) -> Option<&Holder> {
        if ancestor_pids.is_empty() {
            return None;
        }
        self.active_holders
            .iter()
            .chain(self.active_idle_holder.iter())
            .find(|holder| {
                (holder.pid > 1 && ancestor_pids.contains(&holder.pid))
                    || holder
                        .child_pid
                        .is_some_and(|cpid| cpid > 1 && ancestor_pids.contains(&cpid))
            })
    }

    /// Median duration of recent completed heavy-slot holders (outlier-resistant against wedged jobs).
    pub fn median_slot_duration_ms(&self) -> Option<u64> {
        if self.recent_durations_ms.is_empty() {
            return None;
        }
        let mut sorted = self.recent_durations_ms.clone();
        sorted.sort_unstable();
        let mid = sorted.len() / 2;
        if sorted.len() % 2 == 1 {
            Some(sorted[mid])
        } else {
            Some(sorted[mid - 1].saturating_add(sorted[mid]) / 2)
        }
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

    /// Estimate wait time in milliseconds for the queued request at `queue_index` using recent
    /// median heavy-slot completion times. Returns `None` when admission is held or no completed
    /// duration samples exist yet.
    pub fn estimate_wait_ms(
        &self,
        queue_index: usize,
        budget: &ResourceBudget,
        now_ms: u64,
    ) -> Option<u64> {
        if budget.heavy_slot_limit == 0 || budget.admission_block_reason.is_some() {
            return None;
        }
        let median = self.median_slot_duration_ms()?;
        let target = self.queue.get(queue_index)?;
        if budget.paused_classes.contains(&target.priority_class) {
            return None;
        }

        let remaining_floor = (median / 4).max(1);
        let mut primary_finish: Vec<u64> = self
            .active_holders
            .iter()
            .filter(|h| h.role == SlotRole::Primary)
            .map(|h| {
                let elapsed = now_ms.saturating_sub(h.acquired_at_ms);
                median.saturating_sub(elapsed).max(remaining_floor)
            })
            .collect();
        while primary_finish.len() < budget.primary_slot_limit {
            primary_finish.push(0);
        }

        let mut backfill_finish: Vec<u64> = self
            .active_holders
            .iter()
            .filter(|h| h.role == SlotRole::Backfill)
            .map(|h| {
                let elapsed = now_ms.saturating_sub(h.acquired_at_ms);
                median.saturating_sub(elapsed).max(remaining_floor)
            })
            .collect();
        while backfill_finish.len() < budget.backfill_slot_limit {
            backfill_finish.push(0);
        }

        // Simulate earliest-finish assignment for queued items 0..queue_index.
        for req in &self.queue[..queue_index] {
            let best_primary = primary_finish
                .iter()
                .enumerate()
                .min_by_key(|(_, &t)| t)
                .map(|(idx, &t)| (idx, t));
            let best_backfill = if req.allow_backfill {
                backfill_finish
                    .iter()
                    .enumerate()
                    .min_by_key(|(_, &t)| t)
                    .map(|(idx, &t)| (idx, t))
            } else {
                None
            };
            match (best_primary, best_backfill) {
                (Some((p_idx, p_t)), Some((b_idx, b_t))) => {
                    if p_t <= b_t {
                        primary_finish[p_idx] = p_t.saturating_add(median);
                    } else {
                        backfill_finish[b_idx] = b_t.saturating_add(median);
                    }
                }
                (Some((p_idx, p_t)), None) => {
                    primary_finish[p_idx] = p_t.saturating_add(median);
                }
                (None, Some((b_idx, b_t))) => {
                    backfill_finish[b_idx] = b_t.saturating_add(median);
                }
                (None, None) => return None,
            }
        }

        let earliest_primary = primary_finish.into_iter().min();
        let earliest_backfill = if target.allow_backfill {
            backfill_finish.into_iter().min()
        } else {
            None
        };
        match (earliest_primary, earliest_backfill) {
            (Some(p), Some(b)) => Some(p.min(b)),
            (Some(p), None) => Some(p),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        }
    }

    fn record_duration(&mut self, duration_ms: u64) {
        if duration_ms == 0 {
            return;
        }
        if self.recent_durations_ms.len() >= MAX_DURATION_SAMPLES {
            self.recent_durations_ms.remove(0);
        }
        self.recent_durations_ms.push(duration_ms);
    }

    /// Pure transition: enqueue a new client request using default priority aging policy.
    pub fn enqueue(&self, req: QueuedRequest, budget: &ResourceBudget) -> (Self, Vec<GateEvent>) {
        let now_ms = req.enqueued_at_ms;
        self.enqueue_with_priority(req, budget, now_ms, &PriorityPolicyConfig::default())
    }

    /// Pure transition: enqueue a new client request and admit immediately if capacity allows.
    pub fn enqueue_with_priority(
        &self,
        req: QueuedRequest,
        budget: &ResourceBudget,
        now_ms: u64,
        priority: &PriorityPolicyConfig,
    ) -> (Self, Vec<GateEvent>) {
        let defaults = default_opaque_worker_tools();
        self.enqueue_with_policy(req, budget, now_ms, priority, &defaults)
    }

    /// Pure transition: enqueue a new client request using explicit priority and opaque-worker rules.
    pub fn enqueue_with_policy(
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
                    ),
                    blocked_by,
                    holders: admitted_state.holder_summaries(now_ms),
                    estimated_wait_ms: admitted_state.estimate_wait_ms(pos, budget, now_ms),
                });
            }
        }

        (admitted_state, events)
    }

    /// Pure transition: non-blockingly evaluate and acquire the single-flight idle-class lease.
    pub fn try_acquire_idle(
        &self,
        req: QueuedRequest,
        pressure_state: PressureState,
        budget: &ResourceBudget,
        idle_telemetry: &IdleTelemetrySnapshot,
        idle_req: &IdleAdmissionRequest,
    ) -> (Self, Result<GateEvent, IdleDenialReason>) {
        if let Err(denial) = evaluate_idle_admission(
            pressure_state,
            budget.admission_block_reason.as_ref(),
            self.active_holders.len(),
            self.active_idle_holder.as_ref(),
            idle_telemetry,
            idle_req,
        ) {
            return (self.clone(), Err(denial));
        }

        let mut next = self.clone();
        let visibility = classify_worker_visibility(
            req.provenance.tool.as_deref(),
            &default_opaque_worker_tools(),
        );
        let stall_state = if visibility == WorkerVisibility::OpaqueWorker {
            HolderStallState::Opaque
        } else {
            HolderStallState::Active
        };
        next.active_idle_holder = Some(Holder {
            id: req.id,
            pid: req.pid,
            command: req.command,
            acquired_at_ms: req.enqueued_at_ms,
            qos: QosTier::Background,
            role: SlotRole::Idle,
            priority_class: PriorityClass::Idle,
            task_epoch_ms: req.task_epoch_ms,
            child_pid: None,
            fifo_path: None,
            provenance: req.provenance,
            health: HolderHealth {
                wait_ms: 0,
                worker_visibility: visibility,
                stall_state,
                ..HolderHealth::default()
            },
        });
        let event = GateEvent::Grant {
            id: req.id,
            role: SlotRole::Idle,
            qos: QosTier::Background,
            active_slots: 1,
            slot_limit: 1,
            fifo_tokens: 1,
        };
        (next, Ok(event))
    }

    /// Pure transition: release a client using default priority aging policy.
    pub fn release(&self, id: u64, budget: &ResourceBudget) -> (Self, Vec<GateEvent>) {
        let now_ms = self
            .queue
            .iter()
            .map(|q| q.enqueued_at_ms)
            .max()
            .unwrap_or(0);
        self.release_with_priority(id, budget, now_ms, &PriorityPolicyConfig::default())
    }

    /// Pure transition: release a client (whether holding a heavy slot, holding the idle lease, or waiting in the queue).
    pub fn release_with_priority(
        &self,
        id: u64,
        budget: &ResourceBudget,
        now_ms: u64,
        priority: &PriorityPolicyConfig,
    ) -> (Self, Vec<GateEvent>) {
        let defaults = default_opaque_worker_tools();
        self.release_with_policy(id, budget, now_ms, priority, &defaults)
    }

    /// Pure transition: release a client using explicit priority and opaque-worker rules.
    pub fn release_with_policy(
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
            if now_ms > removed.acquired_at_ms {
                next.record_duration(now_ms.saturating_sub(removed.acquired_at_ms));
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

        if !removed_holder && !removed_idle && !removed_queued {
            return (next, Vec::new());
        }

        let (admitted_state, mut events) =
            next.drain_admissible(budget, now_ms, priority, opaque_worker_tools);

        if !admitted_state.queue.is_empty() {
            events.extend(admitted_state.queued_notifications(budget, now_ms));
        }

        (admitted_state, events)
    }

    /// Pure transition: apply an updated resource budget using default priority aging policy.
    pub fn on_budget_update(
        &self,
        prev_budget: Option<&ResourceBudget>,
        budget: &ResourceBudget,
    ) -> (Self, Vec<GateEvent>) {
        let now_ms = self
            .queue
            .iter()
            .map(|q| q.enqueued_at_ms)
            .max()
            .unwrap_or(0);
        self.on_budget_update_with_priority(
            prev_budget,
            budget,
            now_ms,
            &PriorityPolicyConfig::default(),
        )
    }

    /// Pure transition: apply an updated resource budget (telemetry tick or pressure change).
    /// Never evicts active holders; admits queued clients in priority order if slots opened.
    pub fn on_budget_update_with_priority(
        &self,
        prev_budget: Option<&ResourceBudget>,
        budget: &ResourceBudget,
        now_ms: u64,
        priority: &PriorityPolicyConfig,
    ) -> (Self, Vec<GateEvent>) {
        let defaults = default_opaque_worker_tools();
        self.on_budget_update_with_policy(prev_budget, budget, now_ms, priority, &defaults)
    }

    /// Pure transition: apply an updated resource budget using explicit priority and opaque-worker rules.
    pub fn on_budget_update_with_policy(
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
                || prev.primary_slot_limit != budget.primary_slot_limit
                || prev.backfill_slot_limit != budget.backfill_slot_limit
                || prev.admission_block_reason != budget.admission_block_reason
                || prev.backfill_block_reason != budget.backfill_block_reason
                || prev.paused_classes != budget.paused_classes
        });

        let queue_affecting_event = events
            .iter()
            .any(|e| matches!(e, GateEvent::Grant { .. } | GateEvent::Promote { .. }));

        if (queue_affecting_event || budget_changed) && !admitted_state.queue.is_empty() {
            events.extend(admitted_state.queued_notifications(budget, now_ms));
        }

        (admitted_state, events)
    }

    /// Pure transition: update live CPU/RSS health for one active holder.
    pub fn update_holder_health(
        &self,
        id: u64,
        sample: ProcessTreeMetrics,
        policy: &HealthPolicyConfig,
    ) -> Self {
        let mut next = self.clone();
        let queue_snapshot = next.queue.clone();
        if let Some(holder) = next.active_holders.iter_mut().find(|h| h.id == id) {
            let same_repo = count_same_location_waiters(holder, &queue_snapshot);
            holder.health = update_holder_health(&holder.health, sample, policy, same_repo);
        }
        next
    }

    /// Pure transition: replace active TTL-leased supervisor overrides.
    pub fn with_overrides(&self, overrides: PolicyOverrideSet) -> Self {
        let mut next = self.clone();
        next.overrides = overrides;
        next
    }

    /// Pure transition: update a queued waiter's priority class and/or backfill eligibility,
    /// immediately re-sorting the queue and retrying admission.
    #[allow(clippy::too_many_arguments)]
    pub fn reprioritize(
        &self,
        request_id: u64,
        priority_class: Option<PriorityClass>,
        allow_backfill: Option<bool>,
        budget: &ResourceBudget,
        now_ms: u64,
        priority: &PriorityPolicyConfig,
        opaque_worker_tools: &[String],
    ) -> Result<(Self, Vec<GateEvent>, QueuedRequest), String> {
        let mut next = self.clone();
        let Some(req) = next.queue.iter_mut().find(|q| q.id == request_id) else {
            return Err(format!("queued request #{request_id} not found"));
        };
        if let Some(class) = priority_class {
            req.priority_class = class;
        }
        if let Some(bf) = allow_backfill {
            req.allow_backfill = bf;
        }
        let updated = req.clone();
        let (admitted_state, mut events) =
            next.drain_admissible(budget, now_ms, priority, opaque_worker_tools);
        if !admitted_state.queue.is_empty() {
            events.extend(admitted_state.queued_notifications(budget, now_ms));
        }
        Ok((admitted_state, events, updated))
    }

    /// Pure transition: cancel a queued waiter with a reason, emitting [`GateEvent::CancelQueued`]
    /// so the client receives `ServerMessage::Denied` and exits without executing.
    pub fn cancel_queued(
        &self,
        request_id: u64,
        reason: String,
        budget: &ResourceBudget,
        now_ms: u64,
        priority: &PriorityPolicyConfig,
        opaque_worker_tools: &[String],
    ) -> Result<(Self, Vec<GateEvent>, QueuedRequest), String> {
        let mut next = self.clone();
        let Some(idx) = next.queue.iter().position(|q| q.id == request_id) else {
            return Err(format!("queued request #{request_id} not found"));
        };
        let removed = next.queue.remove(idx);
        let (admitted_state, mut events) =
            next.drain_admissible(budget, now_ms, priority, opaque_worker_tools);
        events.push(GateEvent::CancelQueued {
            id: request_id,
            reason,
        });
        if !admitted_state.queue.is_empty() {
            events.extend(admitted_state.queued_notifications(budget, now_ms));
        }
        Ok((admitted_state, events, removed))
    }

    /// Pure transition: record the spawned child PID for an active holder.
    pub fn set_holder_child_pid(&self, id: u64, child_pid: u32) -> Self {
        let mut next = self.clone();
        if let Some(holder) = next.active_holders.iter_mut().find(|h| h.id == id) {
            holder.child_pid = Some(child_pid);
        }
        next
    }

    /// Pure transition: record the per-slot FIFO path for an active holder.
    pub fn set_holder_fifo_path(&self, id: u64, fifo_path: String) -> Self {
        let mut next = self.clone();
        if let Some(holder) = next.active_holders.iter_mut().find(|h| h.id == id) {
            holder.fifo_path = Some(fifo_path);
        }
        next
    }

    fn drain_admissible(
        mut self,
        budget: &ResourceBudget,
        now_ms: u64,
        priority: &PriorityPolicyConfig,
        opaque_worker_tools: &[String],
    ) -> (Self, Vec<GateEvent>) {
        self.queue
            .sort_by_key(|req| queue_sort_key(req, now_ms, priority));
        let mut events = Vec::new();

        let mut active_primary = self
            .active_holders
            .iter()
            .filter(|h| h.role == SlotRole::Primary)
            .count();
        let mut active_backfill = self
            .active_holders
            .iter()
            .filter(|h| h.role == SlotRole::Backfill)
            .count();

        // 1. Live promotion: if a primary slot opened while a backfill job is running,
        // promote the oldest backfill holder to primary immediately.
        while active_primary < budget.primary_slot_limit {
            let Some(holder) = self
                .active_holders
                .iter_mut()
                .find(|h| h.role == SlotRole::Backfill)
            else {
                break;
            };
            holder.role = SlotRole::Primary;
            holder.qos = budget.recommended_qos;
            active_primary += 1;
            active_backfill = active_backfill.saturating_sub(1);
            events.push(GateEvent::Promote {
                id: holder.id,
                pid: holder.pid,
                child_pid: holder.child_pid,
                qos: budget.recommended_qos,
                fifo_tokens: budget.primary_fifo_tokens,
            });
        }

        // 2. Reconcile running backfill holders' live QoS when pressure escalates or relaxes.
        for holder in &mut self.active_holders {
            if holder.role == SlotRole::Backfill && holder.qos != budget.backfill_qos {
                let was_bg = holder.qos == QosTier::Background;
                let now_bg = budget.backfill_qos == QosTier::Background;
                holder.qos = budget.backfill_qos;
                if was_bg != now_bg {
                    events.push(GateEvent::SetBackgroundQos {
                        id: holder.id,
                        pid: holder.pid,
                        child_pid: holder.child_pid,
                        background: now_bg,
                    });
                }
            }
        }

        // 3. Admit non-paused queued jobs into available primary slots in strict priority order.
        while active_primary < budget.primary_slot_limit
            && self.active_holders.len() < budget.heavy_slot_limit
        {
            let Some(idx) = self
                .queue
                .iter()
                .position(|req| !budget.paused_classes.contains(&req.priority_class))
            else {
                break;
            };
            let req = self.queue.remove(idx);
            let acquired_at_ms = now_ms.max(req.enqueued_at_ms);
            let visibility =
                classify_worker_visibility(req.provenance.tool.as_deref(), opaque_worker_tools);
            let stall_state = if visibility == WorkerVisibility::OpaqueWorker {
                HolderStallState::Opaque
            } else {
                HolderStallState::Active
            };
            let holder = Holder {
                id: req.id,
                pid: req.pid,
                command: req.command,
                acquired_at_ms,
                qos: budget.recommended_qos,
                role: SlotRole::Primary,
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
            };
            self.active_holders.push(holder);
            active_primary += 1;
            events.push(GateEvent::Grant {
                id: req.id,
                role: SlotRole::Primary,
                qos: budget.recommended_qos,
                active_slots: self.active_holders.len(),
                slot_limit: budget.heavy_slot_limit,
                fifo_tokens: budget.primary_fifo_tokens,
            });
        }

        // 4. Admit eligible (`allow_backfill == true`) non-paused queued jobs into backfill slots.
        while active_backfill < budget.backfill_slot_limit
            && self.active_holders.len() < budget.heavy_slot_limit
        {
            let Some(idx) = self.queue.iter().position(|req| {
                req.allow_backfill && !budget.paused_classes.contains(&req.priority_class)
            }) else {
                break;
            };
            let req = self.queue.remove(idx);
            let acquired_at_ms = now_ms.max(req.enqueued_at_ms);
            let visibility =
                classify_worker_visibility(req.provenance.tool.as_deref(), opaque_worker_tools);
            let stall_state = if visibility == WorkerVisibility::OpaqueWorker {
                HolderStallState::Opaque
            } else {
                HolderStallState::Active
            };
            let holder = Holder {
                id: req.id,
                pid: req.pid,
                command: req.command,
                acquired_at_ms,
                qos: budget.backfill_qos,
                role: SlotRole::Backfill,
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
            };
            self.active_holders.push(holder);
            active_backfill += 1;
            events.push(GateEvent::Grant {
                id: req.id,
                role: SlotRole::Backfill,
                qos: budget.backfill_qos,
                active_slots: self.active_holders.len(),
                slot_limit: budget.heavy_slot_limit,
                fifo_tokens: budget.backfill_fifo_tokens,
            });
        }

        // 5. Stamp per-waiter QueueBlockReason and refresh same-repo contention counts.
        let active_total = self.active_holders.len();
        for req in &mut self.queue {
            let class_paused = budget.paused_classes.contains(&req.priority_class);
            req.blocked_by = Some(compute_queue_block_reason(
                req,
                budget,
                active_primary,
                active_total,
                class_paused,
            ));
        }
        let queue_snapshot = self.queue.clone();
        for holder in &mut self.active_holders {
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

    fn queued_notifications(&self, budget: &ResourceBudget, now_ms: u64) -> Vec<GateEvent> {
        let reason = format_wait_reason(
            self.active_holders.len(),
            budget.heavy_slot_limit,
            budget.admission_block_reason.as_ref(),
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

pub fn format_wait_reason(
    active_slots: usize,
    slot_limit: usize,
    block_reason: Option<&AdmissionBlockReason>,
) -> String {
    match block_reason {
        Some(reason) => format!("held: {reason}"),
        None => format!("slots full ({active_slots}/{slot_limit})"),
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
mod tests {
    use super::super::budget::compute_budget;
    use super::super::pressure::{ControllerState, step};
    use super::super::test_helpers::*;
    use super::super::types::{
        BackfillBlockReason, HysteresisDurations, PolicyConfig, ThermalState,
    };
    use super::*;
    use crate::idle::{HumanIdleReading, PowerSource};

    #[test]
    fn fifo_ordering_and_no_starvation_under_pressure() {
        let topo = sample_topology();
        let mut cfg = PolicyConfig::default();
        cfg.sampling.warmup_ms = 0;
        cfg.backfill.cpu_dwell_ms = 0;
        cfg.hysteresis.escalate_after = HysteresisDurations {
            elevated_ms: 0,
            pressured_ms: 0,
            critical_ms: 0,
        };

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
            allow_backfill: true,
            ..QueuedRequest::default()
        };

        let (state, ev1) = state.enqueue(req(1), &nom_budget);
        assert!(matches!(ev1.as_slice(), [GateEvent::Grant { id: 1, .. }]));
        let (state, ev2) = state.enqueue(req(2), &nom_budget);
        assert!(matches!(ev2.as_slice(), [GateEvent::Grant { id: 2, .. }]));
        let (state, ev3) = state.enqueue(req(3), &nom_budget);
        assert!(matches!(
            ev3.as_slice(),
            [GateEvent::NotifyQueued {
                id: 3,
                position: 1,
                ..
            }]
        ));
        let (state, ev4) = state.enqueue(req(4), &nom_budget);
        assert!(matches!(
            ev4.as_slice(),
            [GateEvent::NotifyQueued {
                id: 4,
                position: 2,
                ..
            }]
        ));

        let (state, ev_press) = state.on_budget_update(Some(&nom_budget), &press_budget);
        assert_eq!(state.active_holders.len(), 2);
        assert_eq!(
            ev_press
                .iter()
                .filter(|e| matches!(e, GateEvent::NotifyQueued { .. }))
                .count(),
            2
        );
        assert!(ev_press.iter().any(|e| matches!(
            e,
            GateEvent::SetBackgroundQos {
                id: 2,
                background: true,
                ..
            }
        )));

        let (state, ev_rel1) = state.release(1, &press_budget);
        assert_eq!(state.active_holders.len(), 1);
        assert_eq!(state.active_holders[0].id, 2);
        assert!(!ev_rel1.iter().any(|e| matches!(e, GateEvent::Grant { .. })));

        let (state, ev_clear) = state.on_budget_update(Some(&press_budget), &nom_budget);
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

        let (state, _) = state.release(4, &nom_budget);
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
    fn gate_state_single_flight_idle_acquire_and_release() {
        let budget = ResourceBudget {
            heavy_slot_limit: 2,
            primary_slot_limit: 1,
            backfill_slot_limit: 1,
            jobserver_token_target: 6,
            primary_fifo_tokens: 5,
            backfill_fifo_tokens: 3,
            recommended_qos: QosTier::Default,
            backfill_qos: QosTier::Default,
            admission_block_reason: None,
            backfill_block_reason: None,
            paused_classes: std::collections::BTreeSet::new(),
        };
        let idle_snap = IdleTelemetrySnapshot {
            human_idle: HumanIdleReading::Idle {
                duration_ms: 900_000,
            },
            power_source: PowerSource::Ac,
        };
        let idle_req = IdleAdmissionRequest {
            min_human_idle_ms: 600_000,
            require_ac: true,
            headless_is_idle: true,
        };

        let state = GateState::new();
        let req1 = QueuedRequest {
            id: 10,
            pid: 1001,
            command: "idle-1".to_string(),
            enqueued_at_ms: 5000,
            priority_class: PriorityClass::Idle,
            task_epoch_ms: 5000,
            allow_backfill: false,
            ..QueuedRequest::default()
        };
        let (state, res1) =
            state.try_acquire_idle(req1, PressureState::Normal, &budget, &idle_snap, &idle_req);
        assert!(matches!(
            res1,
            Ok(GateEvent::Grant {
                id: 10,
                role: SlotRole::Idle,
                qos: QosTier::Background,
                active_slots: 1,
                slot_limit: 1,
                fifo_tokens: 1,
            })
        ));
        assert!(state.active_idle_holder.is_some());
        assert_eq!(state.active_holders.len(), 0);

        // Second idle request denied while first holds the single-flight lock.
        let req2 = QueuedRequest {
            id: 11,
            pid: 1002,
            command: "idle-2".to_string(),
            enqueued_at_ms: 5001,
            priority_class: PriorityClass::Idle,
            task_epoch_ms: 5001,
            allow_backfill: false,
            ..QueuedRequest::default()
        };
        let (state, res2) = state.try_acquire_idle(
            req2.clone(),
            PressureState::Normal,
            &budget,
            &idle_snap,
            &idle_req,
        );
        assert!(matches!(
            res2,
            Err(IdleDenialReason::IdleLeaseActive {
                holder_pid: 1001,
                ..
            })
        ));

        // Release first idle lease -> second can now acquire.
        let (state, _) = state.release(10, &budget);
        assert!(state.active_idle_holder.is_none());
        let (state, res2_retry) =
            state.try_acquire_idle(req2, PressureState::Normal, &budget, &idle_snap, &idle_req);
        assert!(matches!(res2_retry, Ok(GateEvent::Grant { id: 11, .. })));
        assert_eq!(state.active_idle_holder.as_ref().unwrap().id, 11);
    }

    #[test]
    fn priority_queue_orders_by_class_then_task_epoch_then_enqueue_then_id() {
        let budget_one = ResourceBudget {
            heavy_slot_limit: 1,
            primary_slot_limit: 1,
            backfill_slot_limit: 0,
            jobserver_token_target: 6,
            primary_fifo_tokens: 5,
            backfill_fifo_tokens: 1,
            recommended_qos: QosTier::Default,
            backfill_qos: QosTier::Default,
            admission_block_reason: None,
            backfill_block_reason: None,
            paused_classes: std::collections::BTreeSet::new(),
        };
        let policy = PriorityPolicyConfig {
            aging_enabled: false,
            aging_interval_ms: 0,
            max_aging_promotions: 0,
        };

        let make_req = |id: u64, class: PriorityClass, epoch: u64, enq: u64| QueuedRequest {
            id,
            pid: 2000 + id as u32,
            command: format!("job-{id}"),
            enqueued_at_ms: enq,
            priority_class: class,
            task_epoch_ms: epoch,
            allow_backfill: true,
            ..QueuedRequest::default()
        };

        // Occupy the single slot with id 1.
        let state = GateState::new();
        let (state, _) = state.enqueue_with_priority(
            make_req(1, PriorityClass::Normal, 1000, 1000),
            &budget_one,
            1000,
            &policy,
        );

        // Enqueue mixed classes and epochs in reverse order.
        let (state, _) = state.enqueue_with_priority(
            make_req(2, PriorityClass::Idle, 500, 1010),
            &budget_one,
            1010,
            &policy,
        );
        let (state, _) = state.enqueue_with_priority(
            make_req(3, PriorityClass::Batch, 600, 1020),
            &budget_one,
            1020,
            &policy,
        );
        // Newer task epoch enqueued earlier than older task epoch in Normal class.
        let (state, _) = state.enqueue_with_priority(
            make_req(4, PriorityClass::Normal, 900, 1030),
            &budget_one,
            1030,
            &policy,
        );
        let (state, _) = state.enqueue_with_priority(
            make_req(5, PriorityClass::Normal, 700, 1040),
            &budget_one,
            1040,
            &policy,
        );
        // Same class + same epoch: earlier enqueued_at_ms wins; same enqueued_at_ms: lower id wins.
        let (state, _) = state.enqueue_with_priority(
            make_req(7, PriorityClass::Normal, 700, 1050),
            &budget_one,
            1050,
            &policy,
        );
        let (state, _) = state.enqueue_with_priority(
            make_req(6, PriorityClass::Normal, 700, 1050),
            &budget_one,
            1050,
            &policy,
        );
        let (state, _) = state.enqueue_with_priority(
            make_req(8, PriorityClass::Interactive, 2000, 1060),
            &budget_one,
            1060,
            &policy,
        );

        // Release slots one by one and record grant order.
        let mut cur_state = state;
        let mut granted_order = Vec::new();
        let mut active_id = 1;
        for step_idx in 0..7 {
            let (next_state, events) =
                cur_state.release_with_priority(active_id, &budget_one, 2000 + step_idx, &policy);
            let granted = events.iter().find_map(|e| match e {
                GateEvent::Grant { id, .. } => Some(*id),
                _ => None,
            });
            let next_id = granted.expect("expected next queued job to be granted");
            granted_order.push(next_id);
            active_id = next_id;
            cur_state = next_state;
        }

        // Expected order:
        // 8 (Interactive),
        // 5 (Normal, epoch 700, enq 1040),
        // 6 (Normal, epoch 700, enq 1050, id 6),
        // 7 (Normal, epoch 700, enq 1050, id 7),
        // 4 (Normal, epoch 900),
        // 3 (Batch),
        // 2 (Idle).
        assert_eq!(granted_order, vec![8, 5, 6, 7, 4, 3, 2]);
    }

    #[test]
    fn anti_starvation_aging_promotes_waiting_batch_above_newer_normal() {
        let budget_one = ResourceBudget {
            heavy_slot_limit: 1,
            primary_slot_limit: 1,
            backfill_slot_limit: 0,
            jobserver_token_target: 6,
            primary_fifo_tokens: 5,
            backfill_fifo_tokens: 1,
            recommended_qos: QosTier::Default,
            backfill_qos: QosTier::Default,
            admission_block_reason: None,
            backfill_block_reason: None,
            paused_classes: std::collections::BTreeSet::new(),
        };
        let policy = PriorityPolicyConfig {
            aging_enabled: true,
            aging_interval_ms: 60_000,
            max_aging_promotions: 2,
        };

        let state = GateState::new();
        let (state, _) = state.enqueue_with_priority(
            QueuedRequest {
                id: 1,
                pid: 1001,
                command: "holder".to_string(),
                enqueued_at_ms: 1_000,
                priority_class: PriorityClass::Normal,
                task_epoch_ms: 1_000,
                allow_backfill: true,
                ..QueuedRequest::default()
            },
            &budget_one,
            1_000,
            &policy,
        );
        // Batch job queued at t=1_000 with old epoch 1_000.
        let (state, _) = state.enqueue_with_priority(
            QueuedRequest {
                id: 2,
                pid: 1002,
                command: "old-batch".to_string(),
                enqueued_at_ms: 1_000,
                priority_class: PriorityClass::Batch,
                task_epoch_ms: 1_000,
                allow_backfill: true,
                ..QueuedRequest::default()
            },
            &budget_one,
            1_000,
            &policy,
        );
        // Fresh Normal job queued at t=61_000 (after one aging interval).
        let (state, _) = state.enqueue_with_priority(
            QueuedRequest {
                id: 3,
                pid: 1003,
                command: "new-normal".to_string(),
                enqueued_at_ms: 61_000,
                priority_class: PriorityClass::Normal,
                task_epoch_ms: 61_000,
                allow_backfill: true,
                ..QueuedRequest::default()
            },
            &budget_one,
            61_000,
            &policy,
        );

        // At t=61_000, old-batch has waited 60_000ms -> 1 promotion -> effective rank 1 (Normal),
        // and task_epoch_ms 1_000 < 61_000, so it dequeues before new-normal.
        let (state, events) = state.release_with_priority(1, &budget_one, 61_000, &policy);
        assert!(
            events
                .iter()
                .any(|e| matches!(e, GateEvent::Grant { id: 2, .. }))
        );
        assert_eq!(state.active_holders[0].id, 2);
        assert_eq!(state.queue[0].id, 3);
    }

    #[test]
    fn backfill_hysteresis_requires_low_cpu_dwell_and_memory_headroom() {
        let topo = sample_topology(); // 8P + 4E = 12 cores
        let mut cfg = PolicyConfig::default();
        cfg.sampling.warmup_ms = 0;
        cfg.backfill.max_cpu_utilization = 0.70;
        cfg.backfill.cpu_dwell_ms = 4_000;
        cfg.backfill.min_available_memory_pct = 25.0;
        cfg.backfill.min_swap_headroom_gib = 24.0;

        // Start with high CPU (85%) -> backfill closed.
        let mut snap = nominal_telemetry(1_000);
        snap.cpu_utilization = Some(0.85);
        let ctrl = ControllerState::new(&snap, &topo, &cfg);
        assert!(matches!(
            ctrl.backfill_eligible(&cfg),
            Err(BackfillBlockReason::HighCpuUtilization { .. })
        ));
        let b = compute_budget(&topo, &ctrl, &cfg, &PolicyOverrideSet::default(), 0, None);
        assert_eq!(b.primary_slot_limit, 1);
        assert_eq!(b.backfill_slot_limit, 0);

        // CPU drops to 40% at t=2_000 -> dwell starts, still pending at t=4_000 (2s < 4s).
        snap.timestamp_ms = 2_000;
        snap.cpu_utilization = Some(0.40);
        let ctrl = step(&ctrl, &snap, &topo, &cfg);
        snap.timestamp_ms = 4_000;
        let ctrl = step(&ctrl, &snap, &topo, &cfg);
        assert!(matches!(
            ctrl.backfill_eligible(&cfg),
            Err(BackfillBlockReason::CpuDwellPending {
                elapsed_ms: 2_000,
                required_ms: 4_000
            })
        ));

        // Brief spike to 80% at t=5_000 resets dwell timer!
        snap.timestamp_ms = 5_000;
        snap.cpu_utilization = Some(0.80);
        let ctrl = step(&ctrl, &snap, &topo, &cfg);
        assert!(ctrl.cpu_low_since_ms.is_none());

        // Drop back to 40% at t=6_000; by t=10_000 (4s dwell) backfill opens!
        snap.timestamp_ms = 6_000;
        snap.cpu_utilization = Some(0.40);
        let ctrl = step(&ctrl, &snap, &topo, &cfg);
        snap.timestamp_ms = 10_000;
        let ctrl = step(&ctrl, &snap, &topo, &cfg);
        assert_eq!(ctrl.backfill_eligible(&cfg), Ok(()));
        let b = compute_budget(&topo, &ctrl, &cfg, &PolicyOverrideSet::default(), 0, None);
        assert_eq!(b.primary_slot_limit, 1);
        assert_eq!(b.backfill_slot_limit, 1);
        assert_eq!(b.primary_fifo_tokens, 9); // 12 - 2 - 1 = 9
        assert_eq!(b.backfill_fifo_tokens, 5); // target(10) / 2 = 5 for Default backfill QoS
        assert_eq!(b.backfill_qos, QosTier::Default);

        // Opting into Background backfill QoS restricts backfill to E-cores (4 - 1 = 3 tokens).
        let mut bg_cfg = cfg.clone();
        bg_cfg.backfill.qos = QosTier::Background;
        let b_bg = compute_budget(
            &topo,
            &ctrl,
            &bg_cfg,
            &PolicyOverrideSet::default(),
            0,
            None,
        );
        assert_eq!(b_bg.backfill_qos, QosTier::Background);
        assert_eq!(b_bg.backfill_fifo_tokens, 3);

        // Low available memory blocks backfill even with low CPU.
        snap.timestamp_ms = 11_000;
        snap.memorystatus_level = Some(20);
        let ctrl_low_mem = step(&ctrl, &snap, &topo, &cfg);
        assert!(matches!(
            ctrl_low_mem.backfill_eligible(&cfg),
            Err(BackfillBlockReason::LowAvailableMemory { .. })
        ));
        let b_low = compute_budget(
            &topo,
            &ctrl_low_mem,
            &cfg,
            &PolicyOverrideSet::default(),
            0,
            None,
        );
        assert_eq!(b_low.backfill_slot_limit, 0);
    }

    #[test]
    fn allow_backfill_false_blocks_backfill_and_promotion_resizes_fifo() {
        let topo = sample_topology();
        let mut cfg = PolicyConfig::default();
        cfg.sampling.warmup_ms = 0;
        cfg.backfill.cpu_dwell_ms = 0;
        cfg.hysteresis.escalate_after = HysteresisDurations {
            elevated_ms: 0,
            pressured_ms: 0,
            critical_ms: 0,
        };

        let mut snap = nominal_telemetry(1_000);
        snap.cpu_utilization = Some(0.30);
        let ctrl = ControllerState::new(&snap, &topo, &cfg);
        let budget = compute_budget(&topo, &ctrl, &cfg, &PolicyOverrideSet::default(), 0, None);
        assert_eq!(budget.primary_slot_limit, 1);
        assert_eq!(budget.backfill_slot_limit, 1);
        assert_eq!(budget.primary_fifo_tokens, 9);
        assert_eq!(budget.backfill_fifo_tokens, 5);
        assert_eq!(budget.backfill_qos, QosTier::Default);

        let make_req = |id: u64, cmd: &str, allow_backfill: bool| QueuedRequest {
            id,
            pid: 3000 + id as u32,
            command: cmd.to_string(),
            enqueued_at_ms: 1_000 + id,
            priority_class: PriorityClass::Normal,
            task_epoch_ms: 1_000 + id,
            allow_backfill,
            ..QueuedRequest::default()
        };

        // Job 1 takes primary slot.
        let state = GateState::new();
        let (state, ev1) = state.enqueue(make_req(1, "cargo build", true), &budget);
        assert!(matches!(
            ev1.as_slice(),
            [GateEvent::Grant {
                id: 1,
                role: SlotRole::Primary,
                qos: QosTier::Default,
                fifo_tokens: 9,
                ..
            }]
        ));

        // Job 2 (`nix build`, allow_backfill = false) MUST NOT backfill; stays queued!
        let (state, ev2) = state.enqueue(make_req(2, "nix build", false), &budget);
        assert!(matches!(
            ev2.as_slice(),
            [GateEvent::NotifyQueued {
                id: 2,
                position: 1,
                ..
            }]
        ));
        assert_eq!(state.active_holders.len(), 1);

        // Job 3 (`cargo test`, allow_backfill = true) backfills with Default QoS under Normal pressure!
        let (state, ev3) = state.enqueue(make_req(3, "cargo test", true), &budget);
        assert!(matches!(
            ev3.as_slice(),
            [GateEvent::Grant {
                id: 3,
                role: SlotRole::Backfill,
                qos: QosTier::Default,
                fifo_tokens: 5,
                ..
            }]
        ));
        let state = state.set_holder_child_pid(3, 9999);

        // Pressure escalation to Pressured live-throttles running backfill to Background QoS!
        let mut serious = snap;
        serious.timestamp_ms = 1_500;
        serious.thermal_state = ThermalState::Serious;
        let ctrl_press = step(&ctrl, &serious, &topo, &cfg);
        let budget_press = compute_budget(
            &topo,
            &ctrl_press,
            &cfg,
            &PolicyOverrideSet::default(),
            2,
            None,
        );
        assert_eq!(budget_press.backfill_qos, QosTier::Background);
        let (state, ev_throttled) = state.on_budget_update(Some(&budget), &budget_press);
        assert!(ev_throttled.iter().any(|e| matches!(
            e,
            GateEvent::SetBackgroundQos {
                id: 3,
                pid: 3003,
                child_pid: Some(9999),
                background: true,
            }
        )));

        // Relaxing back to Normal clears Background QoS on the running backfill job live!
        let (state, ev_relaxed) = state.on_budget_update(Some(&budget_press), &budget);
        assert!(ev_relaxed.iter().any(|e| matches!(
            e,
            GateEvent::SetBackgroundQos {
                id: 3,
                pid: 3003,
                child_pid: Some(9999),
                background: false,
            }
        )));

        // When primary (job 1) exits, running backfill (job 3) promotes live to Primary!
        let (state, ev_rel) = state.release(1, &budget);
        assert!(ev_rel.iter().any(|e| matches!(
            e,
            GateEvent::Promote {
                id: 3,
                pid: 3003,
                child_pid: Some(9999),
                qos: QosTier::Default,
                fifo_tokens: 9,
            }
        )));
        assert_eq!(state.active_holders.len(), 1);
        assert_eq!(state.active_holders[0].id, 3);
        assert_eq!(state.active_holders[0].role, SlotRole::Primary);
        // Job 2 (`nix build`, allow_backfill = false) remains queued until primary exits.
        assert_eq!(state.queue.len(), 1);
        assert_eq!(state.queue[0].id, 2);

        // Pressure escalation shrinks backfill_fifo_tokens to 1 immediately!
        snap.timestamp_ms = 2_000;
        snap.thermal_state = ThermalState::Fair; // Elevated
        let ctrl_elev = step(&ctrl, &snap, &topo, &cfg);
        let budget_elev = compute_budget(
            &topo,
            &ctrl_elev,
            &cfg,
            &PolicyOverrideSet::default(),
            1,
            None,
        );
        assert_eq!(budget_elev.backfill_slot_limit, 0);
        assert_eq!(budget_elev.backfill_fifo_tokens, 1);
    }

    #[test]
    fn aging_never_promotes_batch_or_normal_above_interactive() {
        let budget_one = ResourceBudget {
            heavy_slot_limit: 1,
            primary_slot_limit: 1,
            backfill_slot_limit: 0,
            jobserver_token_target: 6,
            primary_fifo_tokens: 5,
            backfill_fifo_tokens: 1,
            recommended_qos: QosTier::Default,
            backfill_qos: QosTier::Default,
            admission_block_reason: None,
            backfill_block_reason: None,
            paused_classes: std::collections::BTreeSet::new(),
        };
        let policy = PriorityPolicyConfig {
            aging_enabled: true,
            aging_interval_ms: 60_000,
            max_aging_promotions: 3,
        };

        let mut state = GateState::new();
        let (next, _) = state.enqueue_with_priority(
            QueuedRequest {
                id: 1,
                pid: 1001,
                command: "wedged-primary".to_string(),
                enqueued_at_ms: 1_000,
                priority_class: PriorityClass::Normal,
                task_epoch_ms: 1_000,
                allow_backfill: false,
                ..QueuedRequest::default()
            },
            &budget_one,
            1_000,
            &policy,
        );
        state = next;

        // 55 bulk `.direnv` jobs queued at t=2_000.
        for i in 0..55u64 {
            let (next, _) = state.enqueue_with_priority(
                QueuedRequest {
                    id: 10 + i,
                    pid: 2000 + i as u32,
                    command: format!("nix build --out-link /repo-{i}/.direnv/profile"),
                    enqueued_at_ms: 2_000 + i,
                    priority_class: PriorityClass::Batch,
                    task_epoch_ms: 2_000 + i,
                    allow_backfill: false,
                    ..QueuedRequest::default()
                },
                &budget_one,
                2_000 + i,
                &policy,
            );
            state = next;
        }

        // Two hours later, an interactive PR check arrives.
        let two_hours_later = 2 * 3_600 * 1_000;
        let (state, events) = state.enqueue_with_priority(
            QueuedRequest {
                id: 999,
                pid: 9999,
                command: "nix flake check".to_string(),
                enqueued_at_ms: two_hours_later,
                priority_class: PriorityClass::Interactive,
                task_epoch_ms: two_hours_later,
                allow_backfill: false,
                ..QueuedRequest::default()
            },
            &budget_one,
            two_hours_later,
            &policy,
        );

        // Interactive job jumps straight to position 1 ahead of all 55 aged bulk jobs,
        // and the NotifyQueued event exposes the wedged primary holder and elapsed runtime.
        assert_eq!(state.queue[0].id, 999);
        assert!(events.iter().any(|e| matches!(
            e,
            GateEvent::NotifyQueued {
                id: 999,
                position: 1,
                queue_len: 56,
                priority_class: PriorityClass::Interactive,
                holders,
                ..
            } if holders.len() == 1
                && holders[0].command == "wedged-primary"
                && holders[0].elapsed_ms == two_hours_later - 1_000
        )));

        // Releasing the wedged primary immediately grants the interactive PR check.
        let (state, rel_events) =
            state.release_with_priority(1, &budget_one, two_hours_later + 1_000, &policy);
        assert!(rel_events.iter().any(|e| matches!(
            e,
            GateEvent::Grant {
                id: 999,
                role: SlotRole::Primary,
                ..
            }
        )));
        assert_eq!(state.active_holders[0].id, 999);
    }

    #[test]
    fn median_eta_tracks_recent_completions_and_resists_outliers() {
        let budget_one = ResourceBudget {
            heavy_slot_limit: 1,
            primary_slot_limit: 1,
            backfill_slot_limit: 0,
            jobserver_token_target: 6,
            primary_fifo_tokens: 5,
            backfill_fifo_tokens: 1,
            recommended_qos: QosTier::Default,
            backfill_qos: QosTier::Default,
            admission_block_reason: None,
            backfill_block_reason: None,
            paused_classes: std::collections::BTreeSet::new(),
        };
        let policy = PriorityPolicyConfig::default();
        let mut state = GateState::new();

        // Complete 3 jobs: 30s, 30s, and a 2h outlier -> median stays 30s!
        for (id, start, dur) in [
            (1u64, 1_000u64, 30_000u64),
            (2, 40_000, 30_000),
            (3, 80_000, 7_200_000),
        ] {
            let (s, _) = state.enqueue_with_priority(
                QueuedRequest {
                    id,
                    pid: id as u32,
                    command: format!("done-{id}"),
                    enqueued_at_ms: start,
                    priority_class: PriorityClass::Normal,
                    task_epoch_ms: start,
                    allow_backfill: false,
                    ..QueuedRequest::default()
                },
                &budget_one,
                start,
                &policy,
            );
            let (s, _) = s.release_with_priority(id, &budget_one, start + dur, &policy);
            state = s;
        }
        assert_eq!(state.median_slot_duration_ms(), Some(30_000));

        // Holder starts at t=8_000_000; 10s later, waiter 1 and waiter 2 arrive.
        let base = 8_000_000;
        let (state, _) = state.enqueue_with_priority(
            QueuedRequest {
                id: 10,
                pid: 10,
                command: "active-job".to_string(),
                enqueued_at_ms: base,
                priority_class: PriorityClass::Normal,
                task_epoch_ms: base,
                allow_backfill: false,
                ..QueuedRequest::default()
            },
            &budget_one,
            base,
            &policy,
        );
        let (state, ev1) = state.enqueue_with_priority(
            QueuedRequest {
                id: 11,
                pid: 11,
                command: "waiter-1".to_string(),
                enqueued_at_ms: base + 10_000,
                priority_class: PriorityClass::Normal,
                task_epoch_ms: base + 10_000,
                allow_backfill: false,
                ..QueuedRequest::default()
            },
            &budget_one,
            base + 10_000,
            &policy,
        );
        // Active holder has 20s remaining out of 30s median -> waiter 1 ETA = 20s.
        assert!(ev1.iter().any(|e| matches!(
            e,
            GateEvent::NotifyQueued {
                id: 11,
                estimated_wait_ms: Some(20_000),
                ..
            }
        )));

        let (_state, ev2) = state.enqueue_with_priority(
            QueuedRequest {
                id: 12,
                pid: 12,
                command: "waiter-2".to_string(),
                enqueued_at_ms: base + 10_000,
                priority_class: PriorityClass::Normal,
                task_epoch_ms: base + 10_000,
                allow_backfill: false,
                ..QueuedRequest::default()
            },
            &budget_one,
            base + 10_000,
            &policy,
        );
        // Waiter 2 waits for active holder (20s) + waiter 1 (30s) = 50s.
        assert!(ev2.iter().any(|e| matches!(
            e,
            GateEvent::NotifyQueued {
                id: 12,
                estimated_wait_ms: Some(50_000),
                ..
            }
        )));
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
    fn legacy_wire_json_without_provenance_or_health_deserializes() {
        let legacy_holder = r#"{
            "id": 7,
            "pid": 1234,
            "command": "cargo test",
            "acquired_at_ms": 5000,
            "qos": "default"
        }"#;
        let holder: Holder = serde_json::from_str(legacy_holder).unwrap();
        assert_eq!(holder.id, 7);
        assert!(holder.provenance.is_empty());
        assert_eq!(holder.health.wait_ms, 0);
        assert_eq!(
            holder.health.worker_visibility,
            WorkerVisibility::LocalSubtree
        );
        assert_eq!(holder.health.stall_state, HolderStallState::Active);

        let legacy_queued = r#"{
            "id": 8,
            "pid": 2345,
            "command": "nix build",
            "enqueued_at_ms": 6000
        }"#;
        let req: QueuedRequest = serde_json::from_str(legacy_queued).unwrap();
        assert_eq!(req.id, 8);
        assert!(req.allow_backfill);
        assert!(req.provenance.is_empty());
        assert_eq!(req.blocked_by, None);
    }

    #[test]
    fn queue_block_reason_reports_primary_full_backfill_disallowed() {
        let budget = ResourceBudget {
            heavy_slot_limit: 2,
            primary_slot_limit: 1,
            backfill_slot_limit: 1,
            jobserver_token_target: 8,
            primary_fifo_tokens: 6,
            backfill_fifo_tokens: 1,
            recommended_qos: QosTier::Default,
            backfill_qos: QosTier::Background,
            admission_block_reason: None,
            backfill_block_reason: None,
            paused_classes: std::collections::BTreeSet::new(),
        };
        let state = GateState::new();
        let (state, _) = state.enqueue(
            QueuedRequest {
                id: 1,
                pid: 100,
                command: "cargo build".to_string(),
                enqueued_at_ms: 1_000,
                ..QueuedRequest::default()
            },
            &budget,
        );
        // Primary is occupied (1/1), backfill slot is open (0/1), but waiter disallows backfill.
        let (state, events) = state.enqueue(
            QueuedRequest {
                id: 2,
                pid: 101,
                command: "nix flake check".to_string(),
                enqueued_at_ms: 2_000,
                allow_backfill: false,
                ..QueuedRequest::default()
            },
            &budget,
        );
        assert_eq!(state.queue.len(), 1);
        assert_eq!(
            state.queue[0].blocked_by,
            Some(QueueBlockReason::PrimaryFullBackfillDisallowed)
        );
        assert!(events.iter().any(|e| matches!(
            e,
            GateEvent::NotifyQueued {
                id: 2,
                blocked_by: QueueBlockReason::PrimaryFullBackfillDisallowed,
                ..
            }
        )));
    }

    #[test]
    fn update_holder_health_tracks_cpu_peak_rss_wrap_and_same_repo_stall() {
        let policy = HealthPolicyConfig {
            sample_interval_ms: 1_000,
            stall_cpu_threshold_pct: 2.0,
            stall_after_ms: 10_000,
            ..HealthPolicyConfig::default()
        };
        let mut h = HolderHealth {
            wait_ms: 1_500,
            worker_visibility: WorkerVisibility::LocalSubtree,
            ..HolderHealth::default()
        };

        // Initial baseline sample records RSS and baseline CPU counter.
        h = update_holder_health(
            &h,
            ProcessTreeMetrics {
                sample_ts_ms: 10_000,
                total_cpu_ns: 1_000_000_000,
                rss_bytes: 200 * 1024 * 1024,
                process_count: 2,
            },
            &policy,
            0,
        );
        assert_eq!(h.cpu_pct, None);
        assert_eq!(h.peak_rss_bytes, Some(200 * 1024 * 1024));
        assert_eq!(h.stall_state, HolderStallState::Active);

        // Active 50% CPU over 2s (1s CPU time / 2s wall time) with higher RSS.
        h = update_holder_health(
            &h,
            ProcessTreeMetrics {
                sample_ts_ms: 12_000,
                total_cpu_ns: 2_000_000_000,
                rss_bytes: 350 * 1024 * 1024,
                process_count: 4,
            },
            &policy,
            1,
        );
        assert!((h.cpu_pct.unwrap() - 50.0).abs() < 1e-6);
        assert_eq!(h.peak_rss_bytes, Some(350 * 1024 * 1024));
        assert_eq!(h.cpu_idle_since_ms, None);
        assert_eq!(h.stall_state, HolderStallState::Active);

        // Counter regression (e.g. compiler child exited): peak RSS stays monotonic, never flagged idle.
        h = update_holder_health(
            &h,
            ProcessTreeMetrics {
                sample_ts_ms: 14_000,
                total_cpu_ns: 500_000_000,
                rss_bytes: 120 * 1024 * 1024,
                process_count: 1,
            },
            &policy,
            1,
        );
        assert_eq!(h.cpu_pct, None);
        assert_eq!(h.rss_bytes, Some(120 * 1024 * 1024));
        assert_eq!(h.peak_rss_bytes, Some(350 * 1024 * 1024));
        assert_eq!(h.cpu_idle_since_ms, None);
        assert_eq!(h.stall_state, HolderStallState::Active);

        // Idle sample (0% CPU): enters IdleLocal and stamps cpu_idle_since_ms.
        h = update_holder_health(
            &h,
            ProcessTreeMetrics {
                sample_ts_ms: 20_000,
                total_cpu_ns: 500_000_000,
                rss_bytes: 120 * 1024 * 1024,
                process_count: 1,
            },
            &policy,
            2,
        );
        assert!((h.cpu_pct.unwrap() - 0.0).abs() < 1e-6);
        assert_eq!(h.cpu_idle_since_ms, Some(20_000));
        assert_eq!(
            h.stall_state,
            HolderStallState::IdleLocal { idle_for_ms: 0 }
        );

        // Still 0% CPU 10s later with 2 same-repo waiters -> Stalled!
        h = update_holder_health(
            &h,
            ProcessTreeMetrics {
                sample_ts_ms: 30_000,
                total_cpu_ns: 500_000_000,
                rss_bytes: 120 * 1024 * 1024,
                process_count: 1,
            },
            &policy,
            2,
        );
        assert_eq!(
            h.stall_state,
            HolderStallState::Stalled {
                idle_for_ms: 10_000,
                same_repo_waiters: 2,
            }
        );
    }

    #[test]
    fn opaque_worker_never_transitions_to_stalled_at_zero_cpu() {
        let policy = HealthPolicyConfig {
            sample_interval_ms: 1_000,
            stall_cpu_threshold_pct: 2.0,
            stall_after_ms: 1_000,
            ..HealthPolicyConfig::default()
        };
        let budget = ResourceBudget {
            heavy_slot_limit: 1,
            primary_slot_limit: 1,
            backfill_slot_limit: 0,
            jobserver_token_target: 4,
            primary_fifo_tokens: 4,
            backfill_fifo_tokens: 1,
            recommended_qos: QosTier::Default,
            backfill_qos: QosTier::Background,
            admission_block_reason: None,
            backfill_block_reason: None,
            paused_classes: std::collections::BTreeSet::new(),
        };
        let state = GateState::new();
        let (state, _) = state.enqueue(
            QueuedRequest {
                id: 1,
                pid: 500,
                command: "nix flake check".to_string(),
                enqueued_at_ms: 1_000,
                provenance: JobProvenance {
                    repo_root: Some("/work/floodgate".to_string()),
                    tool: Some("nix".to_string()),
                    subcommand: Some("flake check".to_string()),
                    ..JobProvenance::default()
                },
                ..QueuedRequest::default()
            },
            &budget,
        );
        assert_eq!(
            state.active_holders[0].health.worker_visibility,
            WorkerVisibility::OpaqueWorker
        );
        assert_eq!(
            state.active_holders[0].health.stall_state,
            HolderStallState::Opaque
        );

        let state = state.update_holder_health(
            1,
            ProcessTreeMetrics {
                sample_ts_ms: 5_000,
                total_cpu_ns: 10_000,
                rss_bytes: 50 * 1024 * 1024,
                process_count: 1,
            },
            &policy,
        );
        let state = state.update_holder_health(
            1,
            ProcessTreeMetrics {
                sample_ts_ms: 60_000,
                total_cpu_ns: 10_000,
                rss_bytes: 50 * 1024 * 1024,
                process_count: 1,
            },
            &policy,
        );
        assert_eq!(state.active_holders[0].health.cpu_idle_since_ms, None);
        assert_eq!(
            state.active_holders[0].health.stall_state,
            HolderStallState::Opaque
        );
    }

    #[test]
    fn paused_batch_class_stamps_class_paused_while_admitting_interactive_and_normal() {
        let mut paused = std::collections::BTreeSet::new();
        paused.insert(PriorityClass::Batch);
        let budget = ResourceBudget {
            heavy_slot_limit: 2,
            primary_slot_limit: 2,
            backfill_slot_limit: 0,
            jobserver_token_target: 8,
            primary_fifo_tokens: 7,
            backfill_fifo_tokens: 1,
            recommended_qos: QosTier::Default,
            backfill_qos: QosTier::Default,
            admission_block_reason: None,
            backfill_block_reason: None,
            paused_classes: paused,
        };

        let (state, batch_evs) = GateState::new().enqueue(
            QueuedRequest {
                id: 1,
                pid: 100,
                command: "nix build .#direnv".to_string(),
                enqueued_at_ms: 1_000,
                priority_class: PriorityClass::Batch,
                ..QueuedRequest::default()
            },
            &budget,
        );
        assert_eq!(state.active_holders.len(), 0);
        assert_eq!(state.queue.len(), 1);
        assert_eq!(
            state.queue[0].blocked_by,
            Some(QueueBlockReason::ClassPaused)
        );
        assert!(matches!(
            batch_evs.as_slice(),
            [GateEvent::NotifyQueued {
                blocked_by: QueueBlockReason::ClassPaused,
                ..
            }]
        ));

        let (state, norm_evs) = state.enqueue(
            QueuedRequest {
                id: 2,
                pid: 101,
                command: "cargo test".to_string(),
                enqueued_at_ms: 1_100,
                priority_class: PriorityClass::Normal,
                ..QueuedRequest::default()
            },
            &budget,
        );
        assert_eq!(state.active_holders.len(), 1);
        assert!(matches!(norm_evs[0], GateEvent::Grant { id: 2, .. }));

        let (state, int_evs) = state.enqueue(
            QueuedRequest {
                id: 3,
                pid: 102,
                command: "cargo check".to_string(),
                enqueued_at_ms: 1_200,
                priority_class: PriorityClass::Interactive,
                ..QueuedRequest::default()
            },
            &budget,
        );
        assert_eq!(state.active_holders.len(), 2);
        assert!(matches!(int_evs[0], GateEvent::Grant { id: 3, .. }));
        assert_eq!(state.queue.len(), 1);
        assert_eq!(state.queue[0].id, 1);
    }

    #[test]
    fn reprioritize_and_cancel_queued_mutate_queue_purely() {
        let budget = ResourceBudget {
            heavy_slot_limit: 1,
            primary_slot_limit: 1,
            backfill_slot_limit: 0,
            jobserver_token_target: 8,
            primary_fifo_tokens: 7,
            backfill_fifo_tokens: 1,
            recommended_qos: QosTier::Default,
            backfill_qos: QosTier::Default,
            admission_block_reason: None,
            backfill_block_reason: None,
            paused_classes: std::collections::BTreeSet::new(),
        };
        let (state, _) = GateState::new().enqueue(
            QueuedRequest {
                id: 1,
                pid: 100,
                command: "holder".to_string(),
                enqueued_at_ms: 1_000,
                ..QueuedRequest::default()
            },
            &budget,
        );
        let (state, _) = state.enqueue(
            QueuedRequest {
                id: 2,
                pid: 101,
                command: "normal-a".to_string(),
                enqueued_at_ms: 1_100,
                priority_class: PriorityClass::Normal,
                ..QueuedRequest::default()
            },
            &budget,
        );
        let (state, _) = state.enqueue(
            QueuedRequest {
                id: 3,
                pid: 102,
                command: "batch-b".to_string(),
                enqueued_at_ms: 1_200,
                priority_class: PriorityClass::Batch,
                ..QueuedRequest::default()
            },
            &budget,
        );
        assert_eq!(state.queue[0].id, 2);
        assert_eq!(state.queue[1].id, 3);

        // Reprioritize #3 to Interactive -> moves ahead of #2.
        let (state, _, updated) = state
            .reprioritize(
                3,
                Some(PriorityClass::Interactive),
                None,
                &budget,
                1_300,
                &PriorityPolicyConfig::default(),
                &[],
            )
            .expect("reprioritize should succeed");
        assert_eq!(updated.priority_class, PriorityClass::Interactive);
        assert_eq!(state.queue[0].id, 3);

        // Cancel #2 -> removed and emits CancelQueued.
        let (state, cancel_evs, removed) = state
            .cancel_queued(
                2,
                "duplicate".to_string(),
                &budget,
                1_400,
                &PriorityPolicyConfig::default(),
                &[],
            )
            .expect("cancel should succeed");
        assert_eq!(removed.id, 2);
        assert_eq!(state.queue.len(), 1);
        assert!(cancel_evs.iter().any(|e| matches!(
            e,
            GateEvent::CancelQueued { id: 2, reason } if reason == "duplicate"
        )));
    }
}
