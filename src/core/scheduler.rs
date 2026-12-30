use super::budget::{AdmissionBlockReason, PolicyOverrideSet, ResourceBudget};
use super::idle_gate::{IdleAdmissionRequest, IdleDenialReason, evaluate_idle_admission};
use super::types::{
    HealthPolicyConfig, HolderHealth, HolderStallState, IdleTelemetrySnapshot, JobProvenance,
    PressureState, PriorityClass, PriorityPolicyConfig, ProcessTreeMetrics, QosTier,
    QueueBlockReason, SlotRole, WorkerVisibility, classify_worker_visibility,
};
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
    let aging_interval_ms = policy.aging_interval_ms();
    if base_rank == PriorityClass::Interactive.rank()
        || !policy.aging_enabled
        || aging_interval_ms == 0
        || policy.max_aging_promotions == 0
    {
        return base_rank;
    }
    let wait_ms = now_ms.saturating_sub(req.enqueued_at_ms);
    let promotions =
        (wait_ms / aging_interval_ms).min(u64::from(policy.max_aging_promotions)) as u8;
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
pub fn compute_queue_block_reason(budget: &ResourceBudget, class_paused: bool) -> QueueBlockReason {
    if class_paused {
        return QueueBlockReason::ClassPaused;
    }
    match budget.admission_block_reason.as_ref() {
        Some(AdmissionBlockReason::Warmup { .. }) => QueueBlockReason::Warmup,
        Some(AdmissionBlockReason::PressureHold { .. }) => QueueBlockReason::PressureHold,
        Some(AdmissionBlockReason::SupervisorHold) => QueueBlockReason::SupervisorCap,
        None => QueueBlockReason::SlotsFull,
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
            next.stall_state = if idle_for_ms >= policy.stall_after_ms() {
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
        let mut slot_finish: Vec<u64> = self
            .active_holders
            .iter()
            .map(|h| {
                let elapsed = now_ms.saturating_sub(h.acquired_at_ms);
                median.saturating_sub(elapsed).max(remaining_floor)
            })
            .collect();
        while slot_finish.len() < budget.heavy_slot_limit {
            slot_finish.push(0);
        }

        // Simulate earliest-finish assignment for queued items 0..queue_index.
        for _ in &self.queue[..queue_index] {
            let (idx, &earliest) = slot_finish.iter().enumerate().min_by_key(|(_, &t)| t)?;
            slot_finish[idx] = earliest.saturating_add(median);
        }

        slot_finish.into_iter().min()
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
    #[allow(clippy::too_many_arguments)]
    pub fn try_acquire_idle(
        &self,
        req: QueuedRequest,
        pressure_state: PressureState,
        budget: &ResourceBudget,
        idle_telemetry: &IdleTelemetrySnapshot,
        idle_req: &IdleAdmissionRequest,
        now_ms: u64,
        opaque_worker_tools: &[String],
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
        let acquired_at_ms = now_ms.max(req.enqueued_at_ms);
        let visibility =
            classify_worker_visibility(req.provenance.tool.as_deref(), opaque_worker_tools);
        let stall_state = if visibility == WorkerVisibility::OpaqueWorker {
            HolderStallState::Opaque
        } else {
            HolderStallState::Active
        };
        next.active_idle_holder = Some(Holder {
            id: req.id,
            pid: req.pid,
            command: req.command,
            acquired_at_ms,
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

    /// Pure transition: release a client (heavy holder, idle lease holder, or queued waiter)
    /// using explicit clock, priority, and opaque-worker rules.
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

    /// Pure transition: update a queued waiter's priority class, immediately re-sorting the
    /// queue and retrying admission.
    pub fn reprioritize(
        &self,
        request_id: u64,
        priority_class: PriorityClass,
        budget: &ResourceBudget,
        now_ms: u64,
        priority: &PriorityPolicyConfig,
        opaque_worker_tools: &[String],
    ) -> Result<(Self, Vec<GateEvent>, QueuedRequest), String> {
        let mut next = self.clone();
        let Some(req) = next.queue.iter_mut().find(|q| q.id == request_id) else {
            return Err(format!("queued request #{request_id} not found"));
        };
        req.priority_class = priority_class;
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

        // 1. Admit non-paused queued jobs into available heavy slots in strict priority order.
        while self.active_holders.len() < budget.heavy_slot_limit {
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
            events.push(GateEvent::Grant {
                id: req.id,
                role: SlotRole::Primary,
                qos: budget.recommended_qos,
                active_slots: self.active_holders.len(),
                slot_limit: budget.heavy_slot_limit,
                fifo_tokens: budget.fifo_tokens,
            });
        }

        // 2. Stamp per-waiter QueueBlockReason and refresh same-repo contention counts.
        for req in &mut self.queue {
            let class_paused = budget.paused_classes.contains(&req.priority_class);
            req.blocked_by = Some(compute_queue_block_reason(budget, class_paused));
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
    use super::super::pressure::ControllerState;
    use super::super::test_helpers::*;
    use super::super::types::{
        HumanIdleReading, HysteresisDurations, PolicyConfig, PowerSource, ThermalState,
    };
    use super::*;
    use std::time::Duration;

    fn test_budget(heavy_slot_limit: usize) -> ResourceBudget {
        ResourceBudget {
            heavy_slot_limit,
            jobserver_token_target: 6,
            fifo_tokens: 5,
            recommended_qos: QosTier::Default,
            admission_block_reason: None,
            paused_classes: std::collections::BTreeSet::new(),
        }
    }

    #[test]
    fn fifo_ordering_and_no_starvation_under_pressure() {
        let topo = sample_topology();
        let mut cfg = PolicyConfig::default();
        cfg.sampling.warmup = Duration::ZERO;
        cfg.hysteresis.escalate_after = HysteresisDurations::ZERO;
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
    fn gate_state_single_flight_idle_acquire_and_release() {
        let budget = test_budget(2);
        let priority = PriorityPolicyConfig::default();
        let opaque = HealthPolicyConfig::default().opaque_worker_tools;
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
            ..QueuedRequest::default()
        };
        let (state, res1) = state.try_acquire_idle(
            req1,
            PressureState::Normal,
            &budget,
            &idle_snap,
            &idle_req,
            5000,
            &opaque,
        );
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
            ..QueuedRequest::default()
        };
        let (state, res2) = state.try_acquire_idle(
            req2.clone(),
            PressureState::Normal,
            &budget,
            &idle_snap,
            &idle_req,
            5001,
            &opaque,
        );
        assert!(matches!(
            res2,
            Err(IdleDenialReason::IdleLeaseActive {
                holder_pid: 1001,
                ..
            })
        ));

        // Release first idle lease -> second can now acquire.
        let (state, _) = state.release(10, &budget, 5002, &priority, &opaque);
        assert!(state.active_idle_holder.is_none());
        let (state, res2_retry) = state.try_acquire_idle(
            req2,
            PressureState::Normal,
            &budget,
            &idle_snap,
            &idle_req,
            5002,
            &opaque,
        );
        assert!(matches!(res2_retry, Ok(GateEvent::Grant { id: 11, .. })));
        assert_eq!(state.active_idle_holder.as_ref().unwrap().id, 11);
    }

    #[test]
    fn priority_queue_orders_by_class_then_task_epoch_then_enqueue_then_id() {
        let budget_one = test_budget(1);
        let policy = PriorityPolicyConfig {
            aging_enabled: false,
            aging_interval: Duration::ZERO,
            max_aging_promotions: 0,
            ..PriorityPolicyConfig::default()
        };
        let opaque: &[String] = &[];

        let make_req = |id: u64, class: PriorityClass, epoch: u64, enq: u64| QueuedRequest {
            id,
            pid: 2000 + id as u32,
            command: format!("job-{id}"),
            enqueued_at_ms: enq,
            priority_class: class,
            task_epoch_ms: epoch,
            ..QueuedRequest::default()
        };

        // Occupy the single slot with id 1.
        let state = GateState::new();
        let (state, _) = state.enqueue(
            make_req(1, PriorityClass::Normal, 1000, 1000),
            &budget_one,
            1000,
            &policy,
            opaque,
        );

        // Enqueue mixed classes and epochs in reverse order.
        let (state, _) = state.enqueue(
            make_req(2, PriorityClass::Idle, 500, 1010),
            &budget_one,
            1010,
            &policy,
            opaque,
        );
        let (state, _) = state.enqueue(
            make_req(3, PriorityClass::Batch, 600, 1020),
            &budget_one,
            1020,
            &policy,
            opaque,
        );
        // Newer task epoch enqueued earlier than older task epoch in Normal class.
        let (state, _) = state.enqueue(
            make_req(4, PriorityClass::Normal, 900, 1030),
            &budget_one,
            1030,
            &policy,
            opaque,
        );
        let (state, _) = state.enqueue(
            make_req(5, PriorityClass::Normal, 700, 1040),
            &budget_one,
            1040,
            &policy,
            opaque,
        );
        // Same class + same epoch: earlier enqueued_at_ms wins; same enqueued_at_ms: lower id wins.
        let (state, _) = state.enqueue(
            make_req(7, PriorityClass::Normal, 700, 1050),
            &budget_one,
            1050,
            &policy,
            opaque,
        );
        let (state, _) = state.enqueue(
            make_req(6, PriorityClass::Normal, 700, 1050),
            &budget_one,
            1050,
            &policy,
            opaque,
        );
        let (state, _) = state.enqueue(
            make_req(8, PriorityClass::Interactive, 2000, 1060),
            &budget_one,
            1060,
            &policy,
            opaque,
        );

        // Release slots one by one and record grant order.
        let mut cur_state = state;
        let mut granted_order = Vec::new();
        let mut active_id = 1;
        for step_idx in 0..7 {
            let (next_state, events) =
                cur_state.release(active_id, &budget_one, 2000 + step_idx, &policy, opaque);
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
        let budget_one = test_budget(1);
        let policy = PriorityPolicyConfig {
            aging_enabled: true,
            aging_interval: Duration::from_secs(60),
            max_aging_promotions: 2,
            ..PriorityPolicyConfig::default()
        };
        let opaque: &[String] = &[];

        let state = GateState::new();
        let (state, _) = state.enqueue(
            QueuedRequest {
                id: 1,
                pid: 1001,
                command: "holder".to_string(),
                enqueued_at_ms: 1_000,
                priority_class: PriorityClass::Normal,
                task_epoch_ms: 1_000,
                ..QueuedRequest::default()
            },
            &budget_one,
            1_000,
            &policy,
            opaque,
        );
        // Batch job queued at t=1_000 with old epoch 1_000.
        let (state, _) = state.enqueue(
            QueuedRequest {
                id: 2,
                pid: 1002,
                command: "old-batch".to_string(),
                enqueued_at_ms: 1_000,
                priority_class: PriorityClass::Batch,
                task_epoch_ms: 1_000,
                ..QueuedRequest::default()
            },
            &budget_one,
            1_000,
            &policy,
            opaque,
        );
        // Fresh Normal job queued at t=61_000 (after one aging interval).
        let (state, _) = state.enqueue(
            QueuedRequest {
                id: 3,
                pid: 1003,
                command: "new-normal".to_string(),
                enqueued_at_ms: 61_000,
                priority_class: PriorityClass::Normal,
                task_epoch_ms: 61_000,
                ..QueuedRequest::default()
            },
            &budget_one,
            61_000,
            &policy,
            opaque,
        );

        // At t=61_000, old-batch has waited 60_000ms -> 1 promotion -> effective rank 1 (Normal),
        // and task_epoch_ms 1_000 < 61_000, so it dequeues before new-normal.
        let (state, events) = state.release(1, &budget_one, 61_000, &policy, opaque);
        assert!(
            events
                .iter()
                .any(|e| matches!(e, GateEvent::Grant { id: 2, .. }))
        );
        assert_eq!(state.active_holders[0].id, 2);
        assert_eq!(state.queue[0].id, 3);
    }

    #[test]
    fn aging_never_promotes_batch_or_normal_above_interactive() {
        let budget_one = test_budget(1);
        let policy = PriorityPolicyConfig {
            aging_enabled: true,
            aging_interval: Duration::from_secs(60),
            max_aging_promotions: 3,
            ..PriorityPolicyConfig::default()
        };
        let opaque: &[String] = &[];

        let mut state = GateState::new();
        let (next, _) = state.enqueue(
            QueuedRequest {
                id: 1,
                pid: 1001,
                command: "wedged-primary".to_string(),
                enqueued_at_ms: 1_000,
                priority_class: PriorityClass::Normal,
                task_epoch_ms: 1_000,
                ..QueuedRequest::default()
            },
            &budget_one,
            1_000,
            &policy,
            opaque,
        );
        state = next;

        // 55 bulk `.direnv` jobs queued at t=2_000.
        for i in 0..55u64 {
            let (next, _) = state.enqueue(
                QueuedRequest {
                    id: 10 + i,
                    pid: 2000 + i as u32,
                    command: format!("nix build --out-link /repo-{i}/.direnv/profile"),
                    enqueued_at_ms: 2_000 + i,
                    priority_class: PriorityClass::Batch,
                    task_epoch_ms: 2_000 + i,
                    ..QueuedRequest::default()
                },
                &budget_one,
                2_000 + i,
                &policy,
                opaque,
            );
            state = next;
        }

        // Two hours later, an interactive PR check arrives.
        let two_hours_later = 2 * 3_600 * 1_000;
        let (state, events) = state.enqueue(
            QueuedRequest {
                id: 999,
                pid: 9999,
                command: "nix flake check".to_string(),
                enqueued_at_ms: two_hours_later,
                priority_class: PriorityClass::Interactive,
                task_epoch_ms: two_hours_later,
                ..QueuedRequest::default()
            },
            &budget_one,
            two_hours_later,
            &policy,
            opaque,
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
            state.release(1, &budget_one, two_hours_later + 1_000, &policy, opaque);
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
        let budget_one = test_budget(1);
        let policy = PriorityPolicyConfig::default();
        let opaque: &[String] = &[];
        let mut state = GateState::new();

        // Complete 3 jobs: 30s, 30s, and a 2h outlier -> median stays 30s!
        for (id, start, dur) in [
            (1u64, 1_000u64, 30_000u64),
            (2, 40_000, 30_000),
            (3, 80_000, 7_200_000),
        ] {
            let (s, _) = state.enqueue(
                QueuedRequest {
                    id,
                    pid: id as u32,
                    command: format!("done-{id}"),
                    enqueued_at_ms: start,
                    priority_class: PriorityClass::Normal,
                    task_epoch_ms: start,
                    ..QueuedRequest::default()
                },
                &budget_one,
                start,
                &policy,
                opaque,
            );
            let (s, _) = s.release(id, &budget_one, start + dur, &policy, opaque);
            state = s;
        }
        assert_eq!(state.median_slot_duration_ms(), Some(30_000));

        // Holder starts at t=8_000_000; 10s later, waiter 1 and waiter 2 arrive.
        let base = 8_000_000;
        let (state, _) = state.enqueue(
            QueuedRequest {
                id: 10,
                pid: 10,
                command: "active-job".to_string(),
                enqueued_at_ms: base,
                priority_class: PriorityClass::Normal,
                task_epoch_ms: base,
                ..QueuedRequest::default()
            },
            &budget_one,
            base,
            &policy,
            opaque,
        );
        let (state, ev1) = state.enqueue(
            QueuedRequest {
                id: 11,
                pid: 11,
                command: "waiter-1".to_string(),
                enqueued_at_ms: base + 10_000,
                priority_class: PriorityClass::Normal,
                task_epoch_ms: base + 10_000,
                ..QueuedRequest::default()
            },
            &budget_one,
            base + 10_000,
            &policy,
            opaque,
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

        let (_state, ev2) = state.enqueue(
            QueuedRequest {
                id: 12,
                pid: 12,
                command: "waiter-2".to_string(),
                enqueued_at_ms: base + 10_000,
                priority_class: PriorityClass::Normal,
                task_epoch_ms: base + 10_000,
                ..QueuedRequest::default()
            },
            &budget_one,
            base + 10_000,
            &policy,
            opaque,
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
    fn update_holder_health_tracks_cpu_peak_rss_wrap_and_same_repo_stall() {
        let policy = HealthPolicyConfig {
            sample_interval: Duration::from_secs(1),
            stall_cpu_threshold_pct: 2.0,
            stall_after: Duration::from_secs(10),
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
            sample_interval: Duration::from_secs(1),
            stall_cpu_threshold_pct: 2.0,
            stall_after: Duration::from_secs(1),
            ..HealthPolicyConfig::default()
        };
        let priority = PriorityPolicyConfig::default();
        let budget = test_budget(1);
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
            1_000,
            &priority,
            &policy.opaque_worker_tools,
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
        let mut budget = test_budget(2);
        budget.paused_classes = paused;
        let priority = PriorityPolicyConfig::default();
        let opaque: &[String] = &[];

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
            1_000,
            &priority,
            opaque,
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
            1_100,
            &priority,
            opaque,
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
            1_200,
            &priority,
            opaque,
        );
        assert_eq!(state.active_holders.len(), 2);
        assert!(matches!(int_evs[0], GateEvent::Grant { id: 3, .. }));
        assert_eq!(state.queue.len(), 1);
        assert_eq!(state.queue[0].id, 1);
    }

    #[test]
    fn reprioritize_and_cancel_queued_mutate_queue_purely() {
        let budget = test_budget(1);
        let priority = PriorityPolicyConfig::default();
        let opaque: &[String] = &[];
        let (state, _) = GateState::new().enqueue(
            QueuedRequest {
                id: 1,
                pid: 100,
                command: "holder".to_string(),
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
                id: 2,
                pid: 101,
                command: "normal-a".to_string(),
                enqueued_at_ms: 1_100,
                priority_class: PriorityClass::Normal,
                ..QueuedRequest::default()
            },
            &budget,
            1_100,
            &priority,
            opaque,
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
            1_200,
            &priority,
            opaque,
        );
        assert_eq!(state.queue[0].id, 2);
        assert_eq!(state.queue[1].id, 3);

        // Reprioritize #3 to Interactive -> moves ahead of #2.
        let (state, _, updated) = state
            .reprioritize(
                3,
                PriorityClass::Interactive,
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
