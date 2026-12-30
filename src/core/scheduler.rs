use super::budget::{AdmissionBlockReason, PolicyOverrideSet, ResourceBudget};
use super::duration::{DurationEstimator, duration_key};
use super::idle_gate::{IdleAdmissionRequest, IdleDenialReason, evaluate_idle_admission};
use super::types::{
    AdmissionHoldReason, ConcurrencyObservation, HealthPolicyConfig, HolderHealth,
    HolderStallState, IdleTelemetrySnapshot, JobProvenance, PressureState, PriorityClass,
    PriorityPolicyConfig, ProcessTreeMetrics, QosTier, QueueBlockReason, SlotRole,
    WorkerVisibility, classify_worker_visibility,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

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

/// Per-repository Deficit Round-Robin (`DRR`) fairness bookkeeping for heavy-slot selection.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RepoFairnessState {
    pub last_served_seq: u64,
    pub remaining_quantum: usize,
}

/// Deterministic base priority queue sort key: `(effective_class_rank, enqueued_at_ms, id)`.
///
/// Repository anti-overlap and Deficit Round-Robin (`DRR`) layer on top of this rank inside
/// [`GateState`]; `task_epoch_ms` is retained on [`QueuedRequest`] for provenance only.
pub fn queue_sort_key(
    req: &QueuedRequest,
    now_ms: u64,
    policy: &PriorityPolicyConfig,
) -> (u8, u64, u64) {
    (
        effective_priority_rank(req, now_ms, policy),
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
pub fn compute_queue_block_reason(
    budget: &ResourceBudget,
    class_paused: bool,
    slots_available: bool,
    cooldown_remaining_ms: u64,
) -> QueueBlockReason {
    if class_paused {
        return QueueBlockReason::ClassPaused;
    }
    match budget.admission_block_reason.as_ref() {
        Some(AdmissionBlockReason::Warmup { .. }) => QueueBlockReason::Warmup,
        Some(AdmissionBlockReason::PressureHold { .. }) => QueueBlockReason::PressureHold,
        Some(AdmissionBlockReason::SupervisorHold) => QueueBlockReason::SupervisorCap,
        None if slots_available && cooldown_remaining_ms > 0 => QueueBlockReason::LaunchCooldown,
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

/// Internal fairness bucket for requests without `repo_root` or `cwd` provenance.
/// Uses a leading NUL byte so it can never collide with a real filesystem path.
const UNSCOPED_REPO_KEY: &str = "\0unscoped";

fn fairness_repo_key(provenance: &JobProvenance) -> &str {
    provenance.location_key().unwrap_or(UNSCOPED_REPO_KEY)
}

fn active_repo_counts(holders: &[Holder]) -> BTreeMap<&str, usize> {
    let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
    for holder in holders {
        *counts
            .entry(fairness_repo_key(&holder.provenance))
            .or_insert(0) += 1;
    }
    counts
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

    /// Active heavy-slot holder counts grouped by repository location key.
    pub fn active_counts_by_repo(&self) -> BTreeMap<String, usize> {
        let mut counts: BTreeMap<String, usize> = BTreeMap::new();
        for holder in &self.active_holders {
            if let Some(repo) = holder.provenance.location_key() {
                *counts.entry(repo.to_string()).or_insert(0) += 1;
            }
        }
        counts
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

    /// Pure workload observation fed into the headroom concurrency controller.
    pub fn concurrency_observation(&self, opaque_worker_cpu_max: f64) -> ConcurrencyObservation {
        let has_low_cpu_or_opaque_holder = self.active_holders.iter().any(|h| {
            h.health.worker_visibility == WorkerVisibility::OpaqueWorker
                || h.health
                    .cpu_pct
                    .is_some_and(|pct| pct <= opaque_worker_cpu_max)
        });
        ConcurrencyObservation {
            active_heavy: self.active_holders.len(),
            queued_heavy: self.queue.len(),
            has_low_cpu_or_opaque_holder,
            last_heavy_grant_at_ms: self.last_heavy_grant_at_ms,
        }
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

    /// Recency-decayed `p50` duration estimate (ms) for a specific `(tool, subcommand)` key.
    pub fn estimated_duration_ms_for_key(&self, key: &str, default_ms: u64) -> Option<u64> {
        self.duration_estimator
            .estimate_or_default_ms(key, default_ms)
    }

    /// Recency-decayed `p50` duration estimate (ms) for the current queue head, falling back to
    /// `default_ms` when the head key is unseen or the queue is empty.
    pub fn estimated_head_duration_ms(&self, default_ms: u64) -> Option<u64> {
        let Some(head) = self.queue.first() else {
            return (default_ms > 0).then_some(default_ms);
        };
        let key = duration_key(&head.provenance, &head.command);
        self.duration_estimator
            .estimate_or_default_ms(&key, default_ms)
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

    /// Estimate wait time in milliseconds for the queued request at `queue_index` using per-key
    /// recency-decayed `p50` durations (falling back to `budget.eta_default_duration_ms`).
    pub fn estimate_wait_ms(
        &self,
        queue_index: usize,
        budget: &ResourceBudget,
        now_ms: u64,
    ) -> Option<u64> {
        if budget.heavy_slot_limit == 0 || budget.admission_block_reason.is_some() {
            return None;
        }
        let target = self.queue.get(queue_index)?;
        if budget.paused_classes.contains(&target.priority_class) {
            return None;
        }
        let default_ms = budget.eta_default_duration_ms;

        let mut slot_finish: Vec<u64> =
            Vec::with_capacity(self.active_holders.len().max(budget.heavy_slot_limit));
        for holder in &self.active_holders {
            let key = duration_key(&holder.provenance, &holder.command);
            let dur = self
                .duration_estimator
                .estimate_or_default_ms(&key, default_ms)?;
            let remaining_floor = (dur / 4).max(1);
            let elapsed = now_ms.saturating_sub(holder.acquired_at_ms);
            slot_finish.push(dur.saturating_sub(elapsed).max(remaining_floor));
        }

        let cooldown_rem = self.launch_cooldown_remaining_ms(now_ms, budget.launch_cooldown_ms);
        if slot_finish.len() > budget.heavy_slot_limit {
            slot_finish.sort_unstable();
            let excess = slot_finish.len() - budget.heavy_slot_limit;
            slot_finish.drain(..excess);
        }
        for finish in &mut slot_finish {
            *finish = (*finish).max(cooldown_rem);
        }
        while slot_finish.len() < budget.heavy_slot_limit {
            slot_finish.push(cooldown_rem);
        }

        // Simulate earliest-finish assignment for unpaused queued items 0..queue_index.
        for req in &self.queue[..queue_index] {
            if budget.paused_classes.contains(&req.priority_class) {
                continue;
            }
            let key = duration_key(&req.provenance, &req.command);
            let dur = self
                .duration_estimator
                .estimate_or_default_ms(&key, default_ms)?;
            let (idx, &earliest) = slot_finish.iter().enumerate().min_by_key(|(_, &t)| t)?;
            slot_finish[idx] = earliest.saturating_add(dur);
        }

        slot_finish.into_iter().min()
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

    /// Pure transition: update live CPU/RSS health for one active heavy or fast-lane holder.
    pub fn update_holder_health(
        &self,
        id: u64,
        sample: ProcessTreeMetrics,
        policy: &HealthPolicyConfig,
    ) -> Self {
        let mut next = self.clone();
        let queue_snapshot = next.queue.clone();
        if let Some(holder) = next
            .active_holders
            .iter_mut()
            .chain(next.fast_lane_holders.iter_mut())
            .find(|h| h.id == id)
        {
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

    /// Pure transition: record the spawned child PID for an active heavy or fast-lane holder.
    pub fn set_holder_child_pid(&self, id: u64, child_pid: u32) -> Self {
        let mut next = self.clone();
        if let Some(holder) = next
            .active_holders
            .iter_mut()
            .chain(next.fast_lane_holders.iter_mut())
            .find(|h| h.id == id)
        {
            holder.child_pid = Some(child_pid);
        }
        next
    }

    /// Pure transition: record the per-slot FIFO path for an active heavy or fast-lane holder.
    pub fn set_holder_fifo_path(&self, id: u64, fifo_path: String) -> Self {
        let mut next = self.clone();
        if let Some(holder) = next
            .active_holders
            .iter_mut()
            .chain(next.fast_lane_holders.iter_mut())
            .find(|h| h.id == id)
        {
            holder.fifo_path = Some(fifo_path);
        }
        next
    }

    fn heavy_selection_key(
        &self,
        req: &QueuedRequest,
        active_by_repo: &BTreeMap<&str, usize>,
        now_ms: u64,
        priority: &PriorityPolicyConfig,
    ) -> (u8, u8, u8, u64, u64, u64) {
        let rank = effective_priority_rank(req, now_ms, priority);
        let repo = fairness_repo_key(&req.provenance);
        let overlap = if active_by_repo.get(repo).copied().unwrap_or(0) > 0 {
            1
        } else {
            0
        };
        let (quantum_tier, last_served_seq) = self.repo_fairness.get(repo).map_or((1, 0), |f| {
            let tier = if f.remaining_quantum > 0 { 0 } else { 1 };
            (tier, f.last_served_seq)
        });
        (
            rank,
            overlap,
            quantum_tier,
            last_served_seq,
            req.enqueued_at_ms,
            req.id,
        )
    }

    fn record_heavy_repo_service(&mut self, provenance: &JobProvenance, quantum: usize) {
        let repo = fairness_repo_key(provenance);
        let q = quantum.max(1);
        self.drr_service_seq = self.drr_service_seq.saturating_add(1);
        let seq = self.drr_service_seq;
        let has_more_waiters = self
            .queue
            .iter()
            .any(|req| fairness_repo_key(&req.provenance) == repo);
        let entry = self.repo_fairness.entry(repo.to_string()).or_default();
        entry.last_served_seq = seq;
        entry.remaining_quantum = if !has_more_waiters {
            0
        } else if entry.remaining_quantum > 0 {
            entry.remaining_quantum - 1
        } else {
            q - 1
        };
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

    fn drain_admissible(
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

    fn queued_notifications(&self, budget: &ResourceBudget, now_ms: u64) -> Vec<GateEvent> {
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

pub fn format_wait_reason(
    active_slots: usize,
    slot_limit: usize,
    block_reason: Option<&AdmissionBlockReason>,
    cooldown_remaining_ms: u64,
) -> String {
    match block_reason {
        Some(reason) => format!("held: {reason}"),
        None if active_slots < slot_limit && cooldown_remaining_ms > 0 => {
            let secs = (cooldown_remaining_ms as f64 / 1000.0).ceil() as u64;
            format!("launch cooldown ({secs}s remaining)")
        }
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
    fn priority_queue_orders_by_class_then_fifo_and_id_without_task_epoch() {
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
        // Same class + same enqueue time: lower id wins deterministically.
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

        // Expected order (task_epoch_ms retired as primary ordering key):
        // 8 (Interactive),
        // 4 (Normal, enq 1030),
        // 5 (Normal, enq 1040),
        // 6 (Normal, enq 1050, id 6),
        // 7 (Normal, enq 1050, id 7),
        // 3 (Batch),
        // 2 (Idle).
        assert_eq!(granted_order, vec![8, 4, 5, 6, 7, 3, 2]);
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
        // and earlier enqueue time 1_000 < 61_000, so it dequeues before new-normal.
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
    fn per_key_decayed_eta_tracks_recent_completions_resists_outliers_and_defaults() {
        let mut budget_one = test_budget(1);
        budget_one.eta_default_duration_ms = 12_000;
        let policy = PriorityPolicyConfig::default();
        let opaque: &[String] = &[];
        let mut state = GateState::new();
        let cargo_build = || JobProvenance {
            tool: Some("cargo".to_string()),
            subcommand: Some("build".to_string()),
            ..JobProvenance::default()
        };

        // Complete 3 cargo:build jobs: 30s, 30s, and a 2h outlier -> decayed p50 stays 30s!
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
                    provenance: cargo_build(),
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
        assert_eq!(
            state.estimated_duration_ms_for_key("cargo:build", 12_000),
            Some(30_000)
        );
        // Unseen key falls back to configured default rather than cargo:build history.
        assert_eq!(
            state.estimated_duration_ms_for_key("nix:eval", 12_000),
            Some(12_000)
        );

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
                provenance: cargo_build(),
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
                provenance: cargo_build(),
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
                provenance: cargo_build(),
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

    fn policy_default() -> PriorityPolicyConfig {
        PriorityPolicyConfig::default()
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

    #[test]
    fn four_repo_soft_anti_overlap_drr_interleaves_and_stays_work_conserving() {
        let priority = PriorityPolicyConfig {
            aging_enabled: false,
            ..PriorityPolicyConfig::default()
        };
        let opaque: &[String] = &[];
        let budget = test_budget(2);

        let repo_req = |id: u64, repo: &str, enq: u64| QueuedRequest {
            id,
            pid: 1000 + id as u32,
            command: format!("{repo}-job-{id}"),
            enqueued_at_ms: enq,
            priority_class: PriorityClass::Normal,
            task_epoch_ms: enq,
            provenance: JobProvenance {
                repo_root: Some(repo.to_string()),
                ..JobProvenance::default()
            },
            ..QueuedRequest::default()
        };

        // Hold slot 1 with repo-a; keep budget at 1 while bursting repo-a + b/c/d arrivals.
        let budget_one = test_budget(1);
        let (state, _) = GateState::new().enqueue(
            repo_req(1, "/repos/a", 1_000),
            &budget_one,
            1_000,
            &priority,
            opaque,
        );
        let (state, _) = state.enqueue(
            repo_req(2, "/repos/a", 1_010),
            &budget_one,
            1_010,
            &priority,
            opaque,
        );
        let (state, _) = state.enqueue(
            repo_req(3, "/repos/a", 1_020),
            &budget_one,
            1_020,
            &priority,
            opaque,
        );
        let (state, _) = state.enqueue(
            repo_req(4, "/repos/b", 1_030),
            &budget_one,
            1_030,
            &priority,
            opaque,
        );
        let (state, _) = state.enqueue(
            repo_req(5, "/repos/c", 1_040),
            &budget_one,
            1_040,
            &priority,
            opaque,
        );
        let (state, _) = state.enqueue(
            repo_req(6, "/repos/d", 1_050),
            &budget_one,
            1_050,
            &priority,
            opaque,
        );

        // Idle repos b, c, d MUST sort ahead of overlapping repo-a waiters (2, 3)!
        let ordered_ids: Vec<u64> = state.queue.iter().map(|q| q.id).collect();
        assert_eq!(ordered_ids, vec![4, 5, 6, 2, 3]);

        // Expand budget to 2 while repo-a holds slot 1 -> repo-b (id 4) admits ahead of repo-a (id 2).
        let (state, ev_expand) =
            state.on_budget_update(Some(&budget_one), &budget, 1_100, &priority, opaque);
        assert!(matches!(ev_expand[0], GateEvent::Grant { id: 4, .. }));
        assert_eq!(state.active_counts_by_repo()["/repos/a"], 1);
        assert_eq!(state.active_counts_by_repo()["/repos/b"], 1);

        // Release b (4) -> c (5) enters; release c (5) -> d (6) enters.
        let (state, ev_c) = state.release(4, &budget, 1_200, &priority, opaque);
        assert!(matches!(ev_c[0], GateEvent::Grant { id: 5, .. }));
        let (state, ev_d) = state.release(5, &budget, 1_300, &priority, opaque);
        assert!(matches!(ev_d[0], GateEvent::Grant { id: 6, .. }));

        // Release d (6): only repo-a waiters (2, 3) remain while repo-a already holds slot 1.
        // Soft anti-overlap MUST stay work-conserving and admit repo-a (id 2)!
        let (state, ev_wc) = state.release(6, &budget, 1_400, &priority, opaque);
        assert!(matches!(ev_wc[0], GateEvent::Grant { id: 2, .. }));
        assert_eq!(state.active_holders.len(), 2);
        assert_eq!(state.active_counts_by_repo()["/repos/a"], 2);
    }

    #[test]
    fn unscoped_none_provenance_participates_in_anti_overlap_and_drr_rotation() {
        let priority = PriorityPolicyConfig {
            aging_enabled: false,
            ..PriorityPolicyConfig::default()
        };
        let opaque: &[String] = &[];
        let budget_one = test_budget(1);

        let unscoped = |id: u64, enq: u64| QueuedRequest {
            id,
            pid: 3000 + id as u32,
            command: format!("unscoped-{id}"),
            enqueued_at_ms: enq,
            priority_class: PriorityClass::Normal,
            ..QueuedRequest::default()
        };
        let scoped = |id: u64, repo: &str, enq: u64| QueuedRequest {
            id,
            pid: 3000 + id as u32,
            command: format!("{repo}-{id}"),
            enqueued_at_ms: enq,
            priority_class: PriorityClass::Normal,
            provenance: JobProvenance {
                repo_root: Some(repo.to_string()),
                ..JobProvenance::default()
            },
            ..QueuedRequest::default()
        };

        // Unscoped holder holds slot 1; second unscoped waiter queues before named repo-a waiter.
        let (state, _) =
            GateState::new().enqueue(unscoped(1, 1_000), &budget_one, 1_000, &priority, opaque);
        let (state, _) = state.enqueue(unscoped(2, 1_010), &budget_one, 1_010, &priority, opaque);
        let (state, _) = state.enqueue(
            scoped(3, "/repos/a", 1_020),
            &budget_one,
            1_020,
            &priority,
            opaque,
        );

        // Status map must NOT leak internal unscoped bucket key.
        assert!(state.active_counts_by_repo().is_empty());
        // Named idle repo-a sorts ahead of overlapping unscoped waiter #2.
        assert_eq!(
            state.queue.iter().map(|q| q.id).collect::<Vec<_>>(),
            vec![3, 2]
        );
        // Releasing unscoped #1 grants repo-a (#3), not unscoped #2.
        let (state, ev) = state.release(1, &budget_one, 1_100, &priority, opaque);
        assert!(matches!(ev[0], GateEvent::Grant { id: 3, .. }));
        assert_eq!(state.active_counts_by_repo()["/repos/a"], 1);
    }

    #[test]
    fn drr_quantum_resets_when_repo_has_no_remaining_waiters() {
        let priority = PriorityPolicyConfig {
            aging_enabled: false,
            ..PriorityPolicyConfig::default()
        };
        let opaque: &[String] = &[];
        let mut budget = test_budget(1);
        budget.drr_quantum = 3;

        let scoped = |id: u64, repo: &str, enq: u64| QueuedRequest {
            id,
            pid: 4000 + id as u32,
            command: format!("{repo}-{id}"),
            enqueued_at_ms: enq,
            priority_class: PriorityClass::Normal,
            provenance: JobProvenance {
                repo_root: Some(repo.to_string()),
                ..JobProvenance::default()
            },
            ..QueuedRequest::default()
        };

        // repo-a runs alone with no other queued waiters: remaining_quantum MUST reset to 0.
        let (state, _) = GateState::new().enqueue(
            scoped(1, "/repos/a", 1_000),
            &budget,
            1_000,
            &priority,
            opaque,
        );
        assert_eq!(state.repo_fairness["/repos/a"].remaining_quantum, 0);
        let (state, _) = state.release(1, &budget, 2_000, &priority, opaque);

        // Later, repo-b holds slot 1 while repo-a and repo-c both wait.
        // repo-a MUST NOT hold banked quantum from its earlier idle run to jump ahead of unseen repo-c.
        let (state, _) = state.enqueue(
            scoped(2, "/repos/b", 3_000),
            &budget,
            3_000,
            &priority,
            opaque,
        );
        let (state, _) = state.enqueue(
            scoped(3, "/repos/a", 3_010),
            &budget,
            3_010,
            &priority,
            opaque,
        );
        let (state, _) = state.enqueue(
            scoped(4, "/repos/c", 3_020),
            &budget,
            3_020,
            &priority,
            opaque,
        );
        assert_eq!(
            state.queue.iter().map(|q| q.id).collect::<Vec<_>>(),
            vec![4, 3]
        );
    }

    #[test]
    fn estimate_wait_ms_handles_over_limit_excess_cooldown_and_paused_classes() {
        let mut budget = test_budget(1);
        budget.eta_default_duration_ms = 30_000;
        budget.launch_cooldown_ms = 8_000;
        budget.paused_classes.insert(PriorityClass::Batch);

        let mut state = GateState::new();
        // Two active holders (e.g. post fast-lane demotion) while heavy_slot_limit == 1.
        // Holder 1 finishes in 10s (excess completion opens 0 slots); Holder 2 finishes in 25s.
        state.active_holders.push(Holder {
            id: 1,
            pid: 101,
            command: "demoted-fast".to_string(),
            acquired_at_ms: 80_000,
            role: SlotRole::Primary,
            ..Holder::default()
        });
        state.active_holders.push(Holder {
            id: 2,
            pid: 102,
            command: "heavy-active".to_string(),
            acquired_at_ms: 95_000,
            role: SlotRole::Primary,
            ..Holder::default()
        });
        // Paused batch waiter sits ahead of normal waiter in queue.
        state.queue.push(QueuedRequest {
            id: 10,
            pid: 201,
            command: "paused-batch".to_string(),
            enqueued_at_ms: 99_000,
            priority_class: PriorityClass::Batch,
            ..QueuedRequest::default()
        });
        state.queue.push(QueuedRequest {
            id: 11,
            pid: 202,
            command: "normal-waiter".to_string(),
            enqueued_at_ms: 99_500,
            priority_class: PriorityClass::Normal,
            ..QueuedRequest::default()
        });
        state.last_heavy_grant_at_ms = Some(99_000); // 7s cooldown remaining at t=100_000.

        // At t=100_000: holder 1 has 10s left (dropped as excess), holder 2 has 25s left (>= 7s cooldown),
        // and paused batch waiter is skipped -> normal waiter ETA = 25_000ms.
        assert_eq!(state.estimate_wait_ms(1, &budget, 100_000), Some(25_000));
        // Paused batch waiter itself has no ETA.
        assert_eq!(state.estimate_wait_ms(0, &budget, 100_000), None);

        // When remaining finish (7_500ms floor) is shorter than cooldown (8_000ms), cooldown floors ETA.
        state.active_holders.pop();
        state.active_holders[0].acquired_at_ms = 75_000;
        state.last_heavy_grant_at_ms = Some(100_000); // full 8s cooldown remaining.
        assert_eq!(state.estimate_wait_ms(1, &budget, 100_000), Some(8_000));
    }

    #[test]
    fn paused_batch_waiter_never_trips_heavy_starvation_or_trickle() {
        let mut budget = test_budget(1);
        budget.fast_lane_max_slots = 2;
        budget.fast_lane_starvation_ceiling_ms = 60_000;
        budget.paused_classes.insert(PriorityClass::Batch);

        let mut state = GateState::new();
        state.overrides.pause_classes.insert(
            PriorityClass::Batch,
            crate::core::OverrideLease {
                value: (),
                actor: "test".to_string(),
                reason: "pause batch".to_string(),
                expires_at_ms: 1_000_000,
            },
        );
        state.queue.push(QueuedRequest {
            id: 1,
            pid: 500,
            command: "paused-batch".to_string(),
            enqueued_at_ms: 1_000,
            priority_class: PriorityClass::Batch,
            ..QueuedRequest::default()
        });

        // Old paused Batch waiter (waited 120s >= 60s ceiling) must NOT pause fast lane or trigger trickle.
        assert_eq!(state.queue_head_wait_ms(121_000), None);
        assert_eq!(state.fast_lane_pause_reason(&budget, 121_000), None);

        // Unpaused Normal waiter waiting >= 60s DOES trip HeavyStarvation and reports wait time.
        state.queue.push(QueuedRequest {
            id: 2,
            pid: 501,
            command: "unpaused-normal".to_string(),
            enqueued_at_ms: 10_000,
            priority_class: PriorityClass::Normal,
            ..QueuedRequest::default()
        });
        assert_eq!(state.queue_head_wait_ms(70_000), Some(60_000));
        assert_eq!(
            state.fast_lane_pause_reason(&budget, 70_000),
            Some(FastLanePauseReason::HeavyStarvation)
        );
    }
}
