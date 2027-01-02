use super::{GateState, Holder, QueuedRequest};
use crate::core::budget::{AdmissionBlockReason, ResourceBudget};
use crate::core::types::{
    ConcurrencyObservation, HealthPolicyConfig, HolderHealth, HolderStallState, ProcessTreeMetrics,
    QueueBlockReason, WorkerVisibility,
};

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

pub(super) fn count_same_location_waiters(holder: &Holder, queue: &[QueuedRequest]) -> usize {
    let Some(loc) = holder.provenance.location_key() else {
        return 0;
    };
    queue
        .iter()
        .filter(|q| q.provenance.location_key() == Some(loc))
        .count()
}

impl GateState {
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
}

#[cfg(test)]
mod tests {
    use super::super::tests::test_budget;
    use super::*;
    use crate::core::types::{JobProvenance, PriorityPolicyConfig};
    use std::time::Duration;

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
}
