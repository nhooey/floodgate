use super::{GateState, Holder, QueuedRequest};
use crate::core::types::{JobProvenance, PriorityClass, PriorityPolicyConfig};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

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

/// Internal fairness bucket for requests without `repo_root` or `cwd` provenance.
/// Uses a leading NUL byte so it can never collide with a real filesystem path.
const UNSCOPED_REPO_KEY: &str = "\0unscoped";

fn fairness_repo_key(provenance: &JobProvenance) -> &str {
    provenance.location_key().unwrap_or(UNSCOPED_REPO_KEY)
}

pub(super) fn active_repo_counts(holders: &[Holder]) -> BTreeMap<&str, usize> {
    let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
    for holder in holders {
        *counts
            .entry(fairness_repo_key(&holder.provenance))
            .or_insert(0) += 1;
    }
    counts
}

impl GateState {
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

    pub(super) fn heavy_selection_key(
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

    pub(super) fn record_heavy_repo_service(&mut self, provenance: &JobProvenance, quantum: usize) {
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
}

#[cfg(test)]
mod tests {
    use super::super::tests::test_budget;
    use super::super::{GateEvent, GateState, QueuedRequest};
    use crate::core::types::{JobProvenance, PriorityClass, PriorityPolicyConfig, SlotRole};
    use std::time::Duration;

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
}
