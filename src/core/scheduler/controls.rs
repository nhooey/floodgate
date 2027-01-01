use super::{GateEvent, GateState, Holder, QueuedRequest};
use crate::core::budget::{PolicyOverrideSet, ResourceBudget};
use crate::core::duration::duration_key;
use crate::core::idle_gate::{IdleAdmissionRequest, IdleDenialReason, evaluate_idle_admission};
use crate::core::types::{
    HolderHealth, HolderStallState, IdleTelemetrySnapshot, PressureState, PriorityClass,
    PriorityPolicyConfig, QosTier, SlotRole, WorkerVisibility, classify_worker_visibility,
};

impl GateState {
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
}

#[cfg(test)]
mod tests {
    use super::super::FastLanePauseReason;
    use super::super::tests::test_budget;
    use super::*;
    use crate::core::types::{
        HealthPolicyConfig, HumanIdleReading, JobProvenance, PowerSource, QueueBlockReason,
    };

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
