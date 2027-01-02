use crate::core::types::{
    AdmissionHoldReason, ConcurrencyConfig, ConcurrencyObservation, ConcurrencyState,
    MemoryPressure, TelemetrySnapshot, ThermalState,
};

/// Calibrated Linux cgroup v2 CFS throttle saturation threshold (`delta_nr_throttled / delta_nr_periods`).
/// Sustained throttling at or above this ratio across `shrink_dwell` contracts concurrency.
pub const CFS_THROTTLE_SATURATION_THRESHOLD: f64 = 0.5;

/// Pure hazard evaluator returning an immediate 0s admission hold reason when memory pressure,
/// available memory, swap-out rate, or thermal state cross safety limits.
fn evaluate_hold_reason(
    snap: &TelemetrySnapshot,
    avail_mem_pct: Option<f64>,
    inst_swapout_mib_per_s: f64,
    cfg: &ConcurrencyConfig,
) -> Option<AdmissionHoldReason> {
    if snap.memory_pressure == MemoryPressure::Critical {
        return Some(AdmissionHoldReason::MemoryPressureCritical);
    }
    if snap.thermal_state == ThermalState::Critical {
        return Some(AdmissionHoldReason::ThermalCritical);
    }
    if snap.memory_pressure == MemoryPressure::Warning {
        return Some(AdmissionHoldReason::MemoryPressureWarning);
    }
    if avail_mem_pct.is_some_and(|pct| pct < cfg.hold_avail_mem_max) {
        return Some(AdmissionHoldReason::LowAvailableMemory);
    }
    if inst_swapout_mib_per_s >= cfg.hold_swapout_mib_per_s {
        return Some(AdmissionHoldReason::SwapoutSurge);
    }
    if snap.thermal_state == ThermalState::Serious {
        return Some(AdmissionHoldReason::ThermalSerious);
    }
    None
}

/// Pure closed-loop headroom concurrency controller step adjusting `target_limit` across
/// `min_slots..=max_slots` with immediate 0s hold/clamp, clean-dwell recovery, additive
/// +1 expansion after `expand_dwell` once `launch_cooldown` elapses, additive -1 contraction
/// after `shrink_dwell`, and a wide CPU deadband.
pub(super) fn step_concurrency(
    prev: ConcurrencyState,
    snap: &TelemetrySnapshot,
    avail_mem_pct: Option<f64>,
    inst_swapout_mib_per_s: f64,
    obs: ConcurrencyObservation,
    cfg: &ConcurrencyConfig,
) -> ConcurrencyState {
    let now = snap.timestamp_ms;
    let min_slots = cfg.min_slots.max(1);
    let max_slots = cfg.max_slots.max(min_slots);
    let target_limit = prev.target_limit.clamp(min_slots, max_slots);

    // 1. Immediate 0s hold & clamp on memory/swapout/thermal hazards (running holders finish).
    if let Some(reason) = evaluate_hold_reason(snap, avail_mem_pct, inst_swapout_mib_per_s, cfg) {
        return ConcurrencyState {
            target_limit: min_slots,
            hold_reason: Some(reason),
            expand_since_ms: None,
            shrink_since_ms: None,
            recovery_since_ms: None,
            idle_since_ms: None,
        };
    }

    // 2. Clean-dwell recovery from an active hold, resuming cleanly at `min_slots`.
    if let Some(prev_hold) = prev.hold_reason {
        let recovery_since = prev.recovery_since_ms.unwrap_or(now);
        if now.saturating_sub(recovery_since) >= cfg.recovery_dwell_ms() {
            return ConcurrencyState {
                target_limit: min_slots,
                hold_reason: None,
                expand_since_ms: None,
                shrink_since_ms: None,
                recovery_since_ms: None,
                idle_since_ms: None,
            };
        }
        return ConcurrencyState {
            target_limit: min_slots,
            hold_reason: Some(prev_hold),
            expand_since_ms: None,
            shrink_since_ms: None,
            recovery_since_ms: Some(recovery_since),
            idle_since_ms: None,
        };
    }

    // 3. Idle pool: never expand while idle; decay target_limit back to `min_slots` after
    //    `expand_dwell` of sustained idleness so future bursts start without overshoot.
    if obs.active_heavy == 0 && obs.queued_heavy == 0 {
        let idle_since = prev.idle_since_ms.unwrap_or(now);
        let next_target = if target_limit > min_slots
            && now.saturating_sub(idle_since) >= cfg.expand_dwell_ms()
        {
            min_slots
        } else {
            target_limit
        };
        return ConcurrencyState {
            target_limit: next_target,
            hold_reason: None,
            expand_since_ms: None,
            shrink_since_ms: None,
            recovery_since_ms: None,
            idle_since_ms: Some(idle_since),
        };
    }

    let cpu_util_pct = snap.cpu_utilization.map(|u| (u * 100.0).clamp(0.0, 100.0));
    let cfs_throttled = snap
        .cgroup_cpu_throttle_ratio
        .is_some_and(|ratio| ratio >= CFS_THROTTLE_SATURATION_THRESHOLD);

    // 4. Additive contraction (-1 after `shrink_dwell`) when host CPU > `shrink_cpu_min`
    //    or Linux cgroup v2 CFS throttling saturates (`delta_nr_throttled / delta_nr_periods >= 0.5`).
    if cpu_util_pct.is_some_and(|pct| pct > cfg.shrink_cpu_min) || cfs_throttled {
        if target_limit > min_slots {
            let shrink_since = prev.shrink_since_ms.unwrap_or(now);
            if now.saturating_sub(shrink_since) >= cfg.shrink_dwell_ms() {
                return ConcurrencyState {
                    target_limit: target_limit.saturating_sub(1).max(min_slots),
                    hold_reason: None,
                    expand_since_ms: None,
                    shrink_since_ms: None,
                    recovery_since_ms: None,
                    idle_since_ms: None,
                };
            }
            return ConcurrencyState {
                target_limit,
                hold_reason: None,
                expand_since_ms: None,
                shrink_since_ms: Some(shrink_since),
                recovery_since_ms: None,
                idle_since_ms: None,
            };
        }
        return ConcurrencyState {
            target_limit,
            hold_reason: None,
            expand_since_ms: None,
            shrink_since_ms: None,
            recovery_since_ms: None,
            idle_since_ms: None,
        };
    }

    // 5. Additive expansion (+1 after `expand_dwell` once `launch_cooldown` has elapsed)
    //    when host headroom is clear and heavy slots are currently utilized.
    let cooldown_remaining_ms = obs.last_heavy_grant_at_ms.map_or(0, |last| {
        cfg.launch_cooldown_ms()
            .saturating_sub(now.saturating_sub(last))
    });
    let cpu_has_headroom = match cpu_util_pct {
        Some(pct) => pct <= cfg.expand_cpu_max,
        None => obs.has_low_cpu_or_opaque_holder,
    };
    let mem_has_headroom = avail_mem_pct.is_none_or(|pct| pct >= cfg.expand_avail_mem_min);
    let pressure_clean =
        snap.memory_pressure == MemoryPressure::Normal && snap.thermal_state <= ThermalState::Fair;
    let has_demand = obs.active_heavy > 0
        && obs.active_heavy >= target_limit
        && (obs.queued_heavy > 0 || obs.has_low_cpu_or_opaque_holder);

    if target_limit < max_slots
        && cpu_has_headroom
        && mem_has_headroom
        && pressure_clean
        && has_demand
    {
        let expand_since = match (prev.expand_since_ms, obs.last_heavy_grant_at_ms) {
            (Some(since), Some(grant_ts)) if since >= grant_ts => since,
            (Some(since), None) => since,
            _ => now,
        };
        if now.saturating_sub(expand_since) >= cfg.expand_dwell_ms() && cooldown_remaining_ms == 0 {
            return ConcurrencyState {
                target_limit: (target_limit + 1).min(max_slots),
                hold_reason: None,
                expand_since_ms: None,
                shrink_since_ms: None,
                recovery_since_ms: None,
                idle_since_ms: None,
            };
        }
        return ConcurrencyState {
            target_limit,
            hold_reason: None,
            expand_since_ms: Some(expand_since),
            shrink_since_ms: None,
            recovery_since_ms: None,
            idle_since_ms: None,
        };
    }

    // 6. Wide deadband (`expand_cpu_max < cpu <= shrink_cpu_min`) or unutilized slots: hold steady.
    ConcurrencyState {
        target_limit,
        hold_reason: None,
        expand_since_ms: None,
        shrink_since_ms: None,
        recovery_since_ms: None,
        idle_since_ms: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::budget::{AdmissionBlockReason, PolicyOverrideSet, compute_budget};
    use crate::core::pressure::{ControllerState, step, step_with_observation, warm_policy};
    use crate::core::scheduler::{GateState, QueuedRequest};
    use crate::core::test_helpers::*;
    use crate::core::types::{JobProvenance, PressureState, PriorityClass};

    #[test]
    fn memory_warning_triggers_immediate_0s_hold_and_recovers_after_5s_clean_dwell() {
        let topo = sample_topology();
        let cfg = warm_policy();
        let mut snap = nominal_telemetry(0);
        snap.cpu_utilization = Some(0.10);

        let ctrl = ControllerState::new(&snap, &topo, &cfg);
        assert_eq!(ctrl.state, PressureState::Normal);
        assert_eq!(ctrl.concurrency.hold_reason, None);
        assert_eq!(ctrl.concurrency.target_limit, 1);

        // Warning memory pressure triggers an immediate 0s hold on the very first sample.
        snap.timestamp_ms = 1_000;
        snap.memory_pressure = MemoryPressure::Warning;
        snap.raw_pressure_level = 2;
        let ctrl = step(&ctrl, &snap, &topo, &cfg);
        assert_eq!(ctrl.state, PressureState::Pressured);
        assert_eq!(
            ctrl.concurrency.hold_reason,
            Some(AdmissionHoldReason::MemoryPressureWarning)
        );
        let held_budget =
            compute_budget(&topo, &ctrl, &cfg, &PolicyOverrideSet::default(), 0, None);
        assert_eq!(held_budget.heavy_slot_limit, 0);
        assert!(matches!(
            held_budget.admission_block_reason,
            Some(AdmissionBlockReason::PressureHold {
                state: PressureState::Pressured,
                ..
            })
        ));

        // Clean telemetry starts 5s recovery dwell at t = 2s.
        snap.memory_pressure = MemoryPressure::Normal;
        snap.raw_pressure_level = 1;
        let mut ctrl = ctrl;
        for sec in 2..=6 {
            snap.timestamp_ms = sec * 1_000;
            ctrl = step(&ctrl, &snap, &topo, &cfg);
            assert_eq!(
                ctrl.concurrency.hold_reason,
                Some(AdmissionHoldReason::MemoryPressureWarning),
                "must stay held during 5s recovery dwell at t={sec}s"
            );
        }

        // At t = 7s (5 full seconds since clean telemetry began at t = 2s): hold clears!
        snap.timestamp_ms = 7_000;
        ctrl = step(&ctrl, &snap, &topo, &cfg);
        assert_eq!(ctrl.concurrency.hold_reason, None);
        assert_eq!(ctrl.state, PressureState::Normal);
        assert_eq!(ctrl.concurrency.target_limit, cfg.concurrency.min_slots);
        let recovered_budget =
            compute_budget(&topo, &ctrl, &cfg, &PolicyOverrideSet::default(), 0, None);
        assert_eq!(recovered_budget.heavy_slot_limit, cfg.concurrency.min_slots);
        assert_eq!(recovered_budget.admission_block_reason, None);
    }

    #[test]
    fn immediate_0s_hold_fires_for_low_avail_mem_swapout_surge_and_thermal() {
        let topo = sample_topology();
        let cfg = warm_policy();

        // 1. Available memory < 20% -> immediate 0s hold.
        let mut snap = nominal_telemetry(0);
        let ctrl = ControllerState::new(&snap, &topo, &cfg);
        snap.timestamp_ms = 1_000;
        snap.memorystatus_level = Some(19);
        let held = step(&ctrl, &snap, &topo, &cfg);
        assert_eq!(
            held.concurrency.hold_reason,
            Some(AdmissionHoldReason::LowAvailableMemory)
        );
        assert_eq!(held.state, PressureState::Pressured);

        // 2. Swapout surge >= 16 MiB/s -> immediate 0s hold, clears after 5s clean dwell.
        let mut swap_snap = nominal_telemetry(0);
        let swap_ctrl = ControllerState::new(&swap_snap, &topo, &cfg);
        swap_snap.timestamp_ms = 1_000;
        swap_snap.swapouts += 150 * PAGES_PER_MIB_16K; // 150 MiB/s
        let held_swap = step(&swap_ctrl, &swap_snap, &topo, &cfg);
        assert_eq!(
            held_swap.concurrency.hold_reason,
            Some(AdmissionHoldReason::SwapoutSurge)
        );
        // Stop swapouts immediately -> recovers in 5s clean dwell (no 60s EWMA lockup).
        let mut c = held_swap;
        for sec in 2..=7 {
            swap_snap.timestamp_ms = sec * 1_000;
            c = step(&c, &swap_snap, &topo, &cfg);
        }
        assert_eq!(c.concurrency.hold_reason, None);
        assert_eq!(c.state, PressureState::Normal);

        // 3. Thermal Serious and Critical -> immediate 0s hold.
        let mut therm = nominal_telemetry(0);
        let t_ctrl = ControllerState::new(&therm, &topo, &cfg);
        therm.timestamp_ms = 1_000;
        therm.thermal_state = ThermalState::Serious;
        let held_serious = step(&t_ctrl, &therm, &topo, &cfg);
        assert_eq!(
            held_serious.concurrency.hold_reason,
            Some(AdmissionHoldReason::ThermalSerious)
        );
        assert_eq!(held_serious.state, PressureState::Pressured);

        therm.timestamp_ms = 2_000;
        therm.thermal_state = ThermalState::Critical;
        let held_crit = step(&held_serious, &therm, &topo, &cfg);
        assert_eq!(
            held_crit.concurrency.hold_reason,
            Some(AdmissionHoldReason::ThermalCritical)
        );
        assert_eq!(held_crit.state, PressureState::Critical);
    }

    #[test]
    fn kernel_critical_escalates_immediately() {
        let topo = sample_topology();
        let cfg = warm_policy();
        let snap0 = nominal_telemetry(0);
        let ctrl = ControllerState::new(&snap0, &topo, &cfg);
        assert_eq!(ctrl.state, PressureState::Normal);

        let mut crit = nominal_telemetry(1_000);
        crit.memory_pressure = MemoryPressure::Critical;
        crit.raw_pressure_level = 4;
        let ctrl = step(&ctrl, &crit, &topo, &cfg);
        assert_eq!(ctrl.state, PressureState::Critical);
        assert_eq!(
            ctrl.concurrency.hold_reason,
            Some(AdmissionHoldReason::MemoryPressureCritical)
        );
    }

    #[test]
    fn zero_overshoot_on_10_client_simultaneous_arrival_with_3s_cpu_ramp() {
        let topo = sample_topology();
        let cfg = warm_policy();
        let mut snap = nominal_telemetry(0);
        snap.cpu_utilization = Some(0.05);
        let mut ctrl = ControllerState::new(&snap, &topo, &cfg);
        let mut gate = GateState::new();

        // 10 local heavy builds arrive simultaneously at t = 0.
        let budget0 = compute_budget(&topo, &ctrl, &cfg, &PolicyOverrideSet::default(), 0, None);
        for id in 1..=10u64 {
            let req = QueuedRequest {
                id,
                pid: 2000 + id as u32,
                command: format!("cargo build #{id}"),
                enqueued_at_ms: 0,
                priority_class: PriorityClass::Normal,
                task_epoch_ms: 0,
                provenance: JobProvenance {
                    tool: Some("cargo".to_string()),
                    ..JobProvenance::default()
                },
                blocked_by: None,
                fast_lane_hint: false,
            };
            let (next_gate, _) = gate.enqueue(
                req,
                &budget0,
                0,
                &cfg.priority,
                &cfg.health.opaque_worker_tools,
            );
            gate = next_gate;
        }
        assert_eq!(gate.active_holders.len(), 1);
        assert_eq!(gate.queue.len(), 9);

        let mut peak_heavy = gate.active_holders.len();
        let mut prev_budget = budget0;
        // Simulate 20s where holder #1 ramps CPU over 3s (35%, 65%, 95%) and stays at 95%.
        for sec in 1..=20u64 {
            snap.timestamp_ms = sec * 1_000;
            snap.cpu_utilization = Some(match sec {
                1 => 0.35,
                2 => 0.65,
                _ => 0.95,
            });
            let obs = gate.concurrency_observation(cfg.concurrency.opaque_worker_cpu_max);
            ctrl = step_with_observation(&ctrl, &snap, &topo, &cfg, obs);
            let budget = compute_budget(
                &topo,
                &ctrl,
                &cfg,
                &PolicyOverrideSet::default(),
                gate.active_holders.len(),
                gate.queue_head_wait_ms(snap.timestamp_ms),
            );
            let (next_gate, _) = gate.on_budget_update(
                Some(&prev_budget),
                &budget,
                snap.timestamp_ms,
                &cfg.priority,
                &cfg.health.opaque_worker_tools,
            );
            gate = next_gate;
            prev_budget = budget;
            peak_heavy = peak_heavy.max(gate.active_holders.len());
        }

        assert_eq!(
            peak_heavy, 1,
            "10-client burst with 3s saturating ramp must keep PeakHeavy == 1"
        );
        assert_eq!(ctrl.concurrency.target_limit, 1);
    }

    #[test]
    fn opaque_worker_expands_additively_to_max_slots_without_idle_overshoot() {
        let topo = sample_topology();
        let cfg = warm_policy();
        let mut snap = nominal_telemetry(0);
        snap.cpu_utilization = Some(0.05);
        let mut ctrl = ControllerState::new(&snap, &topo, &cfg);
        let mut gate = GateState::new();

        // While completely idle for 30s, target_limit must NOT overshoot min_slots.
        for sec in 1..=30u64 {
            snap.timestamp_ms = sec * 1_000;
            let obs = gate.concurrency_observation(cfg.concurrency.opaque_worker_cpu_max);
            ctrl = step_with_observation(&ctrl, &snap, &topo, &cfg, obs);
            assert_eq!(ctrl.concurrency.target_limit, 1);
        }

        // Enqueue 6 opaque-worker `nix build` jobs at t = 30s.
        let t0 = 30_000u64;
        let mut prev_budget =
            compute_budget(&topo, &ctrl, &cfg, &PolicyOverrideSet::default(), 0, None);
        for id in 1..=6u64 {
            let req = QueuedRequest {
                id,
                pid: 3000 + id as u32,
                command: format!("nix build .#pkg-{id}"),
                enqueued_at_ms: t0,
                priority_class: PriorityClass::Normal,
                task_epoch_ms: t0,
                provenance: JobProvenance {
                    tool: Some("nix".to_string()),
                    ..JobProvenance::default()
                },
                blocked_by: None,
                fast_lane_hint: false,
            };
            let (next_gate, _) = gate.enqueue(
                req,
                &prev_budget,
                t0,
                &cfg.priority,
                &cfg.health.opaque_worker_tools,
            );
            gate = next_gate;
        }
        assert_eq!(gate.active_holders.len(), 1);

        // Remote opaque workers use 2% local CPU each (total <= 13% <= 60%).
        // Expect additive +1 expansion to max_slots = 4 with >= 5s spacing between grants.
        let mut grant_times = vec![t0];
        for sec in 31..=65u64 {
            let now = sec * 1_000;
            snap.timestamp_ms = now;
            snap.cpu_utilization = Some(0.05 + 0.02 * gate.active_holders.len() as f64);
            let obs = gate.concurrency_observation(cfg.concurrency.opaque_worker_cpu_max);
            ctrl = step_with_observation(&ctrl, &snap, &topo, &cfg, obs);
            let budget = compute_budget(
                &topo,
                &ctrl,
                &cfg,
                &PolicyOverrideSet::default(),
                gate.active_holders.len(),
                gate.queue_head_wait_ms(now),
            );
            let prev_active = gate.active_holders.len();
            let (next_gate, _) = gate.on_budget_update(
                Some(&prev_budget),
                &budget,
                now,
                &cfg.priority,
                &cfg.health.opaque_worker_tools,
            );
            if next_gate.active_holders.len() > prev_active {
                grant_times.push(now);
            }
            gate = next_gate;
            prev_budget = budget;
        }

        assert_eq!(ctrl.concurrency.target_limit, 4);
        assert_eq!(gate.active_holders.len(), 4);
        assert_eq!(grant_times.len(), 4);
        for pair in grant_times.windows(2) {
            assert!(
                pair[1] - pair[0] >= 5_000,
                "grants must respect >= 5s launch cooldown: {grant_times:?}"
            );
        }
    }

    #[test]
    fn steady_30_pct_multi_job_workload_holds_deadband_with_zero_oscillation() {
        let topo = sample_topology();
        let cfg = warm_policy();
        let mut snap = nominal_telemetry(0);
        snap.cpu_utilization = Some(0.05);
        let mut ctrl = ControllerState::new(&snap, &topo, &cfg);
        let mut gate = GateState::new();

        // Enqueue 4 steady 30%-CPU jobs at t = 0.
        let mut prev_budget =
            compute_budget(&topo, &ctrl, &cfg, &PolicyOverrideSet::default(), 0, None);
        for id in 1..=4u64 {
            let req = QueuedRequest {
                id,
                pid: 4000 + id as u32,
                command: format!("steady-30pct-{id}"),
                enqueued_at_ms: 0,
                priority_class: PriorityClass::Normal,
                task_epoch_ms: 0,
                provenance: JobProvenance::default(),
                blocked_by: None,
                fast_lane_hint: false,
            };
            let (next_gate, _) = gate.enqueue(
                req,
                &prev_budget,
                0,
                &cfg.priority,
                &cfg.health.opaque_worker_tools,
            );
            gate = next_gate;
        }

        let mut limit_changes = 0usize;
        let mut reversals = 0usize;
        let mut last_dir: i8 = 0;

        for sec in 1..=60u64 {
            let now = sec * 1_000;
            snap.timestamp_ms = now;
            // 5% OS baseline + 30% per active job:
            // 1 job -> 35% (<= 60%, expands 1 -> 2)
            // 2 jobs -> 65% (inside 60%..=90% deadband -> steady!)
            snap.cpu_utilization = Some(0.05 + 0.30 * gate.active_holders.len() as f64);
            let prev_limit = ctrl.concurrency.target_limit;
            let obs = gate.concurrency_observation(cfg.concurrency.opaque_worker_cpu_max);
            ctrl = step_with_observation(&ctrl, &snap, &topo, &cfg, obs);
            if ctrl.concurrency.target_limit != prev_limit {
                let dir = if ctrl.concurrency.target_limit > prev_limit {
                    1
                } else {
                    -1
                };
                if last_dir != 0 && dir != last_dir {
                    reversals += 1;
                }
                last_dir = dir;
                limit_changes += 1;
            }
            let budget = compute_budget(
                &topo,
                &ctrl,
                &cfg,
                &PolicyOverrideSet::default(),
                gate.active_holders.len(),
                gate.queue_head_wait_ms(now),
            );
            let (next_gate, _) = gate.on_budget_update(
                Some(&prev_budget),
                &budget,
                now,
                &cfg.priority,
                &cfg.health.opaque_worker_tools,
            );
            gate = next_gate;
            prev_budget = budget;
        }

        assert_eq!(ctrl.concurrency.target_limit, 2);
        assert_eq!(gate.active_holders.len(), 2);
        assert_eq!(
            limit_changes, 1,
            "expected exactly one transition (1 -> 2) then steady deadband"
        );
        assert_eq!(reversals, 0, "expected zero oscillation reversals");
    }

    #[test]
    fn cpu_above_90_pct_contracts_additively_after_3s_shrink_dwell() {
        let topo = sample_topology();
        let cfg = warm_policy();
        let mut snap = nominal_telemetry(0);
        snap.cpu_utilization = Some(0.95);

        let mut ctrl = ControllerState::new(&snap, &topo, &cfg);
        ctrl.concurrency.target_limit = 3;
        let obs = ConcurrencyObservation {
            active_heavy: 3,
            queued_heavy: 1,
            has_low_cpu_or_opaque_holder: false,
            last_heavy_grant_at_ms: Some(0),
        };

        // Start shrink dwell at t = 1s; must NOT shrink before 3s elapsed (t = 1..3s).
        for sec in 1..=3u64 {
            snap.timestamp_ms = sec * 1_000;
            ctrl = step_with_observation(&ctrl, &snap, &topo, &cfg, obs);
            assert_eq!(
                ctrl.concurrency.target_limit, 3,
                "must wait 3s shrink_dwell before contracting at t={sec}s"
            );
        }

        // At t = 4s (3 full seconds of >90% CPU): contracts 3 -> 2.
        snap.timestamp_ms = 4_000;
        ctrl = step_with_observation(&ctrl, &snap, &topo, &cfg, obs);
        assert_eq!(ctrl.concurrency.target_limit, 2);
    }

    #[test]
    fn cfs_throttle_saturation_contracts_after_shrink_dwell_and_filters_transient_jitter() {
        let topo = sample_topology();
        let cfg = warm_policy();
        let mut snap = nominal_telemetry(0);
        // Host-wide CPU looks low (25% on a 12-core box), but cgroup CFS quota is saturated.
        snap.cpu_utilization = Some(0.25);
        snap.cgroup_cpu_throttle_ratio = Some(0.8);

        let mut ctrl = ControllerState::new(&snap, &topo, &cfg);
        ctrl.concurrency.target_limit = 3;
        let obs = ConcurrencyObservation {
            active_heavy: 3,
            queued_heavy: 1,
            has_low_cpu_or_opaque_holder: false,
            last_heavy_grant_at_ms: Some(0),
        };

        // Single-tick transient throttle spike (t = 1s), then drops below 0.5 at t = 2s -> no shrink.
        snap.timestamp_ms = 1_000;
        ctrl = step_with_observation(&ctrl, &snap, &topo, &cfg, obs);
        assert_eq!(ctrl.concurrency.target_limit, 3);
        assert_eq!(ctrl.concurrency.shrink_since_ms, Some(1_000));

        snap.timestamp_ms = 2_000;
        snap.cgroup_cpu_throttle_ratio = Some(0.49);
        ctrl = step_with_observation(&ctrl, &snap, &topo, &cfg, obs);
        assert_eq!(ctrl.concurrency.target_limit, 3);
        assert_eq!(ctrl.concurrency.shrink_since_ms, None);

        // Sustained CFS throttling >= 0.5 starting at t = 3s contracts after 3s shrink_dwell (t = 6s).
        snap.cgroup_cpu_throttle_ratio = Some(0.8);
        for sec in 3..=5u64 {
            snap.timestamp_ms = sec * 1_000;
            ctrl = step_with_observation(&ctrl, &snap, &topo, &cfg, obs);
            assert_eq!(
                ctrl.concurrency.target_limit, 3,
                "must wait shrink_dwell before contracting at t={sec}s"
            );
        }
        snap.timestamp_ms = 6_000;
        ctrl = step_with_observation(&ctrl, &snap, &topo, &cfg, obs);
        assert_eq!(ctrl.concurrency.target_limit, 2);
        assert_eq!(ctrl.signals(&cfg).cgroup_cpu_throttle_ratio, Some(0.8));
        assert!(
            ctrl.reasons(&cfg)
                .iter()
                .any(|r| r.contains("cgroup CFS throttled")),
            "expected CFS throttle reason, got {:?}",
            ctrl.reasons(&cfg)
        );
    }
}
