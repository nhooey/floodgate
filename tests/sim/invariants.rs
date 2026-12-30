use crate::engine::{GIB_U64, apple_silicon_topology, default_sim_policy};
use floodgate::core::{
    AdmissionHoldReason, ControllerState, DurationEstimator, FastLanePauseReason, GateEvent,
    GateState, JobProvenance, MemoryPressure, PolicyOverrideSet, PriorityClass, QueuedRequest,
    SlotRole, TelemetrySnapshot, ThermalState, compute_budget, step_with_observation,
};
use proptest::prelude::*;
use std::collections::BTreeSet;
use std::time::Duration;

#[derive(Debug, Clone)]
enum TraceStep {
    Enqueue {
        priority: PriorityClass,
        repo_idx: u8,
        fast_lane_hint: bool,
    },
    Release {
        pick: u8,
    },
    Telemetry {
        dt_ms: u64,
        cpu_pct: u8,
        avail_mem_pct: u8,
        pressure: MemoryPressure,
        swapout_pages_delta: u64,
    },
}

fn arb_priority() -> impl Strategy<Value = PriorityClass> {
    prop_oneof![
        Just(PriorityClass::Interactive),
        Just(PriorityClass::Normal),
        Just(PriorityClass::Batch),
        Just(PriorityClass::Idle),
    ]
}

fn arb_pressure() -> impl Strategy<Value = MemoryPressure> {
    prop_oneof![
        7 => Just(MemoryPressure::Normal),
        2 => Just(MemoryPressure::Warning),
        1 => Just(MemoryPressure::Critical),
    ]
}

fn arb_trace_step() -> impl Strategy<Value = TraceStep> {
    prop_oneof![
        4 => (arb_priority(), 0u8..4, any::<bool>()).prop_map(
            |(priority, repo_idx, fast_lane_hint)| TraceStep::Enqueue {
                priority,
                repo_idx,
                fast_lane_hint,
            }
        ),
        3 => (0u8..16).prop_map(|pick| TraceStep::Release { pick }),
        4 => (500u64..=8_000, 0u8..=100, 5u8..=90, arb_pressure(), 0u64..=2_000).prop_map(
            |(dt_ms, cpu_pct, avail_mem_pct, pressure, swapout_pages_delta)| {
                TraceStep::Telemetry {
                    dt_ms,
                    cpu_pct,
                    avail_mem_pct,
                    pressure,
                    swapout_pages_delta,
                }
            }
        ),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn scheduler_invariants_hold_under_randomized_arrival_and_telemetry_traces(
        max_slots in 1usize..=6,
        fast_lane_max_slots in 0usize..=3,
        cooldown_secs in 0u64..=8,
        steps in prop::collection::vec(arb_trace_step(), 10..60),
    ) {
        let topo = apple_silicon_topology();
        let mut cfg = default_sim_policy();
        cfg.concurrency.min_slots = 1;
        cfg.concurrency.max_slots = max_slots;
        cfg.concurrency.fast_lane_max_slots = fast_lane_max_slots;
        cfg.concurrency.launch_cooldown = Duration::from_secs(cooldown_secs);
        cfg.concurrency.fast_lane_demote_after = Duration::from_secs(10);
        let overrides = PolicyOverrideSet::default();

        let mut now_ms = 1_000u64;
        let mut snap = TelemetrySnapshot {
            timestamp_ms: now_ms,
            memory_pressure: MemoryPressure::Normal,
            thermal_state: ThermalState::Nominal,
            cpu_utilization: Some(0.10),
            page_size_bytes: 16_384,
            raw_pressure_level: 1,
            memorystatus_level: Some(75),
            available_memory_pct_override: Some(75.0),
            swapfile_limit: 100,
            swapfile_size_max: GIB_U64,
            vm_volume_free_bytes: 176 * GIB_U64,
            ..TelemetrySnapshot::default()
        };

        let mut ctrl = ControllerState::new(&snap, &topo, &cfg);
        let mut gate = GateState::new();
        let mut budget = compute_budget(&topo, &ctrl, &cfg, &overrides, 0, None);
        let mut next_id = 1u64;
        let mut last_heavy_grant_ms: Option<u64> = None;
        let mut active_demoted_ids: BTreeSet<u64> = BTreeSet::new();

        for step in steps {
            match step {
                TraceStep::Enqueue {
                    priority,
                    repo_idx,
                    fast_lane_hint,
                } => {
                    let id = next_id;
                    next_id += 1;
                    let req = QueuedRequest {
                        id,
                        pid: 20_000 + id as u32,
                        command: if fast_lane_hint {
                            "cargo check".to_string()
                        } else {
                            "cargo build".to_string()
                        },
                        enqueued_at_ms: now_ms,
                        priority_class: priority,
                        task_epoch_ms: now_ms,
                        provenance: JobProvenance {
                            repo_root: Some(format!("/work/repo-{repo_idx}")),
                            tool: Some("cargo".to_string()),
                            subcommand: Some(if fast_lane_hint { "check" } else { "build" }.to_string()),
                            ..JobProvenance::default()
                        },
                        blocked_by: None,
                        fast_lane_hint,
                    };
                    let (next_gate, events) = gate.enqueue(
                        req,
                        &budget,
                        now_ms,
                        &cfg.priority,
                        &cfg.health.opaque_worker_tools,
                    );
                    gate = next_gate;

                    for ev in &events {
                        if let GateEvent::Grant { role: SlotRole::Primary, .. } = ev {
                            prop_assert!(
                                gate.active_holders.len() <= max_slots,
                                "Primary grant pushed active_holders={} above max_slots={max_slots}",
                                gate.active_holders.len()
                            );
                            if let Some(prev_grant) = last_heavy_grant_ms {
                                prop_assert!(
                                    now_ms.saturating_sub(prev_grant) >= cfg.concurrency.launch_cooldown_ms(),
                                    "heavy grant at {now_ms}ms violated launch_cooldown after {prev_grant}ms"
                                );
                            }
                            last_heavy_grant_ms = Some(now_ms);
                        }
                        if snap.memory_pressure == MemoryPressure::Critical {
                            prop_assert!(
                                !matches!(ev, GateEvent::Grant { .. }),
                                "MemoryPressure::Critical must block all grants, got {ev:?}"
                            );
                        }
                    }
                }
                TraceStep::Release { pick } => {
                    let live_ids: Vec<u64> = gate
                        .active_holders
                        .iter()
                        .chain(gate.fast_lane_holders.iter())
                        .map(|h| h.id)
                        .collect();
                    if !live_ids.is_empty() {
                        let victim = live_ids[usize::from(pick) % live_ids.len()];
                        active_demoted_ids.remove(&victim);
                        let (next_gate, events) = gate.release(
                            victim,
                            &budget,
                            now_ms,
                            &cfg.priority,
                            &cfg.health.opaque_worker_tools,
                        );
                        gate = next_gate;
                        for ev in &events {
                            if let GateEvent::Grant { role: SlotRole::Primary, .. } = ev {
                                prop_assert!(
                                    gate.active_holders.len() <= max_slots,
                                    "Primary grant on release pushed active_holders={} above max_slots={max_slots}",
                                    gate.active_holders.len()
                                );
                                if let Some(prev_grant) = last_heavy_grant_ms {
                                    prop_assert!(
                                        now_ms.saturating_sub(prev_grant) >= cfg.concurrency.launch_cooldown_ms(),
                                        "heavy grant after release at {now_ms}ms violated launch_cooldown after {prev_grant}ms"
                                    );
                                }
                                last_heavy_grant_ms = Some(now_ms);
                            }
                            if snap.memory_pressure == MemoryPressure::Critical {
                                prop_assert!(
                                    !matches!(ev, GateEvent::Grant { .. }),
                                    "MemoryPressure::Critical must block all grants on release, got {ev:?}"
                                );
                            }
                        }
                    }
                }
                TraceStep::Telemetry {
                    dt_ms,
                    cpu_pct,
                    avail_mem_pct,
                    pressure,
                    swapout_pages_delta,
                } => {
                    now_ms += dt_ms;
                    snap.timestamp_ms = now_ms;
                    snap.cpu_utilization = Some(f64::from(cpu_pct) / 100.0);
                    snap.memory_pressure = pressure;
                    snap.raw_pressure_level = match pressure {
                        MemoryPressure::Normal => 1,
                        MemoryPressure::Warning => 2,
                        MemoryPressure::Critical => 4,
                    };
                    snap.memorystatus_level = Some(u64::from(avail_mem_pct));
                    snap.available_memory_pct_override = Some(f64::from(avail_mem_pct));
                    snap.swapouts = snap.swapouts.saturating_add(swapout_pages_delta);

                    let obs = gate.concurrency_observation(cfg.concurrency.opaque_worker_cpu_max);
                    ctrl = step_with_observation(&ctrl, &snap, &topo, &cfg, obs);
                    let prev_budget = budget.clone();
                    budget = compute_budget(
                        &topo,
                        &ctrl,
                        &cfg,
                        &overrides,
                        gate.active_holders.len(),
                        gate.queue_head_wait_ms(now_ms),
                    );

                    // Invariant 4: Critical memory pressure immediately blocks all admissions.
                    if pressure == MemoryPressure::Critical {
                        prop_assert_eq!(
                            ctrl.concurrency.hold_reason,
                            Some(AdmissionHoldReason::MemoryPressureCritical)
                        );
                        prop_assert_eq!(budget.heavy_slot_limit, 0);
                        if fast_lane_max_slots > 0 {
                            prop_assert_eq!(
                                gate.fast_lane_pause_reason(&budget, now_ms),
                                Some(FastLanePauseReason::CriticalPressure)
                            );
                        }
                    }

                    let (next_gate, demoted, demote_events) = gate.demote_expired_fast_lane(
                        &budget,
                        now_ms,
                        &cfg.priority,
                        &cfg.health.opaque_worker_tools,
                    );
                    gate = next_gate;
                    for d in &demoted {
                        active_demoted_ids.insert(d.holder.id);
                    }
                    let (next_gate, budget_events) = gate.on_budget_update(
                        Some(&prev_budget),
                        &budget,
                        now_ms,
                        &cfg.priority,
                        &cfg.health.opaque_worker_tools,
                    );
                    gate = next_gate;

                    for ev in demote_events.iter().chain(budget_events.iter()) {
                        if let GateEvent::Grant { role: SlotRole::Primary, .. } = ev {
                            prop_assert!(
                                gate.active_holders.len() <= max_slots,
                                "Primary grant on tick pushed active_holders={} above max_slots={max_slots}",
                                gate.active_holders.len()
                            );
                            if let Some(prev_grant) = last_heavy_grant_ms {
                                prop_assert!(
                                    now_ms.saturating_sub(prev_grant) >= cfg.concurrency.launch_cooldown_ms(),
                                    "heavy grant on tick at {now_ms}ms violated launch_cooldown after {prev_grant}ms"
                                );
                            }
                            last_heavy_grant_ms = Some(now_ms);
                        }
                        if pressure == MemoryPressure::Critical {
                            prop_assert!(
                                !matches!(ev, GateEvent::Grant { .. }),
                                "MemoryPressure::Critical must never grant on tick, got {ev:?}"
                            );
                        }
                    }
                }
            }

            // Invariant 1: active heavy holders never exceed max_slots + currently active demoted holders.
            prop_assert!(
                gate.active_holders.len() <= max_slots + active_demoted_ids.len(),
                "active_holders={} exceeded max_slots={} + demoted={}",
                gate.active_holders.len(),
                max_slots,
                active_demoted_ids.len()
            );

            // Invariant 2: fast-lane holders never exceed max_fast_slots.
            prop_assert!(
                gate.fast_lane_holders.len() <= fast_lane_max_slots,
                "fast_lane_holders={} exceeded fast_lane_max_slots={}",
                gate.fast_lane_holders.len(),
                fast_lane_max_slots
            );
        }
    }

    #[test]
    fn finite_workload_never_starves_any_waiter(
        max_slots in 1usize..=4,
        cooldown_secs in 0u64..=5,
        requests in prop::collection::vec((arb_priority(), 0u8..4, any::<bool>()), 1..25),
    ) {
        let topo = apple_silicon_topology();
        let mut cfg = default_sim_policy();
        cfg.concurrency.min_slots = 1;
        cfg.concurrency.max_slots = max_slots;
        cfg.concurrency.launch_cooldown = Duration::from_secs(cooldown_secs);
        let overrides = PolicyOverrideSet::default();

        let mut now_ms = 1_000u64;
        let mut snap = TelemetrySnapshot {
            timestamp_ms: now_ms,
            memory_pressure: MemoryPressure::Normal,
            thermal_state: ThermalState::Nominal,
            cpu_utilization: Some(0.20),
            page_size_bytes: 16_384,
            raw_pressure_level: 1,
            memorystatus_level: Some(75),
            available_memory_pct_override: Some(75.0),
            ..TelemetrySnapshot::default()
        };
        let mut ctrl = ControllerState::new(&snap, &topo, &cfg);
        let mut gate = GateState::new();
        let mut budget = compute_budget(&topo, &ctrl, &cfg, &overrides, 0, None);

        let total_jobs = requests.len();
        let mut granted_ids: BTreeSet<u64> = BTreeSet::new();

        for (i, (priority, repo_idx, fast_lane_hint)) in requests.into_iter().enumerate() {
            let id = (i + 1) as u64;
            let req = QueuedRequest {
                id,
                pid: 30_000 + id as u32,
                command: format!("job-{id}"),
                enqueued_at_ms: now_ms,
                priority_class: priority,
                task_epoch_ms: now_ms,
                provenance: JobProvenance {
                    repo_root: Some(format!("/work/repo-{repo_idx}")),
                    tool: Some("cargo".to_string()),
                    subcommand: Some(if fast_lane_hint { "check" } else { "build" }.to_string()),
                    ..JobProvenance::default()
                },
                blocked_by: None,
                fast_lane_hint,
            };
            let (next_gate, events) = gate.enqueue(
                req,
                &budget,
                now_ms,
                &cfg.priority,
                &cfg.health.opaque_worker_tools,
            );
            gate = next_gate;
            for ev in events {
                if let GateEvent::Grant { id, .. } = ev {
                    granted_ids.insert(id);
                }
            }
        }

        // Advance simulated time in 1s steps, completing running jobs after 2s each.
        // Every finite queued waiter must eventually be admitted and complete.
        let max_steps = (total_jobs as u64) * (cooldown_secs + 4) + 30;
        for _ in 0..max_steps {
            if gate.queue.is_empty()
                && gate.active_holders.is_empty()
                && gate.fast_lane_holders.is_empty()
            {
                break;
            }
            now_ms += 1_000;
            snap.timestamp_ms = now_ms;
            let obs = gate.concurrency_observation(cfg.concurrency.opaque_worker_cpu_max);
            ctrl = step_with_observation(&ctrl, &snap, &topo, &cfg, obs);
            let prev_budget = budget.clone();
            budget = compute_budget(
                &topo,
                &ctrl,
                &cfg,
                &overrides,
                gate.active_holders.len(),
                gate.queue_head_wait_ms(now_ms),
            );

            // Release any holder that has run >= 2s.
            let done_ids: Vec<u64> = gate
                .active_holders
                .iter()
                .chain(gate.fast_lane_holders.iter())
                .filter(|h| now_ms.saturating_sub(h.acquired_at_ms) >= 2_000)
                .map(|h| h.id)
                .collect();
            for id in done_ids {
                let (next_gate, events) = gate.release(
                    id,
                    &budget,
                    now_ms,
                    &cfg.priority,
                    &cfg.health.opaque_worker_tools,
                );
                gate = next_gate;
                for ev in events {
                    if let GateEvent::Grant { id, .. } = ev {
                        granted_ids.insert(id);
                    }
                }
            }

            let (next_gate, events) = gate.on_budget_update(
                Some(&prev_budget),
                &budget,
                now_ms,
                &cfg.priority,
                &cfg.health.opaque_worker_tools,
            );
            gate = next_gate;
            for ev in events {
                if let GateEvent::Grant { id, .. } = ev {
                    granted_ids.insert(id);
                }
            }
        }

        prop_assert!(gate.queue.is_empty(), "waiters starved in queue: {:?}", gate.queue);
        prop_assert!(gate.active_holders.is_empty());
        prop_assert!(gate.fast_lane_holders.is_empty());
        prop_assert_eq!(granted_ids.len(), total_jobs);
    }

    #[test]
    fn duration_estimator_quantiles_bounded_and_monotonic(
        window in 1usize..=32,
        decay_pct in 5u32..=100,
        samples in prop::collection::vec(1u64..=3_600_000, 1..80),
        q1_pct in 0u32..=100,
        q2_pct in 0u32..=100,
    ) {
        let decay = f64::from(decay_pct) / 100.0;
        let mut est = DurationEstimator::new(window, decay);
        for &s in &samples {
            est.record("cargo:build", s);
        }

        let retained_start = samples.len().saturating_sub(window);
        let retained = &samples[retained_start..];
        let min_retained = *retained.iter().min().unwrap();
        let max_retained = *retained.iter().max().unwrap();

        prop_assert_eq!(est.sample_count("cargo:build"), retained.len());

        let (q_lo, q_hi) = if q1_pct <= q2_pct {
            (f64::from(q1_pct) / 100.0, f64::from(q2_pct) / 100.0)
        } else {
            (f64::from(q2_pct) / 100.0, f64::from(q1_pct) / 100.0)
        };

        let v_lo = est.decayed_quantile_ms("cargo:build", q_lo).unwrap();
        let v_hi = est.decayed_quantile_ms("cargo:build", q_hi).unwrap();
        let p50 = est.decayed_median_ms("cargo:build").unwrap();
        let p80 = est.decayed_p80_ms("cargo:build").unwrap();

        prop_assert!(v_lo >= min_retained && v_lo <= max_retained);
        prop_assert!(v_hi >= min_retained && v_hi <= max_retained);
        prop_assert!(v_lo <= v_hi, "quantile monotonicity failed: q({q_lo})={v_lo} > q({q_hi})={v_hi}");
        prop_assert!(p50 >= min_retained && p50 <= p80 && p80 <= max_retained);
    }
}
