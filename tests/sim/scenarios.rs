use crate::engine::{
    MemorySpike, SchedulingVariant, SimConfig, SimJob, default_sim_policy, run_simulation,
};
use floodgate::core::DurationEstimator;
use std::collections::VecDeque;
use std::time::Duration;

#[test]
fn s1_idle_opaque_worker_expands_additively_to_max_slots_and_beats_static_cap() {
    let jobs: Vec<SimJob> = (1..=8u64)
        .map(|id| SimJob::opaque_remote(id, 0, 120_000.0, &format!("/work/repo-{}", (id - 1) % 4)))
        .collect();

    let dyn_summary = run_simulation(&jobs, &SimConfig::default());

    let mut static_cfg = SimConfig::default();
    static_cfg.policy.concurrency.min_slots = 1;
    static_cfg.policy.concurrency.max_slots = 1;
    let static_summary = run_simulation(&jobs, &static_cfg);

    assert_eq!(dyn_summary.unfinished_jobs, 0);
    assert_eq!(static_summary.unfinished_jobs, 0);
    assert_eq!(
        dyn_summary.peak_heavy, 4,
        "remote opaque workers must expand additively to max_slots=4"
    );
    assert_eq!(dyn_summary.oom_ticks, 0);
    assert_eq!(dyn_summary.cpu_overload_ticks, 0);
    assert!(
        dyn_summary.makespan_ms < (static_summary.makespan_ms * 60) / 100,
        "dynamic expansion ({}ms) must substantially beat static 1-slot cap ({}ms)",
        dyn_summary.makespan_ms,
        static_summary.makespan_ms
    );

    // Every pair of consecutive heavy grants must respect the 5s launch cooldown.
    for pair in dyn_summary.heavy_grant_times_ms.windows(2) {
        assert!(
            pair[1].saturating_sub(pair[0]) >= 5_000,
            "grant spacing violated 5s launch_cooldown: {:?}",
            dyn_summary.heavy_grant_times_ms
        );
    }
}

#[test]
fn s2_cpu_saturated_local_zero_overload_with_5s_cooldown_and_regression_check() {
    let jobs: Vec<SimJob> = (1..=4u64)
        .map(|id| SimJob::local_heavy(id, 0, 90_000.0, &format!("/work/repo-{id}")))
        .collect();

    // Production default policy: cold start + 5s cooldown yields 0 CPU overload ticks and PeakHeavy == 1.
    let prod = run_simulation(&jobs, &SimConfig::default());
    assert_eq!(prod.unfinished_jobs, 0);
    assert_eq!(prod.peak_heavy, 1);
    assert_eq!(prod.cpu_overload_ticks, 0);
    assert_eq!(prod.oom_ticks, 0);
    assert!(
        prod.peak_cpu_demand_pct <= 100.0,
        "expected peak CPU <= 100%, got {:.1}%",
        prod.peak_cpu_demand_pct
    );

    // Dedicated regression check: starting from a warm expanded pool (target_limit=2, shrink_dwell=1s),
    // 5s launch_cooldown still prevents CPU overload (PeakHeavy == 1, 0 overload ticks), whereas
    // deliberately lowering launch_cooldown to 0s or 3s triggers immediate CPU overload ticks.
    let run_warm = |cooldown: Duration| {
        let mut cfg = SimConfig {
            policy: default_sim_policy(),
            initial_target_limit: Some(2),
            ..SimConfig::default()
        };
        cfg.policy.concurrency.shrink_dwell = Duration::from_secs(1);
        cfg.policy.concurrency.launch_cooldown = cooldown;
        run_simulation(&jobs, &cfg)
    };

    let warm_5s = run_warm(Duration::from_secs(5));
    assert_eq!(
        warm_5s.peak_heavy, 1,
        "5s cooldown must prevent second launch before shrink"
    );
    assert_eq!(warm_5s.cpu_overload_ticks, 0);

    let reg_0s = run_warm(Duration::ZERO);
    assert!(
        reg_0s.peak_heavy >= 2 && reg_0s.cpu_overload_ticks > 0,
        "lowering launch_cooldown to 0s must trigger CPU overload regression (peak={}, ovld={})",
        reg_0s.peak_heavy,
        reg_0s.cpu_overload_ticks
    );

    let reg_3s = run_warm(Duration::from_secs(3));
    assert!(
        reg_3s.peak_heavy >= 2 && reg_3s.cpu_overload_ticks > 0,
        "lowering launch_cooldown to 3s must trigger CPU overload regression (peak={}, ovld={})",
        reg_3s.peak_heavy,
        reg_3s.cpu_overload_ticks
    );
}

#[test]
fn s3_memory_pressure_spike_zero_spike_admissions_and_fast_5s_recovery() {
    let make_job = |id: u64, arrival_ms: u64| SimJob {
        id,
        arrival_ms,
        work_ms: 30_000.0,
        peak_cpu_pct: 40.0,
        peak_mem_gib: 2.0,
        cpu_ramp_ms: 3_000.0,
        mem_ramp_ms: 4_000.0,
        cpu_bound: true,
        repo: format!("/work/repo-{id}"),
        tool: "cargo".to_string(),
        subcommand: Some("build".to_string()),
        priority_class: floodgate::core::PriorityClass::Normal,
        fast_lane_hint: false,
        passthrough: false,
        same_repo_lock_penalty: false,
    };

    let jobs = vec![
        make_job(1, 0),
        make_job(2, 0),
        make_job(3, 22_000),
        make_job(4, 26_000),
        make_job(5, 35_000),
        make_job(6, 42_000),
    ];

    let spike = MemorySpike {
        start_ms: 20_000,
        end_ms: 50_000,
        extra_mem_gib: 12.16,
        swapout_mib_per_s: 150.0,
    };

    let cfg = SimConfig {
        memory_spikes: vec![spike.clone()],
        ..SimConfig::default()
    };
    let fast_rec = run_simulation(&jobs, &cfg);

    let mut legacy_cfg = SimConfig {
        memory_spikes: vec![spike],
        ..SimConfig::default()
    };
    legacy_cfg.policy.concurrency.recovery_dwell = Duration::from_secs(60);
    let legacy_rec = run_simulation(&jobs, &legacy_cfg);

    assert_eq!(fast_rec.unfinished_jobs, 0);
    assert_eq!(fast_rec.oom_ticks, 0, "must have 0 OOM ticks");
    assert_eq!(
        fast_rec.spike_admissions, 0,
        "must admit 0 heavy jobs during memory spike"
    );
    let hold_start = fast_rec
        .first_hold_ms
        .expect("spike must trigger immediate hold");
    let hold_end = fast_rec
        .hold_cleared_ms
        .expect("hold must clear after spike ends");
    assert!(
        hold_start <= 21_000,
        "expected immediate 0s hold on first tick in spike, got {hold_start}ms"
    );
    assert!(
        hold_end <= 57_000,
        "expected clean 5s recovery after spike ends at 50s, cleared at {hold_end}ms"
    );
    assert!(
        fast_rec.makespan_ms + 30_000 < legacy_rec.makespan_ms,
        "5s recovery ({}ms) must beat legacy 60s lockup ({}ms) by >30s",
        fast_rec.makespan_ms,
        legacy_rec.makespan_ms
    );
}

#[test]
fn s4_thundering_herd_10_zero_overload_with_5s_cooldown_and_regression_check() {
    let jobs: Vec<SimJob> = (1..=10u64)
        .map(|id| SimJob::local_heavy(id, 0, 60_000.0, &format!("/work/repo-{id}")))
        .collect();

    let prod = run_simulation(&jobs, &SimConfig::default());
    assert_eq!(prod.unfinished_jobs, 0);
    assert_eq!(prod.peak_heavy, 1);
    assert_eq!(prod.cpu_overload_ticks, 0);
    assert_eq!(prod.oom_ticks, 0);

    let run_warm = |cooldown: Duration| {
        let mut cfg = SimConfig {
            policy: default_sim_policy(),
            initial_target_limit: Some(2),
            ..SimConfig::default()
        };
        cfg.policy.concurrency.shrink_dwell = Duration::from_secs(1);
        cfg.policy.concurrency.launch_cooldown = cooldown;
        run_simulation(&jobs, &cfg)
    };

    let warm_5s = run_warm(Duration::from_secs(5));
    assert_eq!(warm_5s.peak_heavy, 1);
    assert_eq!(warm_5s.cpu_overload_ticks, 0);

    for bad_cd in [Duration::ZERO, Duration::from_secs(3)] {
        let reg = run_warm(bad_cd);
        assert!(
            reg.peak_heavy >= 2 && reg.cpu_overload_ticks > 0,
            "S4 lowering launch_cooldown to {bad_cd:?} must trigger CPU overload (peak={}, ovld={})",
            reg.peak_heavy,
            reg.cpu_overload_ticks
        );
    }
}

#[test]
fn s5_four_repo_burst_soft_drr_beats_strict_cap_makespan_and_fifo_younger_waits() {
    let make_repo_job = |id: u64, arrival_ms: u64, repo: &str| SimJob {
        id,
        arrival_ms,
        work_ms: 45_000.0,
        peak_cpu_pct: 30.0,
        peak_mem_gib: 2.0,
        cpu_ramp_ms: 3_000.0,
        mem_ramp_ms: 4_000.0,
        cpu_bound: true,
        repo: repo.to_string(),
        tool: "cargo".to_string(),
        subcommand: Some("build".to_string()),
        priority_class: floodgate::core::PriorityClass::Normal,
        fast_lane_hint: false,
        passthrough: false,
        same_repo_lock_penalty: true,
    };

    // repo-a submits a 5-job burst at t=0; younger repos b, c, d arrive right after at t=1..3s.
    let jobs = vec![
        make_repo_job(1, 0, "/work/repo-a"),
        make_repo_job(2, 0, "/work/repo-a"),
        make_repo_job(3, 0, "/work/repo-a"),
        make_repo_job(4, 0, "/work/repo-a"),
        make_repo_job(5, 0, "/work/repo-a"),
        make_repo_job(6, 1_000, "/work/repo-b"),
        make_repo_job(7, 2_000, "/work/repo-c"),
        make_repo_job(8, 3_000, "/work/repo-d"),
    ];

    let soft_drr = run_simulation(&jobs, &SimConfig::default());

    let strict_cap = run_simulation(
        &jobs,
        &SimConfig {
            variant: SchedulingVariant::StrictPerRepoCapOne,
            ..SimConfig::default()
        },
    );

    let fifo_oldest = run_simulation(
        &jobs,
        &SimConfig {
            variant: SchedulingVariant::FifoNoRepoFairness,
            ..SimConfig::default()
        },
    );

    assert_eq!(soft_drr.unfinished_jobs, 0);
    assert_eq!(soft_drr.cpu_overload_ticks, 0);
    assert!(
        soft_drr.makespan_ms < strict_cap.makespan_ms,
        "soft anti-overlap DRR ({}ms) must finish faster than strict max_active_per_repo=1 ({}ms)",
        soft_drr.makespan_ms,
        strict_cap.makespan_ms
    );

    let younger_avg = |s: &crate::engine::SimSummary| {
        (s.avg_wait_for_repo_ms("/work/repo-b")
            + s.avg_wait_for_repo_ms("/work/repo-c")
            + s.avg_wait_for_repo_ms("/work/repo-d"))
            / 3.0
    };
    let drr_younger = younger_avg(&soft_drr);
    let fifo_younger = younger_avg(&fifo_oldest);
    assert!(
        drr_younger < fifo_younger * 0.5,
        "soft DRR younger-repo avg wait ({drr_younger:.0}ms) must be < 50% of FIFO/oldest-ancestor wait ({fifo_younger:.0}ms)"
    );
}

#[test]
fn s6_saturated_heavy_builds_with_zero_wait_direnv_passthrough_and_fast_lane() {
    let mut jobs = vec![
        SimJob {
            peak_cpu_pct: 80.0,
            ..SimJob::local_heavy(1, 0, 240_000.0, "/work/repo-a")
        },
        SimJob {
            peak_cpu_pct: 80.0,
            ..SimJob::local_heavy(2, 0, 240_000.0, "/work/repo-b")
        },
        SimJob {
            peak_cpu_pct: 80.0,
            ..SimJob::local_heavy(3, 0, 240_000.0, "/work/repo-c")
        },
    ];

    // Interleave realized store-path nix-direnv GC-root links and short fast-lane cargo checks.
    for (idx, arrival_ms) in [10_000u64, 25_000, 40_000, 55_000].into_iter().enumerate() {
        let base_id = 100 + idx as u64 * 10;
        jobs.push(SimJob::direnv_gc_root_link(
            base_id,
            arrival_ms,
            "/work/repo-d",
        ));
        jobs.push(SimJob::fast_lane_check(
            base_id + 1,
            arrival_ms + 500,
            2_000.0,
            "/work/repo-d",
        ));
    }

    let summary = run_simulation(&jobs, &SimConfig::default());
    assert_eq!(summary.unfinished_jobs, 0);
    assert_eq!(summary.peak_heavy, 1);
    assert_eq!(summary.cpu_overload_ticks, 0);
    assert_eq!(
        summary.max_wait_where(|j| j.passthrough),
        Some(0),
        "realized store-path nix-direnv links must incur 0.00s wait"
    );
    assert_eq!(
        summary.max_wait_where(|j| j.fast_lane_hint),
        Some(0),
        "short fast-lane cargo checks must incur 0.00s wait"
    );
}

#[test]
fn s7_misclassified_rogue_fast_lane_demotes_at_10s_denylists_and_reduces_overload() {
    let mut jobs = vec![
        SimJob::local_heavy(1, 0, 60_000.0, "/work/repo-a"),
        SimJob::local_heavy(2, 0, 60_000.0, "/work/repo-b"),
        SimJob::local_heavy(3, 0, 60_000.0, "/work/repo-c"),
        // Misclassified 180s 90%-CPU rogue job disguised with fast_lane_hint on cargo:check.
        SimJob {
            id: 10,
            arrival_ms: 2_000,
            work_ms: 180_000.0,
            peak_cpu_pct: 90.0,
            peak_mem_gib: 4.0,
            cpu_ramp_ms: 3_000.0,
            mem_ramp_ms: 4_000.0,
            cpu_bound: true,
            repo: "/work/repo-rogue".to_string(),
            tool: "cargo".to_string(),
            subcommand: Some("check".to_string()),
            priority_class: floodgate::core::PriorityClass::Normal,
            fast_lane_hint: true,
            passthrough: false,
            same_repo_lock_penalty: false,
        },
        // Unrelated short fast-lane checks arriving after demotion (t=20s and t=40s) should
        // still pass immediately with 0.00s wait.
        SimJob {
            subcommand: Some("clippy-fast".to_string()),
            ..SimJob::fast_lane_check(20, 20_000, 1_500.0, "/work/repo-clean")
        },
        SimJob {
            subcommand: Some("clippy-fast".to_string()),
            ..SimJob::fast_lane_check(21, 40_000, 1_500.0, "/work/repo-clean")
        },
    ];
    // Second cargo:check arriving after the rogue demotion at t=12s must be blocked by denylist!
    jobs.push(SimJob::fast_lane_check(
        30,
        25_000,
        2_000.0,
        "/work/repo-rogue",
    ));

    let with_demote = run_simulation(&jobs, &SimConfig::default());

    let mut no_demote_cfg = SimConfig::default();
    no_demote_cfg.policy.concurrency.fast_lane_demote_after = Duration::ZERO;
    let without_demote = run_simulation(&jobs, &no_demote_cfg);

    assert_eq!(with_demote.unfinished_jobs, 0);
    assert_eq!(
        with_demote.demotions, 1,
        "rogue fast-lane job must trigger exactly 1 demotion at 10s"
    );
    assert!(
        with_demote.final_denylist.contains("cargo:check"),
        "cargo:check must be denylisted after demotion: {:?}",
        with_demote.final_denylist
    );
    assert!(
        with_demote.cpu_overload_ticks < without_demote.cpu_overload_ticks,
        "10s demotion ({} overload ticks) must reduce overload ticks vs no-demote ({})",
        with_demote.cpu_overload_ticks,
        without_demote.cpu_overload_ticks
    );
    assert_eq!(
        with_demote.max_wait_where(|j| j.id == 20 || j.id == 21),
        Some(0),
        "subsequent non-denylisted short fast-lane checks must incur 0.00s wait"
    );
    let second_rogue_key = with_demote.completed.iter().find(|j| j.id == 30).unwrap();
    assert!(
        second_rogue_key.wait_ms > 0,
        "denylisted cargo:check must queue instead of bypassing into fast lane"
    );
}

#[test]
fn s8_duration_estimator_mixed_completions_cold_warm_shift_and_outliers() {
    // 60 mixed completions across 4 keys with a cold->warm regime shift and 2 outliers.
    let mut trace: Vec<(&str, u64)> = Vec::with_capacity(60);

    // Phase 1 (24 completions): cold builds + mixed fast/medium work.
    for i in 0..6 {
        trace.push(("nix:build", 360_000 + (i % 2) * 5_000));
        trace.push(("cargo:build", 120_000 + (i % 2) * 4_000));
        trace.push(("cargo:test", 30_000 + (i % 2) * 1_000));
        trace.push(("cargo:check", 2_000 + (i % 2) * 200));
    }

    // Phase 2 (16 completions): cold -> warm cache shift on nix:build and cargo:build.
    for i in 0..4 {
        trace.push(("nix:build", 15_000 + (i % 2) * 1_000));
        trace.push(("cargo:build", 12_000 + (i % 2) * 1_000));
        trace.push(("cargo:test", 28_000 + (i % 2) * 1_000));
        trace.push(("cargo:check", 1_800 + (i % 2) * 200));
    }

    // Phase 3 (20 completions): steady warm work with 2 large outliers + immediate recovery checks.
    // Outlier 1 on cargo:test (600s) followed by normal 28s.
    let outlier_1_idx = trace.len();
    trace.push(("cargo:test", 600_000));
    let post_outlier_1_idx = trace.len();
    trace.push(("cargo:test", 28_000));
    trace.push(("nix:build", 15_000));
    trace.push(("cargo:check", 1_900));

    // Outlier 2 on cargo:build (500s) followed by normal 12s.
    let outlier_2_idx = trace.len();
    trace.push(("cargo:build", 500_000));
    let post_outlier_2_idx = trace.len();
    trace.push(("cargo:build", 12_000));
    trace.push(("nix:build", 16_000));
    trace.push(("cargo:test", 29_000));

    // Remaining 12 warm completions to reach exactly 60.
    for i in 0..3 {
        trace.push(("nix:build", 15_000 + (i % 2) * 1_000));
        trace.push(("cargo:build", 12_000 + (i % 2) * 500));
        trace.push(("cargo:test", 28_000 + (i % 2) * 1_000));
        trace.push(("cargo:check", 1_800 + (i % 2) * 200));
    }
    assert_eq!(trace.len(), 60);
    let _ = (outlier_1_idx, outlier_2_idx);

    let mut est = DurationEstimator::new(16, 0.7);
    let mut global_ring: VecDeque<u64> = VecDeque::with_capacity(16);
    let default_eta_ms = 30_000u64;

    let mut abs_errors_ms: Vec<u64> = Vec::with_capacity(60);
    let mut global_abs_errors_ms: Vec<u64> = Vec::with_capacity(60);
    let mut post_outlier_errors_ms: Vec<u64> = Vec::new();

    for (idx, &(key, actual_ms)) in trace.iter().enumerate() {
        let pred_ms = est
            .estimate_or_default_ms(key, default_eta_ms)
            .unwrap_or(default_eta_ms);
        let err = pred_ms.abs_diff(actual_ms);
        abs_errors_ms.push(err);
        if idx == post_outlier_1_idx || idx == post_outlier_2_idx {
            post_outlier_errors_ms.push(err);
        }

        let global_pred_ms = if global_ring.is_empty() {
            default_eta_ms
        } else {
            let mut sorted: Vec<u64> = global_ring.iter().copied().collect();
            sorted.sort_unstable();
            sorted[sorted.len() / 2]
        };
        global_abs_errors_ms.push(global_pred_ms.abs_diff(actual_ms));

        est.record(key, actual_ms);
        if global_ring.len() == 16 {
            global_ring.pop_front();
        }
        global_ring.push_back(actual_ms);
    }

    let mae_s = (abs_errors_ms.iter().sum::<u64>() as f64 / abs_errors_ms.len() as f64) / 1000.0;
    let global_mae_s = (global_abs_errors_ms.iter().sum::<u64>() as f64
        / global_abs_errors_ms.len() as f64)
        / 1000.0;
    let max_post_outlier_s =
        post_outlier_errors_ms.iter().copied().max().unwrap_or(0) as f64 / 1000.0;

    assert!(
        mae_s <= 45.0,
        "expected per-key decayed p50 overall MAE <= 45.0s, got {mae_s:.2}s"
    );
    assert!(
        max_post_outlier_s <= 5.0,
        "expected post-outlier error <= 5.0s, got {max_post_outlier_s:.2}s (all={post_outlier_errors_ms:?})"
    );
    assert!(
        mae_s < global_mae_s * 0.60,
        "per-key decayed p50 MAE ({mae_s:.2}s) must substantially beat global median MAE ({global_mae_s:.2}s)"
    );
}
