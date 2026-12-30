use floodgate::core::{
    ControllerState, GateEvent, GateState, HardwareTopology, JobProvenance, MemoryPressure,
    PolicyConfig, PolicyOverrideSet, PriorityClass, ProcessTreeMetrics, QueuedRequest,
    ResourceBudget, SlotRole, TelemetrySnapshot, ThermalState, compute_budget,
    step_with_observation,
};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, VecDeque};

pub const GIB_U64: u64 = 1024 * 1024 * 1024;
pub const PHYSICS_STEP_MS: u64 = 250;
pub const TELEMETRY_STEP_MS: u64 = 1_000;
pub const HOST_RAM_GIB: f64 = 32.0;
pub const BASE_OS_CPU_PCT: f64 = 5.0;
pub const BASE_OS_MEM_GIB: f64 = 8.0;
const PAGES_PER_MIB_16K: f64 = 64.0;

pub fn apple_silicon_topology() -> HardwareTopology {
    HardwareTopology {
        perf_cores: 8,
        efficiency_cores: 4,
        total_memory_bytes: 32 * GIB_U64,
    }
}

pub fn default_sim_policy() -> PolicyConfig {
    let mut cfg = PolicyConfig::default();
    cfg.sampling.warmup = std::time::Duration::ZERO;
    cfg
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchedulingVariant {
    /// Production `floodgate::core` scheduler (soft per-repo anti-overlap + DRR + fast lane).
    Core,
    /// Ablation enforcing a hard `max_active_per_repo = 1` cap to verify soft anti-overlap makespan.
    StrictPerRepoCapOne,
    /// Ablation stripping repo provenance from scheduler requests so ordering degrades to pure FIFO.
    FifoNoRepoFairness,
}

#[derive(Debug, Clone)]
pub struct MemorySpike {
    pub start_ms: u64,
    pub end_ms: u64,
    pub extra_mem_gib: f64,
    pub swapout_mib_per_s: f64,
}

#[derive(Debug, Clone)]
pub struct SimJob {
    pub id: u64,
    pub arrival_ms: u64,
    pub work_ms: f64,
    pub peak_cpu_pct: f64,
    pub peak_mem_gib: f64,
    pub cpu_ramp_ms: f64,
    pub mem_ramp_ms: f64,
    pub cpu_bound: bool,
    pub repo: String,
    pub tool: String,
    pub subcommand: Option<String>,
    pub priority_class: PriorityClass,
    pub fast_lane_hint: bool,
    pub passthrough: bool,
    pub same_repo_lock_penalty: bool,
}

impl SimJob {
    pub fn local_heavy(id: u64, arrival_ms: u64, work_ms: f64, repo: &str) -> Self {
        Self {
            id,
            arrival_ms,
            work_ms,
            peak_cpu_pct: 90.0,
            peak_mem_gib: 4.0,
            cpu_ramp_ms: 3_000.0,
            mem_ramp_ms: 4_000.0,
            cpu_bound: true,
            repo: repo.to_string(),
            tool: "cargo".to_string(),
            subcommand: Some("build".to_string()),
            priority_class: PriorityClass::Normal,
            fast_lane_hint: false,
            passthrough: false,
            same_repo_lock_penalty: false,
        }
    }

    pub fn opaque_remote(id: u64, arrival_ms: u64, work_ms: f64, repo: &str) -> Self {
        Self {
            id,
            arrival_ms,
            work_ms,
            peak_cpu_pct: 2.0,
            peak_mem_gib: 0.2,
            cpu_ramp_ms: 0.0,
            mem_ramp_ms: 0.0,
            cpu_bound: false,
            repo: repo.to_string(),
            tool: "nix".to_string(),
            subcommand: Some("build".to_string()),
            priority_class: PriorityClass::Normal,
            fast_lane_hint: false,
            passthrough: false,
            same_repo_lock_penalty: false,
        }
    }

    pub fn fast_lane_check(id: u64, arrival_ms: u64, work_ms: f64, repo: &str) -> Self {
        Self {
            id,
            arrival_ms,
            work_ms,
            peak_cpu_pct: 25.0,
            peak_mem_gib: 0.5,
            cpu_ramp_ms: 500.0,
            mem_ramp_ms: 500.0,
            cpu_bound: true,
            repo: repo.to_string(),
            tool: "cargo".to_string(),
            subcommand: Some("check".to_string()),
            priority_class: PriorityClass::Normal,
            fast_lane_hint: true,
            passthrough: false,
            same_repo_lock_penalty: false,
        }
    }

    pub fn direnv_gc_root_link(id: u64, arrival_ms: u64, repo: &str) -> Self {
        Self {
            id,
            arrival_ms,
            work_ms: 40.0,
            peak_cpu_pct: 5.0,
            peak_mem_gib: 0.05,
            cpu_ramp_ms: 0.0,
            mem_ramp_ms: 0.0,
            cpu_bound: false,
            repo: repo.to_string(),
            tool: "nix".to_string(),
            subcommand: Some("build".to_string()),
            priority_class: PriorityClass::Normal,
            fast_lane_hint: false,
            passthrough: true,
            same_repo_lock_penalty: false,
        }
    }
}

#[derive(Debug, Clone)]
pub struct SimConfig {
    pub policy: PolicyConfig,
    pub topology: HardwareTopology,
    pub variant: SchedulingVariant,
    pub initial_target_limit: Option<usize>,
    pub memory_spikes: Vec<MemorySpike>,
    pub max_sim_ms: u64,
}

impl Default for SimConfig {
    fn default() -> Self {
        Self {
            policy: default_sim_policy(),
            topology: apple_silicon_topology(),
            variant: SchedulingVariant::Core,
            initial_target_limit: None,
            memory_spikes: Vec::new(),
            max_sim_ms: 3_600_000,
        }
    }
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct CompletedJob {
    pub id: u64,
    pub repo: String,
    pub arrival_ms: u64,
    pub start_ms: u64,
    pub finish_ms: u64,
    pub wait_ms: u64,
    pub role: Option<SlotRole>,
    pub passthrough: bool,
    pub fast_lane_hint: bool,
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct SimSummary {
    pub makespan_ms: u64,
    pub completed: Vec<CompletedJob>,
    pub peak_heavy: usize,
    pub peak_fast_lane: usize,
    pub peak_cpu_demand_pct: f64,
    pub min_avail_mem_pct: f64,
    pub oom_ticks: usize,
    pub cpu_overload_ticks: usize,
    pub spike_admissions: usize,
    pub repo_overlap_ticks: usize,
    pub idle_waste_ticks: usize,
    pub total_physics_ticks: usize,
    pub limit_changes: usize,
    pub limit_reversals: usize,
    pub demotions: usize,
    pub heavy_grant_times_ms: Vec<u64>,
    pub first_hold_ms: Option<u64>,
    pub hold_cleared_ms: Option<u64>,
    pub final_target_limit: usize,
    pub final_denylist: BTreeSet<String>,
    pub unfinished_jobs: usize,
}

impl SimSummary {
    pub fn avg_wait_for_repo_ms(&self, repo: &str) -> f64 {
        let waits: Vec<u64> = self
            .completed
            .iter()
            .filter(|j| j.repo == repo)
            .map(|j| j.wait_ms)
            .collect();
        if waits.is_empty() {
            0.0
        } else {
            waits.iter().sum::<u64>() as f64 / waits.len() as f64
        }
    }

    pub fn max_wait_where(&self, pred: impl Fn(&CompletedJob) -> bool) -> Option<u64> {
        self.completed
            .iter()
            .filter(|j| pred(j))
            .map(|j| j.wait_ms)
            .max()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum EventKind {
    PhysicsTick = 0,
    JobArrival = 1,
    TelemetryTick = 2,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct SimEvent {
    time_ms: u64,
    kind: EventKind,
    seq: u64,
    job_idx: usize,
}

#[derive(Debug, Clone)]
struct RunningJob {
    job_idx: usize,
    start_ms: u64,
    remaining_work_ms: f64,
    cumulative_cpu_ns: u64,
    role: Option<SlotRole>,
}

fn job_cpu_pct(job: &SimJob, elapsed_ms: u64) -> f64 {
    let frac = if job.cpu_ramp_ms <= 0.0 {
        1.0
    } else {
        (elapsed_ms as f64 / job.cpu_ramp_ms).clamp(0.0, 1.0)
    };
    job.peak_cpu_pct * frac
}

fn job_mem_gib(job: &SimJob, elapsed_ms: u64) -> f64 {
    let frac = if job.mem_ramp_ms <= 0.0 {
        1.0
    } else {
        (elapsed_ms as f64 / job.mem_ramp_ms).clamp(0.0, 1.0)
    };
    job.peak_mem_gib * frac
}

fn active_spike(spikes: &[MemorySpike], now_ms: u64) -> (f64, f64, bool) {
    let mut extra_mem = 0.0;
    let mut swapout = 0.0;
    let mut active = false;
    for s in spikes {
        if now_ms >= s.start_ms && now_ms < s.end_ms {
            extra_mem += s.extra_mem_gib;
            swapout += s.swapout_mib_per_s;
            active = true;
        }
    }
    (extra_mem, swapout, active)
}

fn cpu_contention_scale(total_cpu_demand_pct: f64) -> f64 {
    if total_cpu_demand_pct <= 100.0 {
        1.0
    } else {
        let excess = (total_cpu_demand_pct - 100.0) / 100.0;
        (100.0 / total_cpu_demand_pct) / (1.0 + 0.20 * excess.powf(1.35))
    }
}

fn build_queued_request(job: &SimJob, variant: SchedulingVariant) -> QueuedRequest {
    let provenance = match variant {
        SchedulingVariant::FifoNoRepoFairness => JobProvenance {
            tool: Some(job.tool.clone()),
            subcommand: job.subcommand.clone(),
            ..JobProvenance::default()
        },
        SchedulingVariant::Core | SchedulingVariant::StrictPerRepoCapOne => JobProvenance {
            repo_root: Some(job.repo.clone()),
            tool: Some(job.tool.clone()),
            subcommand: job.subcommand.clone(),
            ..JobProvenance::default()
        },
    };
    let command = match &job.subcommand {
        Some(sub) => format!("{} {sub}", job.tool),
        None => job.tool.clone(),
    };
    QueuedRequest {
        id: job.id,
        pid: 10_000 + job.id as u32,
        command,
        enqueued_at_ms: job.arrival_ms,
        priority_class: job.priority_class,
        task_epoch_ms: job.arrival_ms,
        provenance,
        blocked_by: None,
        fast_lane_hint: job.fast_lane_hint,
    }
}

pub fn run_simulation(jobs: &[SimJob], config: &SimConfig) -> SimSummary {
    let cfg = &config.policy;
    let topo = &config.topology;
    let overrides = PolicyOverrideSet::default();
    let priority = &cfg.priority;
    let opaque_tools = &cfg.health.opaque_worker_tools;

    let mut id_to_idx: BTreeMap<u64, usize> = BTreeMap::new();
    for (idx, job) in jobs.iter().enumerate() {
        id_to_idx.insert(job.id, idx);
    }

    let mut snap = TelemetrySnapshot {
        timestamp_ms: 0,
        memory_pressure: MemoryPressure::Normal,
        thermal_state: ThermalState::Nominal,
        cpu_utilization: Some(BASE_OS_CPU_PCT / 100.0),
        page_size_bytes: 16_384,
        raw_pressure_level: 1,
        memorystatus_level: Some(75),
        available_memory_pct_override: Some(75.0),
        swapfile_limit: 100,
        swapfile_size_max: GIB_U64,
        vm_volume_free_bytes: 176 * GIB_U64,
        ..TelemetrySnapshot::default()
    };

    let mut ctrl = ControllerState::new(&snap, topo, cfg);
    if let Some(init_limit) = config.initial_target_limit {
        ctrl.concurrency.target_limit =
            init_limit.clamp(cfg.concurrency.min_slots.max(1), cfg.concurrency.max_slots);
    }
    let mut gate = GateState::with_estimator(cfg.concurrency.eta_window, cfg.concurrency.eta_decay);
    let mut budget = compute_budget(topo, &ctrl, cfg, &overrides, 0, None);

    let mut heap: BinaryHeap<Reverse<SimEvent>> = BinaryHeap::new();
    let mut next_seq: u64 = 1;
    let push_event = |h: &mut BinaryHeap<Reverse<SimEvent>>,
                      seq: &mut u64,
                      time_ms: u64,
                      kind: EventKind,
                      job_idx: usize| {
        let s = *seq;
        *seq += 1;
        h.push(Reverse(SimEvent {
            time_ms,
            kind,
            seq: s,
            job_idx,
        }));
    };

    for (idx, job) in jobs.iter().enumerate() {
        push_event(
            &mut heap,
            &mut next_seq,
            job.arrival_ms,
            EventKind::JobArrival,
            idx,
        );
    }
    push_event(
        &mut heap,
        &mut next_seq,
        PHYSICS_STEP_MS,
        EventKind::PhysicsTick,
        0,
    );
    push_event(
        &mut heap,
        &mut next_seq,
        TELEMETRY_STEP_MS,
        EventKind::TelemetryTick,
        0,
    );

    let mut running: BTreeMap<u64, RunningJob> = BTreeMap::new();
    // Used only by `SchedulingVariant::StrictPerRepoCapOne` for overlapping same-repo jobs.
    let mut deferred_same_repo: VecDeque<usize> = VecDeque::new();
    let mut completed: Vec<CompletedJob> = Vec::with_capacity(jobs.len());

    let mut recent_cpu_util: VecDeque<f64> = VecDeque::with_capacity(4);
    let mut cumulative_swapout_pages: f64 = 0.0;
    let mut last_avail_mem_pct: f64 = 75.0;
    let mut last_pressure = MemoryPressure::Normal;

    let mut peak_heavy = 0usize;
    let mut peak_fast_lane = 0usize;
    let mut peak_cpu_demand_pct = BASE_OS_CPU_PCT;
    let mut min_avail_mem_pct = 75.0f64;
    let mut oom_ticks = 0usize;
    let mut cpu_overload_ticks = 0usize;
    let mut spike_admissions = 0usize;
    let mut repo_overlap_ticks = 0usize;
    let mut idle_waste_ticks = 0usize;
    let mut total_physics_ticks = 0usize;
    let mut limit_changes = 0usize;
    let mut limit_reversals = 0usize;
    let mut last_limit_dir: i8 = 0;
    let mut demotions = 0usize;
    let mut heavy_grant_times_ms: Vec<u64> = Vec::new();
    let mut first_hold_ms: Option<u64> = None;
    let mut hold_cleared_ms: Option<u64> = None;
    let mut was_held = false;
    let mut unarrived = jobs.len();

    let handle_grants = |events: &[GateEvent],
                         now_ms: u64,
                         running: &mut BTreeMap<u64, RunningJob>,
                         heavy_grant_times: &mut Vec<u64>,
                         spike_adm: &mut usize,
                         in_spike: bool| {
        for ev in events {
            if let GateEvent::Grant { id, role, .. } = ev {
                let job_idx = id_to_idx[id];
                let job = &jobs[job_idx];
                running.insert(
                    *id,
                    RunningJob {
                        job_idx,
                        start_ms: now_ms,
                        remaining_work_ms: job.work_ms,
                        cumulative_cpu_ns: 0,
                        role: Some(*role),
                    },
                );
                if *role == SlotRole::Primary {
                    heavy_grant_times.push(now_ms);
                    if in_spike {
                        *spike_adm += 1;
                    }
                }
            }
        }
    };

    let try_release_deferred = |gate: &mut GateState,
                                deferred: &mut VecDeque<usize>,
                                budget: &ResourceBudget,
                                now_ms: u64,
                                running: &mut BTreeMap<u64, RunningJob>,
                                heavy_grant_times: &mut Vec<u64>,
                                spike_adm: &mut usize,
                                in_spike: bool| {
        if deferred.is_empty() {
            return;
        }
        let mut remaining = VecDeque::new();
        while let Some(idx) = deferred.pop_front() {
            let job = &jobs[idx];
            let repo_busy = gate
                .active_holders
                .iter()
                .any(|h| h.provenance.repo_root.as_deref() == Some(job.repo.as_str()))
                || gate
                    .queue
                    .iter()
                    .any(|q| q.provenance.repo_root.as_deref() == Some(job.repo.as_str()));
            if repo_busy {
                remaining.push_back(idx);
            } else {
                let req = build_queued_request(job, config.variant);
                let (next_gate, events) = gate.enqueue(req, budget, now_ms, priority, opaque_tools);
                *gate = next_gate;
                handle_grants(
                    &events,
                    now_ms,
                    running,
                    heavy_grant_times,
                    spike_adm,
                    in_spike,
                );
            }
        }
        *deferred = remaining;
    };

    while let Some(Reverse(ev)) = heap.pop() {
        if ev.time_ms > config.max_sim_ms {
            break;
        }
        if unarrived == 0
            && running.is_empty()
            && gate.queue.is_empty()
            && deferred_same_repo.is_empty()
        {
            break;
        }

        let now_ms = ev.time_ms;
        let (spike_mem_gib, spike_swapout_mib_per_s, in_spike) =
            active_spike(&config.memory_spikes, now_ms);

        match ev.kind {
            EventKind::JobArrival => {
                unarrived = unarrived.saturating_sub(1);
                let job = &jobs[ev.job_idx];
                if job.passthrough {
                    running.insert(
                        job.id,
                        RunningJob {
                            job_idx: ev.job_idx,
                            start_ms: now_ms,
                            remaining_work_ms: job.work_ms,
                            cumulative_cpu_ns: 0,
                            role: None,
                        },
                    );
                } else if config.variant == SchedulingVariant::StrictPerRepoCapOne
                    && (gate
                        .active_holders
                        .iter()
                        .any(|h| h.provenance.repo_root.as_deref() == Some(job.repo.as_str()))
                        || gate
                            .queue
                            .iter()
                            .any(|q| q.provenance.repo_root.as_deref() == Some(job.repo.as_str())))
                {
                    deferred_same_repo.push_back(ev.job_idx);
                } else {
                    let req = build_queued_request(job, config.variant);
                    let (next_gate, events) =
                        gate.enqueue(req, &budget, now_ms, priority, opaque_tools);
                    gate = next_gate;
                    handle_grants(
                        &events,
                        now_ms,
                        &mut running,
                        &mut heavy_grant_times_ms,
                        &mut spike_admissions,
                        in_spike,
                    );
                }
            }

            EventKind::PhysicsTick => {
                total_physics_ticks += 1;

                // Evaluate current CPU demand, RAM usage, and active repo overlap counts.
                let mut total_cpu_demand = BASE_OS_CPU_PCT;
                let mut total_mem_gib = BASE_OS_MEM_GIB + spike_mem_gib;
                let mut active_by_repo: BTreeMap<&str, usize> = BTreeMap::new();

                for rj in running.values() {
                    let job = &jobs[rj.job_idx];
                    let elapsed_ms = now_ms.saturating_sub(rj.start_ms);
                    total_cpu_demand += job_cpu_pct(job, elapsed_ms);
                    total_mem_gib += job_mem_gib(job, elapsed_ms);
                    if !job.passthrough {
                        *active_by_repo.entry(job.repo.as_str()).or_insert(0) += 1;
                    }
                }

                let avail_mem_pct =
                    ((HOST_RAM_GIB - total_mem_gib) / HOST_RAM_GIB * 100.0).clamp(0.0, 100.0);
                let swapout_rate = if spike_swapout_mib_per_s > 0.0 {
                    spike_swapout_mib_per_s
                } else if avail_mem_pct < 15.0 {
                    32.0
                } else {
                    0.0
                };
                cumulative_swapout_pages +=
                    swapout_rate * PAGES_PER_MIB_16K * (PHYSICS_STEP_MS as f64 / 1000.0);

                last_avail_mem_pct = avail_mem_pct;
                last_pressure = if avail_mem_pct < 8.0 {
                    MemoryPressure::Critical
                } else if avail_mem_pct < 15.0 || in_spike {
                    MemoryPressure::Warning
                } else {
                    MemoryPressure::Normal
                };

                peak_cpu_demand_pct = peak_cpu_demand_pct.max(total_cpu_demand);
                min_avail_mem_pct = min_avail_mem_pct.min(avail_mem_pct);
                if avail_mem_pct < 10.0 {
                    oom_ticks += 1;
                }
                if total_cpu_demand > 110.0 {
                    cpu_overload_ticks += 1;
                }
                if active_by_repo.values().any(|&c| c >= 2) {
                    repo_overlap_ticks += 1;
                }
                if (!gate.queue.is_empty() || !deferred_same_repo.is_empty())
                    && total_cpu_demand <= 50.0
                    && avail_mem_pct >= 30.0
                    && swapout_rate < 16.0
                {
                    idle_waste_ticks += 1;
                }

                let util_sample = (total_cpu_demand / 100.0).clamp(0.0, 1.0);
                if recent_cpu_util.len() == 4 {
                    recent_cpu_util.pop_front();
                }
                recent_cpu_util.push_back(util_sample);

                // Advance running jobs and collect completions.
                let cpu_scale = cpu_contention_scale(total_cpu_demand);
                let mut finished_ids = Vec::new();
                for (&id, rj) in &mut running {
                    let job = &jobs[rj.job_idx];
                    let elapsed_ms = now_ms.saturating_sub(rj.start_ms);
                    let mut rate = if job.cpu_bound { cpu_scale } else { 1.0 };
                    if job.same_repo_lock_penalty
                        && active_by_repo.get(job.repo.as_str()).copied().unwrap_or(0) > 1
                    {
                        rate /= 1.35;
                    }
                    let cpu_pct_now = job_cpu_pct(job, elapsed_ms) * rate;
                    let cpu_ns_delta =
                        ((cpu_pct_now / 100.0) * (PHYSICS_STEP_MS as f64) * 1_000_000.0) as u64;
                    rj.cumulative_cpu_ns = rj.cumulative_cpu_ns.saturating_add(cpu_ns_delta);
                    rj.remaining_work_ms -= (PHYSICS_STEP_MS as f64) * rate;
                    if rj.remaining_work_ms <= 1e-6 {
                        finished_ids.push(id);
                    }
                }

                for id in finished_ids {
                    let rj = running.remove(&id).unwrap();
                    let job = &jobs[rj.job_idx];
                    completed.push(CompletedJob {
                        id: job.id,
                        repo: job.repo.clone(),
                        arrival_ms: job.arrival_ms,
                        start_ms: rj.start_ms,
                        finish_ms: now_ms,
                        wait_ms: rj.start_ms.saturating_sub(job.arrival_ms),
                        role: rj.role,
                        passthrough: job.passthrough,
                        fast_lane_hint: job.fast_lane_hint,
                    });
                    if !job.passthrough {
                        let (next_gate, events) =
                            gate.release(id, &budget, now_ms, priority, opaque_tools);
                        gate = next_gate;
                        handle_grants(
                            &events,
                            now_ms,
                            &mut running,
                            &mut heavy_grant_times_ms,
                            &mut spike_admissions,
                            in_spike,
                        );
                        try_release_deferred(
                            &mut gate,
                            &mut deferred_same_repo,
                            &budget,
                            now_ms,
                            &mut running,
                            &mut heavy_grant_times_ms,
                            &mut spike_admissions,
                            in_spike,
                        );
                    }
                }

                peak_heavy = peak_heavy.max(gate.active_holders.len());
                peak_fast_lane = peak_fast_lane.max(gate.fast_lane_holders.len());

                if unarrived > 0
                    || !running.is_empty()
                    || !gate.queue.is_empty()
                    || !deferred_same_repo.is_empty()
                {
                    push_event(
                        &mut heap,
                        &mut next_seq,
                        now_ms + PHYSICS_STEP_MS,
                        EventKind::PhysicsTick,
                        0,
                    );
                }
            }

            EventKind::TelemetryTick => {
                // Feed per-holder subtree CPU/RSS metrics into `GateState::update_holder_health`
                // so `concurrency_observation` sees realistic local CPU / opaque worker status.
                for (&id, rj) in &running {
                    let job = &jobs[rj.job_idx];
                    if job.passthrough {
                        continue;
                    }
                    let elapsed_ms = now_ms.saturating_sub(rj.start_ms);
                    let rss_bytes = (job_mem_gib(job, elapsed_ms) * GIB_U64 as f64) as u64;
                    gate = gate.update_holder_health(
                        id,
                        ProcessTreeMetrics {
                            sample_ts_ms: now_ms,
                            total_cpu_ns: rj.cumulative_cpu_ns,
                            rss_bytes,
                            process_count: 1,
                        },
                        &cfg.health,
                    );
                }

                let avg_cpu_util = if recent_cpu_util.is_empty() {
                    BASE_OS_CPU_PCT / 100.0
                } else {
                    recent_cpu_util.iter().sum::<f64>() / recent_cpu_util.len() as f64
                };

                snap.timestamp_ms = now_ms;
                snap.cpu_utilization = Some(avg_cpu_util);
                snap.memory_pressure = last_pressure;
                snap.raw_pressure_level = match last_pressure {
                    MemoryPressure::Normal => 1,
                    MemoryPressure::Warning => 2,
                    MemoryPressure::Critical => 4,
                };
                snap.memorystatus_level = Some(last_avail_mem_pct.round() as u64);
                snap.available_memory_pct_override = Some(last_avail_mem_pct);
                snap.swapouts = cumulative_swapout_pages.round() as u64;

                let prev_limit = ctrl.concurrency.target_limit;
                let mut obs = gate.concurrency_observation(cfg.concurrency.opaque_worker_cpu_max);
                obs.queued_heavy += deferred_same_repo.len();
                ctrl = step_with_observation(&ctrl, &snap, topo, cfg, obs);

                if ctrl.concurrency.target_limit != prev_limit {
                    let dir = if ctrl.concurrency.target_limit > prev_limit {
                        1
                    } else {
                        -1
                    };
                    if last_limit_dir != 0 && dir != last_limit_dir {
                        limit_reversals += 1;
                    }
                    last_limit_dir = dir;
                    limit_changes += 1;
                }

                let is_held = ctrl.concurrency.hold_reason.is_some();
                if is_held && first_hold_ms.is_none() {
                    first_hold_ms = Some(now_ms);
                }
                if was_held && !is_held && hold_cleared_ms.is_none() {
                    hold_cleared_ms = Some(now_ms);
                }
                was_held = is_held;

                let prev_budget = budget.clone();
                budget = compute_budget(
                    topo,
                    &ctrl,
                    cfg,
                    &overrides,
                    gate.active_holders.len(),
                    gate.queue_head_wait_ms(now_ms),
                );

                // Check fast-lane demotions before draining admissible waiters.
                let (next_gate, demoted_list, demote_events) =
                    gate.demote_expired_fast_lane(&budget, now_ms, priority, opaque_tools);
                gate = next_gate;
                if !demoted_list.is_empty() {
                    demotions += demoted_list.len();
                    for d in &demoted_list {
                        if let Some(rj) = running.get_mut(&d.holder.id) {
                            rj.role = Some(SlotRole::Primary);
                        }
                    }
                }
                handle_grants(
                    &demote_events,
                    now_ms,
                    &mut running,
                    &mut heavy_grant_times_ms,
                    &mut spike_admissions,
                    in_spike,
                );

                let (next_gate, budget_events) = gate.on_budget_update(
                    Some(&prev_budget),
                    &budget,
                    now_ms,
                    priority,
                    opaque_tools,
                );
                gate = next_gate;
                handle_grants(
                    &budget_events,
                    now_ms,
                    &mut running,
                    &mut heavy_grant_times_ms,
                    &mut spike_admissions,
                    in_spike,
                );

                try_release_deferred(
                    &mut gate,
                    &mut deferred_same_repo,
                    &budget,
                    now_ms,
                    &mut running,
                    &mut heavy_grant_times_ms,
                    &mut spike_admissions,
                    in_spike,
                );

                peak_heavy = peak_heavy.max(gate.active_holders.len());
                peak_fast_lane = peak_fast_lane.max(gate.fast_lane_holders.len());

                if unarrived > 0
                    || !running.is_empty()
                    || !gate.queue.is_empty()
                    || !deferred_same_repo.is_empty()
                {
                    push_event(
                        &mut heap,
                        &mut next_seq,
                        now_ms + TELEMETRY_STEP_MS,
                        EventKind::TelemetryTick,
                        0,
                    );
                }
            }
        }
    }

    let makespan_ms = completed.iter().map(|j| j.finish_ms).max().unwrap_or(0);
    let unfinished_jobs = jobs.len().saturating_sub(completed.len());

    SimSummary {
        makespan_ms,
        completed,
        peak_heavy,
        peak_fast_lane,
        peak_cpu_demand_pct,
        min_avail_mem_pct,
        oom_ticks,
        cpu_overload_ticks,
        spike_admissions,
        repo_overlap_ticks,
        idle_waste_ticks,
        total_physics_ticks,
        limit_changes,
        limit_reversals,
        demotions,
        heavy_grant_times_ms,
        first_hold_ms,
        hold_cleared_ms,
        final_target_limit: ctrl.concurrency.target_limit,
        final_denylist: gate.fast_lane_denylist,
        unfinished_jobs,
    }
}
