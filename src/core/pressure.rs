use super::types::{
    AdmissionHoldReason, ConcurrencyConfig, ConcurrencyObservation, ConcurrencyState,
    DecompressBands, HardwareTopology, MIB, MemoryPressure, PolicyConfig, PressureState,
    SwapHeadroomBands, SwapinBands, SwapoutBands, TelemetrySnapshot, ThermalState,
};
use serde::{Deserialize, Serialize};

/// Calibrated Linux cgroup v2 CFS throttle saturation threshold (`delta_nr_throttled / delta_nr_periods`).
/// Sustained throttling at or above this ratio across `shrink_dwell` contracts concurrency.
pub const CFS_THROTTLE_SATURATION_THRESHOLD: f64 = 0.5;

/// Previous monotonic counter readings for computing page-delta rates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CounterSnapshot {
    pub timestamp_ms: u64,
    pub swapins: u64,
    pub swapouts: u64,
    pub decompressions: u64,
    pub compressions: u64,
    pub pageins: u64,
}

impl CounterSnapshot {
    fn from_telemetry(snap: &TelemetrySnapshot) -> Self {
        Self {
            timestamp_ms: snap.timestamp_ms,
            swapins: snap.swapins,
            swapouts: snap.swapouts,
            decompressions: snap.decompressions,
            compressions: snap.compressions,
            pageins: snap.pageins,
        }
    }
}

/// Exponentially weighted moving averages of VM paging rates (in MiB/s).
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct RateEwma {
    pub swapin_mib_per_s: f64,
    pub swapout_mib_per_s: f64,
    pub decompress_mib_per_s: f64,
    pub compress_mib_per_s: f64,
    pub pagein_mib_per_s: f64,
    pub seeded: bool,
}

impl RateEwma {
    fn instantaneous_mib_per_s(prev_count: u64, curr_count: u64, page_size: u64, dt_s: f64) -> f64 {
        if curr_count < prev_count || dt_s <= 0.0 {
            return 0.0;
        }
        let delta_pages = curr_count - prev_count;
        (delta_pages as f64 * page_size as f64) / MIB / dt_s
    }

    fn update_rate(
        prev_ewma: f64,
        prev_count: u64,
        curr_count: u64,
        page_size: u64,
        dt_s: f64,
        alpha: f64,
        seeded: bool,
    ) -> f64 {
        if curr_count < prev_count {
            // Counter regression (e.g. wrap or reboot): yield 0 and reseed.
            return 0.0;
        }
        let inst_mib_per_s = Self::instantaneous_mib_per_s(prev_count, curr_count, page_size, dt_s);
        if !seeded {
            inst_mib_per_s
        } else {
            prev_ewma + alpha * (inst_mib_per_s - prev_ewma)
        }
    }

    pub fn update(
        &self,
        prev: &CounterSnapshot,
        snap: &TelemetrySnapshot,
        rate_window_ms: u64,
    ) -> Self {
        let dt_ms = snap.timestamp_ms.saturating_sub(prev.timestamp_ms);
        if dt_ms == 0 {
            return *self;
        }
        let dt_s = dt_ms as f64 / 1000.0;
        let tau_s = rate_window_ms as f64 / 1000.0;
        let alpha = if tau_s <= 0.0 {
            1.0
        } else {
            1.0 - (-dt_s / tau_s).exp()
        };
        let page_size = snap.page_size_bytes.max(4096);

        Self {
            swapin_mib_per_s: Self::update_rate(
                self.swapin_mib_per_s,
                prev.swapins,
                snap.swapins,
                page_size,
                dt_s,
                alpha,
                self.seeded,
            ),
            swapout_mib_per_s: Self::update_rate(
                self.swapout_mib_per_s,
                prev.swapouts,
                snap.swapouts,
                page_size,
                dt_s,
                alpha,
                self.seeded,
            ),
            decompress_mib_per_s: Self::update_rate(
                self.decompress_mib_per_s,
                prev.decompressions,
                snap.decompressions,
                page_size,
                dt_s,
                alpha,
                self.seeded,
            ),
            compress_mib_per_s: Self::update_rate(
                self.compress_mib_per_s,
                prev.compressions,
                snap.compressions,
                page_size,
                dt_s,
                alpha,
                self.seeded,
            ),
            pagein_mib_per_s: Self::update_rate(
                self.pagein_mib_per_s,
                prev.pageins,
                snap.pageins,
                page_size,
                dt_s,
                alpha,
                self.seeded,
            ),
            seeded: true,
        }
    }
}

/// Per-signal latched Schmitt-trigger levels for observability.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignalLevels {
    pub kernel: PressureState,
    pub thermal: PressureState,
    pub swapin: PressureState,
    pub swapout: PressureState,
    pub swap_headroom: PressureState,
    pub decompress: PressureState,
}

impl Default for SignalLevels {
    fn default() -> Self {
        Self {
            kernel: PressureState::Normal,
            thermal: PressureState::Normal,
            swapin: PressureState::Normal,
            swapout: PressureState::Normal,
            swap_headroom: PressureState::Normal,
            decompress: PressureState::Normal,
        }
    }
}

impl SignalLevels {
    pub fn raw_max(&self) -> PressureState {
        self.kernel
            .max(self.thermal)
            .max(self.swapin)
            .max(self.swapout)
            .max(self.swap_headroom)
            .max(self.decompress)
    }
}

/// Structured telemetry signals exposed in `status.json` v2 under `pressure.signals`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PressureSignals {
    pub raw_state: PressureState,
    pub swapin_mib_per_s: f64,
    pub swapout_mib_per_s: f64,
    pub decompress_mib_per_s: f64,
    pub swap_headroom_gib: Option<f64>,
    pub available_memory_pct: Option<f64>,
    #[serde(default)]
    pub cpu_utilization: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cgroup_cpu_throttle_ratio: Option<f64>,
    pub warmed_up: bool,
    pub exit_condition: Option<String>,
}

/// Stateful headroom concurrency and pressure controller.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ControllerState {
    pub state: PressureState,
    pub since_ms: u64,
    pub started_at_ms: u64,
    pub last_sample_ms: u64,
    pub raw_since_ms: Option<u64>,
    pub signal_levels: SignalLevels,
    pub ewma: RateEwma,
    #[serde(default)]
    pub last_inst_swapout_mib_per_s: f64,
    pub last_counters: Option<CounterSnapshot>,
    pub last_load_avg_1m: f64,
    pub last_cpu_utilization: Option<f64>,
    #[serde(default)]
    pub last_cgroup_cpu_throttle_ratio: Option<f64>,
    pub last_headroom_gib: Option<f64>,
    pub last_available_pct: Option<f64>,
    pub concurrency: ConcurrencyState,
}

impl ControllerState {
    /// Initialize controller state from the first telemetry snapshot.
    pub fn new(snap: &TelemetrySnapshot, topology: &HardwareTopology, cfg: &PolicyConfig) -> Self {
        let min_slots = cfg.concurrency.min_slots.max(1);
        let init = Self {
            state: PressureState::Normal,
            since_ms: snap.timestamp_ms,
            started_at_ms: snap.timestamp_ms,
            last_sample_ms: snap.timestamp_ms,
            raw_since_ms: None,
            signal_levels: SignalLevels::default(),
            ewma: RateEwma::default(),
            last_inst_swapout_mib_per_s: 0.0,
            last_counters: None,
            last_load_avg_1m: snap.load_avg_1m,
            last_cpu_utilization: snap.cpu_utilization,
            last_cgroup_cpu_throttle_ratio: snap.cgroup_cpu_throttle_ratio,
            last_headroom_gib: snap.swap_headroom_gib(),
            last_available_pct: snap.available_memory_pct(topology.total_memory_bytes),
            concurrency: ConcurrencyState::new(min_slots),
        };
        step_with_observation(
            &init,
            snap,
            topology,
            cfg,
            ConcurrencyObservation::default(),
        )
    }

    pub fn warmup_remaining_ms(&self, cfg: &PolicyConfig) -> u64 {
        let elapsed = self.last_sample_ms.saturating_sub(self.started_at_ms);
        cfg.sampling.warmup_ms().saturating_sub(elapsed)
    }

    pub fn is_warmed_up(&self, cfg: &PolicyConfig) -> bool {
        self.warmup_remaining_ms(cfg) == 0
    }

    /// Human-readable active reasons contributing to the current pressure or admission hold state.
    pub fn reasons(&self, cfg: &PolicyConfig) -> Vec<String> {
        let mut out = Vec::new();
        if let Some(reason) = self.concurrency.hold_reason {
            match reason {
                AdmissionHoldReason::MemoryPressureCritical => {
                    out.push("kernel memory pressure critical".to_string());
                }
                AdmissionHoldReason::MemoryPressureWarning => {
                    out.push("kernel memory pressure warning".to_string());
                }
                AdmissionHoldReason::LowAvailableMemory => {
                    if let Some(avail) = self.last_available_pct {
                        out.push(format!(
                            "available memory {avail:.0}% < {:.0}%",
                            cfg.concurrency.hold_avail_mem_max
                        ));
                    } else {
                        out.push(reason.to_string());
                    }
                }
                AdmissionHoldReason::SwapoutSurge => {
                    out.push(format!(
                        "swap-out {:.1} MiB/s >= {:.0}",
                        self.last_inst_swapout_mib_per_s, cfg.concurrency.hold_swapout_mib_per_s
                    ));
                }
                AdmissionHoldReason::ThermalSerious => {
                    out.push("thermal state serious".to_string());
                }
                AdmissionHoldReason::ThermalCritical => {
                    out.push("thermal state critical".to_string());
                }
            }
        }
        if self.signal_levels.swapin > PressureState::Normal {
            let thresh = match self.signal_levels.swapin {
                PressureState::Critical => cfg.memory.swapin_mib_per_s.critical.enter,
                PressureState::Pressured => cfg.memory.swapin_mib_per_s.pressured.enter,
                _ => cfg.memory.swapin_mib_per_s.elevated.enter,
            };
            out.push(format!(
                "swap-in {:.1} MiB/s >= {:.0}",
                self.ewma.swapin_mib_per_s, thresh
            ));
        }
        if self.signal_levels.swap_headroom > PressureState::Normal {
            if let Some(h) = self.last_headroom_gib {
                let thresh = match self.signal_levels.swap_headroom {
                    PressureState::Critical => cfg.memory.swap_headroom_gib.critical.enter,
                    _ => cfg.memory.swap_headroom_gib.pressured.enter,
                };
                out.push(format!("swap headroom {h:.1} GiB < {thresh:.0}"));
            }
        }
        if self.concurrency.hold_reason.is_none()
            && self.signal_levels.thermal > PressureState::Normal
        {
            out.push(format!("thermal state {}", self.signal_levels.thermal));
        }
        if self.signal_levels.decompress > PressureState::Normal {
            out.push(format!(
                "decompress {:.1} MiB/s",
                self.ewma.decompress_mib_per_s
            ));
        }
        if let Some(ratio) = self
            .last_cgroup_cpu_throttle_ratio
            .filter(|&r| r >= CFS_THROTTLE_SATURATION_THRESHOLD)
        {
            out.push(format!("cgroup CFS throttled {:.0}%", ratio * 100.0));
        }
        out
    }

    /// Human-readable condition explaining when an active admission hold clears.
    pub fn exit_condition(&self, cfg: &PolicyConfig) -> Option<String> {
        let reason = self.concurrency.hold_reason?;
        let recovery_secs = cfg.concurrency.recovery_dwell_ms() / 1000;
        let min_slots = cfg.concurrency.min_slots.max(1);
        Some(format!(
            "resumes at {min_slots} slot(s) after {reason} clears for {recovery_secs}s"
        ))
    }

    pub fn signals(&self, cfg: &PolicyConfig) -> PressureSignals {
        PressureSignals {
            raw_state: self.signal_levels.raw_max().max(self.state),
            swapin_mib_per_s: self.ewma.swapin_mib_per_s,
            swapout_mib_per_s: self.ewma.swapout_mib_per_s,
            decompress_mib_per_s: self.ewma.decompress_mib_per_s,
            swap_headroom_gib: self.last_headroom_gib,
            available_memory_pct: self.last_available_pct,
            cpu_utilization: self.last_cpu_utilization,
            cgroup_cpu_throttle_ratio: self.last_cgroup_cpu_throttle_ratio,
            warmed_up: self.is_warmed_up(cfg),
            exit_condition: self.exit_condition(cfg),
        }
    }
}

fn eval_upper_three_band(prev: PressureState, value: f64, bands: &SwapinBands) -> PressureState {
    let entered = if value >= bands.critical.enter {
        PressureState::Critical
    } else if value >= bands.pressured.enter {
        PressureState::Pressured
    } else if value >= bands.elevated.enter {
        PressureState::Elevated
    } else {
        PressureState::Normal
    };

    let retained = match prev {
        PressureState::Critical => {
            if value >= bands.critical.exit {
                PressureState::Critical
            } else if value >= bands.pressured.exit {
                PressureState::Pressured
            } else if value >= bands.elevated.exit {
                PressureState::Elevated
            } else {
                PressureState::Normal
            }
        }
        PressureState::Pressured => {
            if value >= bands.pressured.exit {
                PressureState::Pressured
            } else if value >= bands.elevated.exit {
                PressureState::Elevated
            } else {
                PressureState::Normal
            }
        }
        PressureState::Elevated => {
            if value >= bands.elevated.exit {
                PressureState::Elevated
            } else {
                PressureState::Normal
            }
        }
        PressureState::Normal => PressureState::Normal,
    };

    entered.max(retained)
}

fn eval_upper_two_band(prev: PressureState, value: f64, bands: &SwapoutBands) -> PressureState {
    let entered = if value >= bands.pressured.enter {
        PressureState::Pressured
    } else if value >= bands.elevated.enter {
        PressureState::Elevated
    } else {
        PressureState::Normal
    };

    let retained = match prev {
        PressureState::Critical | PressureState::Pressured => {
            if value >= bands.pressured.exit {
                PressureState::Pressured
            } else if value >= bands.elevated.exit {
                PressureState::Elevated
            } else {
                PressureState::Normal
            }
        }
        PressureState::Elevated => {
            if value >= bands.elevated.exit {
                PressureState::Elevated
            } else {
                PressureState::Normal
            }
        }
        PressureState::Normal => PressureState::Normal,
    };

    entered.max(retained)
}

fn eval_headroom_band(
    prev: PressureState,
    headroom_gib: Option<f64>,
    bands: &SwapHeadroomBands,
) -> PressureState {
    let Some(h) = headroom_gib else {
        return PressureState::Normal;
    };

    let entered = if h < bands.critical.enter {
        PressureState::Critical
    } else if h < bands.pressured.enter {
        PressureState::Pressured
    } else {
        PressureState::Normal
    };

    let retained = match prev {
        PressureState::Critical => {
            if h < bands.critical.exit {
                PressureState::Critical
            } else if h < bands.pressured.exit {
                PressureState::Pressured
            } else {
                PressureState::Normal
            }
        }
        PressureState::Pressured => {
            if h < bands.pressured.exit {
                PressureState::Pressured
            } else {
                PressureState::Normal
            }
        }
        PressureState::Elevated | PressureState::Normal => PressureState::Normal,
    };

    entered.max(retained)
}

fn eval_decompress_band(
    prev: PressureState,
    value: f64,
    bands: Option<&DecompressBands>,
) -> PressureState {
    let Some(b) = bands else {
        return PressureState::Normal;
    };
    let entered = if b.critical.is_some_and(|c| value >= c.enter) {
        PressureState::Critical
    } else if b.pressured.is_some_and(|p| value >= p.enter) {
        PressureState::Pressured
    } else if b.elevated.is_some_and(|e| value >= e.enter) {
        PressureState::Elevated
    } else {
        PressureState::Normal
    };

    let retained = match prev {
        PressureState::Critical => {
            if b.critical.is_some_and(|c| value >= c.exit) {
                PressureState::Critical
            } else if b.pressured.is_some_and(|p| value >= p.exit) {
                PressureState::Pressured
            } else if b.elevated.is_some_and(|e| value >= e.exit) {
                PressureState::Elevated
            } else {
                PressureState::Normal
            }
        }
        PressureState::Pressured => {
            if b.pressured.is_some_and(|p| value >= p.exit) {
                PressureState::Pressured
            } else if b.elevated.is_some_and(|e| value >= e.exit) {
                PressureState::Elevated
            } else {
                PressureState::Normal
            }
        }
        PressureState::Elevated => {
            if b.elevated.is_some_and(|e| value >= e.exit) {
                PressureState::Elevated
            } else {
                PressureState::Normal
            }
        }
        PressureState::Normal => PressureState::Normal,
    };

    entered.max(retained)
}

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
fn step_concurrency(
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

/// Pure controller step without live workload demand (e.g. standalone telemetry sampler).
pub fn step(
    prev: &ControllerState,
    snap: &TelemetrySnapshot,
    topology: &HardwareTopology,
    cfg: &PolicyConfig,
) -> ControllerState {
    step_with_observation(prev, snap, topology, cfg, ConcurrencyObservation::default())
}

/// Pure controller step: updates EWMA rates, instantaneous swap-out rate, observability signal
/// levels, and the headroom concurrency controller (`ConcurrencyState`).
pub fn step_with_observation(
    prev: &ControllerState,
    snap: &TelemetrySnapshot,
    topology: &HardwareTopology,
    cfg: &PolicyConfig,
    obs: ConcurrencyObservation,
) -> ControllerState {
    let now = snap.timestamp_ms;
    let (ewma, inst_swapout_mib_per_s) = match prev.last_counters {
        Some(ref counters) => {
            let dt_ms = now.saturating_sub(counters.timestamp_ms);
            let inst_swapout = if dt_ms == 0 {
                0.0
            } else {
                RateEwma::instantaneous_mib_per_s(
                    counters.swapouts,
                    snap.swapouts,
                    snap.page_size_bytes.max(4096),
                    dt_ms as f64 / 1000.0,
                )
            };
            (
                prev.ewma
                    .update(counters, snap, cfg.sampling.rate_window_ms()),
                inst_swapout,
            )
        }
        None => (prev.ewma, 0.0),
    };

    let kernel = match snap.memory_pressure {
        MemoryPressure::Normal => PressureState::Normal,
        MemoryPressure::Warning => PressureState::Pressured,
        MemoryPressure::Critical => PressureState::Critical,
    };

    let thermal = match snap.thermal_state {
        ThermalState::Nominal => PressureState::Normal,
        ThermalState::Fair => cfg.thermal.fair,
        ThermalState::Serious => cfg.thermal.serious,
        ThermalState::Critical => cfg.thermal.critical,
    };

    let swapin = eval_upper_three_band(
        prev.signal_levels.swapin,
        ewma.swapin_mib_per_s,
        &cfg.memory.swapin_mib_per_s,
    );
    let swapout = eval_upper_two_band(
        prev.signal_levels.swapout,
        ewma.swapout_mib_per_s,
        &cfg.memory.swapout_mib_per_s,
    );
    let headroom_gib = snap.swap_headroom_gib();
    let swap_headroom = eval_headroom_band(
        prev.signal_levels.swap_headroom,
        headroom_gib,
        &cfg.memory.swap_headroom_gib,
    );
    let decompress = eval_decompress_band(
        prev.signal_levels.decompress,
        ewma.decompress_mib_per_s,
        cfg.memory.decompress_mib_per_s.as_ref(),
    );

    let signal_levels = SignalLevels {
        kernel,
        thermal,
        swapin,
        swapout,
        swap_headroom,
        decompress,
    };

    let avail_mem_pct = snap.available_memory_pct(topology.total_memory_bytes);
    let concurrency = step_concurrency(
        prev.concurrency,
        snap,
        avail_mem_pct,
        inst_swapout_mib_per_s,
        obs,
        &cfg.concurrency,
    );

    let state = if let Some(hold) = concurrency.hold_reason {
        if hold.is_critical() {
            PressureState::Critical
        } else {
            PressureState::Pressured
        }
    } else if snap.thermal_state == ThermalState::Fair
        || signal_levels.swapin >= PressureState::Elevated
        || signal_levels.swap_headroom >= PressureState::Pressured
    {
        PressureState::Elevated
    } else {
        PressureState::Normal
    };

    let since_ms = if state == prev.state {
        prev.since_ms
    } else {
        now
    };

    ControllerState {
        state,
        since_ms,
        started_at_ms: prev.started_at_ms,
        last_sample_ms: now,
        raw_since_ms: concurrency.recovery_since_ms,
        signal_levels,
        ewma,
        last_inst_swapout_mib_per_s: inst_swapout_mib_per_s,
        last_counters: Some(CounterSnapshot::from_telemetry(snap)),
        last_load_avg_1m: snap.load_avg_1m,
        last_cpu_utilization: snap.cpu_utilization,
        last_cgroup_cpu_throttle_ratio: snap.cgroup_cpu_throttle_ratio,
        last_headroom_gib: headroom_gib,
        last_available_pct: avail_mem_pct,
        concurrency,
    }
}

#[cfg(test)]
mod tests {
    use super::super::budget::{AdmissionBlockReason, PolicyOverrideSet, compute_budget};
    use super::super::scheduler::{GateState, QueuedRequest};
    use super::super::test_helpers::*;
    use super::super::types::{JobProvenance, PriorityClass};
    use super::*;
    use std::time::Duration;

    fn warm_policy() -> PolicyConfig {
        let mut cfg = PolicyConfig::default();
        cfg.sampling.warmup = Duration::ZERO;
        cfg
    }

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
    fn cold_compressor_and_swap_stay_normal_without_paging() {
        let topo = sample_topology();
        let cfg = PolicyConfig::default();
        let mut snap = nominal_telemetry(0);
        snap.compressor_bytes = 20 * GIB_U64; // 62.5% of RAM
        snap.swap_used_bytes = 23 * GIB_U64;
        snap.swap_total_bytes = 24 * GIB_U64;

        let ctrl = ControllerState::new(&snap, &topo, &cfg);
        let (ctrl, _) = advance_seconds(ctrl, snap, &topo, &cfg, 10, 0, 0);
        assert_eq!(ctrl.state, PressureState::Normal);
        assert_eq!(ctrl.concurrency.hold_reason, None);
    }

    #[test]
    fn counter_regression_yields_zero_rate() {
        let topo = sample_topology();
        let cfg = PolicyConfig::default();
        let mut snap = nominal_telemetry(0);
        snap.swapins = 10_000;
        let ctrl = ControllerState::new(&snap, &topo, &cfg);

        snap.timestamp_ms = 1_000;
        snap.swapins = 16_400; // +6400 pages = +100 MiB/s
        let ctrl = step(&ctrl, &snap, &topo, &cfg);
        assert!((ctrl.ewma.swapin_mib_per_s - 100.0).abs() < 0.01);

        // Counter goes backwards -> rate resets to 0.0 and reseeds.
        snap.timestamp_ms = 2_000;
        snap.swapins = 500;
        let ctrl = step(&ctrl, &snap, &topo, &cfg);
        assert_eq!(ctrl.ewma.swapin_mib_per_s, 0.0);
        assert_eq!(ctrl.last_counters.unwrap().swapins, 500);
    }

    #[test]
    fn warmup_defers_admission() {
        let topo = sample_topology();
        let cfg = PolicyConfig::default();
        let snap0 = nominal_telemetry(1_000);
        let ctrl = ControllerState::new(&snap0, &topo, &cfg);

        let b_cold = compute_budget(&topo, &ctrl, &cfg, &PolicyOverrideSet::default(), 0, None);
        assert_eq!(b_cold.heavy_slot_limit, 0);
        assert!(matches!(
            b_cold.admission_block_reason,
            Some(AdmissionBlockReason::Warmup { remaining_ms: 5000 })
        ));

        let (ctrl, _) = advance_seconds(ctrl, snap0, &topo, &cfg, 5, 0, 0);
        let b_warm = compute_budget(&topo, &ctrl, &cfg, &PolicyOverrideSet::default(), 0, None);
        assert_eq!(b_warm.heavy_slot_limit, cfg.concurrency.min_slots);
        assert_eq!(b_warm.admission_block_reason, None);
    }

    #[test]
    fn live_fixture_2026_12_12_classifies_pressured_or_worse() {
        let topo = sample_topology();
        let cfg = PolicyConfig::default();
        let mut snap = TelemetrySnapshot {
            timestamp_ms: 0,
            memory_pressure: MemoryPressure::Warning,
            thermal_state: ThermalState::Nominal,
            compressor_bytes: 1_063_665 * 16_384,
            internal_bytes: 12 * GIB_U64,
            purgeable_bytes: 0,
            swap_used_bytes: 23_470 * 1024 * 1024,
            swap_total_bytes: 24_576 * 1024 * 1024,
            load_avg_1m: 9.5,
            cpu_utilization: None,
            page_size_bytes: 16_384,
            raw_pressure_level: 2,
            memorystatus_level: Some(36),
            decompressions: 0,
            compressions: 0,
            swapins: 0,
            swapouts: 0,
            pageins: 0,
            total_uncompressed_pages_in_compressor: 2_146_617,
            wire_count: 238_591,
            active_count: 350_000,
            inactive_count: 350_000,
            free_count: 30_000,
            speculative_count: 12_490,
            swapfile_cnt: 24,
            swapfile_limit: 100,
            swapfile_size_max: GIB_U64,
            vm_volume_free_bytes: 176 * GIB_U64,
            ..TelemetrySnapshot::default()
        };

        let mut ctrl = ControllerState::new(&snap, &topo, &cfg);
        for _ in 0..6 {
            snap.timestamp_ms += 1_000;
            snap.swapins += 10_000;
            snap.swapouts += 12_000;
            snap.decompressions += 60_000;
            snap.compressions += 65_000;
            ctrl = step(&ctrl, &snap, &topo, &cfg);
        }

        assert!(
            ctrl.state >= PressureState::Pressured,
            "live 2026-12-12 fixture should classify Pressured or worse, got {:?}",
            ctrl.state
        );
        assert!(ctrl.concurrency.hold_reason.is_some());
        let budget = compute_budget(&topo, &ctrl, &cfg, &PolicyOverrideSet::default(), 0, None);
        assert_eq!(budget.heavy_slot_limit, 0);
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

    #[test]
    fn linux_cgroup_available_memory_override_and_fixed_zram_swap_headroom() {
        let topo = sample_topology();
        let cfg = warm_policy();

        // Idle Linux host with 4 GiB fixed zram swap (`swapfile_limit == 0`, `vm_volume_free_bytes == 0`):
        // swap_headroom_bytes() must be None so macOS's 16 GiB swapfile threshold never falsely fires.
        let mut snap = TelemetrySnapshot {
            timestamp_ms: 0,
            memory_pressure: MemoryPressure::Normal,
            thermal_state: ThermalState::Nominal,
            swap_used_bytes: 0,
            swap_total_bytes: 4 * GIB_U64,
            available_memory_pct_override: Some(78.5),
            ..TelemetrySnapshot::default()
        };
        assert_eq!(snap.swap_headroom_bytes(), None);
        assert_eq!(
            snap.available_memory_pct(topo.total_memory_bytes),
            Some(78.5)
        );
        let ctrl = ControllerState::new(&snap, &topo, &cfg);
        assert_eq!(ctrl.state, PressureState::Normal);
        assert_eq!(ctrl.concurrency.hold_reason, None);

        // Cgroup MemoryHigh ceiling drops fractional available_memory_pct to 0.4% -> immediate hold.
        snap.timestamp_ms = 1_000;
        snap.available_memory_pct_override = Some(0.4);
        let held = step(&ctrl, &snap, &topo, &cfg);
        assert_eq!(
            held.concurrency.hold_reason,
            Some(AdmissionHoldReason::LowAvailableMemory)
        );
        assert_eq!(held.state, PressureState::Pressured);
    }
}
