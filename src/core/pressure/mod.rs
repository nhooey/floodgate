mod bands;
mod concurrency;

pub use concurrency::CFS_THROTTLE_SATURATION_THRESHOLD;

use super::types::{
    AdmissionHoldReason, ConcurrencyObservation, ConcurrencyState, HardwareTopology, MIB,
    MemoryPressure, PolicyConfig, PressureState, TelemetrySnapshot, ThermalState,
};
use bands::{eval_decompress_band, eval_headroom_band, eval_upper_three_band, eval_upper_two_band};
use concurrency::step_concurrency;
use serde::{Deserialize, Serialize};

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
pub(super) fn warm_policy() -> PolicyConfig {
    let mut cfg = PolicyConfig::default();
    cfg.sampling.warmup = std::time::Duration::ZERO;
    cfg
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::budget::{AdmissionBlockReason, PolicyOverrideSet, compute_budget};
    use crate::core::test_helpers::*;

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
