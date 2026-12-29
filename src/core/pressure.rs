use super::types::{
    BackfillBlockReason, DecompressBands, GIB, HardwareTopology, LegacyStaticConfig, MIB,
    MemoryPressure, PolicyConfig, PressureState, SwapHeadroomBands, SwapinBands, SwapoutBands,
    TelemetrySnapshot, ThermalState,
};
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
        let delta_pages = curr_count - prev_count;
        let inst_mib_per_s = (delta_pages as f64 * page_size as f64) / MIB / dt_s;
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

/// Per-signal latched Schmitt-trigger levels.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignalLevels {
    pub kernel: PressureState,
    pub thermal: PressureState,
    pub swapin: PressureState,
    pub swapout: PressureState,
    pub swap_headroom: PressureState,
    pub decompress: PressureState,
    pub legacy_static: PressureState,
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
            legacy_static: PressureState::Normal,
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
            .max(self.legacy_static)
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
    pub warmed_up: bool,
    pub exit_condition: Option<String>,
}

/// Pending dwell timer state for escalation or relaxation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum PendingTransition {
    None,
    Escalate {
        target: PressureState,
        since_ms: u64,
    },
    Relax {
        since_ms: u64,
    },
}

/// Stateful EWMA + hysteresis pressure controller.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ControllerState {
    pub state: PressureState,
    pub since_ms: u64,
    pub started_at_ms: u64,
    pub last_sample_ms: u64,
    pub raw_since_ms: Option<u64>,
    pub signal_levels: SignalLevels,
    pub ewma: RateEwma,
    pub last_counters: Option<CounterSnapshot>,
    pub last_load_avg_1m: f64,
    pub last_cpu_utilization: Option<f64>,
    pub cpu_low_since_ms: Option<u64>,
    pub last_headroom_gib: Option<f64>,
    pub last_available_pct: Option<f64>,
    pending: PendingTransition,
}

impl ControllerState {
    /// Initialize controller state from the first telemetry snapshot.
    pub fn new(snap: &TelemetrySnapshot, topology: &HardwareTopology, cfg: &PolicyConfig) -> Self {
        let mut init = Self {
            state: PressureState::Normal,
            since_ms: snap.timestamp_ms,
            started_at_ms: snap.timestamp_ms,
            last_sample_ms: snap.timestamp_ms,
            raw_since_ms: None,
            signal_levels: SignalLevels::default(),
            ewma: RateEwma::default(),
            last_counters: None,
            last_load_avg_1m: snap.load_avg_1m,
            last_cpu_utilization: snap.cpu_utilization,
            cpu_low_since_ms: None,
            last_headroom_gib: snap.swap_headroom_gib(),
            last_available_pct: snap.available_memory_pct(topology.total_memory_bytes),
            pending: PendingTransition::None,
        };
        init = step(&init, snap, topology, cfg);
        init
    }

    /// Evaluate whether the hysteresis-gated backfill admission criteria are satisfied.
    pub fn backfill_eligible(&self, cfg: &PolicyConfig) -> Result<(), BackfillBlockReason> {
        if cfg.backfill.backfill_slots == 0 {
            return Err(BackfillBlockReason::Disabled);
        }
        if self.state != PressureState::Normal {
            return Err(BackfillBlockReason::PressureNotNormal { state: self.state });
        }
        if !self.is_warmed_up(cfg) {
            return Err(BackfillBlockReason::Warmup);
        }
        if let Some(avail) = self.last_available_pct {
            if avail < cfg.backfill.min_available_memory_pct {
                return Err(BackfillBlockReason::LowAvailableMemory {
                    available_pct: avail,
                    min_pct: cfg.backfill.min_available_memory_pct,
                });
            }
        }
        if let Some(headroom) = self.last_headroom_gib {
            if headroom < cfg.backfill.min_swap_headroom_gib {
                return Err(BackfillBlockReason::LowSwapHeadroom {
                    headroom_gib: headroom,
                    min_gib: cfg.backfill.min_swap_headroom_gib,
                });
            }
        }
        if cfg.backfill.cpu_dwell_ms == 0 {
            if let Some(util) = self.last_cpu_utilization {
                if util > cfg.backfill.max_cpu_utilization {
                    return Err(BackfillBlockReason::HighCpuUtilization {
                        utilization: util,
                        max: cfg.backfill.max_cpu_utilization,
                    });
                }
            }
            return Ok(());
        }
        match (self.last_cpu_utilization, self.cpu_low_since_ms) {
            (Some(util), Some(since)) if util <= cfg.backfill.max_cpu_utilization => {
                let elapsed = self.last_sample_ms.saturating_sub(since);
                if elapsed >= cfg.backfill.cpu_dwell_ms {
                    Ok(())
                } else {
                    Err(BackfillBlockReason::CpuDwellPending {
                        elapsed_ms: elapsed,
                        required_ms: cfg.backfill.cpu_dwell_ms,
                    })
                }
            }
            (Some(util), _) => Err(BackfillBlockReason::HighCpuUtilization {
                utilization: util,
                max: cfg.backfill.max_cpu_utilization,
            }),
            (None, _) => Err(BackfillBlockReason::CpuTelemetryUnavailable),
        }
    }

    pub fn warmup_remaining_ms(&self, cfg: &PolicyConfig) -> u64 {
        let elapsed = self.last_sample_ms.saturating_sub(self.started_at_ms);
        cfg.sampling.warmup_ms.saturating_sub(elapsed)
    }

    pub fn is_warmed_up(&self, cfg: &PolicyConfig) -> bool {
        self.warmup_remaining_ms(cfg) == 0
    }

    /// Human-readable active reasons contributing to the current or raw pressure state.
    pub fn reasons(&self, cfg: &PolicyConfig) -> Vec<String> {
        let mut out = Vec::new();
        if self.signal_levels.kernel > PressureState::Normal {
            let label = match self.signal_levels.kernel {
                PressureState::Critical => "critical",
                _ => "warning",
            };
            out.push(format!("kernel memory pressure {label}"));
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
        if self.signal_levels.swapout > PressureState::Normal {
            let thresh = match self.signal_levels.swapout {
                PressureState::Pressured | PressureState::Critical => {
                    cfg.memory.swapout_mib_per_s.pressured.enter
                }
                _ => cfg.memory.swapout_mib_per_s.elevated.enter,
            };
            out.push(format!(
                "swap-out {:.1} MiB/s >= {:.0}",
                self.ewma.swapout_mib_per_s, thresh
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
        if self.signal_levels.thermal > PressureState::Normal {
            out.push(format!("thermal state {}", self.signal_levels.thermal));
        }
        if self.signal_levels.decompress > PressureState::Normal {
            out.push(format!(
                "decompress {:.1} MiB/s",
                self.ewma.decompress_mib_per_s
            ));
        }
        if self.signal_levels.legacy_static > PressureState::Normal {
            out.push("legacy static threshold".to_string());
        }
        out
    }

    /// Human-readable condition explaining what must happen for the controller to relax one step.
    pub fn exit_condition(&self, cfg: &PolicyConfig) -> Option<String> {
        if self.state == PressureState::Normal {
            return None;
        }
        let relax_secs = cfg.hysteresis.relax_after.for_state(self.state) / 1000;
        let next_state = self.state.relax_one_step();

        if self.signal_levels.swapin >= self.state {
            let exit = match self.state {
                PressureState::Critical => cfg.memory.swapin_mib_per_s.critical.exit,
                PressureState::Pressured => cfg.memory.swapin_mib_per_s.pressured.exit,
                PressureState::Elevated => cfg.memory.swapin_mib_per_s.elevated.exit,
                PressureState::Normal => 0.0,
            };
            return Some(format!(
                "relaxes to {next_state} after swap-in < {exit:.0} MiB/s for {relax_secs}s"
            ));
        }
        if self.signal_levels.swapout >= self.state {
            let exit = match self.state {
                PressureState::Pressured | PressureState::Critical => {
                    cfg.memory.swapout_mib_per_s.pressured.exit
                }
                _ => cfg.memory.swapout_mib_per_s.elevated.exit,
            };
            return Some(format!(
                "relaxes to {next_state} after swap-out < {exit:.0} MiB/s for {relax_secs}s"
            ));
        }
        if self.signal_levels.swap_headroom >= self.state {
            let exit = match self.state {
                PressureState::Critical => cfg.memory.swap_headroom_gib.critical.exit,
                _ => cfg.memory.swap_headroom_gib.pressured.exit,
            };
            return Some(format!(
                "relaxes to {next_state} after headroom >= {exit:.0} GiB for {relax_secs}s"
            ));
        }
        Some(format!(
            "relaxes to {next_state} after pressure clears for {relax_secs}s"
        ))
    }

    pub fn signals(&self, cfg: &PolicyConfig) -> PressureSignals {
        PressureSignals {
            raw_state: self.signal_levels.raw_max(),
            swapin_mib_per_s: self.ewma.swapin_mib_per_s,
            swapout_mib_per_s: self.ewma.swapout_mib_per_s,
            decompress_mib_per_s: self.ewma.decompress_mib_per_s,
            swap_headroom_gib: self.last_headroom_gib,
            available_memory_pct: self.last_available_pct,
            cpu_utilization: self.last_cpu_utilization,
            warmed_up: self.is_warmed_up(cfg),
            exit_condition: self.exit_condition(cfg),
        }
    }
}

fn eval_upper_three_band(prev: PressureState, value: f64, bands: &SwapinBands) -> PressureState {
    // Check enter thresholds from highest to lowest.
    let entered = if value >= bands.critical.enter {
        PressureState::Critical
    } else if value >= bands.pressured.enter {
        PressureState::Pressured
    } else if value >= bands.elevated.enter {
        PressureState::Elevated
    } else {
        PressureState::Normal
    };

    // Check retained level via exit thresholds.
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

fn eval_legacy_static(
    snap: &TelemetrySnapshot,
    topology: &HardwareTopology,
    legacy: &LegacyStaticConfig,
) -> PressureState {
    let mut level = PressureState::Normal;
    if let Some(comp) = legacy.compressor_ratio {
        let ratio = snap.compressor_ratio(topology.total_memory_bytes);
        if ratio >= comp.pressured {
            level = level.max(PressureState::Pressured);
        } else if ratio >= comp.elevated {
            level = level.max(PressureState::Elevated);
        }
    }
    if let Some(swap) = legacy.swap_used_gib {
        let swap_gib = snap.swap_used_bytes as f64 / GIB;
        if swap_gib >= swap.pressured {
            level = level.max(PressureState::Pressured);
        } else if swap_gib >= swap.elevated {
            level = level.max(PressureState::Elevated);
        }
    }
    level
}

/// Pure controller step: updates EWMA rates, evaluates per-signal Schmitt triggers,
/// and applies escalation/relaxation hysteresis dwell timers.
pub fn step(
    prev: &ControllerState,
    snap: &TelemetrySnapshot,
    topology: &HardwareTopology,
    cfg: &PolicyConfig,
) -> ControllerState {
    let now = snap.timestamp_ms;
    let ewma = match prev.last_counters {
        Some(ref counters) => prev
            .ewma
            .update(counters, snap, cfg.sampling.rate_window_ms),
        None => prev.ewma,
    };

    let kernel = match snap.memory_pressure {
        MemoryPressure::Normal => PressureState::Normal,
        MemoryPressure::Warning => cfg.memory.kernel_warning_state,
        MemoryPressure::Critical => cfg.memory.kernel_critical_state,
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
    let legacy_static = eval_legacy_static(snap, topology, &cfg.memory.legacy_static);

    let signal_levels = SignalLevels {
        kernel,
        thermal,
        swapin,
        swapout,
        swap_headroom,
        decompress,
        legacy_static,
    };
    let raw = signal_levels.raw_max();

    let (state, since_ms, pending, raw_since_ms) = if raw > prev.state {
        let escalate_since = match prev.pending {
            PendingTransition::Escalate { target, since_ms } if raw >= target => since_ms,
            _ => now,
        };
        let required_ms = cfg.hysteresis.escalate_after.for_state(raw);
        if now.saturating_sub(escalate_since) >= required_ms {
            (raw, now, PendingTransition::None, None)
        } else {
            (
                prev.state,
                prev.since_ms,
                PendingTransition::Escalate {
                    target: raw,
                    since_ms: escalate_since,
                },
                Some(escalate_since),
            )
        }
    } else if raw < prev.state {
        let relax_since = match prev.pending {
            PendingTransition::Relax { since_ms } => since_ms,
            _ => now,
        };
        let required_ms = cfg.hysteresis.relax_after.for_state(prev.state);
        if now.saturating_sub(relax_since) >= required_ms {
            let next_state = prev.state.relax_one_step();
            if raw < next_state {
                (
                    next_state,
                    now,
                    PendingTransition::Relax { since_ms: now },
                    Some(now),
                )
            } else {
                (next_state, now, PendingTransition::None, None)
            }
        } else {
            (
                prev.state,
                prev.since_ms,
                PendingTransition::Relax {
                    since_ms: relax_since,
                },
                Some(relax_since),
            )
        }
    } else {
        (prev.state, prev.since_ms, PendingTransition::None, None)
    };

    let cpu_low_since_ms = if state == PressureState::Normal
        && snap
            .cpu_utilization
            .is_some_and(|u| u <= cfg.backfill.max_cpu_utilization)
    {
        prev.cpu_low_since_ms.or(Some(now))
    } else {
        None
    };

    ControllerState {
        state,
        since_ms,
        started_at_ms: prev.started_at_ms,
        last_sample_ms: now,
        raw_since_ms,
        signal_levels,
        ewma,
        last_counters: Some(CounterSnapshot::from_telemetry(snap)),
        last_load_avg_1m: snap.load_avg_1m,
        last_cpu_utilization: snap.cpu_utilization,
        cpu_low_since_ms,
        last_headroom_gib: headroom_gib,
        last_available_pct: snap.available_memory_pct(topology.total_memory_bytes),
        pending,
    }
}

#[cfg(test)]
mod tests {
    use super::super::budget::{AdmissionBlockReason, PolicyOverrideSet, compute_budget};
    use super::super::test_helpers::*;
    use super::super::types::{LegacyStaticThresholds, QosTier};
    use super::*;

    #[test]
    fn warn_with_cold_swap_degrades_to_one_slot() {
        let topo = sample_topology();
        let cfg = PolicyConfig::default();
        let mut snap = nominal_telemetry(0);
        snap.memory_pressure = MemoryPressure::Warning;
        snap.raw_pressure_level = 2;
        snap.swap_used_bytes = 23 * GIB_U64;
        snap.swap_total_bytes = 24 * GIB_U64;
        snap.compressor_bytes = 16 * GIB_U64; // 50% of 32 GiB

        let ctrl = ControllerState::new(&snap, &topo, &cfg);
        // After 5 seconds (past 3s elevated escalate_after and 5s warmup) with 0 swap rates:
        let (ctrl, _) = advance_seconds(ctrl, snap, &topo, &cfg, 5, 0, 0);

        assert_eq!(ctrl.state, PressureState::Elevated);
        let budget = compute_budget(&topo, &ctrl, &cfg, &PolicyOverrideSet::default(), 0, None);
        assert_eq!(budget.heavy_slot_limit, 1);
        // floor(10 * 0.5) = 5 tokens.
        assert_eq!(budget.jobserver_token_target, 5);
        assert_eq!(budget.recommended_qos, QosTier::Utility);
        assert_eq!(budget.admission_block_reason, None);
    }

    #[test]
    fn warn_with_active_swapin_holds_after_dwell() {
        let topo = sample_topology();
        let cfg = PolicyConfig::default();
        let mut snap = nominal_telemetry(0);
        snap.memory_pressure = MemoryPressure::Warning;
        snap.raw_pressure_level = 2;

        let ctrl = ControllerState::new(&snap, &topo, &cfg);
        // Active swap-in at 200 MiB/s for 5s -> pressured or critical.
        let (ctrl, _) = advance_seconds(ctrl, snap, &topo, &cfg, 5, 200, 0);

        assert!(
            ctrl.state >= PressureState::Pressured,
            "expected Pressured or Critical, got {:?}",
            ctrl.state
        );
        let budget = compute_budget(&topo, &ctrl, &cfg, &PolicyOverrideSet::default(), 0, None);
        assert_eq!(budget.heavy_slot_limit, 0);
        assert!(matches!(
            budget.admission_block_reason,
            Some(AdmissionBlockReason::PressureHold { .. })
        ));
    }

    #[test]
    fn kernel_critical_escalates_immediately() {
        let topo = sample_topology();
        let cfg = PolicyConfig::default();
        let snap0 = nominal_telemetry(0);
        let ctrl = ControllerState::new(&snap0, &topo, &cfg);
        assert_eq!(ctrl.state, PressureState::Normal);

        let mut crit = nominal_telemetry(1_000);
        crit.memory_pressure = MemoryPressure::Critical;
        crit.raw_pressure_level = 4;
        let ctrl = step(&ctrl, &crit, &topo, &cfg);
        assert_eq!(ctrl.state, PressureState::Critical);
    }

    #[test]
    fn hysteresis_does_not_flap() {
        let topo = sample_topology();
        let cfg = PolicyConfig::default();
        let snap0 = nominal_telemetry(0);
        let ctrl = ControllerState::new(&snap0, &topo, &cfg);

        // Drive swap-in at 40 MiB/s until we enter Pressured (5s dwell after crossing 32 MiB/s).
        let (mut ctrl, mut snap) = advance_seconds(ctrl, snap0, &topo, &cfg, 10, 40, 0);
        assert_eq!(ctrl.state, PressureState::Pressured);

        // Oscillate between 30 and 34 MiB/s for 90 seconds: must stay Pressured (exit is < 8 MiB/s).
        for i in 0..90 {
            let rate = if i % 2 == 0 { 30 } else { 34 };
            let (next_ctrl, next_snap) = advance_seconds(ctrl, snap, &topo, &cfg, 1, rate, 0);
            ctrl = next_ctrl;
            snap = next_snap;
            assert_eq!(
                ctrl.state,
                PressureState::Pressured,
                "flapped out of Pressured at iteration {i} (ewma={:.2})",
                ctrl.ewma.swapin_mib_per_s
            );
        }

        // Now drop swap-in to 0 MiB/s: EWMA decays below 8 MiB/s, then must wait 60s to relax.
        let mut secs_below_exit = 0u64;
        let mut relaxed_at_below_secs = None;
        for _ in 0..120 {
            let (next_ctrl, next_snap) = advance_seconds(ctrl, snap, &topo, &cfg, 1, 0, 0);
            ctrl = next_ctrl;
            snap = next_snap;
            if ctrl.ewma.swapin_mib_per_s < 8.0 {
                secs_below_exit += 1;
            }
            if ctrl.state == PressureState::Elevated {
                relaxed_at_below_secs = Some(secs_below_exit);
                break;
            }
        }
        assert_eq!(ctrl.state, PressureState::Elevated);
        assert!(
            relaxed_at_below_secs.is_some_and(|s| s >= 60),
            "relaxed too early: {relaxed_at_below_secs:?}s below exit"
        );
    }

    #[test]
    fn relaxes_one_step_at_a_time() {
        let topo = sample_topology();
        let cfg = PolicyConfig::default();
        let mut snap = nominal_telemetry(0);
        snap.memory_pressure = MemoryPressure::Critical;
        snap.raw_pressure_level = 4;

        let ctrl = ControllerState::new(&snap, &topo, &cfg);
        assert_eq!(ctrl.state, PressureState::Critical);

        // Pressure clears completely.
        snap.memory_pressure = MemoryPressure::Normal;
        snap.raw_pressure_level = 1;

        // First tick starts the 30s relax timer for Critical -> Pressured.
        let (ctrl, snap) = advance_seconds(ctrl, snap, &topo, &cfg, 30, 0, 0);
        assert_eq!(ctrl.state, PressureState::Critical);
        let (ctrl, snap) = advance_seconds(ctrl, snap, &topo, &cfg, 1, 0, 0);
        assert_eq!(ctrl.state, PressureState::Pressured);

        // Pressured -> Elevated takes 60s.
        let (ctrl, snap) = advance_seconds(ctrl, snap, &topo, &cfg, 59, 0, 0);
        assert_eq!(ctrl.state, PressureState::Pressured);
        let (ctrl, snap) = advance_seconds(ctrl, snap, &topo, &cfg, 1, 0, 0);
        assert_eq!(ctrl.state, PressureState::Elevated);

        // Elevated -> Normal takes 30s.
        let (ctrl, snap) = advance_seconds(ctrl, snap, &topo, &cfg, 29, 0, 0);
        assert_eq!(ctrl.state, PressureState::Elevated);
        let (ctrl, _) = advance_seconds(ctrl, snap, &topo, &cfg, 1, 0, 0);
        assert_eq!(ctrl.state, PressureState::Normal);
    }

    #[test]
    fn legacy_static_disabled_by_default() {
        let topo = sample_topology();
        let cfg = PolicyConfig::default();
        let mut snap = nominal_telemetry(0);
        snap.compressor_bytes = 20 * GIB_U64; // 62.5% of RAM
        snap.swap_used_bytes = 23 * GIB_U64;
        snap.swap_total_bytes = 24 * GIB_U64;

        let ctrl = ControllerState::new(&snap, &topo, &cfg);
        let (ctrl, _) = advance_seconds(ctrl, snap, &topo, &cfg, 10, 0, 0);
        assert_eq!(ctrl.state, PressureState::Normal);
    }

    #[test]
    fn legacy_static_enabled_holds() {
        let topo = sample_topology();
        let mut cfg = PolicyConfig::default();
        cfg.memory.legacy_static.compressor_ratio = Some(LegacyStaticThresholds {
            elevated: 0.25,
            pressured: 0.40,
        });
        cfg.memory.legacy_static.swap_used_gib = Some(LegacyStaticThresholds {
            elevated: 4.0,
            pressured: 8.0,
        });

        let mut snap = nominal_telemetry(0);
        snap.compressor_bytes = 16 * GIB_U64; // 50% >= 40%
        snap.swap_used_bytes = 10 * GIB_U64; // 10 GiB >= 8 GiB
        snap.swap_total_bytes = 12 * GIB_U64;

        let ctrl = ControllerState::new(&snap, &topo, &cfg);
        let (ctrl, _) = advance_seconds(ctrl, snap, &topo, &cfg, 6, 0, 0);
        assert_eq!(ctrl.state, PressureState::Pressured);
        let budget = compute_budget(&topo, &ctrl, &cfg, &PolicyOverrideSet::default(), 0, None);
        assert_eq!(budget.heavy_slot_limit, 0);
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
        assert_eq!(b_warm.heavy_slot_limit, 2);
        assert_eq!(b_warm.admission_block_reason, None);
    }

    #[test]
    fn live_fixture_2026_12_12_classifies_pressured_or_worse() {
        // Live telemetry measured 2026-12-12 on 32 GiB M2 Pro:
        // RAM 32 GiB / 16 KiB pages, kernel WARN (2), memorystatus_level 36%,
        // compressor 1,063,665 pages (16.23 GiB), swap 23,470 / 24,576 MiB (24 files, limit 100),
        // swap-in ~10,000 pages/s (~156 MiB/s), swap-out ~12,000 pages/s (~187.5 MiB/s),
        // VM volume free 176 GiB, thermal Nominal.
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
        };

        let mut ctrl = ControllerState::new(&snap, &topo, &cfg);
        for _ in 0..6 {
            snap.timestamp_ms += 1_000;
            snap.swapins += 10_000; // ~156.25 MiB/s
            snap.swapouts += 12_000; // ~187.5 MiB/s
            snap.decompressions += 60_000;
            snap.compressions += 65_000;
            ctrl = step(&ctrl, &snap, &topo, &cfg);
        }

        assert!(
            ctrl.state >= PressureState::Pressured,
            "live 2026-12-12 fixture should classify Pressured or worse, got {:?}",
            ctrl.state
        );
        let budget = compute_budget(&topo, &ctrl, &cfg, &PolicyOverrideSet::default(), 0, None);
        assert_eq!(budget.heavy_slot_limit, 0);
    }
}
