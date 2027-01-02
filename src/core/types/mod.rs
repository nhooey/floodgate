mod policy;
mod provenance;

pub use policy::{
    AdmissionHoldReason, Band, BudgetPolicyConfig, ConcurrencyConfig, ConcurrencyObservation,
    ConcurrencyState, DecompressBands, EventsPolicyConfig, HealthPolicyConfig, HysteresisConfig,
    HysteresisDurations, KernelLevelConfig, MemoryPolicyConfig, PolicyConfig, PriorityClass,
    PriorityPolicyConfig, SamplingConfig, StarvationConfig, StateBudgetPolicy,
    SupervisorPolicyConfig, SwapHeadroomBands, SwapinBands, SwapoutBands, ThermalPolicyConfig,
};
pub use provenance::{
    HolderHealth, HolderStallState, JobProvenance, ProcessTreeMetrics, QueueBlockReason,
    WorkerVisibility, classify_worker_visibility, resolve_repo_root_with,
};

use serde::{Deserialize, Serialize};
use std::fmt;
use std::time::Duration;

pub(in crate::core) const MIB: f64 = 1024.0 * 1024.0;
pub(in crate::core) const GIB: f64 = 1024.0 * 1024.0 * 1024.0;

fn default_page_size() -> u64 {
    16_384
}

pub(crate) fn duration_ms(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

/// Cumulative host CPU ticks across all cores for instantaneous utilization delta sampling.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CpuTicks {
    pub user: u64,
    pub system: u64,
    pub nice: u64,
    pub idle: u64,
}

impl CpuTicks {
    pub const fn active(self) -> u64 {
        self.user
            .saturating_add(self.system)
            .saturating_add(self.nice)
    }

    pub const fn total(self) -> u64 {
        self.active().saturating_add(self.idle)
    }
}

/// Compute instantaneous CPU utilization in `[0.0, 1.0]` from two cumulative `CpuTicks` readings.
/// Returns `None` on zero elapsed ticks or counter regression/wrap.
pub fn compute_cpu_utilization(prev: CpuTicks, curr: CpuTicks) -> Option<f64> {
    if curr.user < prev.user
        || curr.system < prev.system
        || curr.nice < prev.nice
        || curr.idle < prev.idle
    {
        return None;
    }
    let d_active = (curr.user - prev.user)
        .saturating_add(curr.system - prev.system)
        .saturating_add(curr.nice - prev.nice);
    let d_idle = curr.idle - prev.idle;
    let d_total = d_active.saturating_add(d_idle);
    if d_total == 0 {
        return None;
    }
    Some((d_active as f64 / d_total as f64).clamp(0.0, 1.0))
}

/// Observed human-idle state from the host OS.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum HumanIdleReading {
    /// Host reports `duration_ms` milliseconds since the last human input event.
    Idle { duration_ms: u64 },
    /// No interactive/graphical/TTY user session is present (e.g. headless host).
    NoSession,
    /// Platform idle telemetry is unavailable or could not be queried.
    Unavailable,
}

/// Host AC/battery power source state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PowerSource {
    Ac,
    Battery,
    Unknown,
}

impl fmt::Display for PowerSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Ac => write!(f, "ac"),
            Self::Battery => write!(f, "battery"),
            Self::Unknown => write!(f, "unknown"),
        }
    }
}

/// Point-in-time snapshot of human-idle and power-source telemetry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdleTelemetrySnapshot {
    pub human_idle: HumanIdleReading,
    pub power_source: PowerSource,
}

impl Default for IdleTelemetrySnapshot {
    fn default() -> Self {
        Self {
            human_idle: HumanIdleReading::Unavailable,
            power_source: PowerSource::Unknown,
        }
    }
}

/// Scheduling role assigned to an admitted slot holder.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SlotRole {
    #[default]
    Primary,
    FastLane,
    Idle,
}

impl fmt::Display for SlotRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Primary => write!(f, "primary"),
            Self::FastLane => write!(f, "fast_lane"),
            Self::Idle => write!(f, "idle"),
        }
    }
}

/// Memory pressure level (macOS `kern.memorystatus_vm_pressure_level` / GCD or Linux cgroup v2 + optional PSI).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryPressure {
    #[default]
    Normal,
    Warning,
    Critical,
}

impl fmt::Display for MemoryPressure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Normal => write!(f, "normal"),
            Self::Warning => write!(f, "warning"),
            Self::Critical => write!(f, "critical"),
        }
    }
}

/// Four-state hysteresis controller pressure state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PressureState {
    Normal,
    Elevated,
    Pressured,
    Critical,
}

impl PressureState {
    /// Relax exactly one step toward `Normal`.
    pub const fn relax_one_step(self) -> Self {
        match self {
            Self::Critical => Self::Pressured,
            Self::Pressured => Self::Elevated,
            Self::Elevated => Self::Normal,
            Self::Normal => Self::Normal,
        }
    }
}

impl fmt::Display for PressureState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Normal => write!(f, "normal"),
            Self::Elevated => write!(f, "elevated"),
            Self::Pressured => write!(f, "pressured"),
            Self::Critical => write!(f, "critical"),
        }
    }
}

/// Apple Silicon thermal state (from `NSProcessInfo.processInfo.thermalState`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThermalState {
    Nominal,
    Fair,
    Serious,
    Critical,
}

impl fmt::Display for ThermalState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Nominal => write!(f, "nominal"),
            Self::Fair => write!(f, "fair"),
            Self::Serious => write!(f, "serious"),
            Self::Critical => write!(f, "critical"),
        }
    }
}

/// macOS `taskpolicy` QoS tier recommended by the daemon for newly admitted commands.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QosTier {
    /// No `taskpolicy` QoS clamp: runs at standard default QoS so P-cores and E-cores are both used.
    #[default]
    Default,
    /// `taskpolicy -c utility`: clamps to Utility QoS (strongly E-core-biased on Apple Silicon).
    Utility,
    /// `taskpolicy -b`: background QoS, restricted to E-cores with throttled I/O.
    Background,
}

impl fmt::Display for QosTier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Default => write!(f, "default"),
            Self::Utility => write!(f, "utility"),
            Self::Background => write!(f, "background"),
        }
    }
}

/// Static host hardware topology discovered at daemon startup.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct HardwareTopology {
    pub perf_cores: usize,
    pub efficiency_cores: usize,
    pub total_memory_bytes: u64,
}

impl HardwareTopology {
    pub fn total_cores(&self) -> usize {
        self.perf_cores.saturating_add(self.efficiency_cores).max(1)
    }
}

/// Immutable point-in-time system telemetry snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct TelemetrySnapshot {
    pub timestamp_ms: u64,
    pub memory_pressure: MemoryPressure,
    pub thermal_state: ThermalState,
    pub compressor_bytes: u64,
    pub internal_bytes: u64,
    pub purgeable_bytes: u64,
    pub swap_used_bytes: u64,
    pub swap_total_bytes: u64,
    pub load_avg_1m: f64,
    #[serde(default)]
    pub cpu_utilization: Option<f64>,
    #[serde(default = "default_page_size")]
    pub page_size_bytes: u64,
    #[serde(default)]
    pub raw_pressure_level: u64,
    #[serde(default)]
    pub memorystatus_level: Option<u64>,
    #[serde(default)]
    pub decompressions: u64,
    #[serde(default)]
    pub compressions: u64,
    #[serde(default)]
    pub swapins: u64,
    #[serde(default)]
    pub swapouts: u64,
    #[serde(default)]
    pub pageins: u64,
    #[serde(default)]
    pub total_uncompressed_pages_in_compressor: u64,
    #[serde(default)]
    pub wire_count: u64,
    #[serde(default)]
    pub active_count: u64,
    #[serde(default)]
    pub inactive_count: u64,
    #[serde(default)]
    pub free_count: u64,
    #[serde(default)]
    pub speculative_count: u64,
    #[serde(default)]
    pub swapfile_cnt: u64,
    #[serde(default)]
    pub swapfile_limit: u64,
    #[serde(default)]
    pub swapfile_size_max: u64,
    #[serde(default)]
    pub vm_volume_free_bytes: u64,
    /// Optional fractional available-memory percentage `[0.0, 100.0]` computed directly
    /// from platform/cgroup ceilings (e.g. Linux `min(memory.high, memory.max)`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub available_memory_pct_override: Option<f64>,
    /// Optional Linux cgroup v2 CFS throttle ratio `delta_nr_throttled / delta_nr_periods` in `[0.0, 1.0]`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cgroup_cpu_throttle_ratio: Option<f64>,
}

impl Default for TelemetrySnapshot {
    fn default() -> Self {
        Self {
            timestamp_ms: 0,
            memory_pressure: MemoryPressure::Normal,
            thermal_state: ThermalState::Nominal,
            compressor_bytes: 0,
            internal_bytes: 0,
            purgeable_bytes: 0,
            swap_used_bytes: 0,
            swap_total_bytes: 0,
            load_avg_1m: 0.0,
            cpu_utilization: None,
            page_size_bytes: default_page_size(),
            raw_pressure_level: 1,
            memorystatus_level: None,
            decompressions: 0,
            compressions: 0,
            swapins: 0,
            swapouts: 0,
            pageins: 0,
            total_uncompressed_pages_in_compressor: 0,
            wire_count: 0,
            active_count: 0,
            inactive_count: 0,
            free_count: 0,
            speculative_count: 0,
            swapfile_cnt: 0,
            swapfile_limit: 0,
            swapfile_size_max: 0,
            vm_volume_free_bytes: 0,
            available_memory_pct_override: None,
            cgroup_cpu_throttle_ratio: None,
        }
    }
}

impl TelemetrySnapshot {
    pub fn compressor_ratio(&self, total_memory_bytes: u64) -> f64 {
        if total_memory_bytes == 0 {
            0.0
        } else {
            self.compressor_bytes as f64 / total_memory_bytes as f64
        }
    }

    /// Available (uncompressed) memory percentage: prefers `available_memory_pct_override`
    /// (e.g. Linux cgroup v2 `min(memory.high, memory.max)`), then `kern.memorystatus_level`,
    /// falling back to `(active + inactive + free + speculative) * page_size / total_memory`.
    pub fn available_memory_pct(&self, total_memory_bytes: u64) -> Option<f64> {
        if let Some(pct) = self.available_memory_pct_override {
            return Some(pct.clamp(0.0, 100.0));
        }
        if let Some(level) = self.memorystatus_level {
            return Some((level as f64).clamp(0.0, 100.0));
        }
        let avail_pages = self
            .active_count
            .saturating_add(self.inactive_count)
            .saturating_add(self.free_count)
            .saturating_add(self.speculative_count);
        if total_memory_bytes == 0 || avail_pages == 0 {
            return None;
        }
        let page_size = self.page_size_bytes.max(4096);
        let avail_bytes = avail_pages.saturating_mul(page_size) as f64;
        Some(((avail_bytes / total_memory_bytes as f64) * 100.0).clamp(0.0, 100.0))
    }

    /// Swap headroom: `allocated - used + min(vm_volume_free, files_left * max_file_size)`.
    /// Returns `None` when dynamic swapper limits and VM volume free space are both unavailable
    /// (e.g. Linux hosts with fixed swap partitions or zram).
    pub fn swap_headroom_bytes(&self) -> Option<u64> {
        if self.swapfile_limit == 0 && self.vm_volume_free_bytes == 0 {
            return None;
        }
        let avail_in_existing = self.swap_total_bytes.saturating_sub(self.swap_used_bytes);
        let files_left = self.swapfile_limit.saturating_sub(self.swapfile_cnt);
        let expandable = self
            .vm_volume_free_bytes
            .min(files_left.saturating_mul(self.swapfile_size_max));
        Some(avail_in_existing.saturating_add(expandable))
    }

    pub fn swap_headroom_gib(&self) -> Option<f64> {
        self.swap_headroom_bytes().map(|b| b as f64 / GIB)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cpu_utilization_delta_handles_normal_zero_and_wrap() {
        let prev = CpuTicks {
            user: 100,
            system: 50,
            nice: 10,
            idle: 840,
        };
        let curr = CpuTicks {
            user: 130,
            system: 70,
            nice: 10,
            idle: 890,
        };
        // d_active = 30 + 20 = 50, d_idle = 50, d_total = 100 -> 0.5
        let util = compute_cpu_utilization(prev, curr).expect("valid delta");
        assert!((util - 0.5).abs() < 1e-9, "got {util}");

        // Zero delta returns None.
        assert_eq!(compute_cpu_utilization(curr, curr), None);

        // Counter wrap / regression returns None.
        let wrapped = CpuTicks { user: 5, ..curr };
        assert_eq!(compute_cpu_utilization(curr, wrapped), None);

        // 100% busy and 0% busy bounds.
        let all_busy = CpuTicks { user: 230, ..curr };
        assert!((compute_cpu_utilization(curr, all_busy).unwrap() - 1.0).abs() < 1e-9);
        let all_idle = CpuTicks { idle: 990, ..curr };
        assert!((compute_cpu_utilization(curr, all_idle).unwrap() - 0.0).abs() < 1e-9);
    }
}
