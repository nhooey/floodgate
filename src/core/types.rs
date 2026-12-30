use serde::{Deserialize, Serialize};
use std::fmt;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::Duration;

pub(super) const MIB: f64 = 1024.0 * 1024.0;
pub(super) const GIB: f64 = 1024.0 * 1024.0 * 1024.0;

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

/// Schmitt-trigger hysteresis band for a single threshold level.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct Band {
    pub enter: f64,
    pub exit: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct KernelLevelConfig {
    pub warning: PressureState,
    pub critical: PressureState,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct SwapinBands {
    pub elevated: Band,
    pub pressured: Band,
    pub critical: Band,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct SwapoutBands {
    pub elevated: Band,
    pub pressured: Band,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct SwapHeadroomBands {
    pub pressured: Band,
    pub critical: Band,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct DecompressBands {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elevated: Option<Band>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pressured: Option<Band>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub critical: Option<Band>,
}

/// Closed-loop headroom concurrency controller and launch cooldown configuration.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct ConcurrencyConfig {
    /// Minimum dynamic heavy-slot target when not in an admission hold.
    pub min_slots: usize,
    /// Maximum dynamic heavy-slot target allowed under abundant host headroom.
    pub max_slots: usize,
    /// Minimum pause after each heavy-slot grant before admitting another heavy job.
    #[serde(with = "humantime_serde")]
    pub launch_cooldown: Duration,
    /// Host CPU utilization ceiling (%) allowing additive +1 slot expansion.
    pub expand_cpu_max: f64,
    /// Host CPU utilization floor (%) triggering additive -1 slot contraction.
    pub shrink_cpu_min: f64,
    /// Minimum available memory (%) required for additive +1 slot expansion.
    pub expand_avail_mem_min: f64,
    /// Available memory (%) below which an immediate 0s admission hold activates.
    pub hold_avail_mem_max: f64,
    /// Swap-out rate (MiB/s) at or above which an immediate 0s admission hold activates.
    pub hold_swapout_mib_per_s: f64,
    /// Sustained clean-headroom dwell before expanding `target_limit` by +1.
    #[serde(with = "humantime_serde")]
    pub expand_dwell: Duration,
    /// Sustained CPU-saturation dwell before shrinking `target_limit` by -1.
    #[serde(with = "humantime_serde")]
    pub shrink_dwell: Duration,
    /// Sustained clean-telemetry dwell before clearing an admission hold.
    #[serde(with = "humantime_serde")]
    pub recovery_dwell: Duration,
    /// Local holder CPU percentage threshold below which an active holder counts as
    /// low-CPU / remote-waiting for expansion visibility.
    pub opaque_worker_cpu_max: f64,
    /// Per-`(tool, subcommand)` duration estimator ring-buffer window size.
    pub eta_window: usize,
    /// Exponential recency decay factor in `(0.0, 1.0]` for duration quantiles.
    pub eta_decay: f64,
    /// Fallback ETA duration for unseen `(tool, subcommand)` keys (`0s` disables fallback).
    #[serde(with = "humantime_serde")]
    pub eta_default_duration: Duration,
    /// Maximum concurrent slots reserved for the bounded fast lane.
    pub fast_lane_max_slots: usize,
    /// Weighted `p80` threshold below which a non-denylisted key is eligible for the fast lane.
    #[serde(with = "humantime_serde")]
    pub fast_lane_threshold: Duration,
    /// Runtime after which a fast-lane holder automatically demotes into heavy slot accounting.
    #[serde(with = "humantime_serde")]
    pub fast_lane_demote_after: Duration,
    /// Oldest heavy-waiter duration above which fast-lane bypass pauses to prevent starvation.
    #[serde(with = "humantime_serde")]
    pub fast_lane_starvation_ceiling: Duration,
    /// Deficit Round-Robin quantum (heavy grants per repository turn before rotation).
    pub drr_quantum: usize,
}

impl ConcurrencyConfig {
    pub fn launch_cooldown_ms(&self) -> u64 {
        duration_ms(self.launch_cooldown)
    }

    pub fn expand_dwell_ms(&self) -> u64 {
        duration_ms(self.expand_dwell)
    }

    pub fn shrink_dwell_ms(&self) -> u64 {
        duration_ms(self.shrink_dwell)
    }

    pub fn recovery_dwell_ms(&self) -> u64 {
        duration_ms(self.recovery_dwell)
    }

    pub fn eta_default_duration_ms(&self) -> u64 {
        duration_ms(self.eta_default_duration)
    }

    pub fn fast_lane_threshold_ms(&self) -> u64 {
        duration_ms(self.fast_lane_threshold)
    }

    pub fn fast_lane_demote_after_ms(&self) -> u64 {
        duration_ms(self.fast_lane_demote_after)
    }

    pub fn fast_lane_starvation_ceiling_ms(&self) -> u64 {
        duration_ms(self.fast_lane_starvation_ceiling)
    }
}

/// Typed reason why the headroom concurrency controller is holding new heavy admissions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdmissionHoldReason {
    MemoryPressureWarning,
    MemoryPressureCritical,
    LowAvailableMemory,
    SwapoutSurge,
    ThermalSerious,
    ThermalCritical,
}

impl AdmissionHoldReason {
    /// Whether this hold corresponds to a `Critical` pressure severity (no starvation trickle).
    pub const fn is_critical(self) -> bool {
        matches!(self, Self::MemoryPressureCritical | Self::ThermalCritical)
    }
}

impl fmt::Display for AdmissionHoldReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MemoryPressureWarning => write!(f, "memory pressure warning"),
            Self::MemoryPressureCritical => write!(f, "memory pressure critical"),
            Self::LowAvailableMemory => write!(f, "low available memory"),
            Self::SwapoutSurge => write!(f, "swap-out surge"),
            Self::ThermalSerious => write!(f, "thermal state serious"),
            Self::ThermalCritical => write!(f, "thermal state critical"),
        }
    }
}

/// Pure state of the headroom concurrency controller across ticks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConcurrencyState {
    /// Current dynamic heavy-slot target in `min_slots..=max_slots`.
    pub target_limit: usize,
    /// Active immediate admission hold reason, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hold_reason: Option<AdmissionHoldReason>,
    /// Monotonic timestamp (ms) when sustained expansion-headroom dwell began.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expand_since_ms: Option<u64>,
    /// Monotonic timestamp (ms) when sustained CPU-saturation shrink dwell began.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shrink_since_ms: Option<u64>,
    /// Monotonic timestamp (ms) when sustained clean telemetry began while in a hold.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recovery_since_ms: Option<u64>,
    /// Monotonic timestamp (ms) when the pool became completely idle (`active == 0 && queued == 0`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_since_ms: Option<u64>,
}

impl ConcurrencyState {
    pub const fn new(min_slots: usize) -> Self {
        let initial = if min_slots == 0 { 1 } else { min_slots };
        Self {
            target_limit: initial,
            hold_reason: None,
            expand_since_ms: None,
            shrink_since_ms: None,
            recovery_since_ms: None,
            idle_since_ms: None,
        }
    }
}

/// Pure workload observation fed into the headroom concurrency controller on each tick.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ConcurrencyObservation {
    /// Number of currently active heavy-slot holders.
    pub active_heavy: usize,
    /// Number of waiting requests in the heavy queue.
    pub queued_heavy: usize,
    /// Whether any active heavy holder is an `OpaqueWorker` or has observed local CPU
    /// at or below `concurrency.opaque_worker_cpu_max`.
    pub has_low_cpu_or_opaque_holder: bool,
    /// Monotonic timestamp (ms) of the most recent heavy-slot grant, if any.
    pub last_heavy_grant_at_ms: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct SamplingConfig {
    #[serde(with = "humantime_serde")]
    pub tick: Duration,
    #[serde(with = "humantime_serde")]
    pub rate_window: Duration,
    #[serde(with = "humantime_serde")]
    pub warmup: Duration,
}

impl SamplingConfig {
    pub fn rate_window_ms(&self) -> u64 {
        duration_ms(self.rate_window)
    }

    pub fn warmup_ms(&self) -> u64 {
        duration_ms(self.warmup)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct MemoryPolicyConfig {
    pub kernel_level: KernelLevelConfig,
    pub swapin_mib_per_s: SwapinBands,
    pub swapout_mib_per_s: SwapoutBands,
    pub swap_headroom_gib: SwapHeadroomBands,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decompress_mib_per_s: Option<DecompressBands>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct ThermalPolicyConfig {
    pub fair: PressureState,
    pub serious: PressureState,
    pub critical: PressureState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct HysteresisDurations {
    #[serde(with = "humantime_serde")]
    pub elevated: Duration,
    #[serde(with = "humantime_serde")]
    pub pressured: Duration,
    #[serde(with = "humantime_serde")]
    pub critical: Duration,
}

impl HysteresisDurations {
    pub const ZERO: Self = Self {
        elevated: Duration::ZERO,
        pressured: Duration::ZERO,
        critical: Duration::ZERO,
    };

    pub fn for_state_ms(&self, state: PressureState) -> u64 {
        match state {
            PressureState::Normal => 0,
            PressureState::Elevated => duration_ms(self.elevated),
            PressureState::Pressured => duration_ms(self.pressured),
            PressureState::Critical => duration_ms(self.critical),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct HysteresisConfig {
    pub escalate_after: HysteresisDurations,
    pub relax_after: HysteresisDurations,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct StarvationConfig {
    #[serde(with = "humantime_serde")]
    pub max_wait: Duration,
    pub trickle_slots: usize,
    pub states: Vec<PressureState>,
}

impl StarvationConfig {
    pub fn max_wait_ms(&self) -> u64 {
        duration_ms(self.max_wait)
    }

    pub fn allows_pressured(&self) -> bool {
        self.states.contains(&PressureState::Pressured)
    }
}

/// Per-pressure-state runtime budget policy.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct StateBudgetPolicy {
    pub heavy_slots: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jobserver_fraction: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jobserver_tokens: Option<usize>,
    pub qos: QosTier,
}

impl StateBudgetPolicy {
    /// Resolve the jobserver token target for this state from `base_tokens`.
    /// Explicit `jobserver_tokens` takes precedence over `jobserver_fraction`.
    pub fn resolve_tokens(&self, base_tokens: usize) -> usize {
        if let Some(tokens) = self.jobserver_tokens {
            tokens.max(1)
        } else if let Some(fraction) = self.jobserver_fraction {
            ((base_tokens as f64 * fraction).floor() as usize).max(1)
        } else {
            base_tokens.max(1)
        }
    }
}

/// Runtime per-state resource budget policy across all four pressure tiers.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct BudgetPolicyConfig {
    pub interactive_reserve: usize,
    pub normal: StateBudgetPolicy,
    pub elevated: StateBudgetPolicy,
    pub pressured: StateBudgetPolicy,
    pub critical: StateBudgetPolicy,
}

impl BudgetPolicyConfig {
    pub fn for_state(&self, state: PressureState) -> StateBudgetPolicy {
        match state {
            PressureState::Normal => self.normal,
            PressureState::Elevated => self.elevated,
            PressureState::Pressured => self.pressured,
            PressureState::Critical => self.critical,
        }
    }
}

/// Priority class for queued command admission (`interactive > normal > batch > idle`).
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum PriorityClass {
    Interactive = 0,
    #[default]
    #[serde(alias = "heavy")]
    Normal = 1,
    #[serde(alias = "bulk", alias = "low")]
    Batch = 2,
    Idle = 3,
}

impl PriorityClass {
    /// Numeric scheduling rank where smaller values have higher priority.
    pub const fn rank(self) -> u8 {
        self as u8
    }
}

impl fmt::Display for PriorityClass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Interactive => write!(f, "interactive"),
            Self::Normal => write!(f, "normal"),
            Self::Batch => write!(f, "batch"),
            Self::Idle => write!(f, "idle"),
        }
    }
}

impl FromStr for PriorityClass {
    type Err = String;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "interactive" => Ok(Self::Interactive),
            "normal" | "heavy" => Ok(Self::Normal),
            "batch" | "bulk" | "low" => Ok(Self::Batch),
            "idle" => Ok(Self::Idle),
            other => Err(format!(
                "invalid priority class '{other}' (expected interactive, normal, batch/bulk, or idle)"
            )),
        }
    }
}

/// Priority scheduling, task-epoch ancestor stop list, and anti-starvation aging configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct PriorityPolicyConfig {
    pub ancestor_stop_list: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_ancestor_stop_list: Vec<String>,
    pub aging_enabled: bool,
    #[serde(with = "humantime_serde")]
    pub aging_interval: Duration,
    pub max_aging_promotions: u8,
}

impl PriorityPolicyConfig {
    pub fn aging_interval_ms(&self) -> u64 {
        duration_ms(self.aging_interval)
    }

    /// Combined ancestor stop list (`ancestor_stop_list` plus `extra_ancestor_stop_list`).
    pub fn effective_ancestor_stop_list(&self) -> Vec<String> {
        let mut combined = self.ancestor_stop_list.clone();
        combined.extend(self.extra_ancestor_stop_list.iter().cloned());
        combined
    }
}

/// Whether a holder's CPU work runs inside its local process subtree or inside an external daemon.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerVisibility {
    #[default]
    LocalSubtree,
    OpaqueWorker,
}

impl fmt::Display for WorkerVisibility {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::LocalSubtree => write!(f, "local_subtree"),
            Self::OpaqueWorker => write!(f, "opaque_worker"),
        }
    }
}

/// Classify whether `tool` delegates work to an external daemon outside the gated client subtree.
pub fn classify_worker_visibility(
    tool: Option<&str>,
    opaque_worker_tools: &[String],
) -> WorkerVisibility {
    let Some(raw) = tool else {
        return WorkerVisibility::LocalSubtree;
    };
    let name = Path::new(raw)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or(raw)
        .trim();
    if name.is_empty() {
        return WorkerVisibility::LocalSubtree;
    }
    if opaque_worker_tools
        .iter()
        .any(|entry| entry.eq_ignore_ascii_case(name))
    {
        WorkerVisibility::OpaqueWorker
    } else {
        WorkerVisibility::LocalSubtree
    }
}

/// Pure upward directory walk finding the nearest directory containing a `.git` file or directory.
pub fn resolve_repo_root_with<F>(cwd: &Path, mut has_git_entry: F) -> Option<PathBuf>
where
    F: FnMut(&Path) -> bool,
{
    let mut current = Some(cwd);
    while let Some(dir) = current {
        if has_git_entry(dir) {
            return Some(dir.to_path_buf());
        }
        current = dir.parent();
    }
    None
}

/// Structured job provenance attached to queued requests and active slot holders.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobProvenance {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo_root: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subcommand: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initiator: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
}

impl JobProvenance {
    pub fn is_empty(&self) -> bool {
        self.cwd.is_none()
            && self.repo_root.is_none()
            && self.tool.is_none()
            && self.subcommand.is_none()
            && self.initiator.is_none()
            && self.label.is_none()
    }

    /// Canonical checkout location key for same-repository contention grouping.
    pub fn location_key(&self) -> Option<&str> {
        self.repo_root
            .as_deref()
            .filter(|s| !s.is_empty())
            .or_else(|| self.cwd.as_deref().filter(|s| !s.is_empty()))
    }
}

/// Typed per-waiter explanation for why a specific queued request cannot start yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueBlockReason {
    SlotsFull,
    LaunchCooldown,
    PressureHold,
    Warmup,
    SupervisorCap,
    ClassPaused,
}

impl fmt::Display for QueueBlockReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SlotsFull => write!(f, "slots_full"),
            Self::LaunchCooldown => write!(f, "launch_cooldown"),
            Self::PressureHold => write!(f, "pressure_hold"),
            Self::Warmup => write!(f, "warmup"),
            Self::SupervisorCap => write!(f, "supervisor_cap"),
            Self::ClassPaused => write!(f, "class_paused"),
        }
    }
}

/// Raw local process-tree CPU and RSS reading for one active holder.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcessTreeMetrics {
    pub sample_ts_ms: u64,
    pub total_cpu_ns: u64,
    pub rss_bytes: u64,
    pub process_count: usize,
}

/// Pure stall classification for an active slot holder.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum HolderStallState {
    #[default]
    Active,
    IdleLocal {
        idle_for_ms: u64,
    },
    Stalled {
        idle_for_ms: u64,
        same_repo_waiters: usize,
    },
    Opaque,
}

/// Lightweight live health telemetry tracked on each active holder.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct HolderHealth {
    #[serde(default)]
    pub wait_ms: u64,
    #[serde(default)]
    pub worker_visibility: WorkerVisibility,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_pct: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_idle_since_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rss_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_rss_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub process_count: Option<usize>,
    #[serde(default)]
    pub stall_state: HolderStallState,
    #[serde(default)]
    pub same_repo_waiters: usize,
    #[serde(skip)]
    pub last_cpu_sample: Option<(u64, u64)>,
}

/// Runtime policy for per-holder local-subtree health sampling and stall classification.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct HealthPolicyConfig {
    #[serde(with = "humantime_serde")]
    pub sample_interval: Duration,
    pub stall_cpu_threshold_pct: f64,
    #[serde(with = "humantime_serde")]
    pub stall_after: Duration,
    pub opaque_worker_tools: Vec<String>,
}

impl HealthPolicyConfig {
    pub fn sample_interval_ms(&self) -> u64 {
        duration_ms(self.sample_interval)
    }

    pub fn stall_after_ms(&self) -> u64 {
        duration_ms(self.stall_after)
    }
}

/// Runtime policy for the daemon event ring buffer, subscriber cap, and threshold alerts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct EventsPolicyConfig {
    pub ring_capacity: usize,
    pub max_subscribers: usize,
    #[serde(with = "humantime_serde")]
    pub queue_wait_exceeded_after: Duration,
    pub queue_depth_threshold: usize,
}

impl EventsPolicyConfig {
    pub fn queue_wait_exceeded_after_ms(&self) -> u64 {
        duration_ms(self.queue_wait_exceeded_after)
    }
}

/// Runtime policy for supervisor override lease bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct SupervisorPolicyConfig {
    #[serde(with = "humantime_serde")]
    pub default_override_ttl: Duration,
    #[serde(with = "humantime_serde")]
    pub max_override_ttl: Duration,
}

impl SupervisorPolicyConfig {
    pub fn default_override_ttl_ms(&self) -> u64 {
        duration_ms(self.default_override_ttl)
    }

    pub fn max_override_ttl_ms(&self) -> u64 {
        duration_ms(self.max_override_ttl)
    }
}

/// Policy configuration for the headroom concurrency controller and resource budgeter.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct PolicyConfig {
    pub sampling: SamplingConfig,
    pub concurrency: ConcurrencyConfig,
    pub memory: MemoryPolicyConfig,
    pub thermal: ThermalPolicyConfig,
    pub hysteresis: HysteresisConfig,
    pub budget: BudgetPolicyConfig,
    pub starvation: StarvationConfig,
    pub priority: PriorityPolicyConfig,
    pub health: HealthPolicyConfig,
    pub events: EventsPolicyConfig,
    pub supervisor: SupervisorPolicyConfig,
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

    #[test]
    fn priority_class_parses_bulk_and_low_aliases() {
        assert_eq!(
            "bulk".parse::<PriorityClass>().unwrap(),
            PriorityClass::Batch
        );
        assert_eq!(
            "low".parse::<PriorityClass>().unwrap(),
            PriorityClass::Batch
        );
        assert_eq!(
            "heavy".parse::<PriorityClass>().unwrap(),
            PriorityClass::Normal
        );
        let parsed: PriorityClass = serde_json::from_str("\"bulk\"").unwrap();
        assert_eq!(parsed, PriorityClass::Batch);
    }

    #[test]
    fn resolve_repo_root_with_walks_upward_to_matching_ancestor() {
        let nested = Path::new("/work/repo/crates/app/src");
        let found = resolve_repo_root_with(nested, |p| p == Path::new("/work/repo"));
        assert_eq!(found, Some(PathBuf::from("/work/repo")));

        let no_git = resolve_repo_root_with(nested, |_| false);
        assert_eq!(no_git, None);
    }

    #[test]
    fn classify_worker_visibility_marks_nix_docker_bazel_sccache_opaque() {
        let cfg = HealthPolicyConfig::default();
        for tool in [
            "nix",
            "/nix/var/nix/profiles/default/bin/nix",
            "docker",
            "bazel",
            "sccache",
        ] {
            assert_eq!(
                classify_worker_visibility(Some(tool), &cfg.opaque_worker_tools),
                WorkerVisibility::OpaqueWorker,
                "expected {tool} to be OpaqueWorker"
            );
        }
        for tool in ["cargo", "rustc", "pytest", "/usr/bin/make"] {
            assert_eq!(
                classify_worker_visibility(Some(tool), &cfg.opaque_worker_tools),
                WorkerVisibility::LocalSubtree,
                "expected {tool} to be LocalSubtree"
            );
        }
        assert_eq!(
            classify_worker_visibility(None, &cfg.opaque_worker_tools),
            WorkerVisibility::LocalSubtree
        );
    }
}
