use super::{PressureState, QosTier, duration_ms};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;
use std::time::Duration;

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
}
