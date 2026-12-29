use serde::{Deserialize, Serialize};
use std::fmt;
use std::path::{Path, PathBuf};
use std::str::FromStr;

pub(super) const MIB: f64 = 1024.0 * 1024.0;
pub(super) const GIB: f64 = 1024.0 * 1024.0 * 1024.0;

fn default_page_size() -> u64 {
    16_384
}

pub(super) fn default_true() -> bool {
    true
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

/// Scheduling role assigned to an admitted slot holder.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SlotRole {
    #[default]
    Primary,
    Backfill,
    Idle,
}

impl fmt::Display for SlotRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Primary => write!(f, "primary"),
            Self::Backfill => write!(f, "backfill"),
            Self::Idle => write!(f, "idle"),
        }
    }
}

/// macOS unified-memory pressure level (from `kern.memorystatus_vm_pressure_level` / GCD).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryPressure {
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
    /// `taskpolicy -b` / `PRIO_DARWIN_BG`: background QoS, restricted to E-cores with throttled I/O.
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

    /// Available (uncompressed) memory percentage: prefers `kern.memorystatus_level`,
    /// falling back to `(active + inactive + free + speculative) * page_size / total_memory`.
    pub fn available_memory_pct(&self, total_memory_bytes: u64) -> Option<f64> {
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
    /// Returns `None` when swapper limits and VM volume free space are both unavailable.
    pub fn swap_headroom_bytes(&self) -> Option<u64> {
        if self.swapfile_limit == 0 && self.vm_volume_free_bytes == 0 && self.swap_total_bytes == 0
        {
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
pub struct Band {
    pub enter: f64,
    pub exit: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct SwapinBands {
    pub elevated: Band,
    pub pressured: Band,
    pub critical: Band,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct SwapoutBands {
    pub elevated: Band,
    pub pressured: Band,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct SwapHeadroomBands {
    pub pressured: Band,
    pub critical: Band,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct DecompressBands {
    pub elevated: Option<Band>,
    pub pressured: Option<Band>,
    pub critical: Option<Band>,
}

/// Opt-in legacy static thresholds (disabled by default).
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct LegacyStaticThresholds {
    pub elevated: f64,
    pub pressured: f64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct LegacyStaticConfig {
    pub compressor_ratio: Option<LegacyStaticThresholds>,
    pub swap_used_gib: Option<LegacyStaticThresholds>,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct SamplingConfig {
    pub rate_window_ms: u64,
    pub warmup_ms: u64,
}

impl Default for SamplingConfig {
    fn default() -> Self {
        Self {
            rate_window_ms: 15_000,
            warmup_ms: 5_000,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct MemoryPolicyConfig {
    pub kernel_warning_state: PressureState,
    pub kernel_critical_state: PressureState,
    pub swapin_mib_per_s: SwapinBands,
    pub swapout_mib_per_s: SwapoutBands,
    pub swap_headroom_gib: SwapHeadroomBands,
    pub decompress_mib_per_s: Option<DecompressBands>,
    pub legacy_static: LegacyStaticConfig,
}

impl Default for MemoryPolicyConfig {
    fn default() -> Self {
        Self {
            kernel_warning_state: PressureState::Elevated,
            kernel_critical_state: PressureState::Critical,
            swapin_mib_per_s: SwapinBands {
                elevated: Band {
                    enter: 4.0,
                    exit: 1.0,
                },
                pressured: Band {
                    enter: 32.0,
                    exit: 8.0,
                },
                critical: Band {
                    enter: 128.0,
                    exit: 32.0,
                },
            },
            swapout_mib_per_s: SwapoutBands {
                elevated: Band {
                    enter: 16.0,
                    exit: 4.0,
                },
                pressured: Band {
                    enter: 96.0,
                    exit: 24.0,
                },
            },
            swap_headroom_gib: SwapHeadroomBands {
                pressured: Band {
                    enter: 16.0,
                    exit: 24.0,
                },
                critical: Band {
                    enter: 6.0,
                    exit: 10.0,
                },
            },
            decompress_mib_per_s: None,
            legacy_static: LegacyStaticConfig::default(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThermalPolicyConfig {
    pub fair: PressureState,
    pub serious: PressureState,
    pub critical: PressureState,
}

impl Default for ThermalPolicyConfig {
    fn default() -> Self {
        Self {
            fair: PressureState::Elevated,
            serious: PressureState::Pressured,
            critical: PressureState::Critical,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct HysteresisDurations {
    pub elevated_ms: u64,
    pub pressured_ms: u64,
    pub critical_ms: u64,
}

impl HysteresisDurations {
    pub const fn for_state(&self, state: PressureState) -> u64 {
        match state {
            PressureState::Normal => 0,
            PressureState::Elevated => self.elevated_ms,
            PressureState::Pressured => self.pressured_ms,
            PressureState::Critical => self.critical_ms,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct HysteresisConfig {
    pub escalate_after: HysteresisDurations,
    pub relax_after: HysteresisDurations,
}

impl Default for HysteresisConfig {
    fn default() -> Self {
        Self {
            escalate_after: HysteresisDurations {
                elevated_ms: 3_000,
                pressured_ms: 5_000,
                critical_ms: 0,
            },
            relax_after: HysteresisDurations {
                elevated_ms: 30_000,
                pressured_ms: 60_000,
                critical_ms: 30_000,
            },
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct StarvationConfig {
    pub max_wait_ms: u64,
    pub trickle_slots: usize,
    pub allow_in_pressured: bool,
}

impl Default for StarvationConfig {
    fn default() -> Self {
        Self {
            max_wait_ms: 10 * 60 * 1_000,
            trickle_slots: 1,
            allow_in_pressured: true,
        }
    }
}

/// Per-pressure-state runtime budget policy.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct StateBudgetPolicy {
    pub heavy_slots: usize,
    pub jobserver_fraction: Option<f64>,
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
pub struct BudgetPolicyConfig {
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

impl Default for BudgetPolicyConfig {
    fn default() -> Self {
        Self {
            normal: StateBudgetPolicy {
                heavy_slots: 2,
                jobserver_fraction: Some(1.0),
                jobserver_tokens: None,
                qos: QosTier::Default,
            },
            elevated: StateBudgetPolicy {
                heavy_slots: 1,
                jobserver_fraction: Some(0.5),
                jobserver_tokens: None,
                qos: QosTier::Utility,
            },
            pressured: StateBudgetPolicy {
                heavy_slots: 0,
                jobserver_fraction: Some(0.34),
                jobserver_tokens: None,
                qos: QosTier::Background,
            },
            critical: StateBudgetPolicy {
                heavy_slots: 0,
                jobserver_fraction: None,
                jobserver_tokens: Some(1),
                qos: QosTier::Background,
            },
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

/// Anti-starvation aging configuration for priority-queue selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PriorityPolicyConfig {
    pub aging_enabled: bool,
    pub aging_interval_ms: u64,
    pub max_aging_promotions: u8,
}

impl Default for PriorityPolicyConfig {
    fn default() -> Self {
        Self {
            aging_enabled: true,
            aging_interval_ms: 10 * 60 * 1_000,
            max_aging_promotions: 2,
        }
    }
}

/// Configuration for two-role primary + hysteresis-gated backfill scheduling.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct BackfillPolicyConfig {
    pub primary_slots: usize,
    pub backfill_slots: usize,
    pub max_cpu_utilization: f64,
    pub cpu_dwell_ms: u64,
    pub min_available_memory_pct: f64,
    pub min_swap_headroom_gib: f64,
    pub qos: QosTier,
}

impl Default for BackfillPolicyConfig {
    fn default() -> Self {
        Self {
            primary_slots: 1,
            backfill_slots: 1,
            max_cpu_utilization: 0.70,
            cpu_dwell_ms: 4_000,
            min_available_memory_pct: 25.0,
            min_swap_headroom_gib: 24.0,
            qos: QosTier::Default,
        }
    }
}

/// Structured reason explaining why backfill admission is currently closed.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum BackfillBlockReason {
    Disabled,
    PressureNotNormal { state: PressureState },
    Warmup,
    LowAvailableMemory { available_pct: f64, min_pct: f64 },
    LowSwapHeadroom { headroom_gib: f64, min_gib: f64 },
    HighCpuUtilization { utilization: f64, max: f64 },
    CpuDwellPending { elapsed_ms: u64, required_ms: u64 },
    CpuTelemetryUnavailable,
}

impl fmt::Display for BackfillBlockReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Disabled => write!(f, "backfill disabled"),
            Self::PressureNotNormal { state } => {
                write!(f, "pressure state is {state} (requires normal)")
            }
            Self::Warmup => write!(f, "warming up telemetry"),
            Self::LowAvailableMemory {
                available_pct,
                min_pct,
            } => write!(
                f,
                "available memory {available_pct:.0}% < floor {min_pct:.0}%"
            ),
            Self::LowSwapHeadroom {
                headroom_gib,
                min_gib,
            } => write!(
                f,
                "swap headroom {headroom_gib:.1} GiB < floor {min_gib:.1} GiB"
            ),
            Self::HighCpuUtilization { utilization, max } => write!(
                f,
                "cpu utilization {:.0}% > watermark {:.0}%",
                utilization * 100.0,
                max * 100.0
            ),
            Self::CpuDwellPending {
                elapsed_ms,
                required_ms,
            } => write!(
                f,
                "low cpu dwell {:.1}s / {:.1}s",
                *elapsed_ms as f64 / 1000.0,
                *required_ms as f64 / 1000.0
            ),
            Self::CpuTelemetryUnavailable => write!(f, "cpu utilization telemetry unavailable"),
        }
    }
}

/// Default tools whose real compilation work runs inside an external daemon (`nix-daemon`,
/// `dockerd`, `bazel`, `sccache`) outside the gated client process subtree.
pub const DEFAULT_OPAQUE_WORKER_TOOLS: &[&str] = &[
    "nix",
    "nix-build",
    "nix-shell",
    "nix-instantiate",
    "docker",
    "podman",
    "bazel",
    "sccache",
];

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
    PrimaryFullBackfillDisallowed,
    PressureHold,
    Warmup,
    SupervisorCap,
    ClassPaused,
}

impl fmt::Display for QueueBlockReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SlotsFull => write!(f, "slots_full"),
            Self::PrimaryFullBackfillDisallowed => write!(f, "primary_full_backfill_disallowed"),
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
pub struct HealthPolicyConfig {
    pub sample_interval_ms: u64,
    pub stall_cpu_threshold_pct: f64,
    pub stall_after_ms: u64,
    pub opaque_worker_tools: Vec<String>,
}

impl Default for HealthPolicyConfig {
    fn default() -> Self {
        Self {
            sample_interval_ms: 5_000,
            stall_cpu_threshold_pct: 2.0,
            stall_after_ms: 300_000,
            opaque_worker_tools: DEFAULT_OPAQUE_WORKER_TOOLS
                .iter()
                .map(|s| (*s).to_string())
                .collect(),
        }
    }
}

/// Runtime policy for the daemon event ring buffer, subscriber cap, and threshold alerts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventsPolicyConfig {
    pub ring_capacity: usize,
    pub max_subscribers: usize,
    pub queue_wait_exceeded_after_ms: u64,
    pub queue_depth_threshold: usize,
}

impl Default for EventsPolicyConfig {
    fn default() -> Self {
        Self {
            ring_capacity: 256,
            max_subscribers: 32,
            queue_wait_exceeded_after_ms: 2 * 60 * 1_000,
            queue_depth_threshold: 5,
        }
    }
}

/// Runtime policy for supervisor override lease bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SupervisorPolicyConfig {
    pub default_override_ttl_ms: u64,
    pub max_override_ttl_ms: u64,
}

impl Default for SupervisorPolicyConfig {
    fn default() -> Self {
        Self {
            default_override_ttl_ms: 15 * 60 * 1_000,
            max_override_ttl_ms: 60 * 60 * 1_000,
        }
    }
}

/// Policy configuration for the EWMA hysteresis controller and resource budgeter.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PolicyConfig {
    pub interactive_reserve: usize,
    pub budget: BudgetPolicyConfig,
    pub sampling: SamplingConfig,
    pub memory: MemoryPolicyConfig,
    pub thermal: ThermalPolicyConfig,
    pub hysteresis: HysteresisConfig,
    pub starvation: StarvationConfig,
    pub priority: PriorityPolicyConfig,
    pub backfill: BackfillPolicyConfig,
    #[serde(default)]
    pub health: HealthPolicyConfig,
    #[serde(default)]
    pub events: EventsPolicyConfig,
    #[serde(default)]
    pub supervisor: SupervisorPolicyConfig,
}

impl Default for PolicyConfig {
    fn default() -> Self {
        Self {
            interactive_reserve: 2,
            budget: BudgetPolicyConfig::default(),
            sampling: SamplingConfig::default(),
            memory: MemoryPolicyConfig::default(),
            thermal: ThermalPolicyConfig::default(),
            hysteresis: HysteresisConfig::default(),
            starvation: StarvationConfig::default(),
            priority: PriorityPolicyConfig::default(),
            backfill: BackfillPolicyConfig::default(),
            health: HealthPolicyConfig::default(),
            events: EventsPolicyConfig::default(),
            supervisor: SupervisorPolicyConfig::default(),
        }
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
    fn resolve_repo_root_handles_git_dir_and_linked_worktree_file() {
        let nested = Path::new("/work/repo/crates/app/src");
        let found = resolve_repo_root_with(nested, |p| p == Path::new("/work/repo"));
        assert_eq!(found, Some(PathBuf::from("/work/repo")));

        let no_git = resolve_repo_root_with(nested, |_| false);
        assert_eq!(no_git, None);

        // Live filesystem check for both a `.git` directory and a linked-worktree `.git` file.
        let tmp = tempfile::tempdir().unwrap();
        let wt_root = tmp.path().join("linked-wt");
        let sub = wt_root.join("a/b");
        std::fs::create_dir_all(&sub).unwrap();
        std::fs::write(
            wt_root.join(".git"),
            "gitdir: /tmp/main/.git/worktrees/wt\n",
        )
        .unwrap();
        let found_wt = resolve_repo_root_with(&sub, |p| p.join(".git").exists());
        assert_eq!(found_wt, Some(wt_root));

        let normal_root = tmp.path().join("normal-repo");
        let sub2 = normal_root.join("nested");
        std::fs::create_dir_all(normal_root.join(".git")).unwrap();
        std::fs::create_dir_all(&sub2).unwrap();
        let found_normal = resolve_repo_root_with(&sub2, |p| p.join(".git").exists());
        assert_eq!(found_normal, Some(normal_root));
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
