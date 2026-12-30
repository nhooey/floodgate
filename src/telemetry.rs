use crate::config::Config;
use crate::core::{
    CpuTicks, HardwareTopology, MemoryPressure, TelemetrySnapshot, ThermalState,
    compute_cpu_utilization,
};
use std::collections::HashSet;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// Trait abstracting OS telemetry so tests can inject deterministic synthetic snapshots
/// without making kernel calls.
pub trait TelemetrySource: Send + Sync {
    fn topology(&self) -> HardwareTopology;
    fn sample(&self) -> TelemetrySnapshot;
    fn count_active_build_processes(&self) -> usize;
}

/// Trait abstracting sysctl and `statfs` reads so telemetry sampling can be unit-tested
/// without touching kernel interfaces.
pub trait SysctlReader: Send + Sync {
    fn read_u64(&self, name: &str) -> Option<u64>;
    fn read_bytes(&self, name: &str) -> Option<Vec<u8>>;
    fn statfs_available_bytes(&self, path: &str) -> Option<u64>;
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

fn default_build_process_set() -> HashSet<String> {
    Config::from_defaults()
        .build_process_names
        .into_iter()
        .collect()
}

pub fn is_build_process_name(name: &str, allowed: &HashSet<String>) -> bool {
    allowed.contains(name)
}

pub fn pressure_from_raw_level(raw: u64) -> MemoryPressure {
    // kern.memorystatus_vm_pressure_level: 1 = Normal, 2 = Warning, 4 = Critical.
    match raw {
        4.. => MemoryPressure::Critical,
        2..=3 => MemoryPressure::Warning,
        _ => MemoryPressure::Normal,
    }
}

/// Pure parser for Linux `/proc/stat` aggregate `cpu ` tick counters.
pub fn parse_proc_stat_cpu(content: &str) -> Option<CpuTicks> {
    let line = content.lines().find(|l| l.starts_with("cpu "))?;
    let mut parts = line.split_whitespace();
    let _label = parts.next()?;
    let user: u64 = parts.next()?.parse().ok()?;
    let nice: u64 = parts.next()?.parse().ok()?;
    let system_base: u64 = parts.next()?.parse().ok()?;
    let idle_base: u64 = parts.next()?.parse().ok()?;
    let iowait: u64 = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
    let irq: u64 = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
    let softirq: u64 = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
    let steal: u64 = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
    Some(CpuTicks {
        user,
        nice,
        system: system_base
            .saturating_add(irq)
            .saturating_add(softirq)
            .saturating_add(steal),
        idle: idle_base.saturating_add(iowait),
    })
}

/// Cumulative cgroup v2 `cpu.stat` counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CgroupCpuStat {
    pub usage_usec: u64,
    pub nr_periods: u64,
    pub nr_throttled: u64,
    pub throttled_usec: u64,
}

/// Cumulative cgroup v2 `memory.events` counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CgroupMemoryEvents {
    pub low: u64,
    pub high: u64,
    pub max: u64,
    pub oom: u64,
    pub oom_kill: u64,
}

impl CgroupMemoryEvents {
    /// Component-wise monotonic counter delta (`curr - prev`), saturating at zero on reset.
    pub const fn saturating_delta(self, prev: Self) -> Self {
        Self {
            low: self.low.saturating_sub(prev.low),
            high: self.high.saturating_sub(prev.high),
            max: self.max.saturating_sub(prev.max),
            oom: self.oom.saturating_sub(prev.oom),
            oom_kill: self.oom_kill.saturating_sub(prev.oom_kill),
        }
    }
}

/// Optional Linux PSI (`some` / `full` 10-second stall averages in `[0.0, 100.0]`).
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct PsiSample {
    pub some_avg10: f64,
    pub full_avg10: f64,
}

/// Combine optional cgroup and host PSI readings via component-wise maximum so an idle
/// service cgroup (such as `floodgate.service`) never masks host-wide pressure.
pub fn combine_psi_max(cgroup: Option<PsiSample>, host: Option<PsiSample>) -> Option<PsiSample> {
    match (cgroup, host) {
        (Some(c), Some(h)) => Some(PsiSample {
            some_avg10: c.some_avg10.max(h.some_avg10),
            full_avg10: c.full_avg10.max(h.full_avg10),
        }),
        (Some(c), None) => Some(c),
        (None, Some(h)) => Some(h),
        (None, None) => None,
    }
}

/// Result of choosing between cgroup swap telemetry (bounded cgroup) and host swap telemetry
/// (unbounded service cgroup).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LinuxSwapSelection {
    pub next_prev_cgroup_swap_bytes: Option<u64>,
    pub delta_swap_bytes: u64,
    pub swapouts: u64,
    pub next_cumulative_cgroup_swapout_pages: u64,
    pub swap_used_bytes: u64,
}

/// Select cgroup swap counters only when a finite effective memory limit is configured on the
/// cgroup; otherwise fall back to host `/proc/vmstat` and `/proc/meminfo`.
#[allow(clippy::too_many_arguments)]
pub fn select_linux_swap_metrics(
    cgroup_eff_limit: Option<u64>,
    cgroup_swap_now: Option<u64>,
    prev_cgroup_swap_bytes: Option<u64>,
    host_swap_used_bytes: u64,
    host_pswpout: u64,
    delta_vmstat_pswpout: u64,
    page_size_bytes: u64,
    cumulative_cgroup_swapout_pages: u64,
) -> LinuxSwapSelection {
    let next_prev_cgroup_swap_bytes = cgroup_swap_now.or(prev_cgroup_swap_bytes);
    if cgroup_eff_limit.is_some() {
        if let Some(curr_swap) = cgroup_swap_now {
            let delta_bytes =
                prev_cgroup_swap_bytes.map_or(0, |prev| curr_swap.saturating_sub(prev));
            let next_cum_pages = cumulative_cgroup_swapout_pages
                .saturating_add(delta_bytes / page_size_bytes.max(1));
            return LinuxSwapSelection {
                next_prev_cgroup_swap_bytes: Some(curr_swap),
                delta_swap_bytes: delta_bytes,
                swapouts: next_cum_pages,
                next_cumulative_cgroup_swapout_pages: next_cum_pages,
                swap_used_bytes: curr_swap,
            };
        }
    }
    LinuxSwapSelection {
        next_prev_cgroup_swap_bytes,
        delta_swap_bytes: delta_vmstat_pswpout.saturating_mul(page_size_bytes),
        swapouts: host_pswpout,
        next_cumulative_cgroup_swapout_pages: cumulative_cgroup_swapout_pages,
        swap_used_bytes: host_swap_used_bytes,
    }
}

/// Pure input bundle for calibrated Linux cgroup v2 memory pressure classification.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct CgroupMemoryPressureInput {
    pub memory_current: u64,
    pub effective_limit: Option<u64>,
    pub delta_events: CgroupMemoryEvents,
    pub delta_swap_bytes: u64,
    pub memory_psi: Option<PsiSample>,
    pub prev_pressure: MemoryPressure,
}

/// Pure parser for `/proc/self/cgroup` returning the relative cgroup v2 path under `/sys/fs/cgroup`.
///
/// Extracts the unified hierarchy line (`0::<path>`), strips any leading `/`, and rejects
/// path-traversal segments (`..`). Root cgroup (`0::/`) returns `Some("")`.
pub fn parse_cgroup_v2_path(proc_self_cgroup: &str) -> Option<String> {
    let raw = proc_self_cgroup
        .lines()
        .find_map(|line| line.strip_prefix("0::"))?;
    let trimmed = raw.trim().trim_start_matches('/');
    if trimmed.split('/').any(|seg| seg == "..") {
        return None;
    }
    Some(trimmed.to_string())
}

/// Pure parser for cgroup v2 byte counters/limits (`memory.current`, `memory.high`, `memory.max`,
/// `memory.swap.current`). Returns `None` for `"max"` (unbounded) or invalid input.
pub fn parse_cgroup_limit_bytes(content: &str) -> Option<u64> {
    let trimmed = content.trim();
    if trimmed.is_empty() || trimmed == "max" {
        return None;
    }
    trimmed.parse::<u64>().ok()
}

/// Effective cgroup v2 memory ceiling: `min(memory.high, memory.max)` whenever `memory.high`
/// is finite, avoiding false headroom when `memory.high < memory.max` drives zram reclaim.
pub const fn effective_mem_limit(memory_high: Option<u64>, memory_max: Option<u64>) -> Option<u64> {
    match (memory_high, memory_max) {
        (Some(high), Some(max)) => Some(if high < max { high } else { max }),
        (Some(high), None) => Some(high),
        (None, Some(max)) => Some(max),
        (None, None) => None,
    }
}

/// Pure available-memory percentage within a cgroup ceiling `[0.0, 100.0]`.
pub fn compute_cgroup_available_memory_pct(
    memory_current: u64,
    effective_limit: u64,
) -> Option<f64> {
    if effective_limit == 0 {
        return None;
    }
    let avail = effective_limit.saturating_sub(memory_current) as f64;
    Some(((avail / effective_limit as f64) * 100.0).clamp(0.0, 100.0))
}

/// Effective Linux available-memory percentage clamped against the tighter of cgroup
/// `effective_mem_limit` and host `/proc/meminfo` `MemAvailable / MemTotal`.
pub fn effective_available_memory_pct(
    host_mem_available: Option<u64>,
    host_mem_total: u64,
    cgroup_current: Option<u64>,
    cgroup_effective_limit: Option<u64>,
) -> Option<f64> {
    let host_pct = host_mem_available
        .filter(|_| host_mem_total > 0)
        .map(|avail| ((avail as f64 / host_mem_total as f64) * 100.0).clamp(0.0, 100.0));
    let cgroup_pct = match (cgroup_current, cgroup_effective_limit) {
        (Some(cur), Some(lim)) => compute_cgroup_available_memory_pct(cur, lim),
        _ => None,
    };
    match (host_pct, cgroup_pct) {
        (Some(h), Some(c)) => Some(h.min(c)),
        (None, Some(c)) => Some(c),
        (Some(h), None) => Some(h),
        (None, None) => None,
    }
}

/// Pure parser for cgroup v2 `cpu.max` (`"<quota_usec> <period_usec>"` or `"max <period_usec>"`).
/// Returns finite quota expressed in logical cores (`quota_usec / period_usec`), or `None` when uncapped.
pub fn parse_cpu_max(content: &str) -> Option<f64> {
    let mut parts = content.split_whitespace();
    let quota_str = parts.next()?;
    let period_str = parts.next()?;
    if quota_str == "max" {
        return None;
    }
    let quota_usec: u64 = quota_str.parse().ok()?;
    let period_usec: u64 = period_str.parse().ok()?;
    if quota_usec == 0 || period_usec == 0 {
        return None;
    }
    Some(quota_usec as f64 / period_usec as f64)
}

/// Pure parser for cgroup v2 `cpu.stat`. Requires `usage_usec`; CFS quota fields default to `0`
/// when absent (uncapped cgroups omit `nr_periods`, `nr_throttled`, and `throttled_usec`).
pub fn parse_cpu_stat(content: &str) -> Option<CgroupCpuStat> {
    let mut usage_usec: Option<u64> = None;
    let mut nr_periods = 0u64;
    let mut nr_throttled = 0u64;
    let mut throttled_usec = 0u64;

    for line in content.lines() {
        let mut parts = line.split_whitespace();
        let Some(key) = parts.next() else {
            continue;
        };
        let Some(val) = parts.next().and_then(|s| s.parse::<u64>().ok()) else {
            continue;
        };
        match key {
            "usage_usec" => usage_usec = Some(val),
            "nr_periods" => nr_periods = val,
            "nr_throttled" => nr_throttled = val,
            "throttled_usec" => throttled_usec = val,
            _ => {}
        }
    }

    Some(CgroupCpuStat {
        usage_usec: usage_usec?,
        nr_periods,
        nr_throttled,
        throttled_usec,
    })
}

/// Pure clamped cgroup v2 CPU utilization percentage:
/// `clamp((delta_usage_usec / (delta_wall_usec * quota_cores)) * 100.0, 0.0, 100.0)`.
/// Clamping absorbs 100ms CFS period quantization overshoot (e.g. `104.3%`–`110.6%` in `E6`).
pub fn compute_cgroup_cpu_util_pct(
    prev: CgroupCpuStat,
    curr: CgroupCpuStat,
    delta_wall_usec: u64,
    quota_cores: f64,
) -> Option<f64> {
    if delta_wall_usec == 0
        || !quota_cores.is_finite()
        || quota_cores <= 0.0
        || curr.usage_usec < prev.usage_usec
    {
        return None;
    }
    let delta_usage = (curr.usage_usec - prev.usage_usec) as f64;
    let denom = delta_wall_usec as f64 * quota_cores;
    if denom <= 0.0 || !denom.is_finite() {
        return None;
    }
    Some(((delta_usage / denom) * 100.0).clamp(0.0, 100.0))
}

/// Pure cgroup v2 CFS throttle ratio: `delta_nr_throttled / delta_nr_periods` in `[0.0, 1.0]`.
/// Returns `None` when no CFS periods elapsed or counters regressed.
pub fn compute_cfs_throttle_ratio(prev: CgroupCpuStat, curr: CgroupCpuStat) -> Option<f64> {
    if curr.nr_periods < prev.nr_periods || curr.nr_throttled < prev.nr_throttled {
        return None;
    }
    let delta_periods = curr.nr_periods - prev.nr_periods;
    if delta_periods == 0 {
        return None;
    }
    let delta_throttled = curr.nr_throttled - prev.nr_throttled;
    Some((delta_throttled as f64 / delta_periods as f64).clamp(0.0, 1.0))
}

/// Pure parser for cgroup v2 `memory.events`.
pub fn parse_memory_events(content: &str) -> CgroupMemoryEvents {
    let mut events = CgroupMemoryEvents::default();
    for line in content.lines() {
        let mut parts = line.split_whitespace();
        let Some(key) = parts.next() else {
            continue;
        };
        let Some(val) = parts.next().and_then(|s| s.parse::<u64>().ok()) else {
            continue;
        };
        match key {
            "low" => events.low = val,
            "high" => events.high = val,
            "max" => events.max = val,
            "oom" => events.oom = val,
            "oom_kill" => events.oom_kill = val,
            _ => {}
        }
    }
    events
}

/// Pure parser for Linux PSI files (`/proc/pressure/{memory,cpu}` or cgroup `*.pressure`).
/// Accepts either two-line (`some` + `full`) or one-line (`some` only) PSI outputs.
pub fn parse_psi_pressure(content: &str) -> Option<PsiSample> {
    let mut some_avg10: Option<f64> = None;
    let mut full_avg10: Option<f64> = None;

    for line in content.lines() {
        let mut parts = line.split_whitespace();
        let Some(kind) = parts.next() else {
            continue;
        };
        let avg10 = parts
            .find_map(|tok| tok.strip_prefix("avg10="))
            .and_then(|v| v.parse::<f64>().ok())
            .filter(|v| v.is_finite() && *v >= 0.0);
        match (kind, avg10) {
            ("some", Some(v)) => some_avg10 = Some(v),
            ("full", Some(v)) => full_avg10 = Some(v),
            _ => {}
        }
    }

    if some_avg10.is_none() && full_avg10.is_none() {
        return None;
    }

    Some(PsiSample {
        some_avg10: some_avg10.unwrap_or(0.0),
        full_avg10: full_avg10.unwrap_or(0.0),
    })
}

/// Pure Linux cgroup v2 memory pressure classifier calibrated against `E6` zram reclaim
/// with strictly optional PSI layering (never requiring `CONFIG_PSI`).
///
/// - **`Critical`:** `Δoom > 0`, `Δoom_kill > 0`, `Δmax > 0`, or `cur >= 0.95 * effective_limit`
///   with both `Δswap > 0` and `Δhigh > 0` (or optional PSI `full avg10 >= 10%`).
/// - **`Warning`:** `Δhigh > 0`, `cur / effective_limit >= 0.90`, `Δswap > 0`, hysteresis retention
///   in `[0.85, 0.90)` when previously `>= Warning`, or optional PSI `some avg10 >= 10%` /
///   `full avg10 >= 2%`.
/// - **`Normal`:** `Δhigh == 0`, `Δswap == 0`, `cur / effective_limit < 0.85`, and optional PSI
///   below warning thresholds (or absent).
pub fn classify_cgroup_memory_pressure(input: CgroupMemoryPressureInput) -> MemoryPressure {
    let ratio = input
        .effective_limit
        .filter(|&lim| lim > 0)
        .map(|lim| input.memory_current as f64 / lim as f64);

    let delta_oom_or_max =
        input.delta_events.oom > 0 || input.delta_events.oom_kill > 0 || input.delta_events.max > 0;
    let delta_high = input.delta_events.high > 0;
    let delta_swap = input.delta_swap_bytes > 0;

    let cgroup_level =
        if delta_oom_or_max || (ratio.is_some_and(|r| r >= 0.95) && delta_swap && delta_high) {
            MemoryPressure::Critical
        } else if delta_high
            || delta_swap
            || ratio.is_some_and(|r| r >= 0.90)
            || (ratio.is_some_and(|r| r >= 0.85) && input.prev_pressure >= MemoryPressure::Warning)
        {
            MemoryPressure::Warning
        } else {
            MemoryPressure::Normal
        };

    let psi_level = match input.memory_psi {
        Some(psi) if psi.full_avg10 >= 10.0 => MemoryPressure::Critical,
        Some(psi) if psi.some_avg10 >= 10.0 || psi.full_avg10 >= 2.0 => MemoryPressure::Warning,
        _ => MemoryPressure::Normal,
    };

    cgroup_level.max(psi_level)
}

fn update_cpu_utilization(
    prev_slot: &Mutex<Option<CpuTicks>>,
    curr: Option<CpuTicks>,
) -> Option<f64> {
    let curr = curr?;
    let mut guard = prev_slot.lock().unwrap_or_else(|e| e.into_inner());
    let util = guard.and_then(|prev| compute_cpu_utilization(prev, curr));
    *guard = Some(curr);
    util
}

#[cfg(target_os = "macos")]
mod platform {
    use super::*;
    use dispatch2::{
        DispatchObject, DispatchQueue, DispatchQueueAttr, DispatchRetained, DispatchSource,
        dispatch_source_memorypressure_flags_t, dispatch_source_type_t,
    };
    use libproc::libproc::proc_pid;
    use libproc::processes::{ProcFilter, pids_by_type};
    use mach2::kern_return::KERN_SUCCESS;
    use mach2::message::mach_msg_type_number_t;
    use mach2::port::mach_port_t;
    use mach2::traps::mach_task_self;
    use mach2::vm::mach_vm_deallocate;
    use mach2::vm_page_size::vm_page_size;
    use mach2::vm_types::{integer_t, mach_vm_address_t, mach_vm_size_t, natural_t};
    use objc2_foundation::{NSProcessInfo, NSProcessInfoThermalState};
    use std::ffi::{CString, c_void};
    use sysctl::{Ctl, CtlValue, Sysctl};

    const PRESSURE_NORMAL: u8 = 0;
    const PRESSURE_WARNING: u8 = 1;
    const PRESSURE_CRITICAL: u8 = 2;

    /// Real macOS sysctl + `statfs` reader.
    pub struct NativeSysctlReader;

    impl SysctlReader for NativeSysctlReader {
        fn read_u64(&self, name: &str) -> Option<u64> {
            let ctl = Ctl::new(name).ok()?;
            match ctl.value().ok()? {
                CtlValue::Uint(v) => Some(u64::from(v)),
                CtlValue::Int(v) if v >= 0 => Some(v as u64),
                CtlValue::Ulong(v) => Some(v),
                CtlValue::Long(v) if v >= 0 => Some(v as u64),
                CtlValue::U64(v) => Some(v),
                CtlValue::S64(v) if v >= 0 => Some(v as u64),
                _ => None,
            }
        }

        fn read_bytes(&self, name: &str) -> Option<Vec<u8>> {
            let ctl = Ctl::new(name).ok()?;
            match ctl.value().ok()? {
                CtlValue::Struct(bytes) => Some(bytes),
                _ => None,
            }
        }

        fn statfs_available_bytes(&self, path: &str) -> Option<u64> {
            let c_path = CString::new(path).ok()?;
            let mut stat: libc::statfs = unsafe { std::mem::zeroed() };
            let rc = unsafe { libc::statfs(c_path.as_ptr(), &mut stat) };
            if rc != 0 {
                return None;
            }
            Some(stat.f_bavail.saturating_mul(u64::from(stat.f_bsize)))
        }
    }

    /// macOS-native telemetry backend using GCD `DISPATCH_SOURCE_TYPE_MEMORYPRESSURE`
    /// (as an immediate wake-up signal), Mach `host_statistics64(HOST_VM_INFO64)`,
    /// `NSProcessInfo.thermalState`, `sysctl`, `statfs`, and `libproc`.
    pub struct NativeTelemetry {
        topology: HardwareTopology,
        sysctl: Arc<dyn SysctlReader>,
        pressure_level: Arc<AtomicU8>,
        prev_cpu_ticks: Mutex<Option<CpuTicks>>,
        build_process_names: HashSet<String>,
        clock_base_ms: u64,
        clock_origin: Instant,
        // Keeps the GCD queue and dispatch source alive for the daemon's lifetime.
        _pressure_watcher: Option<MemoryPressureWatcher>,
    }

    struct MemoryPressureWatcher {
        _queue: DispatchRetained<DispatchQueue>,
        source: DispatchRetained<DispatchSource>,
        context: *mut PressureContext,
    }

    // Safety: DispatchSource and AtomicU8 context are thread-safe by GCD contract.
    unsafe impl Send for MemoryPressureWatcher {}
    unsafe impl Sync for MemoryPressureWatcher {}

    impl Drop for MemoryPressureWatcher {
        fn drop(&mut self) {
            self.source.cancel();
            // Safety: context was allocated with Box::into_raw and owned by this watcher.
            unsafe {
                let _ = Box::from_raw(self.context);
            }
        }
    }

    struct PressureContext {
        level: Arc<AtomicU8>,
        sysctl: Arc<dyn SysctlReader>,
        on_change: Option<Box<dyn Fn() + Send + Sync>>,
    }

    fn encode_pressure(level: MemoryPressure) -> u8 {
        match level {
            MemoryPressure::Normal => PRESSURE_NORMAL,
            MemoryPressure::Warning => PRESSURE_WARNING,
            MemoryPressure::Critical => PRESSURE_CRITICAL,
        }
    }

    fn decode_pressure(encoded: u8) -> MemoryPressure {
        match encoded {
            PRESSURE_CRITICAL => MemoryPressure::Critical,
            PRESSURE_WARNING => MemoryPressure::Warning,
            _ => MemoryPressure::Normal,
        }
    }

    extern "C" fn memory_pressure_handler(ctx: *mut c_void) {
        if ctx.is_null() {
            return;
        }
        // Safety: ctx points to a live PressureContext owned by MemoryPressureWatcher.
        let ctx = unsafe { &*(ctx as *const PressureContext) };
        if let Some(raw) = ctx.sysctl.read_u64("kern.memorystatus_vm_pressure_level") {
            ctx.level.store(
                encode_pressure(pressure_from_raw_level(raw)),
                Ordering::SeqCst,
            );
        }
        if let Some(ref notify) = ctx.on_change {
            notify();
        }
    }

    impl NativeTelemetry {
        pub fn new(on_pressure_change: Option<Box<dyn Fn() + Send + Sync>>) -> Self {
            let sysctl: Arc<dyn SysctlReader> = Arc::new(NativeSysctlReader);
            Self::with_sysctl_reader(sysctl, on_pressure_change, true)
        }

        pub fn with_sysctl_reader(
            sysctl: Arc<dyn SysctlReader>,
            on_pressure_change: Option<Box<dyn Fn() + Send + Sync>>,
            start_watcher: bool,
        ) -> Self {
            let topology = read_hardware_topology(sysctl.as_ref());
            let initial = sysctl
                .read_u64("kern.memorystatus_vm_pressure_level")
                .map(pressure_from_raw_level)
                .unwrap_or(MemoryPressure::Normal);
            let pressure_level = Arc::new(AtomicU8::new(encode_pressure(initial)));
            let watcher = if start_watcher {
                start_memory_pressure_watcher(
                    pressure_level.clone(),
                    sysctl.clone(),
                    on_pressure_change,
                )
            } else {
                None
            };

            Self {
                topology,
                sysctl,
                pressure_level,
                prev_cpu_ticks: Mutex::new(read_cpu_ticks()),
                build_process_names: default_build_process_set(),
                clock_base_ms: now_ms(),
                clock_origin: Instant::now(),
                _pressure_watcher: watcher,
            }
        }

        fn sample_timestamp_ms(&self) -> u64 {
            let elapsed =
                u64::try_from(self.clock_origin.elapsed().as_millis()).unwrap_or(u64::MAX);
            self.clock_base_ms.saturating_add(elapsed)
        }

        pub fn with_build_process_names(mut self, names: Vec<String>) -> Self {
            self.build_process_names = names.into_iter().collect();
            self
        }

        #[cfg(test)]
        pub(crate) fn set_cached_pressure_for_test(&self, level: MemoryPressure) {
            self.pressure_level
                .store(encode_pressure(level), Ordering::SeqCst);
        }
    }

    fn start_memory_pressure_watcher(
        level: Arc<AtomicU8>,
        sysctl: Arc<dyn SysctlReader>,
        on_change: Option<Box<dyn Fn() + Send + Sync>>,
    ) -> Option<MemoryPressureWatcher> {
        let queue = DispatchQueue::new(
            "io.nhooey.floodgate.memorypressure",
            DispatchQueueAttr::SERIAL,
        );
        let mask = (dispatch_source_memorypressure_flags_t::DISPATCH_MEMORYPRESSURE_NORMAL.0
            | dispatch_source_memorypressure_flags_t::DISPATCH_MEMORYPRESSURE_WARN.0
            | dispatch_source_memorypressure_flags_t::DISPATCH_MEMORYPRESSURE_CRITICAL.0)
            as usize;

        let source_type =
            (&raw const dispatch2::_dispatch_source_type_memorypressure) as dispatch_source_type_t;
        let source = unsafe { DispatchSource::new(source_type, 0, mask, Some(&queue)) };

        let ctx = Box::into_raw(Box::new(PressureContext {
            level,
            sysctl,
            on_change,
        }));
        unsafe {
            source.set_context(ctx as *mut c_void);
        }
        source.set_event_handler_f(memory_pressure_handler);
        source.resume();

        Some(MemoryPressureWatcher {
            _queue: queue,
            source,
            context: ctx,
        })
    }

    impl TelemetrySource for NativeTelemetry {
        fn topology(&self) -> HardwareTopology {
            self.topology
        }

        fn sample(&self) -> TelemetrySnapshot {
            let vm = read_vm_stats();
            let (swap_used_bytes, swap_total_bytes) = read_swap_usage(self.sysctl.as_ref());
            let thermal_state = read_thermal_state();
            let load_avg_1m = read_load_avg_1m();
            let cpu_utilization = update_cpu_utilization(&self.prev_cpu_ticks, read_cpu_ticks());

            // Always re-read the sysctl so a missed/coalesced GCD NORMAL event never sticks WARN.
            let (raw_pressure_level, memory_pressure) =
                match self.sysctl.read_u64("kern.memorystatus_vm_pressure_level") {
                    Some(raw) => {
                        let level = pressure_from_raw_level(raw);
                        self.pressure_level
                            .store(encode_pressure(level), Ordering::SeqCst);
                        (raw, level)
                    }
                    None => {
                        let cached = decode_pressure(self.pressure_level.load(Ordering::SeqCst));
                        let raw = match cached {
                            MemoryPressure::Normal => 1,
                            MemoryPressure::Warning => 2,
                            MemoryPressure::Critical => 4,
                        };
                        (raw, cached)
                    }
                };

            let memorystatus_level = self.sysctl.read_u64("kern.memorystatus_level");
            let swapfile_cnt = self
                .sysctl
                .read_u64("vm.compressor.swapper.swapfile_cnt")
                .unwrap_or(0);
            let swapfile_limit = self
                .sysctl
                .read_u64("vm.compressor.swapper.swapfile_limit")
                .unwrap_or(0);
            let swapfile_size_max = self
                .sysctl
                .read_u64("vm.compressor.swapper.swapfile_size_max")
                .unwrap_or(0);
            let vm_volume_free_bytes = self
                .sysctl
                .statfs_available_bytes("/System/Volumes/VM")
                .unwrap_or(0);

            TelemetrySnapshot {
                timestamp_ms: self.sample_timestamp_ms(),
                memory_pressure,
                thermal_state,
                compressor_bytes: vm.compressor_bytes,
                internal_bytes: vm.internal_bytes,
                purgeable_bytes: vm.purgeable_bytes,
                swap_used_bytes,
                swap_total_bytes,
                load_avg_1m,
                cpu_utilization,
                page_size_bytes: vm.page_size_bytes,
                raw_pressure_level,
                memorystatus_level,
                decompressions: vm.decompressions,
                compressions: vm.compressions,
                swapins: vm.swapins,
                swapouts: vm.swapouts,
                pageins: vm.pageins,
                total_uncompressed_pages_in_compressor: vm.total_uncompressed_pages_in_compressor,
                wire_count: vm.wire_count,
                active_count: vm.active_count,
                inactive_count: vm.inactive_count,
                free_count: vm.free_count,
                speculative_count: vm.speculative_count,
                swapfile_cnt,
                swapfile_limit,
                swapfile_size_max,
                vm_volume_free_bytes,
                available_memory_pct_override: None,
                cgroup_cpu_throttle_ratio: None,
            }
        }

        fn count_active_build_processes(&self) -> usize {
            let Ok(pids) = pids_by_type(ProcFilter::All) else {
                return 0;
            };
            pids.into_iter()
                .filter(|&pid| {
                    proc_pid::name(pid as i32)
                        .map(|n| is_build_process_name(n.trim(), &self.build_process_names))
                        .unwrap_or(false)
                })
                .count()
        }
    }

    struct VmStats {
        page_size_bytes: u64,
        compressor_bytes: u64,
        internal_bytes: u64,
        purgeable_bytes: u64,
        decompressions: u64,
        compressions: u64,
        swapins: u64,
        swapouts: u64,
        pageins: u64,
        total_uncompressed_pages_in_compressor: u64,
        wire_count: u64,
        active_count: u64,
        inactive_count: u64,
        free_count: u64,
        speculative_count: u64,
    }

    fn read_vm_stats() -> VmStats {
        extern "C" {
            fn mach_host_self() -> mach2::port::mach_port_t;
        }
        let page_size = unsafe { vm_page_size } as u64;
        let mut stats: libc::vm_statistics64 = unsafe { std::mem::zeroed() };
        let mut count: mach_msg_type_number_t = libc::HOST_VM_INFO64_COUNT;
        let kr = unsafe {
            libc::host_statistics64(
                mach_host_self(),
                libc::HOST_VM_INFO64,
                (&mut stats as *mut libc::vm_statistics64).cast(),
                &mut count,
            )
        };
        if kr != KERN_SUCCESS {
            return VmStats {
                page_size_bytes: page_size.max(4096),
                compressor_bytes: 0,
                internal_bytes: 0,
                purgeable_bytes: 0,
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
            };
        }
        VmStats {
            page_size_bytes: page_size.max(4096),
            compressor_bytes: u64::from(stats.compressor_page_count) * page_size,
            internal_bytes: u64::from(stats.internal_page_count) * page_size,
            purgeable_bytes: u64::from(stats.purgeable_count) * page_size,
            decompressions: stats.decompressions,
            compressions: stats.compressions,
            swapins: stats.swapins,
            swapouts: stats.swapouts,
            pageins: stats.pageins,
            total_uncompressed_pages_in_compressor: stats.total_uncompressed_pages_in_compressor,
            wire_count: u64::from(stats.wire_count),
            active_count: u64::from(stats.active_count),
            inactive_count: u64::from(stats.inactive_count),
            free_count: u64::from(stats.free_count),
            speculative_count: u64::from(stats.speculative_count),
        }
    }

    #[repr(C)]
    struct XswUsage {
        xsu_total: u64,
        xsu_avail: u64,
        xsu_used: u64,
        xsu_pagesize: u32,
        xsu_encrypted: u8,
    }

    fn read_swap_usage(sysctl: &dyn SysctlReader) -> (u64, u64) {
        let Some(bytes) = sysctl.read_bytes("vm.swapusage") else {
            return (0, 0);
        };
        if bytes.len() < std::mem::size_of::<XswUsage>() {
            return (0, 0);
        }
        let usage = unsafe { std::ptr::read_unaligned(bytes.as_ptr().cast::<XswUsage>()) };
        (usage.xsu_used, usage.xsu_total)
    }

    fn read_thermal_state() -> ThermalState {
        let info = NSProcessInfo::processInfo();
        match info.thermalState() {
            NSProcessInfoThermalState::Nominal => ThermalState::Nominal,
            NSProcessInfoThermalState::Fair => ThermalState::Fair,
            NSProcessInfoThermalState::Serious => ThermalState::Serious,
            NSProcessInfoThermalState::Critical => ThermalState::Critical,
            _ => ThermalState::Nominal,
        }
    }

    fn read_hardware_topology(sysctl: &dyn SysctlReader) -> HardwareTopology {
        let perf_cores = sysctl
            .read_u64("hw.perflevel0.physicalcpu")
            .or_else(|| sysctl.read_u64("hw.physicalcpu"))
            .unwrap_or(4) as usize;
        let efficiency_cores = sysctl.read_u64("hw.perflevel1.physicalcpu").unwrap_or(0) as usize;
        let total_memory_bytes = sysctl
            .read_u64("hw.memsize")
            .unwrap_or(16 * 1024 * 1024 * 1024);

        HardwareTopology {
            perf_cores,
            efficiency_cores,
            total_memory_bytes,
        }
    }

    fn read_load_avg_1m() -> f64 {
        let mut loads = [0.0f64; 3];
        let count = unsafe { libc::getloadavg(loads.as_mut_ptr(), 3) };
        if count >= 1 { loads[0] } else { 0.0 }
    }

    /// Sample aggregate host CPU ticks via Mach `host_processor_info(PROCESSOR_CPU_LOAD_INFO)`
    /// and cleanly `mach_vm_deallocate` the returned Mach buffer.
    pub(super) fn read_cpu_ticks() -> Option<CpuTicks> {
        const PROCESSOR_CPU_LOAD_INFO: libc::c_int = 2;
        const CPU_STATE_USER: usize = 0;
        const CPU_STATE_SYSTEM: usize = 1;
        const CPU_STATE_IDLE: usize = 2;
        const CPU_STATE_NICE: usize = 3;
        const CPU_STATE_MAX: usize = 4;

        extern "C" {
            fn mach_host_self() -> mach_port_t;
            fn host_processor_info(
                host: mach_port_t,
                flavor: libc::c_int,
                out_processor_count: *mut natural_t,
                out_processor_info: *mut *mut integer_t,
                out_processor_info_cnt: *mut mach_msg_type_number_t,
            ) -> mach2::kern_return::kern_return_t;
        }

        let mut processor_count: natural_t = 0;
        let mut cpu_info: *mut integer_t = std::ptr::null_mut();
        let mut cpu_info_cnt: mach_msg_type_number_t = 0;

        let kr = unsafe {
            host_processor_info(
                mach_host_self(),
                PROCESSOR_CPU_LOAD_INFO,
                &mut processor_count,
                &mut cpu_info,
                &mut cpu_info_cnt,
            )
        };
        if kr != KERN_SUCCESS || cpu_info.is_null() {
            return None;
        }

        let total_ints = cpu_info_cnt as usize;
        let slice = unsafe { std::slice::from_raw_parts(cpu_info, total_ints) };
        let cpus = (processor_count as usize).min(total_ints / CPU_STATE_MAX);

        let mut ticks = CpuTicks::default();
        for cpu in 0..cpus {
            let base = cpu * CPU_STATE_MAX;
            ticks.user = ticks
                .user
                .saturating_add(u64::from(slice[base + CPU_STATE_USER] as u32));
            ticks.system = ticks
                .system
                .saturating_add(u64::from(slice[base + CPU_STATE_SYSTEM] as u32));
            ticks.idle = ticks
                .idle
                .saturating_add(u64::from(slice[base + CPU_STATE_IDLE] as u32));
            ticks.nice = ticks
                .nice
                .saturating_add(u64::from(slice[base + CPU_STATE_NICE] as u32));
        }

        let alloc_bytes = (total_ints * std::mem::size_of::<integer_t>()) as mach_vm_size_t;
        unsafe {
            let _ =
                mach_vm_deallocate(mach_task_self(), cpu_info as mach_vm_address_t, alloc_bytes);
        }

        Some(ticks)
    }
}

#[cfg(target_os = "linux")]
mod platform {
    use super::*;
    use procfs::{
        CpuPressure, Current, CurrentSI, FromRead, KernelStats, LoadAverage, Meminfo,
        MemoryPressure as ProcMemoryPressure,
    };
    use std::io::Read;
    use std::path::{Path, PathBuf};

    const DEFAULT_FALLBACK_MEMORY_BYTES: u64 = 16 * 1024 * 1024 * 1024;

    /// No-op sysctl reader on Linux (used only as an injection seam in cross-platform unit tests).
    pub struct NativeSysctlReader;

    impl SysctlReader for NativeSysctlReader {
        fn read_u64(&self, _name: &str) -> Option<u64> {
            None
        }

        fn read_bytes(&self, _name: &str) -> Option<Vec<u8>> {
            None
        }

        fn statfs_available_bytes(&self, _path: &str) -> Option<u64> {
            None
        }
    }

    #[derive(Default)]
    struct LinuxDeltaState {
        prev_cgroup_cpu: Option<(CgroupCpuStat, Instant)>,
        prev_cgroup_events: Option<CgroupMemoryEvents>,
        prev_cgroup_swap_bytes: Option<u64>,
        cumulative_cgroup_swapout_pages: u64,
        prev_vmstat_pswpout: Option<u64>,
        prev_pressure: MemoryPressure,
    }

    /// Linux-native telemetry backend combining `procfs 0.18` host counters (`/proc/meminfo`,
    /// `/proc/vmstat`, `/proc/stat`, `/proc/loadavg`, `/proc/*/comm`), cgroup v2 ceilings and
    /// counters (`memory.{current,high,max,events,swap.current}`, `cpu.{stat,max}`), and
    /// strictly optional PSI (`/proc/pressure/*` and cgroup `*.pressure`).
    pub struct NativeTelemetry {
        topology: HardwareTopology,
        sysctl: Arc<dyn SysctlReader>,
        pressure_level: Arc<AtomicU8>,
        prev_cpu_ticks: Mutex<Option<CpuTicks>>,
        delta_state: Mutex<LinuxDeltaState>,
        cgroup_dir: Option<PathBuf>,
        build_process_names: HashSet<String>,
        clock_base_ms: u64,
        clock_origin: Instant,
    }

    fn encode_pressure(level: MemoryPressure) -> u8 {
        match level {
            MemoryPressure::Normal => 0,
            MemoryPressure::Warning => 1,
            MemoryPressure::Critical => 2,
        }
    }

    fn discover_cgroup_v2_dir() -> Option<PathBuf> {
        let content = std::fs::read_to_string("/proc/self/cgroup").ok()?;
        let rel = parse_cgroup_v2_path(&content)?;
        let dir = if rel.is_empty() {
            PathBuf::from("/sys/fs/cgroup")
        } else {
            PathBuf::from("/sys/fs/cgroup").join(rel)
        };
        dir.is_dir().then_some(dir)
    }

    fn read_cgroup_file(dir: &Path, name: &str) -> Option<String> {
        std::fs::read_to_string(dir.join(name)).ok()
    }

    fn read_linux_host_cpu_ticks() -> Option<CpuTicks> {
        let stats = KernelStats::current().ok()?;
        Some(CpuTicks {
            user: stats.total.user,
            nice: stats.total.nice,
            system: stats
                .total
                .system
                .saturating_add(stats.total.irq.unwrap_or(0))
                .saturating_add(stats.total.softirq.unwrap_or(0))
                .saturating_add(stats.total.steal.unwrap_or(0)),
            idle: stats
                .total
                .idle
                .saturating_add(stats.total.iowait.unwrap_or(0)),
        })
    }

    fn read_optional_memory_psi(cgroup_dir: Option<&Path>) -> Option<PsiSample> {
        let cgroup_psi = cgroup_dir
            .and_then(|dir| ProcMemoryPressure::from_file(dir.join("memory.pressure")).ok())
            .map(|p| PsiSample {
                some_avg10: f64::from(p.some.avg10),
                full_avg10: f64::from(p.full.avg10),
            });
        let host_psi = ProcMemoryPressure::current().ok().map(|p| PsiSample {
            some_avg10: f64::from(p.some.avg10),
            full_avg10: f64::from(p.full.avg10),
        });
        combine_psi_max(cgroup_psi, host_psi)
    }

    fn read_optional_cpu_psi(cgroup_dir: Option<&Path>) -> Option<PsiSample> {
        let cgroup_psi = cgroup_dir.and_then(|dir| {
            let path = dir.join("cpu.pressure");
            CpuPressure::from_file(&path)
                .ok()
                .map(|p| PsiSample {
                    some_avg10: f64::from(p.some.avg10),
                    full_avg10: f64::from(p.full.avg10),
                })
                .or_else(|| {
                    std::fs::read_to_string(&path)
                        .ok()
                        .and_then(|raw| parse_psi_pressure(&raw))
                })
        });
        let host_psi = CpuPressure::current()
            .ok()
            .map(|p| PsiSample {
                some_avg10: f64::from(p.some.avg10),
                full_avg10: f64::from(p.full.avg10),
            })
            .or_else(|| {
                std::fs::read_to_string("/proc/pressure/cpu")
                    .ok()
                    .and_then(|raw| parse_psi_pressure(&raw))
            });
        combine_psi_max(cgroup_psi, host_psi)
    }

    fn read_linux_topology(cgroup_dir: Option<&Path>) -> HardwareTopology {
        let host_cpus = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4);
        let quota_cores = cgroup_dir
            .and_then(|dir| read_cgroup_file(dir, "cpu.max"))
            .and_then(|s| parse_cpu_max(&s));
        let perf_cores = match quota_cores {
            Some(q) => host_cpus.min((q.ceil() as usize).max(1)).max(1),
            None => host_cpus,
        };

        let host_mem_total = Meminfo::current()
            .map(|m| m.mem_total)
            .unwrap_or(DEFAULT_FALLBACK_MEMORY_BYTES);
        let cgroup_limit = cgroup_dir.and_then(|dir| {
            let high =
                read_cgroup_file(dir, "memory.high").and_then(|s| parse_cgroup_limit_bytes(&s));
            let max =
                read_cgroup_file(dir, "memory.max").and_then(|s| parse_cgroup_limit_bytes(&s));
            effective_mem_limit(high, max).filter(|&v| v > 0)
        });
        let total_memory_bytes = match cgroup_limit {
            Some(limit) => host_mem_total.min(limit),
            None => host_mem_total,
        };

        HardwareTopology {
            perf_cores,
            efficiency_cores: 0,
            total_memory_bytes,
        }
    }

    impl NativeTelemetry {
        pub fn new(_on_pressure_change: Option<Box<dyn Fn() + Send + Sync>>) -> Self {
            Self::with_sysctl_reader(Arc::new(NativeSysctlReader), None, false)
        }

        pub fn with_sysctl_reader(
            sysctl: Arc<dyn SysctlReader>,
            _on_pressure_change: Option<Box<dyn Fn() + Send + Sync>>,
            _start_watcher: bool,
        ) -> Self {
            let cgroup_dir = discover_cgroup_v2_dir();
            let topology = read_linux_topology(cgroup_dir.as_deref());
            let now_instant = Instant::now();

            let initial_cgroup_cpu = cgroup_dir
                .as_deref()
                .and_then(|dir| read_cgroup_file(dir, "cpu.stat"))
                .and_then(|s| parse_cpu_stat(&s))
                .map(|stat| (stat, now_instant));
            let initial_cgroup_events = cgroup_dir
                .as_deref()
                .and_then(|dir| read_cgroup_file(dir, "memory.events"))
                .map(|s| parse_memory_events(&s));
            let initial_cgroup_swap = cgroup_dir
                .as_deref()
                .and_then(|dir| read_cgroup_file(dir, "memory.swap.current"))
                .and_then(|s| parse_cgroup_limit_bytes(&s));
            let initial_pswpout = procfs::vmstat()
                .ok()
                .and_then(|v| v.get("pswpout").copied())
                .map(|n| n.max(0) as u64);

            let delta_state = LinuxDeltaState {
                prev_cgroup_cpu: initial_cgroup_cpu,
                prev_cgroup_events: initial_cgroup_events,
                prev_cgroup_swap_bytes: initial_cgroup_swap,
                cumulative_cgroup_swapout_pages: 0,
                prev_vmstat_pswpout: initial_pswpout,
                prev_pressure: MemoryPressure::Normal,
            };

            Self {
                topology,
                sysctl,
                pressure_level: Arc::new(AtomicU8::new(0)),
                prev_cpu_ticks: Mutex::new(read_linux_host_cpu_ticks()),
                delta_state: Mutex::new(delta_state),
                cgroup_dir,
                build_process_names: default_build_process_set(),
                clock_base_ms: now_ms(),
                clock_origin: now_instant,
            }
        }

        fn sample_timestamp_ms(&self) -> u64 {
            let elapsed =
                u64::try_from(self.clock_origin.elapsed().as_millis()).unwrap_or(u64::MAX);
            self.clock_base_ms.saturating_add(elapsed)
        }

        pub fn with_build_process_names(mut self, names: Vec<String>) -> Self {
            self.build_process_names = names.into_iter().collect();
            self
        }

        #[cfg(test)]
        pub(crate) fn set_cached_pressure_for_test(&self, level: MemoryPressure) {
            self.pressure_level
                .store(encode_pressure(level), Ordering::SeqCst);
        }
    }

    impl TelemetrySource for NativeTelemetry {
        fn topology(&self) -> HardwareTopology {
            self.topology
        }

        fn sample(&self) -> TelemetrySnapshot {
            let now_instant = Instant::now();
            let page_size_bytes = procfs::page_size().max(4096);
            let meminfo = Meminfo::current().ok();
            let vmstat = procfs::vmstat().ok();
            let load_avg_1m = LoadAverage::current()
                .map(|l| f64::from(l.one))
                .unwrap_or(0.0);
            let host_cpu_frac =
                update_cpu_utilization(&self.prev_cpu_ticks, read_linux_host_cpu_ticks());

            let host_mem_total = meminfo
                .as_ref()
                .map(|m| m.mem_total)
                .unwrap_or(self.topology.total_memory_bytes);
            let host_mem_available = meminfo.as_ref().map(|m| {
                m.mem_available.unwrap_or_else(|| {
                    m.mem_free
                        .saturating_add(m.buffers)
                        .saturating_add(m.cached)
                })
            });
            let swap_total_bytes = meminfo.as_ref().map_or(0, |m| m.swap_total);
            let swap_used_bytes = meminfo
                .as_ref()
                .map_or(0, |m| m.swap_total.saturating_sub(m.swap_free));
            let internal_bytes = meminfo.as_ref().map_or(0, |m| {
                m.anon_pages.unwrap_or_else(|| {
                    m.mem_total
                        .saturating_sub(host_mem_available.unwrap_or(m.mem_free))
                })
            });
            let purgeable_bytes = meminfo
                .as_ref()
                .map_or(0, |m| m.cached.saturating_add(m.s_reclaimable.unwrap_or(0)));
            let active_count = meminfo.as_ref().map_or(0, |m| m.active / page_size_bytes);
            let inactive_count = meminfo.as_ref().map_or(0, |m| m.inactive / page_size_bytes);
            let free_count = meminfo.as_ref().map_or(0, |m| m.mem_free / page_size_bytes);

            let host_pswpin = vmstat
                .as_ref()
                .and_then(|v| v.get("pswpin").copied())
                .map_or(0, |n| n.max(0) as u64);
            let host_pswpout = vmstat
                .as_ref()
                .and_then(|v| v.get("pswpout").copied())
                .map_or(0, |n| n.max(0) as u64);
            let pageins = vmstat
                .as_ref()
                .and_then(|v| v.get("pgpgin").copied())
                .map_or(0, |n| {
                    (n.max(0) as u64).saturating_mul(1024) / page_size_bytes
                });

            let cgroup_dir = self.cgroup_dir.as_deref();
            let cgroup_mem_current = cgroup_dir
                .and_then(|dir| read_cgroup_file(dir, "memory.current"))
                .and_then(|s| parse_cgroup_limit_bytes(&s));
            let cgroup_mem_high = cgroup_dir
                .and_then(|dir| read_cgroup_file(dir, "memory.high"))
                .and_then(|s| parse_cgroup_limit_bytes(&s));
            let cgroup_mem_max = cgroup_dir
                .and_then(|dir| read_cgroup_file(dir, "memory.max"))
                .and_then(|s| parse_cgroup_limit_bytes(&s));
            let cgroup_eff_limit =
                effective_mem_limit(cgroup_mem_high, cgroup_mem_max).filter(|&lim| lim > 0);
            let cgroup_events_now = cgroup_dir
                .and_then(|dir| read_cgroup_file(dir, "memory.events"))
                .map(|s| parse_memory_events(&s));
            let cgroup_swap_now = cgroup_dir
                .and_then(|dir| read_cgroup_file(dir, "memory.swap.current"))
                .and_then(|s| parse_cgroup_limit_bytes(&s));
            let quota_cores = cgroup_dir
                .and_then(|dir| read_cgroup_file(dir, "cpu.max"))
                .and_then(|s| parse_cpu_max(&s));
            let cgroup_cpu_now = cgroup_dir
                .and_then(|dir| read_cgroup_file(dir, "cpu.stat"))
                .and_then(|s| parse_cpu_stat(&s));

            let memory_psi = read_optional_memory_psi(cgroup_dir);
            let cpu_psi = read_optional_cpu_psi(cgroup_dir);

            let mut state = self.delta_state.lock().unwrap_or_else(|e| e.into_inner());

            let (cgroup_cpu_util_pct, cgroup_cpu_throttle_ratio) = match cgroup_cpu_now {
                Some(curr) => {
                    let result = match state.prev_cgroup_cpu {
                        Some((prev, prev_instant)) => {
                            let delta_wall_usec = u64::try_from(
                                now_instant
                                    .saturating_duration_since(prev_instant)
                                    .as_micros(),
                            )
                            .unwrap_or(u64::MAX);
                            let util_pct = quota_cores.and_then(|q| {
                                compute_cgroup_cpu_util_pct(prev, curr, delta_wall_usec, q)
                            });
                            let throttle = compute_cfs_throttle_ratio(prev, curr);
                            (util_pct, throttle)
                        }
                        None => (None, None),
                    };
                    state.prev_cgroup_cpu = Some((curr, now_instant));
                    result
                }
                None => (None, None),
            };

            let delta_events = match cgroup_events_now {
                Some(curr) => {
                    let delta = state
                        .prev_cgroup_events
                        .map_or_else(CgroupMemoryEvents::default, |prev| {
                            curr.saturating_delta(prev)
                        });
                    state.prev_cgroup_events = Some(curr);
                    delta
                }
                None => CgroupMemoryEvents::default(),
            };

            let delta_vmstat_pswpout = state
                .prev_vmstat_pswpout
                .map_or(0, |prev| host_pswpout.saturating_sub(prev));
            state.prev_vmstat_pswpout = Some(host_pswpout);

            let swap_sel = select_linux_swap_metrics(
                cgroup_eff_limit,
                cgroup_swap_now,
                state.prev_cgroup_swap_bytes,
                swap_used_bytes,
                host_pswpout,
                delta_vmstat_pswpout,
                page_size_bytes,
                state.cumulative_cgroup_swapout_pages,
            );
            state.prev_cgroup_swap_bytes = swap_sel.next_prev_cgroup_swap_bytes;
            state.cumulative_cgroup_swapout_pages = swap_sel.next_cumulative_cgroup_swapout_pages;
            let delta_swap_bytes = swap_sel.delta_swap_bytes;
            let swapouts = swap_sel.swapouts;
            let effective_swap_used_bytes = swap_sel.swap_used_bytes;

            let cgroup_pressure = classify_cgroup_memory_pressure(CgroupMemoryPressureInput {
                memory_current: cgroup_mem_current.unwrap_or(0),
                effective_limit: cgroup_eff_limit,
                delta_events,
                delta_swap_bytes,
                memory_psi,
                prev_pressure: state.prev_pressure,
            });
            state.prev_pressure = cgroup_pressure;
            drop(state);

            // Preserve injected sysctl test-hook behavior when a synthetic SysctlReader is active.
            let (raw_pressure_level, memory_pressure) =
                match self.sysctl.read_u64("kern.memorystatus_vm_pressure_level") {
                    Some(raw) => (raw, pressure_from_raw_level(raw)),
                    None => {
                        let raw = match cgroup_pressure {
                            MemoryPressure::Normal => 1,
                            MemoryPressure::Warning => 2,
                            MemoryPressure::Critical => 4,
                        };
                        (raw, cgroup_pressure)
                    }
                };
            self.pressure_level
                .store(encode_pressure(memory_pressure), Ordering::SeqCst);

            let cgroup_cpu_frac = cgroup_cpu_util_pct.map(|pct| (pct / 100.0).clamp(0.0, 1.0));
            let cpu_psi_frac = cpu_psi
                .filter(|p| p.some_avg10 >= 50.0)
                .map(|p| (p.some_avg10 / 100.0).clamp(0.0, 1.0));
            let cpu_utilization = [host_cpu_frac, cgroup_cpu_frac, cpu_psi_frac]
                .into_iter()
                .flatten()
                .reduce(f64::max);

            let available_memory_pct_override = effective_available_memory_pct(
                host_mem_available,
                host_mem_total,
                cgroup_mem_current,
                cgroup_eff_limit,
            );

            TelemetrySnapshot {
                timestamp_ms: self.sample_timestamp_ms(),
                memory_pressure,
                thermal_state: ThermalState::Nominal,
                compressor_bytes: 0,
                internal_bytes,
                purgeable_bytes,
                swap_used_bytes: effective_swap_used_bytes,
                swap_total_bytes,
                load_avg_1m,
                cpu_utilization,
                page_size_bytes,
                raw_pressure_level,
                memorystatus_level: self.sysctl.read_u64("kern.memorystatus_level"),
                swapins: host_pswpin,
                swapouts,
                pageins,
                active_count,
                inactive_count,
                free_count,
                swapfile_cnt: self
                    .sysctl
                    .read_u64("vm.compressor.swapper.swapfile_cnt")
                    .unwrap_or(0),
                swapfile_limit: self
                    .sysctl
                    .read_u64("vm.compressor.swapper.swapfile_limit")
                    .unwrap_or(0),
                swapfile_size_max: self
                    .sysctl
                    .read_u64("vm.compressor.swapper.swapfile_size_max")
                    .unwrap_or(0),
                vm_volume_free_bytes: self
                    .sysctl
                    .statfs_available_bytes("/System/Volumes/VM")
                    .unwrap_or(0),
                available_memory_pct_override,
                cgroup_cpu_throttle_ratio,
                ..TelemetrySnapshot::default()
            }
        }

        fn count_active_build_processes(&self) -> usize {
            let Ok(procs) = procfs::process::all_processes() else {
                return 0;
            };
            procs
                .flatten()
                .filter(|proc| {
                    proc.open_relative("comm")
                        .ok()
                        .and_then(|mut file| {
                            let mut comm = String::new();
                            file.read_to_string(&mut comm).ok()?;
                            Some(comm)
                        })
                        .is_some_and(|comm| {
                            is_build_process_name(comm.trim(), &self.build_process_names)
                        })
                })
                .count()
        }
    }
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
mod platform {
    use super::*;

    /// Fallback no-op sysctl reader for non-macOS, non-Linux hosts.
    pub struct NativeSysctlReader;

    impl SysctlReader for NativeSysctlReader {
        fn read_u64(&self, _name: &str) -> Option<u64> {
            None
        }

        fn read_bytes(&self, _name: &str) -> Option<Vec<u8>> {
            None
        }

        fn statfs_available_bytes(&self, _path: &str) -> Option<u64> {
            None
        }
    }

    /// Portable fallback telemetry backend for non-macOS, non-Linux hosts.
    pub struct NativeTelemetry {
        topology: HardwareTopology,
        sysctl: Arc<dyn SysctlReader>,
        pressure_level: Arc<AtomicU8>,
        prev_cpu_ticks: Mutex<Option<CpuTicks>>,
        build_process_names: HashSet<String>,
        clock_base_ms: u64,
        clock_origin: Instant,
    }

    fn read_proc_stat_ticks() -> Option<CpuTicks> {
        let content = std::fs::read_to_string("/proc/stat").ok()?;
        parse_proc_stat_cpu(&content)
    }

    impl NativeTelemetry {
        pub fn new(_on_pressure_change: Option<Box<dyn Fn() + Send + Sync>>) -> Self {
            Self::with_sysctl_reader(Arc::new(NativeSysctlReader), None, false)
        }

        pub fn with_sysctl_reader(
            sysctl: Arc<dyn SysctlReader>,
            _on_pressure_change: Option<Box<dyn Fn() + Send + Sync>>,
            _start_watcher: bool,
        ) -> Self {
            let cpus = std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(4);
            Self {
                topology: HardwareTopology {
                    perf_cores: cpus,
                    efficiency_cores: 0,
                    total_memory_bytes: 16 * 1024 * 1024 * 1024,
                },
                sysctl,
                pressure_level: Arc::new(AtomicU8::new(0)),
                prev_cpu_ticks: Mutex::new(read_proc_stat_ticks()),
                build_process_names: default_build_process_set(),
                clock_base_ms: now_ms(),
                clock_origin: Instant::now(),
            }
        }

        fn sample_timestamp_ms(&self) -> u64 {
            let elapsed =
                u64::try_from(self.clock_origin.elapsed().as_millis()).unwrap_or(u64::MAX);
            self.clock_base_ms.saturating_add(elapsed)
        }

        pub fn with_build_process_names(mut self, names: Vec<String>) -> Self {
            self.build_process_names = names.into_iter().collect();
            self
        }

        #[cfg(test)]
        pub(crate) fn set_cached_pressure_for_test(&self, level: MemoryPressure) {
            let encoded = match level {
                MemoryPressure::Normal => 0,
                MemoryPressure::Warning => 1,
                MemoryPressure::Critical => 2,
            };
            self.pressure_level.store(encoded, Ordering::SeqCst);
        }
    }

    impl TelemetrySource for NativeTelemetry {
        fn topology(&self) -> HardwareTopology {
            self.topology
        }

        fn sample(&self) -> TelemetrySnapshot {
            let mut loads = [0.0f64; 3];
            let count = unsafe { libc::getloadavg(loads.as_mut_ptr(), 3) };
            let raw_pressure_level = self
                .sysctl
                .read_u64("kern.memorystatus_vm_pressure_level")
                .unwrap_or(1);
            let memory_pressure = pressure_from_raw_level(raw_pressure_level);
            let cpu_utilization =
                update_cpu_utilization(&self.prev_cpu_ticks, read_proc_stat_ticks());
            TelemetrySnapshot {
                timestamp_ms: self.sample_timestamp_ms(),
                memory_pressure,
                thermal_state: ThermalState::Nominal,
                load_avg_1m: if count >= 1 { loads[0] } else { 0.0 },
                cpu_utilization,
                raw_pressure_level,
                memorystatus_level: self.sysctl.read_u64("kern.memorystatus_level"),
                swapfile_cnt: self
                    .sysctl
                    .read_u64("vm.compressor.swapper.swapfile_cnt")
                    .unwrap_or(0),
                swapfile_limit: self
                    .sysctl
                    .read_u64("vm.compressor.swapper.swapfile_limit")
                    .unwrap_or(0),
                swapfile_size_max: self
                    .sysctl
                    .read_u64("vm.compressor.swapper.swapfile_size_max")
                    .unwrap_or(0),
                vm_volume_free_bytes: self
                    .sysctl
                    .statfs_available_bytes("/System/Volumes/VM")
                    .unwrap_or(0),
                ..TelemetrySnapshot::default()
            }
        }

        fn count_active_build_processes(&self) -> usize {
            0
        }
    }
}

pub use platform::{NativeSysctlReader, NativeTelemetry};

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Mutex;

    struct FakeSysctlReader {
        u64s: Mutex<HashMap<String, u64>>,
        statfs_free: Mutex<HashMap<String, u64>>,
    }

    impl FakeSysctlReader {
        fn new() -> Self {
            Self {
                u64s: Mutex::new(HashMap::new()),
                statfs_free: Mutex::new(HashMap::new()),
            }
        }

        fn set_u64(&self, key: &str, val: u64) {
            self.u64s.lock().unwrap().insert(key.to_string(), val);
        }

        fn set_statfs_free(&self, path: &str, bytes: u64) {
            self.statfs_free
                .lock()
                .unwrap()
                .insert(path.to_string(), bytes);
        }
    }

    impl SysctlReader for FakeSysctlReader {
        fn read_u64(&self, name: &str) -> Option<u64> {
            self.u64s.lock().unwrap().get(name).copied()
        }

        fn read_bytes(&self, _name: &str) -> Option<Vec<u8>> {
            None
        }

        fn statfs_available_bytes(&self, path: &str) -> Option<u64> {
            self.statfs_free.lock().unwrap().get(path).copied()
        }
    }

    #[test]
    fn sample_rereads_sysctl_when_cached_warning() {
        let reader = Arc::new(FakeSysctlReader::new());
        reader.set_u64("hw.perflevel0.physicalcpu", 8);
        reader.set_u64("hw.perflevel1.physicalcpu", 4);
        reader.set_u64("hw.memsize", 32 * 1024 * 1024 * 1024);
        reader.set_u64("kern.memorystatus_vm_pressure_level", 2); // start at Warning
        reader.set_u64("kern.memorystatus_level", 36);
        reader.set_u64("vm.compressor.swapper.swapfile_cnt", 24);
        reader.set_u64("vm.compressor.swapper.swapfile_limit", 100);
        reader.set_u64(
            "vm.compressor.swapper.swapfile_size_max",
            1024 * 1024 * 1024,
        );
        reader.set_statfs_free("/System/Volumes/VM", 176 * 1024 * 1024 * 1024);

        let telemetry = NativeTelemetry::with_sysctl_reader(reader.clone(), None, false);
        telemetry.set_cached_pressure_for_test(MemoryPressure::Warning);

        // Kernel clears back to Normal (1) without a GCD callback firing:
        reader.set_u64("kern.memorystatus_vm_pressure_level", 1);

        let snap = telemetry.sample();
        assert_eq!(snap.memory_pressure, MemoryPressure::Normal);
        assert_eq!(snap.raw_pressure_level, 1);
        assert_eq!(snap.memorystatus_level, Some(36));
        assert_eq!(snap.swapfile_cnt, 24);
        assert_eq!(snap.swapfile_limit, 100);
        assert_eq!(snap.swapfile_size_max, 1024 * 1024 * 1024);
        assert_eq!(snap.vm_volume_free_bytes, 176 * 1024 * 1024 * 1024);
    }

    #[test]
    fn parse_proc_stat_cpu_parses_standard_and_malformed_lines() {
        let sample = "cpu  1000 50 300 5000 20 10 5 2 0 0\ncpu0 500 25 150 2500 10 5 2 1 0 0\n";
        let ticks = parse_proc_stat_cpu(sample).expect("should parse /proc/stat cpu line");
        assert_eq!(ticks.user, 1000);
        assert_eq!(ticks.nice, 50);
        assert_eq!(ticks.system, 300 + 10 + 5 + 2);
        assert_eq!(ticks.idle, 5000 + 20);
        assert_eq!(parse_proc_stat_cpu("intr 12345\n"), None);
    }

    #[test]
    fn parse_cgroup_v2_path_handles_unified_hybrid_root_and_traversal() {
        assert_eq!(
            parse_cgroup_v2_path(
                "0::/user.slice/user-1000.slice/user@1000.service/app.slice/run-u42.scope\n"
            ),
            Some(
                "user.slice/user-1000.slice/user@1000.service/app.slice/run-u42.scope".to_string()
            )
        );
        assert_eq!(
            parse_cgroup_v2_path("12:memory:/legacy\n0::/system.slice/floodgate.service\n"),
            Some("system.slice/floodgate.service".to_string())
        );
        assert_eq!(parse_cgroup_v2_path("0::/\n"), Some(String::new()));
        assert_eq!(parse_cgroup_v2_path("0::/../../etc/passwd\n"), None);
        assert_eq!(parse_cgroup_v2_path("1:name=systemd:/user.slice\n"), None);
    }

    #[test]
    fn e6_probe1_cpu_quota_100pct_clamps_overshoot_and_computes_cfs_throttle_ratio() {
        let quota_cores = parse_cpu_max("100000 100000\n").expect("100% CPUQuota -> 1.0 cores");
        assert!((quota_cores - 1.0).abs() < 1e-9);
        assert_eq!(parse_cpu_max("200000 100000\n"), Some(2.0));
        assert_eq!(parse_cpu_max("max 100000\n"), None);
        assert_eq!(parse_cpu_max("0 100000\n"), None);

        // E6 Probe 1: CPUQuota=100%, 2 busy workers.
        // Baseline before burst:
        let s0 = parse_cpu_stat(
            "usage_usec 100000\nuser_usec 80000\nsystem_usec 20000\nnr_periods 0\nnr_throttled 0\nthrottled_usec 0\n",
        )
        .unwrap();
        // First busy sample (+490.5ms): raw utilization 104.3% -> clamped to 100.0%, throttle 4/5 = 0.800.
        let s1 = parse_cpu_stat(
            "usage_usec 611591\nuser_usec 580000\nsystem_usec 31591\nnr_periods 5\nnr_throttled 4\nthrottled_usec 323239\n",
        )
        .unwrap();
        let util1 = compute_cgroup_cpu_util_pct(s0, s1, 490_500, quota_cores).unwrap();
        assert!(
            (util1 - 100.0).abs() < 1e-9,
            "104.3% overshoot must clamp to 100.0%, got {util1}"
        );
        let thr1 = compute_cfs_throttle_ratio(s0, s1).unwrap();
        assert!((thr1 - 0.8).abs() < 1e-9, "expected 4/5 = 0.8, got {thr1}");

        // Saturated steady state (+500ms): raw utilization 110.6% -> clamped to 100.0%, throttle 5/5 = 1.000.
        let s2 = parse_cpu_stat(
            "usage_usec 1164591\nuser_usec 1120000\nsystem_usec 44591\nnr_periods 10\nnr_throttled 9\nthrottled_usec 824239\n",
        )
        .unwrap();
        let util2 = compute_cgroup_cpu_util_pct(s1, s2, 500_000, quota_cores).unwrap();
        assert!(
            (util2 - 100.0).abs() < 1e-9,
            "110.6% overshoot must clamp to 100.0%, got {util2}"
        );
        let thr2 = compute_cfs_throttle_ratio(s1, s2).unwrap();
        assert!((thr2 - 1.0).abs() < 1e-9, "expected 5/5 = 1.0, got {thr2}");

        // Sub-saturation sample (50% of 1-core quota, 0 throttled periods).
        let s3 = parse_cpu_stat(
            "usage_usec 1414591\nuser_usec 1360000\nsystem_usec 54591\nnr_periods 15\nnr_throttled 9\nthrottled_usec 824239\n",
        )
        .unwrap();
        let util3 = compute_cgroup_cpu_util_pct(s2, s3, 500_000, quota_cores).unwrap();
        assert!((util3 - 50.0).abs() < 1e-9, "expected 50.0%, got {util3}");
        let thr3 = compute_cfs_throttle_ratio(s2, s3).unwrap();
        assert!((thr3 - 0.0).abs() < 1e-9, "expected 0.0, got {thr3}");

        // Uncapped cgroups omit nr_periods / nr_throttled / throttled_usec.
        let uncapped =
            parse_cpu_stat("usage_usec 900000\nuser_usec 850000\nsystem_usec 50000\n").unwrap();
        assert_eq!(uncapped.nr_periods, 0);
        assert_eq!(compute_cfs_throttle_ratio(uncapped, uncapped), None);
    }

    #[test]
    fn e6_probe2_memory_high_16m_max_64m_zram_spill_and_quiescent_hold_without_psi() {
        const MIB_16: u64 = 16 * 1024 * 1024;
        const MIB_64: u64 = 64 * 1024 * 1024;
        const GIB_32: u64 = 32 * 1024 * 1024 * 1024;

        let mem_high = parse_cgroup_limit_bytes("16777216\n");
        let mem_max = parse_cgroup_limit_bytes("67108864\n");
        assert_eq!(mem_high, Some(MIB_16));
        assert_eq!(mem_max, Some(MIB_64));
        assert_eq!(parse_cgroup_limit_bytes("max\n"), None);

        // Effective limit MUST be min(memory.high, memory.max) = 16 MiB, never 64 MiB.
        let eff_limit = effective_mem_limit(mem_high, mem_max).unwrap();
        assert_eq!(eff_limit, MIB_16);
        assert_eq!(effective_mem_limit(None, Some(MIB_64)), Some(MIB_64));
        assert_eq!(effective_mem_limit(Some(MIB_16), None), Some(MIB_16));

        // Phase 1: Idle baseline (cur/high = 9.8%, cur/max = 2.5%, Δhigh = 0, Δswap = 0, CONFIG_PSI disabled).
        let idle_cur = 1_644_167u64;
        let idle_avail = effective_available_memory_pct(
            Some(26 * 1024 * 1024 * 1024),
            GIB_32,
            Some(idle_cur),
            Some(eff_limit),
        )
        .unwrap();
        assert!(
            idle_avail > 80.0 && idle_avail < 82.0,
            "clamped by tighter host 81.25% vs cgroup 90.2%, got {idle_avail}"
        );
        let idle_events = parse_memory_events("low 0\nhigh 0\nmax 0\noom 0\noom_kill 0\n");
        let p_idle = classify_cgroup_memory_pressure(CgroupMemoryPressureInput {
            memory_current: idle_cur,
            effective_limit: Some(eff_limit),
            delta_events: idle_events.saturating_delta(idle_events),
            delta_swap_bytes: 0,
            memory_psi: None,
            prev_pressure: MemoryPressure::Normal,
        });
        assert_eq!(p_idle, MemoryPressure::Normal);

        // Phase 2: Below MemoryHigh (cur/high = 78.2%, Δhigh = 0, Δswap = 0) -> Normal.
        let below_cur = 13_119_783u64;
        let below_avail = compute_cgroup_available_memory_pct(below_cur, eff_limit).unwrap();
        assert!(
            (below_avail - 21.8).abs() < 0.1,
            "expected ~21.8%, got {below_avail}"
        );
        let p_below = classify_cgroup_memory_pressure(CgroupMemoryPressureInput {
            memory_current: below_cur,
            effective_limit: Some(eff_limit),
            delta_events: CgroupMemoryEvents::default(),
            delta_swap_bytes: 0,
            memory_psi: None,
            prev_pressure: p_idle,
        });
        assert_eq!(p_below, MemoryPressure::Normal);

        // Phase 3: Active reclaim above MemoryHigh (zram spill):
        // cur/max = 24.9% while cur/high = 99.6%, memory.events.high +19, memory.swap.current +15.02 MiB, PSI missing.
        let spill_cur = 16_710_107u64;
        assert!(((spill_cur as f64 / MIB_64 as f64) * 100.0 - 24.9).abs() < 0.1);
        assert!(((spill_cur as f64 / MIB_16 as f64) * 100.0 - 99.6).abs() < 0.1);
        let spill_avail = effective_available_memory_pct(
            Some(28 * 1024 * 1024 * 1024), // Host has 87.5% RAM free!
            GIB_32,
            Some(spill_cur),
            Some(eff_limit),
        )
        .unwrap();
        assert!(
            (spill_avail - 0.4).abs() < 0.1,
            "available_memory_pct must clamp against cgroup MemoryHigh (~0.4%), got {spill_avail}"
        );
        let spill_events = parse_memory_events("low 0\nhigh 19\nmax 0\noom 0\noom_kill 0\n");
        let p_spill = classify_cgroup_memory_pressure(CgroupMemoryPressureInput {
            memory_current: spill_cur,
            effective_limit: Some(eff_limit),
            delta_events: spill_events.saturating_delta(idle_events),
            delta_swap_bytes: 15_749_612,
            memory_psi: None,
            prev_pressure: p_below,
        });
        assert_eq!(p_spill, MemoryPressure::Critical);

        // Phase 4: Quiescent hold (cur/high = 99.3%, Δhigh == 0, Δswap == 0, PSI missing).
        // No longer actively thrashing into swap -> drops from Critical to Warning (still >= 90% ceiling).
        let quiet_cur = 16_659_775u64;
        let p_quiet = classify_cgroup_memory_pressure(CgroupMemoryPressureInput {
            memory_current: quiet_cur,
            effective_limit: Some(eff_limit),
            delta_events: spill_events.saturating_delta(spill_events),
            delta_swap_bytes: 0,
            memory_psi: None,
            prev_pressure: p_spill,
        });
        assert_eq!(p_quiet, MemoryPressure::Warning);

        // Hysteresis deadband [85%, 90%): retains Warning until cur/high < 85%.
        let hyst_cur = (MIB_16 as f64 * 0.87) as u64;
        let p_hyst_retained = classify_cgroup_memory_pressure(CgroupMemoryPressureInput {
            memory_current: hyst_cur,
            effective_limit: Some(eff_limit),
            delta_events: CgroupMemoryEvents::default(),
            delta_swap_bytes: 0,
            memory_psi: None,
            prev_pressure: p_quiet,
        });
        assert_eq!(p_hyst_retained, MemoryPressure::Warning);

        let cleared_cur = (MIB_16 as f64 * 0.84) as u64;
        let p_cleared = classify_cgroup_memory_pressure(CgroupMemoryPressureInput {
            memory_current: cleared_cur,
            effective_limit: Some(eff_limit),
            delta_events: CgroupMemoryEvents::default(),
            delta_swap_bytes: 0,
            memory_psi: None,
            prev_pressure: p_hyst_retained,
        });
        assert_eq!(p_cleared, MemoryPressure::Normal);

        // OOM or memory.events.max immediately classifies Critical even at low ratio.
        let oom_delta = CgroupMemoryEvents {
            max: 1,
            ..CgroupMemoryEvents::default()
        };
        let p_oom = classify_cgroup_memory_pressure(CgroupMemoryPressureInput {
            memory_current: idle_cur,
            effective_limit: Some(eff_limit),
            delta_events: oom_delta,
            delta_swap_bytes: 0,
            memory_psi: None,
            prev_pressure: MemoryPressure::Normal,
        });
        assert_eq!(p_oom, MemoryPressure::Critical);
    }

    #[test]
    fn optional_psi_layers_on_top_without_requiring_config_psi() {
        let warn_psi = parse_psi_pressure(
            "some avg10=12.50 avg60=4.20 avg300=1.00 total=500000\n\
             full avg10=1.50 avg60=0.50 avg300=0.10 total=100000\n",
        )
        .expect("should parse standard two-line PSI");
        assert!((warn_psi.some_avg10 - 12.50).abs() < 1e-9);
        assert!((warn_psi.full_avg10 - 1.50).abs() < 1e-9);

        // One-line CPU PSI (older kernels omit `full` on /proc/pressure/cpu).
        let cpu_one_line =
            parse_psi_pressure("some avg10=55.00 avg60=20.00 avg300=5.00 total=12345\n")
                .expect("should parse one-line CPU PSI");
        assert!((cpu_one_line.some_avg10 - 55.0).abs() < 1e-9);
        assert!((cpu_one_line.full_avg10 - 0.0).abs() < 1e-9);

        // Elevated PSI elevates an otherwise Normal cgroup to Warning / Critical.
        let base_input = CgroupMemoryPressureInput {
            memory_current: 4 * 1024 * 1024,
            effective_limit: Some(16 * 1024 * 1024),
            delta_events: CgroupMemoryEvents::default(),
            delta_swap_bytes: 0,
            memory_psi: None,
            prev_pressure: MemoryPressure::Normal,
        };
        assert_eq!(
            classify_cgroup_memory_pressure(base_input),
            MemoryPressure::Normal
        );
        assert_eq!(
            classify_cgroup_memory_pressure(CgroupMemoryPressureInput {
                memory_psi: Some(warn_psi),
                ..base_input
            }),
            MemoryPressure::Warning
        );

        let crit_psi = parse_psi_pressure(
            "some avg10=45.00 avg60=20.00 avg300=5.00 total=900000\n\
             full avg10=15.00 avg60=6.00 avg300=2.00 total=400000\n",
        )
        .unwrap();
        assert_eq!(
            classify_cgroup_memory_pressure(CgroupMemoryPressureInput {
                memory_psi: Some(crit_psi),
                ..base_input
            }),
            MemoryPressure::Critical
        );

        // Zero PSI never downgrades an active cgroup Warning.
        let zero_psi = PsiSample {
            some_avg10: 0.0,
            full_avg10: 0.0,
        };
        assert_eq!(
            classify_cgroup_memory_pressure(CgroupMemoryPressureInput {
                delta_events: CgroupMemoryEvents {
                    high: 2,
                    ..CgroupMemoryEvents::default()
                },
                memory_psi: Some(zero_psi),
                ..base_input
            }),
            MemoryPressure::Warning
        );
    }

    #[test]
    fn psi_combine_takes_component_wise_max_across_cgroup_and_host() {
        let idle_cgroup = PsiSample {
            some_avg10: 0.0,
            full_avg10: 0.0,
        };
        let busy_host = PsiSample {
            some_avg10: 18.5,
            full_avg10: 3.2,
        };
        let mixed_cgroup = PsiSample {
            some_avg10: 6.0,
            full_avg10: 9.4,
        };
        assert_eq!(
            combine_psi_max(Some(idle_cgroup), Some(busy_host)),
            Some(busy_host)
        );
        assert_eq!(
            combine_psi_max(Some(mixed_cgroup), Some(busy_host)),
            Some(PsiSample {
                some_avg10: 18.5,
                full_avg10: 9.4,
            })
        );
        assert_eq!(combine_psi_max(None, Some(busy_host)), Some(busy_host));
        assert_eq!(
            combine_psi_max(Some(mixed_cgroup), None),
            Some(mixed_cgroup)
        );
        assert_eq!(combine_psi_max(None, None), None);
    }

    #[test]
    fn unbounded_cgroup_falls_back_to_host_swap_metrics() {
        // Unbounded cgroup (no effective limit) with zero cgroup swap must not mask host swap.
        let host_sel = select_linux_swap_metrics(
            None,
            Some(0),
            Some(0),
            512 * 1024 * 1024,
            1_200,
            256,
            4096,
            10,
        );
        assert_eq!(host_sel.swap_used_bytes, 512 * 1024 * 1024);
        assert_eq!(host_sel.delta_swap_bytes, 256 * 4096);
        assert_eq!(host_sel.swapouts, 1_200);
        assert_eq!(host_sel.next_cumulative_cgroup_swapout_pages, 10);

        // Bounded cgroup prefers cgroup swap deltas and current usage.
        let cg_sel = select_linux_swap_metrics(
            Some(256 * 1024 * 1024),
            Some(16 * 1024 * 1024),
            Some(8 * 1024 * 1024),
            512 * 1024 * 1024,
            1_200,
            256,
            4096,
            10,
        );
        assert_eq!(cg_sel.swap_used_bytes, 16 * 1024 * 1024);
        assert_eq!(cg_sel.delta_swap_bytes, 8 * 1024 * 1024);
        let expected_pages = 10 + (8 * 1024 * 1024) / 4096;
        assert_eq!(cg_sel.swapouts, expected_pages);
        assert_eq!(cg_sel.next_cumulative_cgroup_swapout_pages, expected_pages);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_mach_cpu_utilization_samples_within_unit_interval() {
        let telemetry =
            NativeTelemetry::with_sysctl_reader(Arc::new(FakeSysctlReader::new()), None, false);
        std::thread::sleep(std::time::Duration::from_millis(60));
        let snap = telemetry.sample();
        let util = snap
            .cpu_utilization
            .expect("expected live macOS Mach CPU utilization delta");
        assert!(
            (0.0..=1.0).contains(&util),
            "cpu_utilization out of range: {util}"
        );
    }
}
