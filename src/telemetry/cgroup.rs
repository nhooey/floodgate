use crate::core::MemoryPressure;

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

#[cfg(test)]
mod tests {
    use super::*;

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
}
