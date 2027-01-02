mod cgroup;

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
mod fallback;
#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "macos")]
mod macos;

pub use cgroup::{
    CgroupCpuStat, CgroupMemoryEvents, CgroupMemoryPressureInput, LinuxSwapSelection, PsiSample,
    classify_cgroup_memory_pressure, combine_psi_max, compute_cfs_throttle_ratio,
    compute_cgroup_available_memory_pct, compute_cgroup_cpu_util_pct,
    effective_available_memory_pct, effective_mem_limit, parse_cgroup_limit_bytes,
    parse_cgroup_v2_path, parse_cpu_max, parse_cpu_stat, parse_memory_events, parse_psi_pressure,
    select_linux_swap_metrics,
};

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
pub use fallback::{NativeSysctlReader, NativeTelemetry};
#[cfg(target_os = "linux")]
pub use linux::{NativeSysctlReader, NativeTelemetry};
#[cfg(target_os = "macos")]
pub use macos::{NativeSysctlReader, NativeTelemetry};

use crate::config::Config;
use crate::core::{
    CpuTicks, HardwareTopology, MemoryPressure, TelemetrySnapshot, compute_cpu_utilization,
};
use std::collections::HashSet;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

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

pub(super) fn default_build_process_set() -> HashSet<String> {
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

pub(super) fn update_cpu_utilization(
    prev_slot: &Mutex<Option<CpuTicks>>,
    curr: Option<CpuTicks>,
) -> Option<f64> {
    let curr = curr?;
    let mut guard = prev_slot.lock().unwrap_or_else(|e| e.into_inner());
    let util = guard.and_then(|prev| compute_cpu_utilization(prev, curr));
    *guard = Some(curr);
    util
}

#[cfg(test)]
pub(super) mod test_support {
    use super::SysctlReader;
    use std::collections::HashMap;
    use std::sync::Mutex;

    pub(super) struct FakeSysctlReader {
        u64s: Mutex<HashMap<String, u64>>,
        statfs_free: Mutex<HashMap<String, u64>>,
    }

    impl FakeSysctlReader {
        pub(super) fn new() -> Self {
            Self {
                u64s: Mutex::new(HashMap::new()),
                statfs_free: Mutex::new(HashMap::new()),
            }
        }

        pub(super) fn set_u64(&self, key: &str, val: u64) {
            self.u64s.lock().unwrap().insert(key.to_string(), val);
        }

        pub(super) fn set_statfs_free(&self, path: &str, bytes: u64) {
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
}

#[cfg(test)]
mod tests {
    use super::test_support::FakeSysctlReader;
    use super::*;
    use std::sync::Arc;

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
}
