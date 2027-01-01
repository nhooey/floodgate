use super::{
    SysctlReader, TelemetrySource, default_build_process_set, now_ms, parse_proc_stat_cpu,
    pressure_from_raw_level, update_cpu_utilization,
};
use crate::core::{CpuTicks, HardwareTopology, MemoryPressure, TelemetrySnapshot, ThermalState};
use std::collections::HashSet;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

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
        let elapsed = u64::try_from(self.clock_origin.elapsed().as_millis()).unwrap_or(u64::MAX);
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
        let cpu_utilization = update_cpu_utilization(&self.prev_cpu_ticks, read_proc_stat_ticks());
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
