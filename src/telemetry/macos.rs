use super::{
    SysctlReader, TelemetrySource, default_build_process_set, is_build_process_name, now_ms,
    pressure_from_raw_level, update_cpu_utilization,
};
use crate::core::{CpuTicks, HardwareTopology, MemoryPressure, TelemetrySnapshot, ThermalState};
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
use std::collections::HashSet;
use std::ffi::{CString, c_void};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;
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
        let elapsed = u64::try_from(self.clock_origin.elapsed().as_millis()).unwrap_or(u64::MAX);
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
fn read_cpu_ticks() -> Option<CpuTicks> {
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
        let _ = mach_vm_deallocate(mach_task_self(), cpu_info as mach_vm_address_t, alloc_bytes);
    }

    Some(ticks)
}

#[cfg(test)]
mod tests {
    use super::super::test_support::FakeSysctlReader;
    use super::*;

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
