use super::cgroup::{
    CgroupCpuStat, CgroupMemoryEvents, CgroupMemoryPressureInput, PsiSample,
    classify_cgroup_memory_pressure, combine_psi_max, compute_cfs_throttle_ratio,
    compute_cgroup_cpu_util_pct, effective_available_memory_pct, effective_mem_limit,
    parse_cgroup_limit_bytes, parse_cgroup_v2_path, parse_cpu_max, parse_cpu_stat,
    parse_memory_events, parse_psi_pressure, select_linux_swap_metrics,
};
use super::{
    SysctlReader, TelemetrySource, default_build_process_set, is_build_process_name, now_ms,
    pressure_from_raw_level, update_cpu_utilization,
};
use crate::core::{CpuTicks, HardwareTopology, MemoryPressure, TelemetrySnapshot, ThermalState};
use procfs::{
    CpuPressure, Current, CurrentSI, FromRead, KernelStats, LoadAverage, Meminfo,
    MemoryPressure as ProcMemoryPressure,
};
use std::collections::HashSet;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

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
        let high = read_cgroup_file(dir, "memory.high").and_then(|s| parse_cgroup_limit_bytes(&s));
        let max = read_cgroup_file(dir, "memory.max").and_then(|s| parse_cgroup_limit_bytes(&s));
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
