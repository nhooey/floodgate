use crate::core::ProcessTreeMetrics;
use std::collections::{HashSet, VecDeque};

/// Trait abstracting local process-tree CPU and RSS sampling so holder health and stall detection
/// can be tested deterministically without querying live OS process tables.
pub trait ProcessTreeSampler: Send + Sync {
    /// Collect cumulative CPU nanoseconds and resident memory bytes across `root_pid` and its
    /// descendant processes at `now_ms`.
    fn sample_tree(&self, root_pid: u32, now_ms: u64) -> Option<ProcessTreeMetrics>;
}

/// Pure BFS descendant enumeration starting at `root_pid`, guarding against `0` and cycles.
pub fn collect_tree_pids<FChildren>(root_pid: u32, mut list_children: FChildren) -> Vec<u32>
where
    FChildren: FnMut(u32) -> Vec<u32>,
{
    if root_pid == 0 {
        return Vec::new();
    }
    let mut visited = HashSet::new();
    let mut queue = VecDeque::new();
    let mut pids = Vec::new();

    visited.insert(root_pid);
    queue.push_back(root_pid);

    while let Some(pid) = queue.pop_front() {
        pids.push(pid);
        for child in list_children(pid) {
            if child != 0 && visited.insert(child) {
                queue.push_back(child);
            }
        }
    }

    pids
}

/// Pure parser for Linux `/proc/<pid>/stat` cumulative user + system CPU ticks (`utime + stime`).
pub fn parse_linux_proc_cpu_ticks(stat_contents: &str) -> Option<u64> {
    let close = stat_contents.rfind(')')?;
    let rest = stat_contents.get(close + 1..)?.trim();
    let fields: Vec<&str> = rest.split_whitespace().collect();
    // Fields after `)`: 0=state, ..., 11=utime (field 14), 12=stime (field 15).
    let utime: u64 = fields.get(11)?.parse().ok()?;
    let stime: u64 = fields.get(12)?.parse().ok()?;
    Some(utime.saturating_add(stime))
}

/// Pure parser for Linux `/proc/<pid>/statm` resident set size in bytes.
pub fn parse_linux_proc_statm_rss_bytes(statm_contents: &str, page_size_bytes: u64) -> Option<u64> {
    let resident_pages: u64 = statm_contents.split_whitespace().nth(1)?.parse().ok()?;
    Some(resident_pages.saturating_mul(page_size_bytes))
}

#[cfg(target_os = "macos")]
mod platform {
    use super::*;
    use libproc::libproc::proc_pid::pidinfo;
    use libproc::libproc::task_info::TaskInfo;
    use libproc::processes::{ProcFilter, pids_by_type};
    use mach2::mach_time::{mach_timebase_info, mach_timebase_info_data_t};
    use std::sync::OnceLock;

    fn mach_timebase() -> (u64, u64) {
        static TIMEBASE: OnceLock<(u64, u64)> = OnceLock::new();
        *TIMEBASE.get_or_init(|| {
            let mut info = mach_timebase_info_data_t { numer: 1, denom: 1 };
            // SAFETY: `info` is a valid, properly aligned `mach_timebase_info_data_t`.
            let rc = unsafe { mach_timebase_info(&mut info) };
            if rc == 0 && info.denom > 0 {
                (u64::from(info.numer), u64::from(info.denom))
            } else {
                (1, 1)
            }
        })
    }

    fn mach_ticks_to_ns(ticks: u64) -> u64 {
        let (numer, denom) = mach_timebase();
        let scaled = u128::from(ticks)
            .saturating_mul(u128::from(numer))
            .checked_div(u128::from(denom))
            .unwrap_or(0);
        scaled.min(u128::from(u64::MAX)) as u64
    }

    /// Native macOS local process-tree CPU/RSS sampler using `libproc::pidinfo::<TaskInfo>`.
    #[derive(Debug, Default)]
    pub struct NativeProcessTreeSampler;

    fn list_child_pids(ppid: u32) -> Vec<u32> {
        pids_by_type(ProcFilter::ByParentProcess { ppid }).unwrap_or_default()
    }

    impl ProcessTreeSampler for NativeProcessTreeSampler {
        fn sample_tree(&self, root_pid: u32, now_ms: u64) -> Option<ProcessTreeMetrics> {
            let pids = collect_tree_pids(root_pid, list_child_pids);
            if pids.is_empty() {
                return None;
            }
            let mut total_cpu_ticks: u64 = 0;
            let mut rss_bytes: u64 = 0;
            let mut process_count: usize = 0;

            for pid in pids {
                if let Ok(info) = pidinfo::<TaskInfo>(pid as i32, 0) {
                    total_cpu_ticks = total_cpu_ticks
                        .saturating_add(info.pti_total_user)
                        .saturating_add(info.pti_total_system);
                    rss_bytes = rss_bytes.saturating_add(info.pti_resident_size);
                    process_count += 1;
                }
            }

            if process_count == 0 {
                return None;
            }

            Some(ProcessTreeMetrics {
                sample_ts_ms: now_ms,
                total_cpu_ns: mach_ticks_to_ns(total_cpu_ticks),
                rss_bytes,
                process_count,
            })
        }
    }
}

#[cfg(not(target_os = "macos"))]
mod platform {
    use super::*;

    /// Linux `/proc`-backed process-tree sampler (no-op on other non-macOS targets).
    #[derive(Debug, Default)]
    pub struct NativeProcessTreeSampler;

    #[cfg(target_os = "linux")]
    fn list_linux_children(ppid: u32) -> Vec<u32> {
        let mut children = Vec::new();
        let Ok(tasks) = std::fs::read_dir(format!("/proc/{ppid}/task")) else {
            return children;
        };
        for entry in tasks.flatten() {
            let path = entry.path().join("children");
            if let Ok(raw) = std::fs::read_to_string(path) {
                for tok in raw.split_whitespace() {
                    if let Ok(child) = tok.parse::<u32>() {
                        children.push(child);
                    }
                }
            }
        }
        children
    }

    impl ProcessTreeSampler for NativeProcessTreeSampler {
        #[cfg(target_os = "linux")]
        fn sample_tree(&self, root_pid: u32, now_ms: u64) -> Option<ProcessTreeMetrics> {
            let pids = collect_tree_pids(root_pid, list_linux_children);
            if pids.is_empty() {
                return None;
            }
            let ticks_per_sec = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
            let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
            if ticks_per_sec <= 0 || page_size <= 0 {
                return None;
            }
            let mut total_ticks: u64 = 0;
            let mut rss_bytes: u64 = 0;
            let mut process_count: usize = 0;

            for pid in pids {
                let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok();
                let statm = std::fs::read_to_string(format!("/proc/{pid}/statm")).ok();
                if let (Some(stat), Some(statm)) = (stat, statm) {
                    if let (Some(cpu), Some(rss)) = (
                        parse_linux_proc_cpu_ticks(&stat),
                        parse_linux_proc_statm_rss_bytes(&statm, page_size as u64),
                    ) {
                        total_ticks = total_ticks.saturating_add(cpu);
                        rss_bytes = rss_bytes.saturating_add(rss);
                        process_count += 1;
                    }
                }
            }

            if process_count == 0 {
                return None;
            }

            let total_cpu_ns = (u128::from(total_ticks).saturating_mul(1_000_000_000)
                / u128::from(ticks_per_sec as u64))
            .min(u128::from(u64::MAX)) as u64;

            Some(ProcessTreeMetrics {
                sample_ts_ms: now_ms,
                total_cpu_ns,
                rss_bytes,
                process_count,
            })
        }

        #[cfg(not(target_os = "linux"))]
        fn sample_tree(&self, _root_pid: u32, _now_ms: u64) -> Option<ProcessTreeMetrics> {
            None
        }
    }
}

pub use platform::NativeProcessTreeSampler;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn collect_tree_pids_and_linux_proc_parsers() {
        let pids = collect_tree_pids(10, |pid| match pid {
            10 => vec![11, 12],
            11 => vec![13],
            13 => vec![10], // cycle guard
            _ => vec![],
        });
        assert_eq!(pids, vec![10, 11, 12, 13]);
        assert!(collect_tree_pids(0, |_| vec![1]).is_empty());

        let stat = "1234 (cargo (build)) R 567 1 1 0 -1 0 0 0 0 0 150 45 0 0 20 0 1 0 25000 0";
        assert_eq!(parse_linux_proc_cpu_ticks(stat), Some(195));
        assert_eq!(
            parse_linux_proc_statm_rss_bytes("10240 256 100 0 0 0 0", 4096),
            Some(256 * 4096)
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_live_process_tree_sampler_distinguishes_sleeper_and_busy() {
        let mut sleeper = std::process::Command::new("/bin/sleep")
            .arg("5")
            .spawn()
            .expect("spawn sleep");
        let mut busy = std::process::Command::new("/bin/sh")
            .args(["-c", "i=0; while :; do i=$((i + 1)); done"])
            .spawn()
            .expect("spawn busy loop");

        let sampler = NativeProcessTreeSampler;
        let s1 = sampler
            .sample_tree(sleeper.id(), 1_000)
            .expect("sample sleeper t1");
        let b1 = sampler
            .sample_tree(busy.id(), 1_000)
            .expect("sample busy t1");
        std::thread::sleep(std::time::Duration::from_millis(250));
        let s2 = sampler
            .sample_tree(sleeper.id(), 1_250)
            .expect("sample sleeper t2");
        let b2 = sampler
            .sample_tree(busy.id(), 1_250)
            .expect("sample busy t2");

        let _ = sleeper.kill();
        let _ = sleeper.wait();
        let _ = busy.kill();
        let _ = busy.wait();

        assert!(s2.rss_bytes > 0);
        assert!(b2.rss_bytes > 0);
        let sleeper_delta = s2.total_cpu_ns.saturating_sub(s1.total_cpu_ns);
        let busy_delta = b2.total_cpu_ns.saturating_sub(b1.total_cpu_ns);
        assert!(
            busy_delta > sleeper_delta.saturating_add(10_000_000),
            "expected busy delta ({busy_delta}ns) >> sleeper delta ({sleeper_delta}ns)"
        );
    }
}
