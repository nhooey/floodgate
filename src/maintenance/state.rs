use super::{MaintenanceConfig, MaintenanceError, QueueTicket};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::ffi::CString;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

const GIB: f64 = 1024.0 * 1024.0 * 1024.0;

pub fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// Probe available filesystem space in GiB via POSIX `statvfs`.
pub fn available_disk_gib(path: &Path) -> Option<f64> {
    let c_path = CString::new(path.to_string_lossy().as_bytes()).ok()?;
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) };
    if rc != 0 {
        return None;
    }
    let unit = if stat.f_frsize > 0 {
        stat.f_frsize as u64
    } else {
        stat.f_bsize as u64
    };
    let bytes = (stat.f_bavail as u64).saturating_mul(unit);
    Some(bytes as f64 / GIB)
}

pub fn stamps_dir(state_dir: &Path) -> PathBuf {
    state_dir.join("stamps")
}

pub fn queue_dir(state_dir: &Path) -> PathBuf {
    state_dir.join("queue.d")
}

pub fn stamp_path(state_dir: &Path, task_id: &str) -> PathBuf {
    stamps_dir(state_dir).join(format!("{task_id}.stamp"))
}

pub fn read_stamp(state_dir: &Path, task_id: &str) -> Option<u64> {
    let raw = fs::read_to_string(stamp_path(state_dir, task_id)).ok()?;
    raw.trim().parse::<u64>().ok()
}

/// Load existing last-run epoch timestamps for every recurring task in `config` from `<state_dir>/stamps/`.
pub fn load_stamps(state_dir: &Path, config: &MaintenanceConfig) -> BTreeMap<String, u64> {
    config
        .tasks
        .iter()
        .filter_map(|task| read_stamp(state_dir, &task.id).map(|ts| (task.id.clone(), ts)))
        .collect()
}

pub fn write_stamp_atomic(state_dir: &Path, task_id: &str, epoch_secs: u64) -> io::Result<()> {
    let dir = stamps_dir(state_dir);
    fs::create_dir_all(&dir)?;
    let final_path = stamp_path(state_dir, task_id);
    let tmp_path = dir.join(format!(".{task_id}.stamp.tmp.{}", std::process::id()));
    fs::write(&tmp_path, format!("{epoch_secs}\n"))?;
    fs::rename(&tmp_path, &final_path)?;
    Ok(())
}

/// Loaded drop-in queue ticket paired with its file path on disk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadedTicket {
    pub path: PathBuf,
    pub ticket: QueueTicket,
}

/// Discover and validate all `*.yaml` / `*.yml` tickets under `<state_dir>/queue.d/`,
/// sorted by `(priority, created_at_secs, id, path)`.
pub fn load_queue_tickets(state_dir: &Path) -> Result<Vec<LoadedTicket>, MaintenanceError> {
    let dir = queue_dir(state_dir);
    if !dir.exists() {
        return Ok(Vec::new());
    }
    let mut tickets = Vec::new();
    for entry in fs::read_dir(&dir)? {
        let entry = entry?;
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if name.starts_with('.') {
            continue;
        }
        let ext = path.extension().and_then(|e| e.to_str());
        if !matches!(ext, Some("yaml" | "yml")) {
            continue;
        }
        let ticket = QueueTicket::load_file(&path)?;
        tickets.push(LoadedTicket { path, ticket });
    }
    tickets.sort_by(|a, b| {
        (
            a.ticket.priority,
            a.ticket.created_at_secs,
            &a.ticket.id,
            &a.path,
        )
            .cmp(&(
                b.ticket.priority,
                b.ticket.created_at_secs,
                &b.ticket.id,
                &b.path,
            ))
    });
    Ok(tickets)
}

/// Write a validated drop-in ticket atomically into `<state_dir>/queue.d/`.
pub fn enqueue_ticket(state_dir: &Path, ticket: &QueueTicket) -> Result<PathBuf, MaintenanceError> {
    ticket.validate()?;
    let dir = queue_dir(state_dir);
    fs::create_dir_all(&dir)?;

    let mut filename = format!("{:010}-{}.yaml", ticket.created_at_secs, ticket.id);
    let mut final_path = dir.join(&filename);
    let mut suffix = 1u32;
    while final_path.exists() {
        filename = format!("{:010}-{}-{suffix}.yaml", ticket.created_at_secs, ticket.id);
        final_path = dir.join(&filename);
        suffix += 1;
    }

    let tmp_path = dir.join(format!(".{filename}.tmp.{}", std::process::id()));
    let yaml = ticket.to_yaml_string()?;
    fs::write(&tmp_path, yaml)?;
    fs::rename(&tmp_path, &final_path)?;
    Ok(final_path)
}

/// Evaluated status of a single recurring task.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RecurringTaskStatus {
    pub id: String,
    pub priority: i32,
    pub command: Vec<String>,
    pub min_interval_secs: u64,
    pub effective_interval_secs: u64,
    pub low_disk_active: bool,
    pub last_run_secs: Option<u64>,
    pub due: bool,
    pub next_due_in_secs: u64,
}

/// Evaluated status of a single queued one-off ticket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueTicketStatus {
    pub id: String,
    pub priority: i32,
    pub created_at_secs: u64,
    pub command: Vec<String>,
    pub path: PathBuf,
}

/// Full status view returned by `idle-maintenance status [--json]`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MaintenanceStatus {
    pub schema_version: u32,
    pub now_secs: u64,
    pub state_dir: PathBuf,
    pub disk_check_path: PathBuf,
    pub free_disk_gib: Option<f64>,
    pub low_disk_threshold_gib: Option<f64>,
    pub low_disk_tier: bool,
    pub tasks: Vec<RecurringTaskStatus>,
    pub tickets: Vec<QueueTicketStatus>,
}

/// Pure evaluation of recurring task schedules and queued tickets from preloaded stamps and tickets.
pub fn compute_status(
    config: &MaintenanceConfig,
    state_dir: &Path,
    free_disk_gib: Option<f64>,
    current_secs: u64,
    stamps: &BTreeMap<String, u64>,
    tickets: &[LoadedTicket],
) -> MaintenanceStatus {
    let mut sorted_tasks = config.tasks.clone();
    sorted_tasks.sort_by(|a, b| (a.priority, &a.id).cmp(&(b.priority, &b.id)));

    let mut any_low_disk = match (free_disk_gib, config.low_disk_threshold_gib) {
        (Some(free), Some(thresh)) => free < thresh,
        _ => false,
    };

    let mut task_statuses = Vec::with_capacity(sorted_tasks.len());
    for task in sorted_tasks {
        let thresh = task
            .low_disk_threshold_gib
            .or(config.low_disk_threshold_gib);
        let low_disk_active = match (free_disk_gib, thresh, task.low_disk_interval) {
            (Some(free), Some(t), Some(_)) => free < t,
            _ => false,
        };
        if low_disk_active {
            any_low_disk = true;
        }
        let effective_interval = if low_disk_active {
            task.low_disk_interval.unwrap_or(task.min_interval)
        } else {
            task.min_interval
        };
        let last_run_secs = stamps.get(&task.id).copied();
        let (due, next_due_in_secs) = match last_run_secs {
            None => (true, 0),
            Some(last) => {
                let elapsed = current_secs.saturating_sub(last);
                let eff_secs = effective_interval.as_secs();
                if elapsed >= eff_secs {
                    (true, 0)
                } else {
                    (false, eff_secs - elapsed)
                }
            }
        };

        task_statuses.push(RecurringTaskStatus {
            id: task.id,
            priority: task.priority,
            command: task.command,
            min_interval_secs: task.min_interval.as_secs(),
            effective_interval_secs: effective_interval.as_secs(),
            low_disk_active,
            last_run_secs,
            due,
            next_due_in_secs,
        });
    }

    let ticket_statuses = tickets
        .iter()
        .map(|lt| QueueTicketStatus {
            id: lt.ticket.id.clone(),
            priority: lt.ticket.priority,
            created_at_secs: lt.ticket.created_at_secs,
            command: lt.ticket.command.clone(),
            path: lt.path.clone(),
        })
        .collect();

    MaintenanceStatus {
        schema_version: config.schema_version,
        now_secs: current_secs,
        state_dir: state_dir.to_path_buf(),
        disk_check_path: config.disk_check_path.clone(),
        free_disk_gib,
        low_disk_threshold_gib: config.low_disk_threshold_gib,
        low_disk_tier: any_low_disk,
        tasks: task_statuses,
        tickets: ticket_statuses,
    }
}

/// Format `MaintenanceStatus` for human or `--json` output.
pub fn format_maintenance_status(
    status: &MaintenanceStatus,
    json: bool,
) -> Result<String, MaintenanceError> {
    if json {
        return serde_json::to_string_pretty(status)
            .map_err(|e| MaintenanceError::Io(io::Error::new(io::ErrorKind::InvalidData, e)));
    }

    let free_str = match status.free_disk_gib {
        Some(gib) => format!("{gib:.1} GiB free"),
        None => "free space unavailable".to_string(),
    };
    let tier_str = if status.low_disk_tier {
        "low-disk"
    } else {
        "normal"
    };
    let mut out = format!(
        "idle-maintenance: {} ({}, tier: {})\n  state dir: {}",
        status.disk_check_path.display(),
        free_str,
        tier_str,
        status.state_dir.display(),
    );

    out.push_str("\n  recurring tasks:");
    if status.tasks.is_empty() {
        out.push_str("\n    (none)");
    } else {
        for t in &status.tasks {
            let state = if t.due {
                "due".to_string()
            } else {
                format!("next in {}", format_duration_short(t.next_due_in_secs))
            };
            let tier_note = if t.low_disk_active { " [low-disk]" } else { "" };
            let last = match t.last_run_secs {
                Some(ts) => format!("last={ts}"),
                None => "never".to_string(),
            };
            out.push_str(&format!(
                "\n    [p={}] {} — {state}{tier_note} (interval={}, {last})",
                t.priority,
                t.id,
                format_duration_short(t.effective_interval_secs),
            ));
        }
    }

    out.push_str("\n  queued tickets:");
    if status.tickets.is_empty() {
        out.push_str("\n    (none)");
    } else {
        for q in &status.tickets {
            out.push_str(&format!(
                "\n    [p={}] {} — {}",
                q.priority,
                q.id,
                q.command.join(" "),
            ));
        }
    }

    Ok(out)
}

fn format_duration_short(total_secs: u64) -> String {
    if total_secs < 60 {
        format!("{total_secs}s")
    } else if total_secs < 3600 {
        let mins = total_secs / 60;
        let secs = total_secs % 60;
        format!("{mins}m {secs}s")
    } else if total_secs < 86_400 {
        let hours = total_secs / 3600;
        let mins = (total_secs % 3600) / 60;
        format!("{hours}h {mins}m")
    } else {
        let days = total_secs / 86_400;
        let hours = (total_secs % 86_400) / 3600;
        format!("{days}d {hours}h")
    }
}

#[cfg(test)]
mod tests {
    use super::super::{fixtures_dir, plan_due_work};
    use super::*;

    #[test]
    fn priority_ordering_cooldown_stamps_and_low_disk_acceleration() {
        let dir = fixtures_dir();
        let cfg = MaintenanceConfig::load_file(&dir.join("valid-ir.yaml")).unwrap();
        let virtual_state = Path::new("/virtual/state");
        let now = 1_700_100_000u64;
        let empty_stamps = BTreeMap::new();

        // Fresh state: all 3 tasks due in ascending priority order (alpha=10, beta=20, gamma=30).
        let status = compute_status(&cfg, virtual_state, Some(120.0), now, &empty_stamps, &[]);
        assert!(!status.low_disk_tier);
        let ids: Vec<&str> = status.tasks.iter().map(|t| t.id.as_str()).collect();
        assert_eq!(ids, vec!["alpha", "beta", "gamma"]);
        assert!(status.tasks.iter().all(|t| t.due));

        // Stamp all tasks at `now - 3h` (10800s ago) purely in memory:
        // - alpha: min_interval=24h, low_disk_interval=2h (threshold 50 GiB)
        // - beta: min_interval=6h, no low_disk_interval
        // - gamma: min_interval=48h, low_disk_interval=4h (task threshold 25 GiB)
        let stamps: BTreeMap<String, u64> = ["alpha", "beta", "gamma"]
            .into_iter()
            .map(|id| (id.to_string(), now - 3 * 3600))
            .collect();

        // At 120 GiB free (normal tier): none are due at 3h elapsed.
        let normal = compute_status(&cfg, virtual_state, Some(120.0), now, &stamps, &[]);
        assert!(!normal.low_disk_tier);
        assert!(normal.tasks.iter().all(|t| !t.due));
        assert!(plan_due_work(&cfg, Some(120.0), now, &stamps, &[]).is_empty());

        // At 30 GiB free (< 50 GiB global threshold, >= 25 GiB gamma threshold):
        // alpha accelerates to 2h -> due! beta (6h) and gamma (48h) still not due.
        let low = compute_status(&cfg, virtual_state, Some(30.0), now, &stamps, &[]);
        assert!(low.low_disk_tier);
        assert!(low.tasks[0].due && low.tasks[0].low_disk_active);
        assert!(!low.tasks[1].due && !low.tasks[1].low_disk_active);
        assert!(!low.tasks[2].due && !low.tasks[2].low_disk_active);

        let planned = plan_due_work(&cfg, Some(30.0), now, &stamps, &[]);
        assert_eq!(planned.len(), 1);
        assert_eq!(planned[0].id, "alpha");
    }
}
