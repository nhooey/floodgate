use super::{
    GateSettings, LoadedTicket, MaintenanceConfig, MaintenanceError, RecurringTask, compute_status,
    load_queue_tickets, load_stamps, write_stamp_atomic,
};
use crate::client::{DaemonStatusRead, EX_TEMPFAIL, read_status};
use crate::core::{IdleAdmissionRequest, IdleTelemetrySnapshot, evaluate_idle_admission};
use crate::paths::GatePaths;
use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

/// Distinguishes recurring IR tasks from dynamic `queue.d/` tickets in a drain plan/report.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkItemKind {
    Recurring,
    Ticket,
}

/// Concrete work item scheduled for execution in a `drain` pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedWorkItem {
    pub kind: WorkItemKind,
    pub id: String,
    pub priority: i32,
    pub created_at_secs: u64,
    pub command: Vec<String>,
    pub timeout: Option<Duration>,
    pub working_dir: Option<PathBuf>,
    pub ticket_path: Option<PathBuf>,
}

/// Outcome of a single item in a `drain` pass.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DrainItemOutcome {
    DryRun,
    Succeeded,
    Failed { exit_code: i32 },
    TimedOut,
    SkippedBusy,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrainItemResult {
    pub kind: WorkItemKind,
    pub id: String,
    pub priority: i32,
    pub command: Vec<String>,
    pub outcome: DrainItemOutcome,
}

/// Summary of an `idle-maintenance drain [--dry-run]` pass.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrainReport {
    pub dry_run: bool,
    pub halted_busy: bool,
    pub results: Vec<DrainItemResult>,
}

/// Result of attempting to run one work item through the idle admission gate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GateRunOutcome {
    Succeeded,
    Failed(i32),
    TimedOut,
    DeniedBusy,
}

/// Abstraction over invoking a work item through `floodgate run --class idle --try`.
pub trait IdleTaskExecutor {
    fn run_gated(
        &mut self,
        gate: &GateSettings,
        item: &PlannedWorkItem,
    ) -> io::Result<GateRunOutcome>;
}

/// Default production executor invoking `floodgate run --class idle --try`.
pub struct FloodgateExecutor;

impl IdleTaskExecutor for FloodgateExecutor {
    fn run_gated(
        &mut self,
        gate: &GateSettings,
        item: &PlannedWorkItem,
    ) -> io::Result<GateRunOutcome> {
        let mut cmd = Command::new(&gate.floodgate_bin);
        if let Some(ref sock) = gate.socket {
            cmd.args(["--socket", &sock.to_string_lossy()]);
        }
        cmd.args([
            "run",
            "--class",
            "idle",
            "--try",
            "--min-human-idle",
            &humantime::format_duration(gate.min_human_idle).to_string(),
        ]);
        if gate.require_ac {
            cmd.arg("--require-ac");
        }
        cmd.arg(format!("--headless-is-idle={}", gate.headless_is_idle));
        if gate.no_taskpolicy {
            cmd.arg("--no-taskpolicy");
        }
        cmd.arg("--");
        cmd.args(&item.command);

        if let Some(ref dir) = item.working_dir {
            cmd.current_dir(dir);
        }

        cmd.stdin(Stdio::null())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit());

        run_command_with_timeout(cmd, item.timeout, true)
    }
}

/// Executor used when `idle-maintenance drain --inside-gate` is already running inside an outer
/// `floodgate run --class idle --try` single-flight lease. Re-checks the daemon's atomic
/// status snapshot before every task (without deadlocking on its own outer idle lease) and runs
/// the task command directly under the inherited QoS/throttling.
pub struct InsideGateExecutor;

impl IdleTaskExecutor for InsideGateExecutor {
    fn run_gated(
        &mut self,
        gate: &GateSettings,
        item: &PlannedWorkItem,
    ) -> io::Result<GateRunOutcome> {
        let paths = GatePaths::resolve(gate.socket.clone(), gate.status_file.clone(), None);
        let DaemonStatusRead::Online(snapshot) = read_status(&paths) else {
            return Ok(GateRunOutcome::DeniedBusy);
        };
        if snapshot.admission_blocked_reason.is_some() {
            return Ok(GateRunOutcome::DeniedBusy);
        }
        let idle_snap = IdleTelemetrySnapshot {
            human_idle: snapshot.idle.human_idle,
            power_source: snapshot.idle.power_source,
        };
        let idle_req = IdleAdmissionRequest {
            min_human_idle_ms: gate.min_human_idle.as_millis().min(u64::MAX as u128) as u64,
            require_ac: gate.require_ac,
            headless_is_idle: gate.headless_is_idle,
        };
        if evaluate_idle_admission(
            snapshot.pressure.state,
            None,
            snapshot.heavy_slots.active,
            None,
            &idle_snap,
            &idle_req,
        )
        .is_err()
        {
            return Ok(GateRunOutcome::DeniedBusy);
        }

        let mut cmd = Command::new(&item.command[0]);
        cmd.args(&item.command[1..]);
        if let Some(ref dir) = item.working_dir {
            cmd.current_dir(dir);
        }
        cmd.stdin(Stdio::null())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit());

        run_command_with_timeout(cmd, item.timeout, false)
    }
}

fn run_command_with_timeout(
    mut cmd: Command,
    timeout: Option<Duration>,
    interpret_tempfail_as_busy: bool,
) -> io::Result<GateRunOutcome> {
    let mut child = cmd.spawn()?;
    let start = Instant::now();

    let status = match timeout {
        None => child.wait()?,
        Some(limit) => loop {
            if let Some(st) = child.try_wait()? {
                break st;
            }
            if start.elapsed() >= limit {
                let pid = Pid::from_raw(child.id() as i32);
                let _ = kill(pid, Signal::SIGTERM);
                let grace = Instant::now();
                let exited = loop {
                    if let Some(st) = child.try_wait()? {
                        break Some(st);
                    }
                    if grace.elapsed() >= Duration::from_secs(2) {
                        break None;
                    }
                    thread::sleep(Duration::from_millis(20));
                };
                if exited.is_none() {
                    let _ = kill(pid, Signal::SIGKILL);
                    let _ = child.wait();
                }
                return Ok(GateRunOutcome::TimedOut);
            }
            thread::sleep(Duration::from_millis(20));
        },
    };

    let code = status.code().unwrap_or(1);
    if interpret_tempfail_as_busy && code == EX_TEMPFAIL {
        Ok(GateRunOutcome::DeniedBusy)
    } else if code == 0 {
        Ok(GateRunOutcome::Succeeded)
    } else {
        Ok(GateRunOutcome::Failed(code))
    }
}

/// Pure planner building the ordered list of due recurring tasks and queued tickets
/// from preloaded stamps and tickets without performing filesystem I/O.
pub fn plan_due_work(
    config: &MaintenanceConfig,
    free_disk_gib: Option<f64>,
    current_secs: u64,
    stamps: &BTreeMap<String, u64>,
    tickets: &[LoadedTicket],
) -> Vec<PlannedWorkItem> {
    let status = compute_status(
        config,
        Path::new(""),
        free_disk_gib,
        current_secs,
        stamps,
        tickets,
    );
    let task_by_id: BTreeMap<&str, &RecurringTask> =
        config.tasks.iter().map(|t| (t.id.as_str(), t)).collect();

    let mut items = Vec::new();
    for ts in status.tasks {
        if !ts.due {
            continue;
        }
        if let Some(task) = task_by_id.get(ts.id.as_str()) {
            items.push(PlannedWorkItem {
                kind: WorkItemKind::Recurring,
                id: task.id.clone(),
                priority: task.priority,
                created_at_secs: 0,
                command: task.command.clone(),
                timeout: task.timeout,
                working_dir: task.working_dir.clone(),
                ticket_path: None,
            });
        }
    }

    for lt in tickets {
        items.push(PlannedWorkItem {
            kind: WorkItemKind::Ticket,
            id: lt.ticket.id.clone(),
            priority: lt.ticket.priority,
            created_at_secs: lt.ticket.created_at_secs,
            command: lt.ticket.command.clone(),
            timeout: lt.ticket.timeout,
            working_dir: lt.ticket.working_dir.clone(),
            ticket_path: Some(lt.path.clone()),
        });
    }

    items.sort_by(|a, b| {
        (a.priority, a.created_at_secs, &a.id, &a.ticket_path).cmp(&(
            b.priority,
            b.created_at_secs,
            &b.id,
            &b.ticket_path,
        ))
    });
    items
}

/// Drain due recurring tasks and queued tickets sequentially in priority order.
/// Re-checks idle admission before every task via `executor.run_gated`; halts remaining
/// items immediately when `GateRunOutcome::DeniedBusy` is returned.
pub fn drain_due_work<E: IdleTaskExecutor>(
    config: &MaintenanceConfig,
    state_dir: &Path,
    free_disk_gib: Option<f64>,
    current_secs: u64,
    dry_run: bool,
    executor: &mut E,
) -> Result<DrainReport, MaintenanceError> {
    let stamps = load_stamps(state_dir, config);
    let tickets = load_queue_tickets(state_dir)?;
    let items = plan_due_work(config, free_disk_gib, current_secs, &stamps, &tickets);
    let mut results = Vec::with_capacity(items.len());
    let mut halted_busy = false;

    for item in items {
        if dry_run {
            results.push(DrainItemResult {
                kind: item.kind,
                id: item.id,
                priority: item.priority,
                command: item.command,
                outcome: DrainItemOutcome::DryRun,
            });
            continue;
        }

        if halted_busy {
            results.push(DrainItemResult {
                kind: item.kind,
                id: item.id,
                priority: item.priority,
                command: item.command,
                outcome: DrainItemOutcome::SkippedBusy,
            });
            continue;
        }

        let outcome = match executor.run_gated(&config.gate, &item)? {
            GateRunOutcome::Succeeded => {
                match item.kind {
                    WorkItemKind::Recurring => {
                        write_stamp_atomic(state_dir, &item.id, current_secs)?;
                    }
                    WorkItemKind::Ticket => {
                        if let Some(ref path) = item.ticket_path {
                            let _ = fs::remove_file(path);
                        }
                    }
                }
                DrainItemOutcome::Succeeded
            }
            GateRunOutcome::Failed(exit_code) => {
                if item.kind == WorkItemKind::Ticket {
                    if let Some(ref path) = item.ticket_path {
                        mark_ticket_failed(path)?;
                    }
                }
                DrainItemOutcome::Failed { exit_code }
            }
            GateRunOutcome::TimedOut => {
                if item.kind == WorkItemKind::Ticket {
                    if let Some(ref path) = item.ticket_path {
                        mark_ticket_failed(path)?;
                    }
                }
                DrainItemOutcome::TimedOut
            }
            GateRunOutcome::DeniedBusy => {
                halted_busy = true;
                DrainItemOutcome::SkippedBusy
            }
        };

        results.push(DrainItemResult {
            kind: item.kind,
            id: item.id,
            priority: item.priority,
            command: item.command,
            outcome,
        });
    }

    Ok(DrainReport {
        dry_run,
        halted_busy,
        results,
    })
}

fn mark_ticket_failed(path: &Path) -> io::Result<()> {
    let mut failed_os = path.as_os_str().to_os_string();
    failed_os.push(".failed");
    fs::rename(path, PathBuf::from(failed_os))
}

/// Format `DrainReport` for human or `--json` output.
pub fn format_drain_report(report: &DrainReport, json: bool) -> Result<String, MaintenanceError> {
    if json {
        return serde_json::to_string_pretty(report)
            .map_err(|e| MaintenanceError::Io(io::Error::new(io::ErrorKind::InvalidData, e)));
    }

    let mode = if report.dry_run { "dry-run" } else { "drain" };
    if report.results.is_empty() {
        return Ok(format!("idle-maintenance {mode}: nothing due"));
    }

    let mut out = format!(
        "idle-maintenance {mode}: {} item(s){}",
        report.results.len(),
        if report.halted_busy {
            " (halted: host busy)"
        } else {
            ""
        }
    );
    for r in &report.results {
        let kind = match r.kind {
            WorkItemKind::Recurring => "task",
            WorkItemKind::Ticket => "ticket",
        };
        let status = match r.outcome {
            DrainItemOutcome::DryRun => "would-run".to_string(),
            DrainItemOutcome::Succeeded => "ok".to_string(),
            DrainItemOutcome::Failed { exit_code } => format!("failed (exit {exit_code})"),
            DrainItemOutcome::TimedOut => "timed-out".to_string(),
            DrainItemOutcome::SkippedBusy => "skipped (busy)".to_string(),
        };
        out.push_str(&format!(
            "\n  [p={}] {kind}:{} — {status} ({})",
            r.priority,
            r.id,
            r.command.join(" "),
        ));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::super::{fixtures_dir, queue_dir, read_stamp};
    use super::*;
    use std::collections::VecDeque;
    use tempfile::TempDir;

    struct ScriptedExecutor {
        outcomes: VecDeque<GateRunOutcome>,
        ran_ids: Vec<String>,
    }

    impl ScriptedExecutor {
        fn new(outcomes: impl IntoIterator<Item = GateRunOutcome>) -> Self {
            Self {
                outcomes: outcomes.into_iter().collect(),
                ran_ids: Vec::new(),
            }
        }
    }

    impl IdleTaskExecutor for ScriptedExecutor {
        fn run_gated(
            &mut self,
            _gate: &GateSettings,
            item: &PlannedWorkItem,
        ) -> io::Result<GateRunOutcome> {
            self.ran_ids.push(item.id.clone());
            Ok(self
                .outcomes
                .pop_front()
                .unwrap_or(GateRunOutcome::Succeeded))
        }
    }

    #[test]
    fn drain_dry_run_has_no_side_effects_and_busy_recheck_halts_remaining() {
        let dir = fixtures_dir();
        let cfg = MaintenanceConfig::load_file(&dir.join("valid-ir.yaml")).unwrap();
        let state_tmp = TempDir::new().unwrap();
        let qdir = queue_dir(state_tmp.path());
        fs::create_dir_all(&qdir).unwrap();
        fs::copy(
            dir.join("queue.d/001-urgent.yaml"),
            qdir.join("001-urgent.yaml"),
        )
        .unwrap();
        fs::copy(
            dir.join("queue.d/002-normal.yaml"),
            qdir.join("002-normal.yaml"),
        )
        .unwrap();

        let now = 1_700_200_000u64;
        let mut dry_exec = ScriptedExecutor::new([]);
        let dry_report = drain_due_work(
            &cfg,
            state_tmp.path(),
            Some(100.0),
            now,
            true,
            &mut dry_exec,
        )
        .unwrap();
        assert!(dry_report.dry_run);
        assert!(!dry_report.halted_busy);
        assert!(dry_exec.ran_ids.is_empty());
        let dry_ids: Vec<&str> = dry_report.results.iter().map(|r| r.id.as_str()).collect();
        assert_eq!(
            dry_ids,
            vec!["urgent-ticket", "alpha", "beta", "normal-ticket", "gamma"]
        );
        // Dry-run left stamps and tickets untouched.
        assert!(read_stamp(state_tmp.path(), "alpha").is_none());
        assert!(qdir.join("001-urgent.yaml").exists());

        // Real drain: urgent-ticket succeeds, alpha fails (does not block), beta hits DeniedBusy ->
        // normal-ticket and gamma are skipped without invoking executor!
        let mut exec = ScriptedExecutor::new([
            GateRunOutcome::Succeeded,
            GateRunOutcome::Failed(2),
            GateRunOutcome::DeniedBusy,
        ]);
        let report =
            drain_due_work(&cfg, state_tmp.path(), Some(100.0), now, false, &mut exec).unwrap();
        assert!(report.halted_busy);
        assert_eq!(exec.ran_ids, vec!["urgent-ticket", "alpha", "beta"]);
        assert_eq!(report.results[0].outcome, DrainItemOutcome::Succeeded);
        assert_eq!(
            report.results[1].outcome,
            DrainItemOutcome::Failed { exit_code: 2 }
        );
        assert_eq!(report.results[2].outcome, DrainItemOutcome::SkippedBusy);
        assert_eq!(report.results[3].outcome, DrainItemOutcome::SkippedBusy);
        assert_eq!(report.results[4].outcome, DrainItemOutcome::SkippedBusy);

        // Succeeded ticket was removed; failed recurring task has no stamp; remaining ticket stays queued.
        assert!(!qdir.join("001-urgent.yaml").exists());
        assert!(read_stamp(state_tmp.path(), "alpha").is_none());
        assert!(qdir.join("002-normal.yaml").exists());
    }

    #[test]
    fn failed_ticket_is_marked_failed_without_blocking_later_tasks() {
        let dir = fixtures_dir();
        let cfg = MaintenanceConfig::load_file(&dir.join("valid-ir.yaml")).unwrap();
        let state_tmp = TempDir::new().unwrap();
        let qdir = queue_dir(state_tmp.path());
        fs::create_dir_all(&qdir).unwrap();
        fs::copy(
            dir.join("queue.d/001-urgent.yaml"),
            qdir.join("001-urgent.yaml"),
        )
        .unwrap();

        let now = 1_700_300_000u64;
        let mut exec = ScriptedExecutor::new([
            GateRunOutcome::Failed(1),
            GateRunOutcome::Succeeded,
            GateRunOutcome::Succeeded,
            GateRunOutcome::Succeeded,
        ]);
        let report =
            drain_due_work(&cfg, state_tmp.path(), Some(100.0), now, false, &mut exec).unwrap();
        assert!(!report.halted_busy);
        assert!(!qdir.join("001-urgent.yaml").exists());
        assert!(qdir.join("001-urgent.yaml.failed").exists());
        assert_eq!(read_stamp(state_tmp.path(), "alpha"), Some(now));
        assert_eq!(read_stamp(state_tmp.path(), "beta"), Some(now));
        assert_eq!(read_stamp(state_tmp.path(), "gamma"), Some(now));
    }
}
