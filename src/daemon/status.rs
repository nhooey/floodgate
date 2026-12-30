use crate::core::{
    ControllerState, GateState, HardwareTopology, IdleTelemetrySnapshot, PolicyConfig,
    ResourceBudget, TelemetrySnapshot,
};
use crate::jobserver::FifoJobserver;
use crate::paths::{GatePaths, ensure_runtime_dir};
use crate::protocol::{
    FastLaneStatus, HeavySlotsStatus, IdleStatus, PressureStatus, STATUS_SCHEMA_VERSION,
    StatusSnapshot, SubscriberSummary,
};
use crate::telemetry::now_ms;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};

static STATUS_TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

pub(crate) type StatusSignal = Arc<(Mutex<u64>, Condvar)>;

pub(crate) fn publish_status(
    status_file: &Path,
    snapshot: &StatusSnapshot,
    status_signal: Option<&StatusSignal>,
) {
    let _ = write_status_atomic(status_file, snapshot);
    if let Some(signal) = status_signal {
        let (lock, cvar) = &**signal;
        let mut seq = lock.lock().unwrap_or_else(|e| e.into_inner());
        *seq = seq.wrapping_add(1);
        cvar.notify_all();
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn build_status_snapshot(
    daemon_pid: u32,
    started_at_ms: u64,
    paths: &GatePaths,
    state: &GateState,
    controller: &ControllerState,
    policy: &PolicyConfig,
    budget: &ResourceBudget,
    jobserver: &FifoJobserver,
    telemetry: TelemetrySnapshot,
    idle_telemetry: IdleTelemetrySnapshot,
    topology: HardwareTopology,
    subscribers: Vec<SubscriberSummary>,
) -> StatusSnapshot {
    let cooldown_remaining_ms = state.launch_cooldown_remaining_ms(
        telemetry.timestamp_ms,
        policy.concurrency.launch_cooldown_ms(),
    );
    StatusSnapshot {
        schema_version: STATUS_SCHEMA_VERSION,
        // Wall-clock timestamp strictly for status snapshot metadata (separated from monotonic scheduling clock).
        updated_at_ms: now_ms(),
        daemon_pid,
        started_at_ms,
        socket_path: paths.socket_path.to_string_lossy().into_owned(),
        jobserver_fifo_path: paths.jobserver_fifo.to_string_lossy().into_owned(),
        heavy_slots: HeavySlotsStatus {
            active: state.active_holders.len(),
            limit: budget.heavy_slot_limit,
            target_limit: controller.concurrency.target_limit,
            cooldown_remaining_ms,
            hold_reason: controller.concurrency.hold_reason,
            queued: state.queue.len(),
            cap_override: state.overrides.heavy_slots_value(),
            estimated_slot_duration_ms: state
                .estimated_head_duration_ms(budget.eta_default_duration_ms),
            holders: state.active_holders.clone(),
            queue: state.queue.clone(),
            active_by_repo: state.active_counts_by_repo(),
        },
        fast_lane: FastLaneStatus {
            active: state.fast_lane_holders.len(),
            limit: budget.fast_lane_max_slots,
            paused_reason: state
                .fast_lane_pause_reason(budget, telemetry.timestamp_ms)
                .map(|r| r.to_string()),
            holders: state.fast_lane_holders.clone(),
            denylisted_keys: state.fast_lane_denylist.iter().cloned().collect(),
        },
        jobserver: jobserver.status(state.overrides.jobserver_tokens_value()),
        pressure: PressureStatus {
            state: controller.state,
            since_ms: controller.since_ms,
            reasons: controller.reasons(policy),
            signals: controller.signals(policy),
        },
        idle: IdleStatus {
            human_idle: idle_telemetry.human_idle,
            power_source: idle_telemetry.power_source,
            active_lease: state.active_idle_holder.clone(),
        },
        telemetry,
        topology,
        recommended_qos: budget.recommended_qos,
        admission_blocked_reason: budget
            .admission_block_reason
            .as_ref()
            .map(ToString::to_string),
        overrides: state.overrides.clone(),
        subscribers,
    }
}

/// Write `status.json` atomically with mode `0600` via an exclusive (`O_EXCL`) sibling temp file
/// + rename so readers never observe partial JSON or permissive permissions.
pub fn write_status_atomic(path: &Path, snapshot: &StatusSnapshot) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() && !parent.exists() {
            ensure_runtime_dir(parent)?;
        }
    }
    let base_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("status.json");
    let pid = std::process::id();
    let payload = serde_json::to_vec_pretty(snapshot)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

    let mut staged = None;
    for _ in 0..32 {
        let seq = STATUS_TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let tmp_path = path.with_file_name(format!(".{base_name}.tmp.{pid}.{seq}"));
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&tmp_path)
        {
            Ok(file) => {
                staged = Some((tmp_path, file));
                break;
            }
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(err) => return Err(err),
        }
    }
    let (tmp_path, mut file) = staged.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::AlreadyExists,
            "failed to allocate unique temporary file for atomic status write",
        )
    })?;
    let write_res = (|| -> io::Result<()> {
        file.set_permissions(fs::Permissions::from_mode(0o600))?;
        file.write_all(&payload)?;
        file.flush()?;
        drop(file);
        fs::rename(&tmp_path, path)?;
        Ok(())
    })();
    if write_res.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    write_res
}
