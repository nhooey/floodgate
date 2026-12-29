use crate::core::{
    GateDomainEvent, HardwareTopology, Holder, HolderSummary, JobProvenance, MemoryPressure,
    PolicyOverrideSet, PressureSignals, PressureState, PriorityClass, QosTier, QueueBlockReason,
    QueuedRequest, SlotRole, TelemetrySnapshot, ThermalState,
};
use crate::idle::{HumanIdleReading, PowerSource};
use serde::{Deserialize, Serialize};

pub const STATUS_SCHEMA_VERSION: u32 = 2;

fn default_true() -> bool {
    true
}

/// Line-delimited JSON requests sent from CLI clients to the daemon over the Unix socket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientRequest {
    Acquire {
        pid: u32,
        command: String,
        #[serde(default)]
        priority_class: PriorityClass,
        #[serde(default)]
        task_epoch_ms: Option<u64>,
        #[serde(default = "default_true")]
        allow_backfill: bool,
        /// Strictly proper ancestor PIDs (> 1) of the requesting process for deadlock-free
        /// process-tree re-entrancy detection when an intermediate child strips env vars.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        ancestor_pids: Vec<u32>,
        /// Structured job provenance (cwd, repo_root, tool, subcommand, initiator, optional label).
        #[serde(default, skip_serializing_if = "JobProvenance::is_empty")]
        provenance: JobProvenance,
    },
    ReportChildPid {
        pid: u32,
    },
    ReportExitStatus {
        exit_code: i32,
    },
    TryAcquireIdle {
        pid: u32,
        command: String,
        min_human_idle_ms: u64,
        require_ac: bool,
        headless_is_idle: bool,
        #[serde(default, skip_serializing_if = "JobProvenance::is_empty")]
        provenance: JobProvenance,
    },
    SetCap {
        heavy_slots: Option<usize>,
        jobserver_tokens: Option<usize>,
        #[serde(default)]
        reset: bool,
    },
    SetOverride {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        heavy_slots: Option<usize>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        primary_slots: Option<usize>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        backfill_slots: Option<usize>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        jobserver_tokens: Option<usize>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        pause_classes: Vec<PriorityClass>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ttl_ms: Option<u64>,
        #[serde(default)]
        actor: String,
        #[serde(default)]
        reason: String,
    },
    ClearOverride {
        #[serde(default)]
        reset_all: bool,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        resume_classes: Vec<PriorityClass>,
        #[serde(default)]
        actor: String,
        #[serde(default)]
        reason: String,
    },
    Reprioritize {
        request_id: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        priority_class: Option<PriorityClass>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        allow_backfill: Option<bool>,
        #[serde(default)]
        actor: String,
        #[serde(default)]
        reason: String,
    },
    CancelQueued {
        request_id: u64,
        #[serde(default)]
        actor: String,
        #[serde(default)]
        reason: String,
    },
    Subscribe {
        /// Optional CEL boolean predicate filtering delivered events (defaults to `"true"`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        where_expr: Option<String>,
        /// Optional monotonic event sequence cursor to replay missed events from the ring buffer.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        since_seq: Option<u64>,
        /// Optional per-event-kind delivery cooldown in milliseconds.
        #[serde(default)]
        cooldown_ms: u64,
    },
    Ping,
}

/// Line-delimited JSON messages sent from the daemon back to clients over the Unix socket.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerMessage {
    Queued {
        position: usize,
        #[serde(default)]
        queue_len: usize,
        #[serde(default)]
        priority_class: PriorityClass,
        active_slots: usize,
        slot_limit: usize,
        reason: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        blocked_by: Option<QueueBlockReason>,
        memory_pressure: MemoryPressure,
        thermal_state: ThermalState,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        holders: Vec<HolderSummary>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        estimated_wait_ms: Option<u64>,
    },
    Granted {
        slot_id: u64,
        #[serde(default)]
        role: SlotRole,
        qos: QosTier,
        active_slots: usize,
        slot_limit: usize,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        jobserver_fifo: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        fifo_tokens: Option<usize>,
    },
    /// Requestor is a process-tree descendant of an active slot holder (e.g. an intermediate
    /// wrapper stripped `FLOODGATE_ACTIVE`): proceed immediately without consuming a slot.
    Reentrant {
        ancestor_slot_id: u64,
        ancestor_pid: u32,
    },
    Denied {
        reason: String,
    },
    CapUpdated {
        heavy_slot_limit: usize,
        jobserver_token_target: usize,
    },
    OverridesUpdated {
        heavy_slot_limit: usize,
        primary_slot_limit: usize,
        backfill_slot_limit: usize,
        jobserver_token_target: usize,
        overrides: Box<PolicyOverrideSet>,
    },
    QueueUpdated {
        request_id: u64,
        detail: String,
    },
    Subscribed {
        subscriber_id: u64,
        where_expr: String,
        latest_seq: u64,
    },
    Event {
        event: Box<GateDomainEvent>,
    },
    Lagged {
        dropped: u64,
    },
    Pong {
        pid: u32,
    },
    Error {
        message: String,
    },
}

/// Active event-stream subscriber summary exposed in `status.json` for watchdog verification.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubscriberSummary {
    pub id: u64,
    pub where_expr: String,
    pub connected_at_ms: u64,
    pub events_delivered: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_event_seq: Option<u64>,
    pub lagged_events: u64,
}

/// Heavy-command slot summary embedded in `status.json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HeavySlotsStatus {
    pub active: usize,
    pub limit: usize,
    #[serde(default)]
    pub primary_limit: usize,
    #[serde(default)]
    pub backfill_limit: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backfill_blocked_reason: Option<String>,
    pub queued: usize,
    pub cap_override: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub estimated_slot_duration_ms: Option<u64>,
    pub holders: Vec<Holder>,
    pub queue: Vec<QueuedRequest>,
}

/// GNU Make 4.4 FIFO jobserver summary embedded in `status.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobserverStatus {
    pub in_use: usize,
    pub available: usize,
    pub target: usize,
    pub pool_size: usize,
    pub cap_override: Option<usize>,
}

/// EWMA hysteresis controller state and signals embedded in `status.json` v2.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PressureStatus {
    pub state: PressureState,
    pub since_ms: u64,
    pub reasons: Vec<String>,
    pub signals: PressureSignals,
}

/// Human-idle telemetry and single-flight idle-class lease summary embedded in `status.json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IdleStatus {
    pub human_idle: HumanIdleReading,
    pub power_source: PowerSource,
    pub active_lease: Option<Holder>,
}

impl Default for IdleStatus {
    fn default() -> Self {
        Self {
            human_idle: HumanIdleReading::Unavailable,
            power_source: PowerSource::Unknown,
            active_lease: None,
        }
    }
}

/// Atomic JSON status snapshot written by `floodgate daemon` and consumed by
/// `agentree-statusline` and `floodgate status`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StatusSnapshot {
    pub schema_version: u32,
    pub updated_at_ms: u64,
    pub daemon_pid: u32,
    pub started_at_ms: u64,
    pub socket_path: String,
    pub jobserver_fifo_path: String,
    pub heavy_slots: HeavySlotsStatus,
    pub jobserver: JobserverStatus,
    pub pressure: PressureStatus,
    #[serde(default)]
    pub idle: IdleStatus,
    pub telemetry: TelemetrySnapshot,
    pub topology: HardwareTopology,
    pub recommended_qos: QosTier,
    pub admission_blocked_reason: Option<String>,
    #[serde(default, skip_serializing_if = "PolicyOverrideSet::is_empty")]
    pub overrides: PolicyOverrideSet,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub subscribers: Vec<SubscriberSummary>,
}
