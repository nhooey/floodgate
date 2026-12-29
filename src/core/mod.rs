#![forbid(unsafe_code)]

pub mod budget;
pub mod events;
pub mod idle_gate;
pub mod pressure;
pub mod query;
pub mod scheduler;
pub mod types;

pub use budget::{
    AdmissionBlockReason, ExpiredOverride, OverrideLease, OverridePatch, PolicyOverrideSet,
    ResourceBudget, compute_budget, validate_override_safety,
};
pub use events::{
    DEFAULT_EVENT_RING_CAPACITY, EVENT_SCHEMA_VERSION, EventEpisodeTracker, EventRingBuffer,
    GateDomainEvent, GateEventPayload, ReplaySlice,
};
pub use idle_gate::{
    AdmissionClass, IdleAdmissionRequest, IdleDenialReason, evaluate_idle_admission,
};
pub use pressure::{
    ControllerState, CounterSnapshot, PressureSignals, RateEwma, SignalLevels, step,
};
pub use query::{
    CompiledEventQuery, KNOWN_EVENT_IDENTIFIERS, QueryCompileError, SubscriberCooldown,
};
pub use scheduler::{
    GateEvent, GateState, Holder, HolderSummary, QueuedRequest, compute_jobserver_delta,
    compute_leaked_tokens, compute_queue_block_reason, effective_priority_rank, format_wait_reason,
    queue_sort_key, update_holder_health,
};
pub use types::{
    BackfillBlockReason, BackfillPolicyConfig, Band, BudgetPolicyConfig, CpuTicks,
    DEFAULT_OPAQUE_WORKER_TOOLS, DecompressBands, EventsPolicyConfig, HardwareTopology,
    HealthPolicyConfig, HolderHealth, HolderStallState, HysteresisConfig, HysteresisDurations,
    JobProvenance, LegacyStaticConfig, LegacyStaticThresholds, MemoryPolicyConfig, MemoryPressure,
    PolicyConfig, PressureState, PriorityClass, PriorityPolicyConfig, ProcessTreeMetrics, QosTier,
    QueueBlockReason, SamplingConfig, SlotRole, StarvationConfig, StateBudgetPolicy,
    SupervisorPolicyConfig, SwapHeadroomBands, SwapinBands, SwapoutBands, TelemetrySnapshot,
    ThermalPolicyConfig, ThermalState, WorkerVisibility, classify_worker_visibility,
    compute_cpu_utilization, resolve_repo_root_with,
};

#[cfg(test)]
pub(super) mod test_helpers {
    use super::*;

    pub(crate) const GIB_U64: u64 = 1024 * 1024 * 1024;
    pub(crate) const PAGES_PER_MIB_16K: u64 = 64; // 64 * 16 KiB = 1 MiB

    pub(crate) fn sample_topology() -> HardwareTopology {
        HardwareTopology {
            perf_cores: 8,
            efficiency_cores: 4,
            total_memory_bytes: 32 * GIB_U64,
        }
    }

    pub(crate) fn nominal_telemetry(timestamp_ms: u64) -> TelemetrySnapshot {
        TelemetrySnapshot {
            timestamp_ms,
            memory_pressure: MemoryPressure::Normal,
            thermal_state: ThermalState::Nominal,
            compressor_bytes: 2 * GIB_U64,
            internal_bytes: 10 * GIB_U64,
            purgeable_bytes: GIB_U64,
            swap_used_bytes: 0,
            swap_total_bytes: 0,
            load_avg_1m: 2.0,
            page_size_bytes: 16_384,
            raw_pressure_level: 1,
            memorystatus_level: Some(70),
            swapfile_cnt: 0,
            swapfile_limit: 100,
            swapfile_size_max: GIB_U64,
            vm_volume_free_bytes: 176 * GIB_U64,
            ..TelemetrySnapshot::default()
        }
    }

    pub(crate) fn advance_seconds(
        mut ctrl: ControllerState,
        mut snap: TelemetrySnapshot,
        topo: &HardwareTopology,
        cfg: &PolicyConfig,
        seconds: u64,
        swapin_mib_per_s: u64,
        swapout_mib_per_s: u64,
    ) -> (ControllerState, TelemetrySnapshot) {
        for _ in 0..seconds {
            snap.timestamp_ms += 1_000;
            snap.swapins += swapin_mib_per_s * PAGES_PER_MIB_16K;
            snap.swapouts += swapout_mib_per_s * PAGES_PER_MIB_16K;
            ctrl = step(&ctrl, &snap, topo, cfg);
        }
        (ctrl, snap)
    }
}
