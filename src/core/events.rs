use super::budget::ResourceBudget;
use super::scheduler::GateState;
use super::types::{
    EventsPolicyConfig, HolderStallState, JobProvenance, PressureState, PriorityClass, QosTier,
    QueueBlockReason, SlotRole, WorkerVisibility,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, VecDeque};

/// Schema version stamped on every emitted [`GateDomainEvent`].
pub const EVENT_SCHEMA_VERSION: u32 = 1;

/// Default bounded capacity of the daemon's monotonic replay ring buffer.
pub const DEFAULT_EVENT_RING_CAPACITY: usize = 256;

/// Versioned, monotonically sequenced daemon domain event emitted to subscribers.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GateDomainEvent {
    pub schema_version: u32,
    pub seq: u64,
    pub timestamp_ms: u64,
    #[serde(flatten)]
    pub payload: GateEventPayload,
}

impl GateDomainEvent {
    /// Dot-separated canonical event kind string (e.g. `"slot.released"`).
    pub const fn kind(&self) -> &'static str {
        self.payload.kind()
    }
}

/// Compact 10-event canonical domain taxonomy emitted by the daemon.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind")]
pub enum GateEventPayload {
    #[serde(rename = "pressure.changed")]
    PressureChanged {
        from: PressureState,
        to: PressureState,
        raw_state: PressureState,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        reasons: Vec<String>,
        swapin_mib_per_s: f64,
        swapout_mib_per_s: f64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        swap_headroom_gib: Option<f64>,
    },
    #[serde(rename = "slot.granted")]
    SlotGranted {
        slot_id: u64,
        pid: u32,
        role: SlotRole,
        qos: QosTier,
        priority_class: PriorityClass,
        command: String,
        wait_ms: u64,
        active_slots: usize,
        slot_limit: usize,
        #[serde(default, skip_serializing_if = "JobProvenance::is_empty")]
        provenance: JobProvenance,
    },
    #[serde(rename = "slot.released")]
    SlotReleased {
        slot_id: u64,
        pid: u32,
        role: SlotRole,
        priority_class: PriorityClass,
        command: String,
        wait_ms: u64,
        duration_ms: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        exit_code: Option<i32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        peak_rss_bytes: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cpu_ms: Option<u64>,
        #[serde(default, skip_serializing_if = "JobProvenance::is_empty")]
        provenance: JobProvenance,
    },
    #[serde(rename = "slot.reentrant")]
    SlotReentrant {
        pid: u32,
        command: String,
        ancestor_slot_id: u64,
        ancestor_pid: u32,
        #[serde(default, skip_serializing_if = "JobProvenance::is_empty")]
        provenance: JobProvenance,
    },
    #[serde(rename = "holder.stalled")]
    HolderStalled {
        slot_id: u64,
        pid: u32,
        role: SlotRole,
        priority_class: PriorityClass,
        command: String,
        elapsed_ms: u64,
        idle_for_ms: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cpu_pct: Option<f64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        rss_bytes: Option<u64>,
        same_repo_waiters: usize,
        worker_visibility: WorkerVisibility,
        #[serde(default, skip_serializing_if = "JobProvenance::is_empty")]
        provenance: JobProvenance,
    },
    #[serde(rename = "queue.wait_exceeded")]
    QueueWaitExceeded {
        request_id: u64,
        pid: u32,
        priority_class: PriorityClass,
        command: String,
        wait_ms: u64,
        position: usize,
        queue_len: usize,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        blocked_by: Option<QueueBlockReason>,
        #[serde(default, skip_serializing_if = "JobProvenance::is_empty")]
        provenance: JobProvenance,
    },
    #[serde(rename = "queue.depth_crossed")]
    QueueDepthCrossed {
        depth: usize,
        threshold: usize,
        active_slots: usize,
        slot_limit: usize,
        interactive_queued: usize,
        normal_queued: usize,
        batch_queued: usize,
    },
    #[serde(rename = "jobserver.leaks_recovered")]
    JobserverLeaksRecovered {
        recovered_tokens: usize,
        in_use: usize,
        target: usize,
    },
    #[serde(rename = "fast_lane.demoted")]
    FastLaneDemoted {
        slot_id: u64,
        pid: u32,
        priority_class: PriorityClass,
        command: String,
        key: String,
        elapsed_ms: u64,
        demote_after_ms: u64,
        active_heavy_slots: usize,
        heavy_slot_limit: usize,
        #[serde(default, skip_serializing_if = "JobProvenance::is_empty")]
        provenance: JobProvenance,
    },
    #[serde(rename = "supervisor.changed")]
    SupervisorChanged {
        action: String,
        actor: String,
        reason: String,
        detail: String,
    },
}

impl GateEventPayload {
    pub const fn kind(&self) -> &'static str {
        match self {
            Self::PressureChanged { .. } => "pressure.changed",
            Self::SlotGranted { .. } => "slot.granted",
            Self::SlotReleased { .. } => "slot.released",
            Self::SlotReentrant { .. } => "slot.reentrant",
            Self::HolderStalled { .. } => "holder.stalled",
            Self::QueueWaitExceeded { .. } => "queue.wait_exceeded",
            Self::QueueDepthCrossed { .. } => "queue.depth_crossed",
            Self::JobserverLeaksRecovered { .. } => "jobserver.leaks_recovered",
            Self::FastLaneDemoted { .. } => "fast_lane.demoted",
            Self::SupervisorChanged { .. } => "supervisor.changed",
        }
    }
}

/// Replay result returned by [`EventRingBuffer::replay_since`].
#[derive(Debug, Clone, PartialEq)]
pub struct ReplaySlice {
    pub events: Vec<GateDomainEvent>,
    pub dropped: u64,
    pub latest_seq: u64,
}

/// Bounded monotonic replay buffer retaining the newest `capacity` [`GateDomainEvent`] entries.
#[derive(Debug, Clone)]
pub struct EventRingBuffer {
    capacity: usize,
    next_seq: u64,
    entries: VecDeque<GateDomainEvent>,
}

impl EventRingBuffer {
    pub fn new(capacity: usize) -> Self {
        let cap = capacity.max(1);
        Self {
            capacity: cap,
            next_seq: 1,
            entries: VecDeque::with_capacity(cap),
        }
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Most recently assigned sequence number (`0` when no events have been recorded yet).
    pub fn latest_seq(&self) -> u64 {
        self.next_seq.saturating_sub(1)
    }

    /// Oldest sequence number still retained in the ring buffer.
    pub fn oldest_seq(&self) -> Option<u64> {
        self.entries.front().map(|e| e.seq)
    }

    /// Append a new payload, assigning the next monotonic `seq` and evicting the oldest entry
    /// when full.
    pub fn push(&mut self, timestamp_ms: u64, payload: GateEventPayload) -> GateDomainEvent {
        let seq = self.next_seq;
        self.next_seq = self.next_seq.saturating_add(1);
        let event = GateDomainEvent {
            schema_version: EVENT_SCHEMA_VERSION,
            seq,
            timestamp_ms,
            payload,
        };
        if self.entries.len() >= self.capacity {
            self.entries.pop_front();
        }
        self.entries.push_back(event.clone());
        event
    }

    /// Replay every retained event with `seq > since_seq`, reporting the exact number of
    /// evicted events between `since_seq` and the oldest buffered entry.
    pub fn replay_since(&self, since_seq: u64) -> ReplaySlice {
        let latest_seq = self.latest_seq();
        if since_seq >= latest_seq {
            return ReplaySlice {
                events: Vec::new(),
                dropped: 0,
                latest_seq,
            };
        }
        let Some(first_available) = self.oldest_seq() else {
            return ReplaySlice {
                events: Vec::new(),
                dropped: latest_seq.saturating_sub(since_seq),
                latest_seq,
            };
        };
        let first_wanted = since_seq.saturating_add(1);
        let dropped = first_available.saturating_sub(first_wanted);
        let events = self
            .entries
            .iter()
            .filter(|e| e.seq > since_seq)
            .cloned()
            .collect();
        ReplaySlice {
            events,
            dropped,
            latest_seq,
        }
    }
}

impl Default for EventRingBuffer {
    fn default() -> Self {
        Self::new(DEFAULT_EVENT_RING_CAPACITY)
    }
}

/// Pure edge-trigger tracker ensuring threshold events (`holder.stalled`, `queue.wait_exceeded`,
/// `queue.depth_crossed`) emit once per episode rather than repeating on every daemon tick.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EventEpisodeTracker {
    stalled_holders: BTreeSet<u64>,
    wait_exceeded_requests: BTreeSet<u64>,
    queue_depth_high: bool,
}

impl EventEpisodeTracker {
    pub fn new() -> Self {
        Self::default()
    }

    /// Evaluate daemon-configured thresholds against `state` and `budget`, returning the updated
    /// tracker plus any newly crossed threshold events.
    pub fn evaluate_thresholds(
        &self,
        state: &GateState,
        budget: &ResourceBudget,
        now_ms: u64,
        cfg: &EventsPolicyConfig,
    ) -> (Self, Vec<GateEventPayload>) {
        let mut events = Vec::new();

        // 1. Holder stalls (edge-triggered once per stall episode; opaque workers stay `Opaque`
        //    and never trigger `holder.stalled`).
        let mut next_stalled = BTreeSet::new();
        for holder in &state.active_holders {
            if let HolderStallState::Stalled {
                idle_for_ms,
                same_repo_waiters,
            } = holder.health.stall_state
            {
                next_stalled.insert(holder.id);
                if !self.stalled_holders.contains(&holder.id) {
                    events.push(GateEventPayload::HolderStalled {
                        slot_id: holder.id,
                        pid: holder.pid,
                        role: holder.role,
                        priority_class: holder.priority_class,
                        command: holder.command.clone(),
                        elapsed_ms: now_ms.saturating_sub(holder.acquired_at_ms),
                        idle_for_ms,
                        cpu_pct: holder.health.cpu_pct,
                        rss_bytes: holder.health.rss_bytes,
                        same_repo_waiters,
                        worker_visibility: holder.health.worker_visibility,
                        provenance: holder.provenance.clone(),
                    });
                }
            }
        }

        // 2. Per-request queue wait threshold crossings (edge-triggered once per queued request).
        let mut next_wait_exceeded = BTreeSet::new();
        let queue_len = state.queue.len();
        for (idx, req) in state.queue.iter().enumerate() {
            let wait_ms = now_ms.saturating_sub(req.enqueued_at_ms);
            if wait_ms >= cfg.queue_wait_exceeded_after_ms() {
                next_wait_exceeded.insert(req.id);
                if !self.wait_exceeded_requests.contains(&req.id) {
                    events.push(GateEventPayload::QueueWaitExceeded {
                        request_id: req.id,
                        pid: req.pid,
                        priority_class: req.priority_class,
                        command: req.command.clone(),
                        wait_ms,
                        position: idx + 1,
                        queue_len,
                        blocked_by: req.blocked_by,
                        provenance: req.provenance.clone(),
                    });
                }
            }
        }

        // 3. Queue depth crossing (fires on rising edge `< threshold -> >= threshold`, re-arms
        //    once queue depth drops strictly below `threshold`).
        let threshold = cfg.queue_depth_threshold.max(1);
        let depth_high = queue_len >= threshold;
        if depth_high && !self.queue_depth_high {
            let interactive_queued = state
                .queue
                .iter()
                .filter(|q| q.priority_class == PriorityClass::Interactive)
                .count();
            let normal_queued = state
                .queue
                .iter()
                .filter(|q| q.priority_class == PriorityClass::Normal)
                .count();
            let batch_queued = state
                .queue
                .iter()
                .filter(|q| q.priority_class == PriorityClass::Batch)
                .count();
            events.push(GateEventPayload::QueueDepthCrossed {
                depth: queue_len,
                threshold,
                active_slots: state.active_holders.len(),
                slot_limit: budget.heavy_slot_limit,
                interactive_queued,
                normal_queued,
                batch_queued,
            });
        }

        (
            Self {
                stalled_holders: next_stalled,
                wait_exceeded_requests: next_wait_exceeded,
                queue_depth_high: depth_high,
            },
            events,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::{Holder, HolderHealth, QueuedRequest};

    fn sample_payload(label: &str) -> GateEventPayload {
        GateEventPayload::SupervisorChanged {
            action: "set_cap".to_string(),
            actor: "test".to_string(),
            reason: label.to_string(),
            detail: label.to_string(),
        }
    }

    #[test]
    fn ring_buffer_assigns_monotonic_seqs_and_tracks_exact_dropped_counts() {
        let mut ring = EventRingBuffer::new(4);
        assert_eq!(ring.latest_seq(), 0);
        assert_eq!(ring.oldest_seq(), None);

        for i in 1..=6u64 {
            let ev = ring.push(i * 1_000, sample_payload(&format!("ev-{i}")));
            assert_eq!(ev.seq, i);
            assert_eq!(ev.schema_version, EVENT_SCHEMA_VERSION);
        }

        assert_eq!(ring.len(), 4);
        assert_eq!(ring.oldest_seq(), Some(3));
        assert_eq!(ring.latest_seq(), 6);

        // Requesting from seq 0 sees seqs 1 and 2 evicted (`dropped == 2`) plus [3, 4, 5, 6].
        let from_zero = ring.replay_since(0);
        assert_eq!(from_zero.dropped, 2);
        assert_eq!(from_zero.latest_seq, 6);
        assert_eq!(
            from_zero.events.iter().map(|e| e.seq).collect::<Vec<_>>(),
            vec![3, 4, 5, 6]
        );

        // Requesting from seq 2 misses nothing (`dropped == 0`).
        let from_two = ring.replay_since(2);
        assert_eq!(from_two.dropped, 0);
        assert_eq!(
            from_two.events.iter().map(|e| e.seq).collect::<Vec<_>>(),
            vec![3, 4, 5, 6]
        );

        // Requesting from seq 4 replays only [5, 6].
        let from_four = ring.replay_since(4);
        assert_eq!(from_four.dropped, 0);
        assert_eq!(
            from_four.events.iter().map(|e| e.seq).collect::<Vec<_>>(),
            vec![5, 6]
        );

        // Requesting at or beyond latest_seq returns empty with zero drops.
        let at_head = ring.replay_since(6);
        assert_eq!(at_head.dropped, 0);
        assert!(at_head.events.is_empty());
    }

    #[test]
    fn episode_tracker_edge_triggers_thresholds_and_skips_opaque_workers() {
        let cfg = EventsPolicyConfig {
            ring_capacity: 64,
            max_subscribers: 8,
            queue_wait_exceeded_after: std::time::Duration::from_secs(10),
            queue_depth_threshold: 2,
        };
        let budget = ResourceBudget {
            heavy_slot_limit: 2,
            target_limit: 2,
            launch_cooldown_ms: 0,
            hold_reason: None,
            jobserver_token_target: 8,
            fifo_tokens: 7,
            recommended_qos: QosTier::Default,
            admission_block_reason: None,
            paused_classes: BTreeSet::new(),
            eta_default_duration_ms: 0,
            fast_lane_max_slots: 0,
            fast_lane_threshold_ms: 5_000,
            fast_lane_demote_after_ms: 10_000,
            fast_lane_starvation_ceiling_ms: 60_000,
            drr_quantum: 1,
        };

        let mut state = GateState::new();
        state.active_holders.push(Holder {
            id: 1,
            pid: 1001,
            command: "cargo test".to_string(),
            acquired_at_ms: 1_000,
            health: HolderHealth {
                worker_visibility: WorkerVisibility::LocalSubtree,
                stall_state: HolderStallState::Stalled {
                    idle_for_ms: 300_000,
                    same_repo_waiters: 1,
                },
                cpu_pct: Some(0.1),
                ..HolderHealth::default()
            },
            ..Holder::default()
        });
        state.active_holders.push(Holder {
            id: 2,
            pid: 1002,
            command: "nix build".to_string(),
            acquired_at_ms: 1_000,
            health: HolderHealth {
                worker_visibility: WorkerVisibility::OpaqueWorker,
                stall_state: HolderStallState::Opaque,
                cpu_pct: Some(0.0),
                ..HolderHealth::default()
            },
            ..Holder::default()
        });
        state.queue.push(QueuedRequest {
            id: 10,
            pid: 2001,
            command: "cargo check".to_string(),
            enqueued_at_ms: 1_000,
            priority_class: PriorityClass::Interactive,
            blocked_by: Some(QueueBlockReason::SlotsFull),
            ..QueuedRequest::default()
        });
        state.queue.push(QueuedRequest {
            id: 11,
            pid: 2002,
            command: "nix build".to_string(),
            enqueued_at_ms: 15_000,
            priority_class: PriorityClass::Batch,
            blocked_by: Some(QueueBlockReason::SlotsFull),
            ..QueuedRequest::default()
        });

        let tracker0 = EventEpisodeTracker::new();
        let (tracker1, evs1) = tracker0.evaluate_thresholds(&state, &budget, 20_000, &cfg);
        let kinds1: Vec<&str> = evs1.iter().map(GateEventPayload::kind).collect();
        assert_eq!(
            kinds1,
            vec![
                "holder.stalled",
                "queue.wait_exceeded",
                "queue.depth_crossed"
            ]
        );

        // Next tick with identical state emits nothing (edge-triggered once per episode).
        let (tracker2, evs2) = tracker1.evaluate_thresholds(&state, &budget, 21_000, &cfg);
        assert!(evs2.is_empty(), "expected no duplicate events: {evs2:?}");

        // Draining queue below threshold re-arms queue.depth_crossed for the next burst.
        state.queue.truncate(1);
        let (tracker3, evs3) = tracker2.evaluate_thresholds(&state, &budget, 22_000, &cfg);
        assert!(evs3.is_empty());
        state.queue.push(QueuedRequest {
            id: 12,
            pid: 2003,
            command: "cargo clippy".to_string(),
            enqueued_at_ms: 22_000,
            priority_class: PriorityClass::Normal,
            ..QueuedRequest::default()
        });
        let (_tracker4, evs4) = tracker3.evaluate_thresholds(&state, &budget, 23_000, &cfg);
        assert_eq!(
            evs4.iter().map(GateEventPayload::kind).collect::<Vec<_>>(),
            vec!["queue.depth_crossed"]
        );
    }

    #[test]
    fn domain_event_serializes_flat_with_kind_and_schema_version() {
        let ev = GateDomainEvent {
            schema_version: EVENT_SCHEMA_VERSION,
            seq: 7,
            timestamp_ms: 123_456,
            payload: GateEventPayload::SlotReleased {
                slot_id: 3,
                pid: 4242,
                role: SlotRole::Primary,
                priority_class: PriorityClass::Interactive,
                command: "cargo test".to_string(),
                wait_ms: 250,
                duration_ms: 120,
                exit_code: Some(0),
                peak_rss_bytes: Some(64 * 1024 * 1024),
                cpu_ms: Some(90),
                provenance: JobProvenance {
                    tool: Some("cargo".to_string()),
                    subcommand: Some("test".to_string()),
                    ..JobProvenance::default()
                },
            },
        };
        let v = serde_json::to_value(&ev).unwrap();
        assert_eq!(v["schema_version"], 1);
        assert_eq!(v["seq"], 7);
        assert_eq!(v["kind"], "slot.released");
        assert_eq!(v["duration_ms"], 120);
        assert_eq!(v["exit_code"], 0);
        assert_eq!(v["provenance"]["tool"], "cargo");

        let roundtrip: GateDomainEvent = serde_json::from_value(v).unwrap();
        assert_eq!(roundtrip, ev);
    }
}
