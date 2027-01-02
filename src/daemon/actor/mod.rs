mod commands;
mod tick;

#[cfg(test)]
mod tests;

use super::DaemonConfig;
use super::status::{StatusSignal, build_status_snapshot, publish_status};
use crate::core::{
    ControllerState, EventEpisodeTracker, EventRingBuffer, GateDomainEvent, GateEvent,
    GateEventPayload, GateState, HardwareTopology, IdleAdmissionRequest, IdleTelemetrySnapshot,
    JobProvenance, OverridePatch, PriorityClass, ReplaySlice, ResourceBudget, SlotRole,
    TelemetrySnapshot, compute_budget,
};
use crate::jobserver::FifoJobserver;
use crate::process_tree::ProcessTreeSampler;
use crate::protocol::{ServerMessage, SubscriberSummary};
use crate::telemetry::TelemetrySource;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use tokio::sync::{broadcast, mpsc, oneshot};

/// Injected monotonic millisecond clock driving all scheduling, TTL expiry,
/// health sampling intervals, and FIFO jobserver leak-recovery grace windows.
pub trait MonotonicClock: Send + Sync {
    fn now_ms(&self) -> u64;
}

#[derive(Debug)]
pub(crate) struct ClientOutbox {
    pub(crate) queued_tx: mpsc::Sender<ServerMessage>,
    pub(crate) decision_tx: Option<oneshot::Sender<ServerMessage>>,
}

impl ClientOutbox {
    fn send_queued(&self, msg: ServerMessage) {
        let _ = self.queued_tx.try_send(msg);
    }

    fn send_decision(&mut self, msg: ServerMessage) {
        if let Some(tx) = self.decision_tx.take() {
            let _ = tx.send(msg);
        }
    }
}

#[derive(Debug)]
pub(crate) struct SubscribeRegistration {
    pub(crate) subscriber_id: u64,
    pub(crate) latest_seq: u64,
    pub(crate) replay: Option<ReplaySlice>,
    pub(crate) rx: broadcast::Receiver<GateDomainEvent>,
}

#[derive(Debug)]
pub(crate) enum DaemonCommand {
    Acquire {
        client_id: u64,
        pid: u32,
        command: String,
        priority_class: PriorityClass,
        task_epoch_ms: Option<u64>,
        ancestor_pids: Vec<u32>,
        provenance: JobProvenance,
        fast_lane_hint: bool,
        outbox: ClientOutbox,
    },
    ReportChildPid {
        client_id: u64,
        child_pid: u32,
    },
    TryAcquireIdle {
        client_id: u64,
        pid: u32,
        command: String,
        idle_req: IdleAdmissionRequest,
        idle_sample: IdleTelemetrySnapshot,
        provenance: JobProvenance,
        reply: oneshot::Sender<ServerMessage>,
    },
    Release {
        client_id: u64,
        exit_code: Option<i32>,
    },
    SetOverride {
        patch: OverridePatch,
        reply: oneshot::Sender<ServerMessage>,
    },
    ClearOverride {
        reset_all: bool,
        resume_classes: Vec<PriorityClass>,
        actor: String,
        reason: String,
        reply: oneshot::Sender<ServerMessage>,
    },
    Reprioritize {
        request_id: u64,
        priority_class: PriorityClass,
        actor: String,
        reason: String,
        reply: oneshot::Sender<ServerMessage>,
    },
    CancelQueued {
        request_id: u64,
        actor: String,
        reason: String,
        reply: oneshot::Sender<ServerMessage>,
    },
    Subscribe {
        client_id: u64,
        where_expr: String,
        since_seq: Option<u64>,
        reply: oneshot::Sender<Result<SubscribeRegistration, String>>,
    },
    SubscriberStats {
        client_id: u64,
        delivered_delta: u64,
        last_event_seq: Option<u64>,
        lagged_delta: u64,
    },
    Unsubscribe {
        client_id: u64,
    },
}

pub(crate) struct DaemonActor {
    pub(crate) config: DaemonConfig,
    telemetry: Arc<dyn TelemetrySource>,
    process_tree_sampler: Arc<dyn ProcessTreeSampler>,
    clock: Arc<dyn MonotonicClock>,
    clock_offset_ms: u64,
    status_signal: Option<StatusSignal>,
    topology: HardwareTopology,
    last_sample: TelemetrySnapshot,
    last_idle_sample: IdleTelemetrySnapshot,
    idle_sample_generation: u64,
    controller: ControllerState,
    state: GateState,
    budget: ResourceBudget,
    jobserver: FifoJobserver,
    started_at_ms: u64,
    daemon_pid: u32,
    clients: HashMap<u64, ClientOutbox>,
    slot_fifos: HashMap<u64, FifoJobserver>,
    health_sample_interval_ms: u64,
    last_health_sample_ms: Option<u64>,
    event_ring: EventRingBuffer,
    event_tx: broadcast::Sender<GateDomainEvent>,
    episode_tracker: EventEpisodeTracker,
    subscribers: BTreeMap<u64, SubscriberSummary>,
}

impl DaemonActor {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        config: DaemonConfig,
        telemetry: Arc<dyn TelemetrySource>,
        process_tree_sampler: Arc<dyn ProcessTreeSampler>,
        clock: Arc<dyn MonotonicClock>,
        status_signal: Option<StatusSignal>,
        topology: HardwareTopology,
        last_sample: TelemetrySnapshot,
        last_idle_sample: IdleTelemetrySnapshot,
        controller: ControllerState,
        state: GateState,
        budget: ResourceBudget,
        jobserver: FifoJobserver,
        started_at_ms: u64,
        daemon_pid: u32,
    ) -> Self {
        let health_sample_interval_ms = config.policy.health.sample_interval_ms().max(100);
        let ring_capacity = config.policy.events.ring_capacity.max(16);
        let (event_tx, _) = broadcast::channel::<GateDomainEvent>(ring_capacity);
        let initial_clock = clock.now_ms();
        let clock_offset_ms = last_sample.timestamp_ms.saturating_sub(initial_clock);

        Self {
            config,
            telemetry,
            process_tree_sampler,
            clock,
            clock_offset_ms,
            status_signal,
            topology,
            last_sample,
            last_idle_sample,
            idle_sample_generation: 0,
            controller,
            state,
            budget,
            jobserver,
            started_at_ms,
            daemon_pid,
            clients: HashMap::new(),
            slot_fifos: HashMap::new(),
            health_sample_interval_ms,
            last_health_sample_ms: None,
            event_ring: EventRingBuffer::new(ring_capacity),
            event_tx,
            episode_tracker: EventEpisodeTracker::new(),
            subscribers: BTreeMap::new(),
        }
    }

    pub(crate) fn current_timestamp_ms(&self) -> u64 {
        self.clock.now_ms().saturating_add(self.clock_offset_ms)
    }

    pub(crate) fn systemd_status_summary(&self) -> String {
        let hold = self
            .controller
            .concurrency
            .hold_reason
            .map_or_else(String::new, |r| format!(" hold={r}"));
        format!(
            "pressure={} heavy={}/{} fast={}/{} queued={}{hold}",
            self.controller.state,
            self.state.active_holders.len(),
            self.budget.heavy_slot_limit,
            self.state.fast_lane_holders.len(),
            self.budget.fast_lane_max_slots,
            self.state.queue.len(),
        )
    }

    pub(crate) fn has_active_idle_lease(&self) -> bool {
        self.state.active_idle_holder.is_some()
    }

    pub(crate) fn idle_sample_generation(&self) -> u64 {
        self.idle_sample_generation
    }

    pub(crate) fn update_idle_sample(
        &mut self,
        sample: IdleTelemetrySnapshot,
        expected_generation: u64,
    ) {
        if self.idle_sample_generation != expected_generation {
            return;
        }
        if sample != self.last_idle_sample {
            self.last_idle_sample = sample;
            self.publish();
        }
    }

    pub(crate) fn clear_for_shutdown(&mut self) {
        self.clients.clear();
        self.slot_fifos.clear();
    }

    fn emit_domain_event(&mut self, ts_ms: u64, payload: GateEventPayload) {
        let event = self.event_ring.push(ts_ms, payload);
        let _ = self.event_tx.send(event);
    }

    fn evaluate_threshold_events(&mut self, ts_ms: u64) {
        let (next_tracker, payloads) = self.episode_tracker.evaluate_thresholds(
            &self.state,
            &self.budget,
            ts_ms,
            &self.config.policy.events,
        );
        self.episode_tracker = next_tracker;
        for payload in payloads {
            self.emit_domain_event(ts_ms, payload);
        }
    }

    fn prune_expired_overrides(&mut self, ts_ms: u64) -> Vec<GateEvent> {
        let (pruned, expired) = self.state.overrides.prune_expired(ts_ms);
        if expired.is_empty() {
            return Vec::new();
        }
        let prev_budget = self.budget.clone();
        let updated_state = self.state.with_overrides(pruned);
        let new_budget = compute_budget(
            &self.topology,
            &self.controller,
            &self.config.policy,
            &updated_state.overrides,
            updated_state.active_holders.len(),
            updated_state.queue_head_wait_ms(ts_ms),
        );
        let (next_state, events) = updated_state.on_budget_update(
            Some(&prev_budget),
            &new_budget,
            ts_ms,
            &self.config.policy.priority,
            &self.config.policy.health.opaque_worker_tools,
        );
        self.state = next_state;
        self.budget = new_budget;
        let _ = self.jobserver.resize(self.budget.jobserver_token_target);
        resize_active_slot_fifos(&mut self.slot_fifos, &self.state, &self.budget);
        for item in expired {
            self.emit_domain_event(
                ts_ms,
                GateEventPayload::SupervisorChanged {
                    action: "override_expired".to_string(),
                    actor: item.actor,
                    reason: item.reason,
                    detail: format!("{} lease expired", item.field),
                },
            );
        }
        events
    }

    pub(crate) fn publish(&self) {
        let mut published_sample = self.last_sample;
        published_sample.timestamp_ms = published_sample
            .timestamp_ms
            .max(self.current_timestamp_ms());
        let snapshot = build_status_snapshot(
            self.daemon_pid,
            self.started_at_ms,
            &self.config.paths,
            &self.state,
            &self.controller,
            &self.config.policy,
            &self.budget,
            &self.jobserver,
            published_sample,
            self.last_idle_sample,
            self.topology,
            self.subscribers.values().cloned().collect(),
        );
        publish_status(
            &self.config.paths.status_file,
            &snapshot,
            self.status_signal.as_ref(),
        );
    }

    fn materialize_events(
        &mut self,
        pending_events: &[GateEvent],
        ts_ms: u64,
    ) -> HashMap<u64, String> {
        let mut granted_fifos: HashMap<u64, String> = HashMap::new();
        for event in pending_events {
            match event {
                GateEvent::Grant {
                    id,
                    role,
                    qos,
                    active_slots,
                    slot_limit,
                    fifo_tokens,
                } => {
                    let fifo_path = self.config.paths.slot_fifo_path(*id);
                    if let Ok(fifo) = FifoJobserver::create(fifo_path.clone(), *fifo_tokens) {
                        let fifo_str = fifo_path.to_string_lossy().into_owned();
                        self.slot_fifos
                            .insert(*id, fifo.with_leak_grace(self.config.leak_grace));
                        self.state = self.state.set_holder_fifo_path(*id, fifo_str.clone());
                        granted_fifos.insert(*id, fifo_str);
                    }
                    if let Some(holder) = self
                        .state
                        .active_holders
                        .iter()
                        .chain(self.state.fast_lane_holders.iter())
                        .find(|h| h.id == *id)
                    {
                        let payload = GateEventPayload::SlotGranted {
                            slot_id: holder.id,
                            pid: holder.pid,
                            role: *role,
                            qos: *qos,
                            priority_class: holder.priority_class,
                            command: holder.command.clone(),
                            wait_ms: holder.health.wait_ms,
                            active_slots: *active_slots,
                            slot_limit: *slot_limit,
                            provenance: holder.provenance.clone(),
                        };
                        self.emit_domain_event(ts_ms, payload);
                    }
                }
                GateEvent::NotifyQueued { .. } | GateEvent::CancelQueued { .. } => {}
            }
        }
        granted_fifos
    }

    fn apply_post_transition(
        &mut self,
        pending_events: Vec<GateEvent>,
        direct_reply: Option<(oneshot::Sender<ServerMessage>, ServerMessage)>,
        ts_ms: u64,
    ) {
        let granted_fifos = self.materialize_events(&pending_events, ts_ms);

        self.evaluate_threshold_events(ts_ms);

        // Write status.json before dispatching client replies so callers observe consistent state.
        self.publish();

        dispatch_events(
            &mut self.clients,
            pending_events,
            &granted_fifos,
            &self.last_sample,
        );
        if let Some((reply, msg)) = direct_reply {
            let _ = reply.send(msg);
        }
    }
}

fn resize_active_slot_fifos(
    slot_fifos: &mut HashMap<u64, FifoJobserver>,
    state: &GateState,
    budget: &ResourceBudget,
) {
    for holder in state
        .active_holders
        .iter()
        .chain(state.fast_lane_holders.iter())
    {
        if let Some(fifo) = slot_fifos.get_mut(&holder.id) {
            let target = match holder.role {
                SlotRole::Primary | SlotRole::FastLane => budget.fifo_tokens,
                SlotRole::Idle => 1,
            };
            let _ = fifo.resize(target);
        }
    }
}

fn dispatch_events(
    clients: &mut HashMap<u64, ClientOutbox>,
    events: Vec<GateEvent>,
    granted_fifos: &HashMap<u64, String>,
    telemetry: &TelemetrySnapshot,
) {
    for event in events {
        match event {
            GateEvent::Grant {
                id,
                role,
                qos,
                active_slots,
                slot_limit,
                fifo_tokens,
            } => {
                if let Some(outbox) = clients.get_mut(&id) {
                    outbox.send_decision(ServerMessage::Granted {
                        slot_id: id,
                        role,
                        qos,
                        active_slots,
                        slot_limit,
                        jobserver_fifo: granted_fifos.get(&id).cloned(),
                        fifo_tokens: Some(fifo_tokens),
                    });
                }
            }
            GateEvent::NotifyQueued {
                id,
                position,
                queue_len,
                priority_class,
                active_slots,
                slot_limit,
                reason,
                blocked_by,
                holders,
                estimated_wait_ms,
            } => {
                if let Some(outbox) = clients.get(&id) {
                    outbox.send_queued(ServerMessage::Queued {
                        position,
                        queue_len,
                        priority_class,
                        active_slots,
                        slot_limit,
                        reason,
                        blocked_by: Some(blocked_by),
                        memory_pressure: telemetry.memory_pressure,
                        thermal_state: telemetry.thermal_state,
                        holders,
                        estimated_wait_ms,
                    });
                }
            }
            GateEvent::CancelQueued { id, reason } => {
                if let Some(mut outbox) = clients.remove(&id) {
                    outbox.send_decision(ServerMessage::Denied { reason });
                }
            }
        }
    }
}
