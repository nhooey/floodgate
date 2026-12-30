use super::DaemonConfig;
use super::status::{StatusSignal, build_status_snapshot, publish_status};
use crate::core::{
    ControllerState, EventEpisodeTracker, EventRingBuffer, GateDomainEvent, GateEvent,
    GateEventPayload, GateState, HardwareTopology, IdleAdmissionRequest, IdleTelemetrySnapshot,
    JobProvenance, OverridePatch, PriorityClass, QueuedRequest, ReplaySlice, ResourceBudget,
    SlotRole, TelemetrySnapshot, compute_budget, step_with_observation, validate_override_safety,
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

    pub(crate) fn handle_command(&mut self, cmd: DaemonCommand) {
        // Pure subscriber bookkeeping does not alter admission or require override pruning.
        match cmd {
            DaemonCommand::SubscriberStats {
                client_id,
                delivered_delta,
                last_event_seq,
                lagged_delta,
            } => {
                if let Some(sub) = self.subscribers.get_mut(&client_id) {
                    sub.events_delivered = sub.events_delivered.saturating_add(delivered_delta);
                    if let Some(seq) = last_event_seq {
                        sub.last_event_seq = Some(seq);
                    }
                    sub.lagged_events = sub.lagged_events.saturating_add(lagged_delta);
                    self.publish();
                }
            }
            DaemonCommand::Unsubscribe { client_id } => {
                if self.subscribers.remove(&client_id).is_some() {
                    self.publish();
                }
            }
            other => self.handle_stateful_command(other),
        }
    }

    fn handle_stateful_command(&mut self, cmd: DaemonCommand) {
        let ts_ms = self.current_timestamp_ms();
        let mut pending_events = self.prune_expired_overrides(ts_ms);
        let (cmd_events, direct_reply) = match cmd {
            DaemonCommand::Acquire {
                client_id,
                pid,
                command,
                priority_class,
                task_epoch_ms,
                ancestor_pids,
                provenance,
                fast_lane_hint,
                mut outbox,
            } => {
                if let Some(ancestor) = self.state.find_ancestor_holder(&ancestor_pids) {
                    let ancestor_slot_id = ancestor.id;
                    let ancestor_pid = ancestor.pid;
                    self.emit_domain_event(
                        ts_ms,
                        GateEventPayload::SlotReentrant {
                            pid,
                            command,
                            ancestor_slot_id,
                            ancestor_pid,
                            provenance,
                        },
                    );
                    if !pending_events.is_empty() {
                        self.apply_post_transition(pending_events, None, ts_ms);
                    }
                    outbox.send_decision(ServerMessage::Reentrant {
                        ancestor_slot_id,
                        ancestor_pid,
                    });
                    return;
                }
                self.clients.insert(client_id, outbox);
                let enqueued_at_ms = ts_ms;
                let resolved_epoch = task_epoch_ms.filter(|&ms| ms > 0).unwrap_or(enqueued_at_ms);
                let req = QueuedRequest {
                    id: client_id,
                    pid,
                    command,
                    enqueued_at_ms,
                    priority_class,
                    task_epoch_ms: resolved_epoch,
                    provenance,
                    blocked_by: None,
                    fast_lane_hint,
                };
                let new_budget = compute_budget(
                    &self.topology,
                    &self.controller,
                    &self.config.policy,
                    &self.state.overrides,
                    self.state.active_holders.len(),
                    self.state.queue_head_wait_ms(enqueued_at_ms),
                );
                let (next_state, events) = self.state.enqueue(
                    req,
                    &new_budget,
                    enqueued_at_ms,
                    &self.config.policy.priority,
                    &self.config.policy.health.opaque_worker_tools,
                );
                self.state = next_state;
                self.budget = new_budget;
                (events, None)
            }
            DaemonCommand::ReportChildPid {
                client_id,
                child_pid,
            } => {
                self.state = self.state.set_holder_child_pid(client_id, child_pid);
                (Vec::new(), None)
            }
            DaemonCommand::TryAcquireIdle {
                client_id,
                pid,
                command,
                idle_req,
                idle_sample,
                provenance,
                reply,
            } => {
                self.last_idle_sample = idle_sample;
                self.idle_sample_generation = self.idle_sample_generation.wrapping_add(1);
                let req = QueuedRequest {
                    id: client_id,
                    pid,
                    command: command.clone(),
                    enqueued_at_ms: ts_ms,
                    priority_class: PriorityClass::Idle,
                    task_epoch_ms: ts_ms,
                    provenance: provenance.clone(),
                    blocked_by: None,
                    fast_lane_hint: false,
                };
                let new_budget = compute_budget(
                    &self.topology,
                    &self.controller,
                    &self.config.policy,
                    &self.state.overrides,
                    self.state.active_holders.len(),
                    self.state.queue_head_wait_ms(ts_ms),
                );
                let (next_state, outcome) = self.state.try_acquire_idle(
                    req,
                    self.controller.state,
                    &new_budget,
                    &self.last_idle_sample,
                    &idle_req,
                    ts_ms,
                    &self.config.policy.health.opaque_worker_tools,
                );
                self.state = next_state;
                self.budget = new_budget;
                let msg = match outcome {
                    Ok(GateEvent::Grant {
                        id,
                        role,
                        qos,
                        active_slots,
                        slot_limit,
                        fifo_tokens,
                    }) => {
                        self.emit_domain_event(
                            ts_ms,
                            GateEventPayload::SlotGranted {
                                slot_id: id,
                                pid,
                                role,
                                qos,
                                priority_class: PriorityClass::Idle,
                                command,
                                wait_ms: 0,
                                active_slots,
                                slot_limit,
                                provenance,
                            },
                        );
                        ServerMessage::Granted {
                            slot_id: id,
                            role,
                            qos,
                            active_slots,
                            slot_limit,
                            jobserver_fifo: None,
                            fifo_tokens: Some(fifo_tokens),
                        }
                    }
                    Ok(
                        GateEvent::NotifyQueued { reason, .. }
                        | GateEvent::CancelQueued { reason, .. },
                    ) => ServerMessage::Denied { reason },
                    Err(denial) => ServerMessage::Denied {
                        reason: denial.to_string(),
                    },
                };
                (Vec::new(), Some((reply, msg)))
            }
            DaemonCommand::Release {
                client_id,
                exit_code,
            } => {
                self.clients.remove(&client_id);
                self.slot_fifos.remove(&client_id);
                let released_holder = self
                    .state
                    .active_holders
                    .iter()
                    .find(|h| h.id == client_id)
                    .cloned()
                    .or_else(|| {
                        self.state
                            .fast_lane_holders
                            .iter()
                            .find(|h| h.id == client_id)
                            .cloned()
                    })
                    .or_else(|| {
                        self.state
                            .active_idle_holder
                            .as_ref()
                            .filter(|h| h.id == client_id)
                            .cloned()
                    });
                let active_after = self
                    .state
                    .active_holders
                    .iter()
                    .filter(|h| h.id != client_id)
                    .count();
                let new_budget = compute_budget(
                    &self.topology,
                    &self.controller,
                    &self.config.policy,
                    &self.state.overrides,
                    active_after,
                    self.state.queue_head_wait_ms(ts_ms),
                );
                let (next_state, events) = self.state.release(
                    client_id,
                    &new_budget,
                    ts_ms,
                    &self.config.policy.priority,
                    &self.config.policy.health.opaque_worker_tools,
                );
                self.state = next_state;
                self.budget = new_budget;
                if let Some(holder) = released_holder {
                    self.emit_domain_event(
                        ts_ms,
                        GateEventPayload::SlotReleased {
                            slot_id: holder.id,
                            pid: holder.pid,
                            role: holder.role,
                            priority_class: holder.priority_class,
                            command: holder.command,
                            wait_ms: holder.health.wait_ms,
                            duration_ms: ts_ms.saturating_sub(holder.acquired_at_ms),
                            exit_code,
                            peak_rss_bytes: holder.health.peak_rss_bytes,
                            cpu_ms: holder.health.last_cpu_sample.map(|(_, ns)| ns / 1_000_000),
                            provenance: holder.provenance,
                        },
                    );
                }
                (events, None)
            }
            DaemonCommand::SetOverride { patch, reply } => {
                if let Err(err) = validate_override_safety(
                    &patch,
                    &self.topology,
                    &self.controller,
                    &self.config.policy,
                ) {
                    if !pending_events.is_empty() {
                        self.apply_post_transition(
                            pending_events,
                            Some((reply, ServerMessage::Error { message: err })),
                            ts_ms,
                        );
                    } else {
                        let _ = reply.send(ServerMessage::Error { message: err });
                    }
                    return;
                }
                let next_overrides = self.state.overrides.apply_overrides(
                    &patch,
                    ts_ms,
                    self.config.policy.supervisor.default_override_ttl_ms(),
                    self.config.policy.supervisor.max_override_ttl_ms(),
                );
                let prev_budget = self.budget.clone();
                let updated_state = self.state.with_overrides(next_overrides);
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

                let action = if !patch.pause_classes.is_empty()
                    && patch.heavy_slots.is_none()
                    && patch.jobserver_tokens.is_none()
                {
                    "pause"
                } else {
                    "set_override"
                };
                let actor = if patch.actor.trim().is_empty() {
                    "cli".to_string()
                } else {
                    patch.actor.trim().to_string()
                };
                let paused_list: Vec<String> = self
                    .state
                    .overrides
                    .pause_classes
                    .keys()
                    .map(ToString::to_string)
                    .collect();
                let detail = format!(
                    "heavy_slots={}, jobserver_tokens={}, paused=[{}]",
                    self.budget.heavy_slot_limit,
                    self.budget.jobserver_token_target,
                    paused_list.join(","),
                );
                self.emit_domain_event(
                    ts_ms,
                    GateEventPayload::SupervisorChanged {
                        action: action.to_string(),
                        actor,
                        reason: patch.reason.trim().to_string(),
                        detail,
                    },
                );
                let msg = ServerMessage::OverridesUpdated {
                    heavy_slot_limit: self.budget.heavy_slot_limit,
                    jobserver_token_target: self.budget.jobserver_token_target,
                    overrides: Box::new(self.state.overrides.clone()),
                };
                (events, Some((reply, msg)))
            }
            DaemonCommand::ClearOverride {
                reset_all,
                resume_classes,
                actor,
                reason,
                reply,
            } => {
                let patch = OverridePatch {
                    reset_all,
                    resume_classes: resume_classes.clone(),
                    actor: actor.clone(),
                    reason: reason.clone(),
                    ..OverridePatch::default()
                };
                let next_overrides = self.state.overrides.apply_overrides(
                    &patch,
                    ts_ms,
                    self.config.policy.supervisor.default_override_ttl_ms(),
                    self.config.policy.supervisor.max_override_ttl_ms(),
                );
                let prev_budget = self.budget.clone();
                let updated_state = self.state.with_overrides(next_overrides);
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

                let action = if reset_all {
                    "reset_override"
                } else {
                    "resume"
                };
                let actor = if actor.trim().is_empty() {
                    "cli".to_string()
                } else {
                    actor.trim().to_string()
                };
                let detail = if reset_all {
                    "cleared all overrides".to_string()
                } else {
                    let classes: Vec<String> =
                        resume_classes.iter().map(ToString::to_string).collect();
                    format!("resumed classes [{}]", classes.join(","))
                };
                self.emit_domain_event(
                    ts_ms,
                    GateEventPayload::SupervisorChanged {
                        action: action.to_string(),
                        actor,
                        reason: reason.trim().to_string(),
                        detail,
                    },
                );
                let msg = ServerMessage::OverridesUpdated {
                    heavy_slot_limit: self.budget.heavy_slot_limit,
                    jobserver_token_target: self.budget.jobserver_token_target,
                    overrides: Box::new(self.state.overrides.clone()),
                };
                (events, Some((reply, msg)))
            }
            DaemonCommand::Reprioritize {
                request_id,
                priority_class,
                actor,
                reason,
                reply,
            } => {
                let budget = self.budget.clone();
                match self.state.reprioritize(
                    request_id,
                    priority_class,
                    &budget,
                    ts_ms,
                    &self.config.policy.priority,
                    &self.config.policy.health.opaque_worker_tools,
                ) {
                    Ok((next_state, events, updated)) => {
                        self.state = next_state;
                        let actor = if actor.trim().is_empty() {
                            "cli".to_string()
                        } else {
                            actor.trim().to_string()
                        };
                        let detail =
                            format!("request #{request_id} -> class={}", updated.priority_class);
                        self.emit_domain_event(
                            ts_ms,
                            GateEventPayload::SupervisorChanged {
                                action: "reprioritize".to_string(),
                                actor,
                                reason: reason.trim().to_string(),
                                detail: detail.clone(),
                            },
                        );
                        (
                            events,
                            Some((reply, ServerMessage::QueueUpdated { request_id, detail })),
                        )
                    }
                    Err(message) => (Vec::new(), Some((reply, ServerMessage::Error { message }))),
                }
            }
            DaemonCommand::CancelQueued {
                request_id,
                actor,
                reason,
                reply,
            } => {
                let budget = self.budget.clone();
                let cancel_reason = if reason.trim().is_empty() {
                    "canceled by supervisor".to_string()
                } else {
                    reason.trim().to_string()
                };
                match self.state.cancel_queued(
                    request_id,
                    cancel_reason.clone(),
                    &budget,
                    ts_ms,
                    &self.config.policy.priority,
                    &self.config.policy.health.opaque_worker_tools,
                ) {
                    Ok((next_state, events, removed)) => {
                        self.state = next_state;
                        let actor = if actor.trim().is_empty() {
                            "cli".to_string()
                        } else {
                            actor.trim().to_string()
                        };
                        let detail = format!(
                            "canceled queued request #{request_id} ({})",
                            removed.command
                        );
                        self.emit_domain_event(
                            ts_ms,
                            GateEventPayload::SupervisorChanged {
                                action: "cancel".to_string(),
                                actor,
                                reason: cancel_reason,
                                detail: detail.clone(),
                            },
                        );
                        (
                            events,
                            Some((reply, ServerMessage::QueueUpdated { request_id, detail })),
                        )
                    }
                    Err(message) => (Vec::new(), Some((reply, ServerMessage::Error { message }))),
                }
            }
            DaemonCommand::Subscribe {
                client_id,
                where_expr,
                since_seq,
                reply,
            } => {
                // Materialize any override-expiry grants into the ring buffer BEFORE checking
                // subscriber capacity or snapshotting replay so neither rejected nor accepted
                // subscribes can drop granted slots or split `override_expired` from `slot.granted`.
                let granted_fifos = if pending_events.is_empty() {
                    HashMap::new()
                } else {
                    let fifos = self.materialize_events(&pending_events, ts_ms);
                    self.evaluate_threshold_events(ts_ms);
                    fifos
                };
                let max_subs = self.config.policy.events.max_subscribers.max(1);
                if self.subscribers.len() >= max_subs {
                    if !pending_events.is_empty() {
                        self.publish();
                        dispatch_events(
                            &mut self.clients,
                            pending_events,
                            &granted_fifos,
                            &self.last_sample,
                        );
                    }
                    let _ = reply.send(Err(format!(
                        "maximum active subscribers ({max_subs}) reached"
                    )));
                    return;
                }
                // Subscribe to the broadcast channel before snapshotting the ring buffer so
                // zero events can slip between replay and live delivery.
                let rx = self.event_tx.subscribe();
                let replay = since_seq.map(|seq| self.event_ring.replay_since(seq));
                let latest_seq = self.event_ring.latest_seq();
                self.subscribers.insert(
                    client_id,
                    SubscriberSummary {
                        id: client_id,
                        where_expr,
                        connected_at_ms: ts_ms,
                        events_delivered: 0,
                        last_event_seq: None,
                        lagged_events: 0,
                    },
                );
                self.publish();
                if !pending_events.is_empty() {
                    dispatch_events(
                        &mut self.clients,
                        pending_events,
                        &granted_fifos,
                        &self.last_sample,
                    );
                }
                let _ = reply.send(Ok(SubscribeRegistration {
                    subscriber_id: client_id,
                    latest_seq,
                    replay,
                    rx,
                }));
                return;
            }
            DaemonCommand::SubscriberStats { .. } | DaemonCommand::Unsubscribe { .. } => {
                unreachable!("handled in handle_command before override pruning")
            }
        };

        pending_events.extend(cmd_events);
        self.apply_post_transition(pending_events, direct_reply, ts_ms);
    }

    pub(crate) fn handle_telemetry_tick(&mut self) {
        let mut sample = self.telemetry.sample();
        let raw_now = self.clock.now_ms();
        let current = raw_now.saturating_add(self.clock_offset_ms);
        let ts_ms = if sample.timestamp_ms > current {
            self.clock_offset_ms = sample.timestamp_ms.saturating_sub(raw_now);
            sample.timestamp_ms
        } else {
            current
        };
        sample.timestamp_ms = ts_ms;

        if !self.state.active_holders.is_empty() || !self.state.fast_lane_holders.is_empty() {
            let due = self
                .last_health_sample_ms
                .is_none_or(|prev| ts_ms.saturating_sub(prev) >= self.health_sample_interval_ms);
            if due {
                self.last_health_sample_ms = Some(ts_ms);
                let holder_roots: Vec<(u64, u32)> = self
                    .state
                    .active_holders
                    .iter()
                    .chain(self.state.fast_lane_holders.iter())
                    .map(|h| (h.id, h.child_pid.unwrap_or(h.pid)))
                    .collect();
                for (holder_id, root_pid) in holder_roots {
                    if let Some(metrics) = self.process_tree_sampler.sample_tree(root_pid, ts_ms) {
                        self.state = self.state.update_holder_health(
                            holder_id,
                            metrics,
                            &self.config.policy.health,
                        );
                    }
                }
            }
        } else {
            self.last_health_sample_ms = None;
        }

        let obs = self
            .state
            .concurrency_observation(self.config.policy.concurrency.opaque_worker_cpu_max);
        let prev_pressure_state = self.controller.state;
        self.controller = step_with_observation(
            &self.controller,
            &sample,
            &self.topology,
            &self.config.policy,
            obs,
        );
        self.last_sample = sample;

        if self.controller.state != prev_pressure_state {
            let reasons = self.controller.reasons(&self.config.policy);
            let signals = self.controller.signals(&self.config.policy);
            eprintln!(
                "floodgate: state {} -> {} (raw={}, kernel_level={}, swap_in={:.1} MiB/s, swap_out={:.1} MiB/s, reasons=[{}])",
                prev_pressure_state,
                self.controller.state,
                self.controller.signal_levels.raw_max(),
                sample.raw_pressure_level,
                self.controller.ewma.swapin_mib_per_s,
                self.controller.ewma.swapout_mib_per_s,
                reasons.join("; "),
            );
            self.emit_domain_event(
                ts_ms,
                GateEventPayload::PressureChanged {
                    from: prev_pressure_state,
                    to: self.controller.state,
                    raw_state: signals.raw_state,
                    reasons,
                    swapin_mib_per_s: signals.swapin_mib_per_s,
                    swapout_mib_per_s: signals.swapout_mib_per_s,
                    swap_headroom_gib: signals.swap_headroom_gib,
                },
            );
        }

        let mut events = self.prune_expired_overrides(ts_ms);

        let pre_demote_budget = compute_budget(
            &self.topology,
            &self.controller,
            &self.config.policy,
            &self.state.overrides,
            self.state.active_holders.len(),
            self.state.queue_head_wait_ms(ts_ms),
        );
        let (demoted_state, demoted, demote_events) = self.state.demote_expired_fast_lane(
            &pre_demote_budget,
            ts_ms,
            &self.config.policy.priority,
            &self.config.policy.health.opaque_worker_tools,
        );
        self.state = demoted_state;
        events.extend(demote_events);
        for item in demoted {
            self.emit_domain_event(
                ts_ms,
                GateEventPayload::FastLaneDemoted {
                    slot_id: item.holder.id,
                    pid: item.holder.pid,
                    priority_class: item.holder.priority_class,
                    command: item.holder.command,
                    key: item.key,
                    elapsed_ms: item.elapsed_ms,
                    demote_after_ms: item.demote_after_ms,
                    active_heavy_slots: self.state.active_holders.len(),
                    heavy_slot_limit: pre_demote_budget.heavy_slot_limit,
                    provenance: item.holder.provenance,
                },
            );
        }

        let prev_budget = self.budget.clone();
        let new_budget = compute_budget(
            &self.topology,
            &self.controller,
            &self.config.policy,
            &self.state.overrides,
            self.state.active_holders.len(),
            self.state.queue_head_wait_ms(ts_ms),
        );
        let (next_state, tick_events) = self.state.on_budget_update(
            Some(&prev_budget),
            &new_budget,
            ts_ms,
            &self.config.policy.priority,
            &self.config.policy.health.opaque_worker_tools,
        );
        events.extend(tick_events);
        self.state = next_state;
        self.budget = new_budget;
        let _ = self.jobserver.resize(self.budget.jobserver_token_target);
        resize_active_slot_fifos(&mut self.slot_fifos, &self.state, &self.budget);

        let telemetry = &self.telemetry;
        if let Ok(recovered) = self
            .jobserver
            .check_and_recover_leaks_with(ts_ms, || telemetry.count_active_build_processes())
        {
            if recovered > 0 {
                let js_status = self
                    .jobserver
                    .status(self.state.overrides.jobserver_tokens_value());
                self.emit_domain_event(
                    ts_ms,
                    GateEventPayload::JobserverLeaksRecovered {
                        recovered_tokens: recovered,
                        in_use: js_status.in_use,
                        target: js_status.target,
                    },
                );
            }
        }

        self.apply_post_transition(events, None, ts_ms);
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::{
        HysteresisDurations, MemoryPressure, PolicyConfig, ProcessTreeMetrics, ThermalState,
    };
    use crate::paths::GatePaths;
    use nix::fcntl::{OFlag, open};
    use nix::sys::stat::Mode;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::time::Duration;

    struct FakeClock {
        now_ms: AtomicU64,
    }

    impl FakeClock {
        fn new(initial_ms: u64) -> Arc<Self> {
            Arc::new(Self {
                now_ms: AtomicU64::new(initial_ms),
            })
        }

        fn advance(&self, delta_ms: u64) {
            self.now_ms.fetch_add(delta_ms, Ordering::SeqCst);
        }
    }

    impl MonotonicClock for FakeClock {
        fn now_ms(&self) -> u64 {
            self.now_ms.load(Ordering::SeqCst)
        }
    }

    struct CountingTelemetry {
        topology: HardwareTopology,
        clock: Arc<FakeClock>,
        active_builds: AtomicUsize,
        scan_calls: AtomicUsize,
    }

    impl CountingTelemetry {
        fn new(clock: Arc<FakeClock>) -> Arc<Self> {
            Arc::new(Self {
                topology: HardwareTopology {
                    perf_cores: 8,
                    efficiency_cores: 4,
                    total_memory_bytes: 32 * 1024 * 1024 * 1024,
                },
                clock,
                active_builds: AtomicUsize::new(0),
                scan_calls: AtomicUsize::new(0),
            })
        }

        fn scan_calls(&self) -> usize {
            self.scan_calls.load(Ordering::SeqCst)
        }
    }

    impl TelemetrySource for CountingTelemetry {
        fn topology(&self) -> HardwareTopology {
            self.topology
        }

        fn sample(&self) -> TelemetrySnapshot {
            TelemetrySnapshot {
                timestamp_ms: self.clock.now_ms(),
                memory_pressure: MemoryPressure::Normal,
                thermal_state: ThermalState::Nominal,
                raw_pressure_level: 1,
                memorystatus_level: Some(75),
                ..TelemetrySnapshot::default()
            }
        }

        fn count_active_build_processes(&self) -> usize {
            self.scan_calls.fetch_add(1, Ordering::SeqCst);
            self.active_builds.load(Ordering::SeqCst)
        }
    }

    struct CountingSampler {
        calls: AtomicUsize,
    }

    impl CountingSampler {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                calls: AtomicUsize::new(0),
            })
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }
    }

    impl ProcessTreeSampler for CountingSampler {
        fn sample_tree(&self, _root_pid: u32, now_ms: u64) -> Option<ProcessTreeMetrics> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Some(ProcessTreeMetrics {
                sample_ts_ms: now_ms,
                total_cpu_ns: 1_000_000,
                rss_bytes: 64 * 1024 * 1024,
                process_count: 1,
            })
        }
    }

    fn make_test_actor(
        dir: &std::path::Path,
        clock: Arc<FakeClock>,
        telemetry: Arc<CountingTelemetry>,
        sampler: Arc<CountingSampler>,
    ) -> DaemonActor {
        let mut policy = PolicyConfig::default();
        policy.sampling.warmup = Duration::ZERO;
        policy.hysteresis.escalate_after = HysteresisDurations::ZERO;
        policy.hysteresis.relax_after = HysteresisDurations::ZERO;
        policy.concurrency.min_slots = 2;
        policy.concurrency.max_slots = 2;
        policy.concurrency.launch_cooldown = Duration::ZERO;
        policy.concurrency.recovery_dwell = Duration::ZERO;
        policy.health.sample_interval = Duration::from_secs(5);

        let paths = GatePaths {
            socket_path: dir.join("daemon.sock"),
            status_file: dir.join("status.json"),
            jobserver_fifo: dir.join("jobserver.fifo"),
        };
        let topology = telemetry.topology();
        let last_sample = telemetry.sample();
        let controller = ControllerState::new(&last_sample, &topology, &policy);
        let state = GateState::new();
        let budget = compute_budget(&topology, &controller, &policy, &state.overrides, 0, None);
        let jobserver =
            FifoJobserver::create(paths.jobserver_fifo.clone(), budget.jobserver_token_target)
                .unwrap()
                .with_leak_grace(Duration::from_secs(3));

        DaemonActor::new(
            DaemonConfig {
                paths,
                policy,
                tick_interval: Duration::from_secs(1),
                leak_grace: Duration::from_secs(3),
            },
            telemetry,
            sampler,
            clock,
            None,
            topology,
            last_sample,
            IdleTelemetrySnapshot::default(),
            controller,
            state,
            budget,
            jobserver,
            1_000,
            std::process::id(),
        )
    }

    #[test]
    fn idle_ticks_never_scan_build_processes_when_all_jobserver_tokens_readable() {
        let tmp = tempfile::tempdir().unwrap();
        let clock = FakeClock::new(10_000);
        let telemetry = CountingTelemetry::new(clock.clone());
        let sampler = CountingSampler::new();
        let mut actor = make_test_actor(tmp.path(), clock.clone(), telemetry.clone(), sampler);

        // 5 consecutive idle ticks with all jobserver tokens readable -> ZERO process scans.
        for _ in 0..5 {
            clock.advance(1_000);
            actor.handle_telemetry_tick();
        }
        assert_eq!(
            telemetry.scan_calls(),
            0,
            "count_active_build_processes() must NOT be called when all jobserver tokens are readable"
        );

        // Drain 1 token directly from the FIFO so readable_tokens < pool_size.
        let fifo_path = actor.config.paths.jobserver_fifo.clone();
        let raw_fd = open(&fifo_path, OFlag::O_RDWR | OFlag::O_NONBLOCK, Mode::empty()).unwrap();
        let fd = unsafe { OwnedFd::from_raw_fd(raw_fd) };
        let mut byte = [0u8; 1];
        let n = unsafe { libc::read(fd.as_raw_fd(), byte.as_mut_ptr().cast(), 1) };
        assert_eq!(n, 1);

        // Tick starts leak grace observation -> process scan IS invoked.
        clock.advance(1_000);
        actor.handle_telemetry_tick();
        assert_eq!(telemetry.scan_calls(), 1);
        assert_eq!(
            actor.jobserver.readable_tokens(),
            actor.jobserver.pool_size() - 1
        );

        // Still before 3s leak_grace -> scan runs, token not yet replenished.
        clock.advance(2_000);
        actor.handle_telemetry_tick();
        assert_eq!(telemetry.scan_calls(), 2);
        assert_eq!(
            actor.jobserver.readable_tokens(),
            actor.jobserver.pool_size() - 1
        );

        // At +3_000ms since first observation -> leak recovered on injected monotonic clock!
        clock.advance(1_000);
        actor.handle_telemetry_tick();
        assert_eq!(telemetry.scan_calls(), 3);
        assert_eq!(
            actor.jobserver.readable_tokens(),
            actor.jobserver.pool_size()
        );

        // Subsequent idle ticks skip process scans again!
        for _ in 0..3 {
            clock.advance(1_000);
            actor.handle_telemetry_tick();
        }
        assert_eq!(telemetry.scan_calls(), 3);
        drop(fd);
    }

    #[test]
    fn injected_monotonic_clock_drives_override_ttl_and_health_sampling() {
        let tmp = tempfile::tempdir().unwrap();
        let clock = FakeClock::new(50_000);
        let telemetry = CountingTelemetry::new(clock.clone());
        let sampler = CountingSampler::new();
        let mut actor = make_test_actor(tmp.path(), clock.clone(), telemetry, sampler.clone());

        // Apply a 10s override cap and acquire a slot.
        let (override_tx, mut override_rx) = oneshot::channel();
        actor.handle_command(DaemonCommand::SetOverride {
            patch: OverridePatch {
                heavy_slots: Some(1),
                ttl_ms: Some(10_000),
                actor: "test".to_string(),
                reason: "ttl check".to_string(),
                ..OverridePatch::default()
            },
            reply: override_tx,
        });
        assert!(matches!(
            override_rx.try_recv().unwrap(),
            ServerMessage::OverridesUpdated {
                heavy_slot_limit: 1,
                ..
            }
        ));

        let (queued_tx, _queued_rx) = mpsc::channel(8);
        let (decision_tx, mut decision_rx) = oneshot::channel();
        actor.handle_command(DaemonCommand::Acquire {
            client_id: 1,
            pid: 4242,
            command: "cargo test".to_string(),
            priority_class: PriorityClass::Normal,
            task_epoch_ms: None,
            ancestor_pids: Vec::new(),
            provenance: JobProvenance::default(),
            fast_lane_hint: false,
            outbox: ClientOutbox {
                queued_tx,
                decision_tx: Some(decision_tx),
            },
        });
        assert!(matches!(
            decision_rx.try_recv().unwrap(),
            ServerMessage::Granted { slot_id: 1, .. }
        ));

        // Tick at t=51_000 -> first health sample runs.
        clock.advance(1_000);
        actor.handle_telemetry_tick();
        assert_eq!(sampler.calls(), 1);
        assert_eq!(actor.budget.heavy_slot_limit, 1);

        // Tick at t=54_000 (+3s < 5s health_sample_interval) -> health sampler skipped.
        clock.advance(3_000);
        actor.handle_telemetry_tick();
        assert_eq!(sampler.calls(), 1);

        // Tick at t=56_000 (+5s since last health sample) -> health sampler runs again.
        clock.advance(2_000);
        actor.handle_telemetry_tick();
        assert_eq!(sampler.calls(), 2);

        // Advance past 10s override TTL (t=60_000) -> override expires automatically.
        clock.advance(4_000);
        actor.handle_telemetry_tick();
        assert!(actor.state.overrides.is_empty());
        assert_eq!(actor.budget.heavy_slot_limit, 2);
    }

    #[test]
    fn expired_override_grants_waiter_even_when_subscribe_rejected_at_capacity() {
        let tmp = tempfile::tempdir().unwrap();
        let clock = FakeClock::new(10_000);
        let telemetry = CountingTelemetry::new(clock.clone());
        let sampler = CountingSampler::new();
        let mut actor = make_test_actor(tmp.path(), clock.clone(), telemetry, sampler);
        actor.config.policy.events.max_subscribers = 1;

        // Fill the 1 allowed subscriber slot.
        let (sub1_tx, mut sub1_rx) = oneshot::channel();
        actor.handle_command(DaemonCommand::Subscribe {
            client_id: 100,
            where_expr: "true".to_string(),
            since_seq: None,
            reply: sub1_tx,
        });
        assert!(sub1_rx.try_recv().unwrap().is_ok());

        // Hold admissions with a 5s heavy_slots=0 override and enqueue a waiter.
        let (ov_tx, mut ov_rx) = oneshot::channel();
        actor.handle_command(DaemonCommand::SetOverride {
            patch: OverridePatch {
                heavy_slots: Some(0),
                ttl_ms: Some(5_000),
                actor: "test".to_string(),
                reason: "temporary hold".to_string(),
                ..OverridePatch::default()
            },
            reply: ov_tx,
        });
        assert!(matches!(
            ov_rx.try_recv().unwrap(),
            ServerMessage::OverridesUpdated {
                heavy_slot_limit: 0,
                ..
            }
        ));

        let (queued_tx, mut queued_rx) = mpsc::channel(8);
        let (decision_tx, mut decision_rx) = oneshot::channel();
        actor.handle_command(DaemonCommand::Acquire {
            client_id: 42,
            pid: 4242,
            command: "cargo build".to_string(),
            priority_class: PriorityClass::Normal,
            task_epoch_ms: None,
            ancestor_pids: Vec::new(),
            provenance: JobProvenance::default(),
            fast_lane_hint: false,
            outbox: ClientOutbox {
                queued_tx,
                decision_tx: Some(decision_tx),
            },
        });
        assert!(matches!(
            queued_rx.try_recv().unwrap(),
            ServerMessage::Queued { .. }
        ));
        assert!(decision_rx.try_recv().is_err());

        // Advance past the 5s TTL and send a second Subscribe that will be rejected at capacity.
        clock.advance(6_000);
        let (sub2_tx, mut sub2_rx) = oneshot::channel();
        actor.handle_command(DaemonCommand::Subscribe {
            client_id: 101,
            where_expr: "true".to_string(),
            since_seq: None,
            reply: sub2_tx,
        });

        // Second subscribe was rejected, YET the waiting client #42 still received Granted + FIFO!
        assert!(sub2_rx.try_recv().unwrap().is_err());
        let grant_msg = decision_rx.try_recv().expect(
            "admitted waiter must receive ServerMessage::Granted even on rejected Subscribe",
        );
        assert!(matches!(
            grant_msg,
            ServerMessage::Granted {
                slot_id: 42,
                jobserver_fifo: Some(_),
                ..
            }
        ));
        assert_eq!(actor.state.active_holders.len(), 1);
        assert!(actor.slot_fifos.contains_key(&42));
    }

    #[test]
    fn subscribe_replay_includes_both_override_expired_and_slot_granted_together() {
        let tmp = tempfile::tempdir().unwrap();
        let clock = FakeClock::new(10_000);
        let telemetry = CountingTelemetry::new(clock.clone());
        let sampler = CountingSampler::new();
        let mut actor = make_test_actor(tmp.path(), clock.clone(), telemetry, sampler);

        let (ov_tx, _ov_rx) = oneshot::channel();
        actor.handle_command(DaemonCommand::SetOverride {
            patch: OverridePatch {
                heavy_slots: Some(0),
                ttl_ms: Some(5_000),
                actor: "test".to_string(),
                reason: "hold".to_string(),
                ..OverridePatch::default()
            },
            reply: ov_tx,
        });

        let (queued_tx, _queued_rx) = mpsc::channel(8);
        let (decision_tx, mut decision_rx) = oneshot::channel();
        actor.handle_command(DaemonCommand::Acquire {
            client_id: 7,
            pid: 7007,
            command: "cargo check".to_string(),
            priority_class: PriorityClass::Normal,
            task_epoch_ms: None,
            ancestor_pids: Vec::new(),
            provenance: JobProvenance::default(),
            fast_lane_hint: false,
            outbox: ClientOutbox {
                queued_tx,
                decision_tx: Some(decision_tx),
            },
        });

        // Expire override on the exact Subscribe call requesting replay from seq 0.
        clock.advance(6_000);
        let (sub_tx, mut sub_rx) = oneshot::channel();
        actor.handle_command(DaemonCommand::Subscribe {
            client_id: 200,
            where_expr: "true".to_string(),
            since_seq: Some(0),
            reply: sub_tx,
        });

        let reg = sub_rx
            .try_recv()
            .unwrap()
            .expect("subscribe should succeed");
        let kinds: Vec<&str> = reg
            .replay
            .expect("replay slice present")
            .events
            .iter()
            .map(GateDomainEvent::kind)
            .collect();
        assert!(
            kinds.contains(&"supervisor.changed") && kinds.contains(&"slot.granted"),
            "replay must include both override_expired and slot.granted together, got {kinds:?}"
        );
        assert!(matches!(
            decision_rx.try_recv().unwrap(),
            ServerMessage::Granted { slot_id: 7, .. }
        ));
    }

    #[test]
    fn backward_or_fixed_telemetry_timestamps_never_freeze_controller_or_underflow_elapsed() {
        use crate::core::PressureState;
        use crate::format::{DaemonStatusRead, format_status};
        use crate::protocol::StatusSnapshot;
        use std::sync::Mutex;

        struct StaleTimestampTelemetry {
            topology: HardwareTopology,
            stamps: Mutex<std::collections::VecDeque<u64>>,
            thermal: Mutex<ThermalState>,
        }

        impl TelemetrySource for StaleTimestampTelemetry {
            fn topology(&self) -> HardwareTopology {
                self.topology
            }

            fn sample(&self) -> TelemetrySnapshot {
                let ts = self.stamps.lock().unwrap().pop_front().unwrap_or(1_000);
                TelemetrySnapshot {
                    timestamp_ms: ts,
                    memory_pressure: MemoryPressure::Normal,
                    thermal_state: *self.thermal.lock().unwrap(),
                    raw_pressure_level: 1,
                    memorystatus_level: Some(75),
                    ..TelemetrySnapshot::default()
                }
            }

            fn count_active_build_processes(&self) -> usize {
                0
            }
        }

        let tmp = tempfile::tempdir().unwrap();
        let clock = FakeClock::new(10_000);
        let telemetry = Arc::new(StaleTimestampTelemetry {
            topology: HardwareTopology {
                perf_cores: 8,
                efficiency_cores: 4,
                total_memory_bytes: 32 * 1024 * 1024 * 1024,
            },
            // Initial sample at 10_000, followed by backward and fixed stale timestamps.
            stamps: Mutex::new(std::collections::VecDeque::from([
                10_000, 9_000, 5_000, 1_000, 1_000, 1_000, 1_000, 1_000, 1_000, 1_000, 1_000,
            ])),
            thermal: Mutex::new(ThermalState::Nominal),
        });
        let sampler = CountingSampler::new();

        let mut policy = PolicyConfig::default();
        policy.sampling.warmup = Duration::from_secs(3);
        policy.hysteresis.escalate_after.pressured = Duration::from_secs(2);

        let paths = GatePaths {
            socket_path: tmp.path().join("daemon.sock"),
            status_file: tmp.path().join("status.json"),
            jobserver_fifo: tmp.path().join("jobserver.fifo"),
        };
        let topology = telemetry.topology();
        let last_sample = telemetry.sample();
        let controller = ControllerState::new(&last_sample, &topology, &policy);
        let state = GateState::new();
        let budget = compute_budget(&topology, &controller, &policy, &state.overrides, 0, None);
        let jobserver =
            FifoJobserver::create(paths.jobserver_fifo.clone(), budget.jobserver_token_target)
                .unwrap();

        let mut actor = DaemonActor::new(
            DaemonConfig {
                paths: paths.clone(),
                policy,
                tick_interval: Duration::from_secs(1),
                leak_grace: Duration::from_secs(3),
            },
            telemetry.clone(),
            sampler,
            clock.clone(),
            None,
            topology,
            last_sample,
            IdleTelemetrySnapshot::default(),
            controller,
            state,
            budget,
            jobserver,
            1_000,
            std::process::id(),
        );

        // Acquire a holder at t=13_000 once warmup finishes.
        for _ in 0..3 {
            clock.advance(1_000);
            actor.handle_telemetry_tick();
        }
        assert!(
            actor.controller.is_warmed_up(&actor.config.policy),
            "controller warmup must advance on monotonic clock despite backward sample timestamps"
        );

        let (queued_tx, _queued_rx) = mpsc::channel(8);
        let (decision_tx, mut decision_rx) = oneshot::channel();
        actor.handle_command(DaemonCommand::Acquire {
            client_id: 1,
            pid: 4242,
            command: "cargo test".to_string(),
            priority_class: PriorityClass::Normal,
            task_epoch_ms: None,
            ancestor_pids: Vec::new(),
            provenance: JobProvenance::default(),
            fast_lane_hint: false,
            outbox: ClientOutbox {
                queued_tx,
                decision_tx: Some(decision_tx),
            },
        });
        assert!(matches!(
            decision_rx.try_recv().unwrap(),
            ServerMessage::Granted { slot_id: 1, .. }
        ));

        // Trigger Serious thermal and advance 5 more seconds with stale 1_000ms sample timestamps.
        *telemetry.thermal.lock().unwrap() = ThermalState::Serious;
        for _ in 0..5 {
            clock.advance(1_000);
            actor.handle_telemetry_tick();
        }
        assert_eq!(actor.controller.state, PressureState::Pressured);
        assert_eq!(actor.last_sample.timestamp_ms, 18_000);

        // Published status snapshot has normalized monotonic timestamp so holder elapsed is 5s (not 0s).
        let snap: StatusSnapshot =
            serde_json::from_str(&std::fs::read_to_string(&paths.status_file).unwrap()).unwrap();
        assert_eq!(snap.telemetry.timestamp_ms, 18_000);
        let rendered = format_status(&DaemonStatusRead::Online(Box::new(snap)), false).unwrap();
        assert!(
            rendered.contains("pid 4242 (5s)"),
            "expected holder elapsed 5s in formatted status, got:\n{rendered}"
        );
    }

    #[test]
    fn stale_background_idle_refresh_cannot_overwrite_newer_on_demand_sample() {
        use crate::core::{HumanIdleReading, PowerSource};

        let tmp = tempfile::tempdir().unwrap();
        let clock = FakeClock::new(10_000);
        let telemetry = CountingTelemetry::new(clock.clone());
        let sampler = CountingSampler::new();
        let mut actor = make_test_actor(tmp.path(), clock, telemetry, sampler);

        // Capture generation before an on-demand TryAcquireIdle arrives.
        let started_gen = actor.idle_sample_generation();
        let fresh_busy = IdleTelemetrySnapshot {
            human_idle: HumanIdleReading::Idle { duration_ms: 0 },
            power_source: PowerSource::Ac,
        };
        let (reply_tx, mut reply_rx) = oneshot::channel();
        actor.handle_command(DaemonCommand::TryAcquireIdle {
            client_id: 50,
            pid: 5050,
            command: "idle-maint".to_string(),
            idle_req: IdleAdmissionRequest {
                min_human_idle_ms: 600_000,
                require_ac: true,
                headless_is_idle: true,
            },
            idle_sample: fresh_busy,
            provenance: JobProvenance::default(),
            reply: reply_tx,
        });
        assert!(matches!(
            reply_rx.try_recv().unwrap(),
            ServerMessage::Denied { .. }
        ));
        assert_eq!(actor.last_idle_sample, fresh_busy);

        // Stale background refresh started at `started_gen` finishes with an older idle reading -> ignored!
        let stale_idle = IdleTelemetrySnapshot {
            human_idle: HumanIdleReading::Idle {
                duration_ms: 900_000,
            },
            power_source: PowerSource::Ac,
        };
        actor.update_idle_sample(stale_idle, started_gen);
        assert_eq!(actor.last_idle_sample, fresh_busy);

        // Fresh background refresh matching current generation updates normally.
        let current_gen = actor.idle_sample_generation();
        actor.update_idle_sample(stale_idle, current_gen);
        assert_eq!(actor.last_idle_sample, stale_idle);
    }

    #[test]
    fn tick_wakes_cooldown_blocked_waiter_even_when_telemetry_is_unchanged() {
        use crate::core::QueueBlockReason;

        let tmp = tempfile::tempdir().unwrap();
        let clock = FakeClock::new(10_000);
        let telemetry = CountingTelemetry::new(clock.clone());
        let sampler = CountingSampler::new();
        let mut actor = make_test_actor(tmp.path(), clock.clone(), telemetry, sampler);
        actor.config.policy.concurrency.launch_cooldown = Duration::from_secs(5);

        let (q1_tx, _q1_rx) = mpsc::channel(8);
        let (d1_tx, mut d1_rx) = oneshot::channel();
        actor.handle_command(DaemonCommand::Acquire {
            client_id: 1,
            pid: 4101,
            command: "cargo build #1".to_string(),
            priority_class: PriorityClass::Normal,
            task_epoch_ms: None,
            ancestor_pids: Vec::new(),
            provenance: JobProvenance::default(),
            fast_lane_hint: false,
            outbox: ClientOutbox {
                queued_tx: q1_tx,
                decision_tx: Some(d1_tx),
            },
        });
        assert!(matches!(
            d1_rx.try_recv().unwrap(),
            ServerMessage::Granted { slot_id: 1, .. }
        ));

        let (q2_tx, mut q2_rx) = mpsc::channel(8);
        let (d2_tx, mut d2_rx) = oneshot::channel();
        actor.handle_command(DaemonCommand::Acquire {
            client_id: 2,
            pid: 4102,
            command: "cargo build #2".to_string(),
            priority_class: PriorityClass::Normal,
            task_epoch_ms: None,
            ancestor_pids: Vec::new(),
            provenance: JobProvenance::default(),
            fast_lane_hint: false,
            outbox: ClientOutbox {
                queued_tx: q2_tx,
                decision_tx: Some(d2_tx),
            },
        });
        assert!(matches!(
            q2_rx.try_recv().unwrap(),
            ServerMessage::Queued {
                blocked_by: Some(QueueBlockReason::LaunchCooldown),
                ..
            }
        ));
        assert!(d2_rx.try_recv().is_err());

        // Advance 4s: still blocked by 5s cooldown.
        for _ in 0..4 {
            clock.advance(1_000);
            actor.handle_telemetry_tick();
            assert!(d2_rx.try_recv().is_err());
        }

        // Advance 1 more second (total 5s): tick wakes and grants client #2 with unchanged telemetry!
        clock.advance(1_000);
        actor.handle_telemetry_tick();
        assert!(matches!(
            d2_rx.try_recv().unwrap(),
            ServerMessage::Granted { slot_id: 2, .. }
        ));
        assert_eq!(actor.state.active_holders.len(), 2);
    }

    #[test]
    fn cfs_throttle_ratio_flows_through_daemon_tick_to_contract_target_limit() {
        struct ThrottledTelemetry {
            clock: Arc<FakeClock>,
            throttle_ratio: std::sync::Mutex<Option<f64>>,
        }

        impl TelemetrySource for ThrottledTelemetry {
            fn topology(&self) -> HardwareTopology {
                HardwareTopology {
                    perf_cores: 8,
                    efficiency_cores: 0,
                    total_memory_bytes: 32 * 1024 * 1024 * 1024,
                }
            }

            fn sample(&self) -> TelemetrySnapshot {
                TelemetrySnapshot {
                    timestamp_ms: self.clock.now_ms(),
                    memory_pressure: MemoryPressure::Normal,
                    thermal_state: ThermalState::Nominal,
                    cpu_utilization: Some(0.20),
                    available_memory_pct_override: Some(75.0),
                    cgroup_cpu_throttle_ratio: *self.throttle_ratio.lock().unwrap(),
                    ..TelemetrySnapshot::default()
                }
            }

            fn count_active_build_processes(&self) -> usize {
                0
            }
        }

        let tmp = tempfile::tempdir().unwrap();
        let clock = FakeClock::new(10_000);
        let telemetry = Arc::new(ThrottledTelemetry {
            clock: clock.clone(),
            throttle_ratio: std::sync::Mutex::new(Some(0.8)),
        });
        let sampler = CountingSampler::new();

        let mut policy = PolicyConfig::default();
        policy.sampling.warmup = Duration::ZERO;
        policy.concurrency.min_slots = 1;
        policy.concurrency.max_slots = 3;
        policy.concurrency.shrink_dwell = Duration::from_secs(3);
        policy.concurrency.launch_cooldown = Duration::ZERO;

        let paths = GatePaths {
            socket_path: tmp.path().join("daemon.sock"),
            status_file: tmp.path().join("status.json"),
            jobserver_fifo: tmp.path().join("jobserver.fifo"),
        };
        let topology = telemetry.topology();
        let last_sample = telemetry.sample();
        let mut controller = ControllerState::new(&last_sample, &topology, &policy);
        controller.concurrency.target_limit = 2;
        let state = GateState::new();
        let budget = compute_budget(&topology, &controller, &policy, &state.overrides, 0, None);
        let jobserver =
            FifoJobserver::create(paths.jobserver_fifo.clone(), budget.jobserver_token_target)
                .unwrap();

        let mut actor = DaemonActor::new(
            DaemonConfig {
                paths,
                policy,
                tick_interval: Duration::from_secs(1),
                leak_grace: Duration::from_secs(3),
            },
            telemetry,
            sampler,
            clock.clone(),
            None,
            topology,
            last_sample,
            IdleTelemetrySnapshot::default(),
            controller,
            state,
            budget,
            jobserver,
            1_000,
            std::process::id(),
        );

        // Acquire 2 active holders so the pool is busy (not idle).
        for id in 1..=2u64 {
            let (q_tx, _q_rx) = mpsc::channel(8);
            let (d_tx, mut d_rx) = oneshot::channel();
            actor.handle_command(DaemonCommand::Acquire {
                client_id: id,
                pid: 5000 + id as u32,
                command: format!("cargo build #{id}"),
                priority_class: PriorityClass::Normal,
                task_epoch_ms: None,
                ancestor_pids: Vec::new(),
                provenance: JobProvenance::default(),
                fast_lane_hint: false,
                outbox: ClientOutbox {
                    queued_tx: q_tx,
                    decision_tx: Some(d_tx),
                },
            });
            assert!(matches!(
                d_rx.try_recv().unwrap(),
                ServerMessage::Granted { .. }
            ));
        }
        assert_eq!(actor.controller.concurrency.target_limit, 2);

        // 4 ticks at 1s intervals -> dwell starts at t=11s and completes at t=14s (3s shrink_dwell).
        for _ in 0..4 {
            clock.advance(1_000);
            actor.handle_telemetry_tick();
        }
        assert_eq!(actor.controller.concurrency.target_limit, 1);
    }
}
