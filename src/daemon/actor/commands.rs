use super::{
    DaemonActor, DaemonCommand, SubscribeRegistration, dispatch_events, resize_active_slot_fifos,
};
use crate::core::{
    GateEvent, GateEventPayload, OverridePatch, PriorityClass, QueuedRequest, compute_budget,
    validate_override_safety,
};
use crate::protocol::{ServerMessage, SubscriberSummary};
use std::collections::HashMap;

impl DaemonActor {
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
}
