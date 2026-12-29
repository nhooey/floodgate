use crate::core::{
    CompiledEventQuery, ControllerState, EventEpisodeTracker, EventRingBuffer, GateDomainEvent,
    GateEvent, GateEventPayload, GateState, IdleAdmissionRequest, JobProvenance, OverridePatch,
    PolicyConfig, PriorityClass, QosTier, QueuedRequest, ReplaySlice, ResourceBudget, SlotRole,
    SubscriberCooldown, TelemetrySnapshot, compute_budget, step, validate_override_safety,
};
use crate::idle::{IdleTelemetry, IdleTelemetrySnapshot, NativeIdleTelemetry};
use crate::jobserver::FifoJobserver;
use crate::paths::{GatePaths, ensure_runtime_dir};
use crate::process_tree::{
    NativeProcessTreeController, NativeProcessTreeSampler, ProcessTreeController,
    ProcessTreeSampler,
};
use crate::protocol::{
    ClientRequest, HeavySlotsStatus, IdleStatus, PressureStatus, STATUS_SCHEMA_VERSION,
    ServerMessage, StatusSnapshot, SubscriberSummary,
};
use crate::telemetry::{TelemetrySource, now_ms};
use futures_util::{SinkExt, StreamExt};
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io;
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant as StdInstant};
use tokio::net::{UnixListener, UnixStream};
use tokio::signal::unix::{SignalKind, signal as unix_signal};
use tokio::sync::{Notify, broadcast, mpsc, oneshot};
use tokio::task::JoinSet;
use tokio::time::{Instant as TokioInstant, MissedTickBehavior};
use tokio_util::codec::{Framed, LinesCodec, LinesCodecError};
use tokio_util::sync::CancellationToken;

/// Maximum permitted wire request line length in bytes (`64 KiB`).
pub const MAX_FRAME_LEN: usize = 65_536;

const CMD_CHANNEL_CAPACITY: usize = 256;
const CLIENT_OUTBOX_CAPACITY: usize = 64;
const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_millis(100);

#[derive(Debug)]
struct ClientOutbox {
    queued_tx: mpsc::Sender<ServerMessage>,
    decision_tx: Option<oneshot::Sender<ServerMessage>>,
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
struct SubscribeRegistration {
    subscriber_id: u64,
    latest_seq: u64,
    replay: Option<ReplaySlice>,
    rx: broadcast::Receiver<GateDomainEvent>,
}

#[derive(Debug)]
enum DaemonCommand {
    Acquire {
        client_id: u64,
        pid: u32,
        command: String,
        priority_class: PriorityClass,
        task_epoch_ms: Option<u64>,
        allow_backfill: bool,
        ancestor_pids: Vec<u32>,
        provenance: JobProvenance,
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
        provenance: JobProvenance,
        reply: oneshot::Sender<ServerMessage>,
    },
    Release {
        client_id: u64,
        exit_code: Option<i32>,
    },
    SetCap {
        heavy_slots: Option<usize>,
        jobserver_tokens: Option<usize>,
        reset: bool,
        reply: oneshot::Sender<ServerMessage>,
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
        priority_class: Option<PriorityClass>,
        allow_backfill: Option<bool>,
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

type StatusSignal = Arc<(Mutex<u64>, Condvar)>;

/// Options for running the async daemon directly inside a Tokio runtime (used by foreground
/// runners, background handles, and `#[tokio::test(start_paused = true)]` tests).
pub struct AsyncDaemonOptions {
    pub shutdown: CancellationToken,
    pub pressure_notify: Arc<Notify>,
    pub ready: Option<oneshot::Sender<io::Result<()>>>,
    pub install_signals: bool,
    status_signal: Option<StatusSignal>,
}

impl AsyncDaemonOptions {
    pub fn for_test(
        shutdown: CancellationToken,
        pressure_notify: Arc<Notify>,
        ready: oneshot::Sender<io::Result<()>>,
    ) -> Self {
        Self {
            shutdown,
            pressure_notify,
            ready: Some(ready),
            install_signals: false,
            status_signal: None,
        }
    }
}

/// Handle returned when running the daemon in background (used by integration tests).
pub struct DaemonHandle {
    shutdown: CancellationToken,
    status_signal: StatusSignal,
    join: Option<thread::JoinHandle<io::Result<()>>>,
}

impl DaemonHandle {
    /// Current monotonic counter of `status.json` snapshots written by the daemon.
    pub fn status_seq(&self) -> u64 {
        let (lock, _) = &*self.status_signal;
        *lock.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Wait until the daemon writes a `status.json` snapshot newer than `seen_seq`
    /// or `timeout` elapses. Returns `Some(new_seq)` on update, `None` on timeout.
    pub fn wait_for_status_update(&self, seen_seq: u64, timeout: Duration) -> Option<u64> {
        let (lock, cvar) = &*self.status_signal;
        let guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        let (guard, _) = cvar
            .wait_timeout_while(guard, timeout, |seq| *seq == seen_seq)
            .unwrap_or_else(|e| e.into_inner());
        (*guard != seen_seq).then_some(*guard)
    }

    pub fn stop(mut self) -> io::Result<()> {
        self.shutdown.cancel();
        if let Some(handle) = self.join.take() {
            handle
                .join()
                .map_err(|_| io::Error::other("daemon thread panicked"))??;
        }
        Ok(())
    }
}

impl Drop for DaemonHandle {
    fn drop(&mut self) {
        self.shutdown.cancel();
        if let Some(handle) = self.join.take() {
            let _ = handle.join();
        }
    }
}

pub struct DaemonConfig {
    pub paths: GatePaths,
    pub policy: PolicyConfig,
    pub tick_interval: Duration,
    pub leak_grace: Duration,
}

/// Start the daemon on a dedicated single-threaded Tokio runtime thread and return a handle
/// once the socket is bound.
pub fn spawn_daemon(
    config: DaemonConfig,
    telemetry: Arc<dyn TelemetrySource>,
) -> io::Result<DaemonHandle> {
    spawn_daemon_with_idle_telemetry(config, telemetry, Arc::new(NativeIdleTelemetry::new()))
}

/// Start the daemon on a background thread with an explicit `IdleTelemetry` source (used by tests).
pub fn spawn_daemon_with_idle_telemetry(
    config: DaemonConfig,
    telemetry: Arc<dyn TelemetrySource>,
    idle_telemetry: Arc<dyn IdleTelemetry>,
) -> io::Result<DaemonHandle> {
    spawn_daemon_with_controllers(
        config,
        telemetry,
        idle_telemetry,
        Arc::new(NativeProcessTreeController),
    )
}

/// Start the daemon on a background thread with explicit telemetry and process-tree controllers.
pub fn spawn_daemon_with_controllers(
    config: DaemonConfig,
    telemetry: Arc<dyn TelemetrySource>,
    idle_telemetry: Arc<dyn IdleTelemetry>,
    process_tree: Arc<dyn ProcessTreeController>,
) -> io::Result<DaemonHandle> {
    spawn_daemon_with_samplers(
        config,
        telemetry,
        idle_telemetry,
        process_tree,
        Arc::new(NativeProcessTreeSampler),
    )
}

/// Start the daemon on a background thread with explicit telemetry, QoS controller, and
/// process-tree health sampler (used by deterministic integration tests).
pub fn spawn_daemon_with_samplers(
    config: DaemonConfig,
    telemetry: Arc<dyn TelemetrySource>,
    idle_telemetry: Arc<dyn IdleTelemetry>,
    process_tree: Arc<dyn ProcessTreeController>,
    process_tree_sampler: Arc<dyn ProcessTreeSampler>,
) -> io::Result<DaemonHandle> {
    let shutdown = CancellationToken::new();
    let pressure_notify = Arc::new(Notify::new());
    let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel::<io::Result<()>>(1);
    let status_signal: StatusSignal = Arc::new((Mutex::new(0), Condvar::new()));

    let thread_shutdown = shutdown.clone();
    let thread_status_signal = status_signal.clone();

    let join = thread::Builder::new()
        .name("floodgate-daemon".to_string())
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_io()
                .enable_time()
                .build()?;
            rt.block_on(async move {
                let (async_ready_tx, async_ready_rx) = oneshot::channel();
                let bridge = tokio::spawn(async move {
                    if let Ok(res) = async_ready_rx.await {
                        let _ = ready_tx.send(res);
                    }
                });
                let result = run_daemon_async(
                    config,
                    telemetry,
                    idle_telemetry,
                    process_tree,
                    process_tree_sampler,
                    AsyncDaemonOptions {
                        shutdown: thread_shutdown,
                        pressure_notify,
                        ready: Some(async_ready_tx),
                        install_signals: false,
                        status_signal: Some(thread_status_signal),
                    },
                )
                .await;
                let _ = bridge.await;
                result
            })
        })?;

    ready_rx
        .recv()
        .map_err(|_| io::Error::other("daemon failed before startup"))??;

    Ok(DaemonHandle {
        shutdown,
        status_signal,
        join: Some(join),
    })
}

/// Run the daemon in the foreground until `SIGINT`/`SIGTERM` is received.
pub fn run_daemon_foreground(
    config: DaemonConfig,
    telemetry: Arc<dyn TelemetrySource>,
) -> io::Result<()> {
    run_daemon_foreground_with_factory(config, |_| telemetry)
}

/// Run the daemon in the foreground on a single-threaded Tokio runtime, creating the `Notify`
/// handle before constructing telemetry so macOS GCD memory-pressure callbacks wake the daemon
/// immediately without waiting for the periodic ticker.
pub fn run_daemon_foreground_with_factory<F>(
    config: DaemonConfig,
    make_telemetry: F,
) -> io::Result<()>
where
    F: FnOnce(Box<dyn Fn() + Send + Sync>) -> Arc<dyn TelemetrySource>,
{
    let shutdown = CancellationToken::new();
    let pressure_notify = Arc::new(Notify::new());
    let gcd_notify = pressure_notify.clone();
    let telemetry = make_telemetry(Box::new(move || {
        gcd_notify.notify_one();
    }));
    let idle_telemetry: Arc<dyn IdleTelemetry> = Arc::new(NativeIdleTelemetry::new());
    let process_tree: Arc<dyn ProcessTreeController> = Arc::new(NativeProcessTreeController);
    let process_tree_sampler: Arc<dyn ProcessTreeSampler> = Arc::new(NativeProcessTreeSampler);

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .enable_time()
        .build()?;
    rt.block_on(run_daemon_async(
        config,
        telemetry,
        idle_telemetry,
        process_tree,
        process_tree_sampler,
        AsyncDaemonOptions {
            shutdown,
            pressure_notify,
            ready: None,
            install_signals: true,
            status_signal: None,
        },
    ))
}

fn publish_status(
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

struct DaemonActor {
    config: DaemonConfig,
    telemetry: Arc<dyn TelemetrySource>,
    idle_telemetry: Arc<dyn IdleTelemetry>,
    process_tree: Arc<dyn ProcessTreeController>,
    process_tree_sampler: Arc<dyn ProcessTreeSampler>,
    status_signal: Option<StatusSignal>,
    topology: crate::core::HardwareTopology,
    last_sample: TelemetrySnapshot,
    last_clock_ms: u64,
    last_sample_at: TokioInstant,
    last_idle_sample: IdleTelemetrySnapshot,
    controller: ControllerState,
    state: GateState,
    budget: ResourceBudget,
    jobserver: FifoJobserver,
    started_at_ms: u64,
    daemon_pid: u32,
    clients: HashMap<u64, ClientOutbox>,
    slot_fifos: HashMap<u64, FifoJobserver>,
    health_sample_interval: Duration,
    last_health_sample_at: Option<TokioInstant>,
    event_ring: EventRingBuffer,
    event_tx: broadcast::Sender<GateDomainEvent>,
    episode_tracker: EventEpisodeTracker,
    subscribers: BTreeMap<u64, SubscriberSummary>,
}

impl DaemonActor {
    fn current_timestamp_ms(&self) -> u64 {
        self.last_clock_ms
            .saturating_add(self.last_sample_at.elapsed().as_millis() as u64)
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
        let (next_state, events) = updated_state.on_budget_update_with_policy(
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

    fn publish(&self) {
        let snapshot = build_status_snapshot(
            self.daemon_pid,
            self.started_at_ms,
            &self.config.paths,
            &self.state,
            &self.controller,
            &self.config.policy,
            &self.budget,
            &self.jobserver,
            self.last_sample,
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

    fn apply_post_transition(
        &mut self,
        pending_events: Vec<GateEvent>,
        direct_reply: Option<(oneshot::Sender<ServerMessage>, ServerMessage)>,
        ts_ms: u64,
    ) {
        let mut granted_fifos: HashMap<u64, String> = HashMap::new();
        for event in &pending_events {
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
                    if let Some(holder) = self.state.active_holders.iter().find(|h| h.id == *id) {
                        if *role == SlotRole::Backfill && *qos == QosTier::Background {
                            let _ = self.process_tree.apply_background_qos(holder.pid);
                        }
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
                GateEvent::Promote {
                    id,
                    pid,
                    child_pid,
                    qos,
                    fifo_tokens,
                } => {
                    if let Some(fifo) = self.slot_fifos.get_mut(id) {
                        let _ = fifo.resize(*fifo_tokens);
                    }
                    if *qos != QosTier::Background {
                        let _ = self.process_tree.clear_background_qos(*pid);
                        if let Some(cpid) = child_pid {
                            let _ = self.process_tree.clear_background_qos(*cpid);
                        }
                    }
                }
                GateEvent::SetBackgroundQos {
                    pid,
                    child_pid,
                    background,
                    ..
                } => {
                    if *background {
                        let _ = self.process_tree.apply_background_qos(*pid);
                        if let Some(cpid) = child_pid {
                            let _ = self.process_tree.apply_background_qos(*cpid);
                        }
                    } else {
                        let _ = self.process_tree.clear_background_qos(*pid);
                        if let Some(cpid) = child_pid {
                            let _ = self.process_tree.clear_background_qos(*cpid);
                        }
                    }
                }
                GateEvent::NotifyQueued { .. } | GateEvent::CancelQueued { .. } => {}
            }
        }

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

    fn handle_command(&mut self, cmd: DaemonCommand) {
        let ts_ms = self.current_timestamp_ms();
        let mut pending_events = self.prune_expired_overrides(ts_ms);
        let (cmd_events, direct_reply) = match cmd {
            DaemonCommand::Acquire {
                client_id,
                pid,
                command,
                priority_class,
                task_epoch_ms,
                allow_backfill,
                ancestor_pids,
                provenance,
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
                    let msg = ServerMessage::Reentrant {
                        ancestor_slot_id,
                        ancestor_pid,
                    };
                    outbox.send_decision(msg);
                    if !pending_events.is_empty() {
                        self.apply_post_transition(pending_events, None, ts_ms);
                    }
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
                    allow_backfill,
                    provenance,
                    blocked_by: None,
                };
                let new_budget = compute_budget(
                    &self.topology,
                    &self.controller,
                    &self.config.policy,
                    &self.state.overrides,
                    self.state.active_holders.len(),
                    self.state.queue_head_wait_ms(enqueued_at_ms),
                );
                let (next_state, events) = self.state.enqueue_with_policy(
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
                if self.state.active_holders.iter().any(|h| {
                    h.id == client_id
                        && h.role == SlotRole::Backfill
                        && h.qos == QosTier::Background
                }) {
                    let _ = self.process_tree.apply_background_qos(child_pid);
                }
                (Vec::new(), None)
            }
            DaemonCommand::TryAcquireIdle {
                client_id,
                pid,
                command,
                idle_req,
                provenance,
                reply,
            } => {
                self.last_idle_sample = self.idle_telemetry.sample_idle();
                let req = QueuedRequest {
                    id: client_id,
                    pid,
                    command: command.clone(),
                    enqueued_at_ms: ts_ms,
                    priority_class: PriorityClass::Idle,
                    task_epoch_ms: ts_ms,
                    allow_backfill: false,
                    provenance: provenance.clone(),
                    blocked_by: None,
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
                    Ok(GateEvent::Promote { .. } | GateEvent::SetBackgroundQos { .. }) => {
                        ServerMessage::Denied {
                            reason: "unexpected promotion for idle lease".to_string(),
                        }
                    }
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
                let (next_state, events) = self.state.release_with_policy(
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
            DaemonCommand::SetCap {
                heavy_slots,
                jobserver_tokens,
                reset,
                reply,
            } => {
                // Legacy `SetCap` keeps wire compatibility: records a default-TTL lease while
                // `compute_budget` clamps effective caps to safety limits under Pressured/Critical.
                let patch = OverridePatch {
                    heavy_slots,
                    jobserver_tokens,
                    reset_all: reset,
                    ttl_ms: None,
                    actor: "cli".to_string(),
                    reason: String::new(),
                    ..OverridePatch::default()
                };
                let next_overrides = self.state.overrides.apply_overrides(
                    &patch,
                    ts_ms,
                    self.config.policy.supervisor.default_override_ttl_ms,
                    self.config.policy.supervisor.max_override_ttl_ms,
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
                let (next_state, events) = updated_state.on_budget_update_with_policy(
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
                let action = if reset { "reset_cap" } else { "set_cap" };
                let detail = format!(
                    "heavy_slots={}, jobserver_tokens={}",
                    self.budget.heavy_slot_limit, self.budget.jobserver_token_target
                );
                self.emit_domain_event(
                    ts_ms,
                    GateEventPayload::SupervisorChanged {
                        action: action.to_string(),
                        actor: "cli".to_string(),
                        reason: String::new(),
                        detail,
                    },
                );
                let msg = ServerMessage::CapUpdated {
                    heavy_slot_limit: self.budget.heavy_slot_limit,
                    jobserver_token_target: self.budget.jobserver_token_target,
                };
                (events, Some((reply, msg)))
            }
            DaemonCommand::SetOverride { patch, reply } => {
                if let Err(err) = validate_override_safety(
                    &patch,
                    &self.topology,
                    &self.controller,
                    &self.config.policy,
                ) {
                    let _ = reply.send(ServerMessage::Error { message: err });
                    if !pending_events.is_empty() {
                        self.apply_post_transition(pending_events, None, ts_ms);
                    }
                    return;
                }
                let next_overrides = self.state.overrides.apply_overrides(
                    &patch,
                    ts_ms,
                    self.config.policy.supervisor.default_override_ttl_ms,
                    self.config.policy.supervisor.max_override_ttl_ms,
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
                let (next_state, events) = updated_state.on_budget_update_with_policy(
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
                    && patch.primary_slots.is_none()
                    && patch.backfill_slots.is_none()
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
                    "heavy_slots={}, primary_slots={}, backfill_slots={}, jobserver_tokens={}, paused=[{}]",
                    self.budget.heavy_slot_limit,
                    self.budget.primary_slot_limit,
                    self.budget.backfill_slot_limit,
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
                    primary_slot_limit: self.budget.primary_slot_limit,
                    backfill_slot_limit: self.budget.backfill_slot_limit,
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
                    self.config.policy.supervisor.default_override_ttl_ms,
                    self.config.policy.supervisor.max_override_ttl_ms,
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
                let (next_state, events) = updated_state.on_budget_update_with_policy(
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
                    primary_slot_limit: self.budget.primary_slot_limit,
                    backfill_slot_limit: self.budget.backfill_slot_limit,
                    jobserver_token_target: self.budget.jobserver_token_target,
                    overrides: Box::new(self.state.overrides.clone()),
                };
                (events, Some((reply, msg)))
            }
            DaemonCommand::Reprioritize {
                request_id,
                priority_class,
                allow_backfill,
                actor,
                reason,
                reply,
            } => {
                let budget = self.budget.clone();
                match self.state.reprioritize(
                    request_id,
                    priority_class,
                    allow_backfill,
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
                        let detail = format!(
                            "request #{request_id} -> class={}, allow_backfill={}",
                            updated.priority_class, updated.allow_backfill
                        );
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
                let max_subs = self.config.policy.events.max_subscribers.max(1);
                if self.subscribers.len() >= max_subs {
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
                        connected_at_ms: now_ms(),
                        events_delivered: 0,
                        last_event_seq: None,
                        lagged_events: 0,
                    },
                );
                self.publish();
                let _ = reply.send(Ok(SubscribeRegistration {
                    subscriber_id: client_id,
                    latest_seq,
                    replay,
                    rx,
                }));
                if !pending_events.is_empty() {
                    self.apply_post_transition(pending_events, None, ts_ms);
                }
                return;
            }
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
                if !pending_events.is_empty() {
                    self.apply_post_transition(pending_events, None, ts_ms);
                }
                return;
            }
            DaemonCommand::Unsubscribe { client_id } => {
                if self.subscribers.remove(&client_id).is_some() {
                    self.publish();
                }
                if !pending_events.is_empty() {
                    self.apply_post_transition(pending_events, None, ts_ms);
                }
                return;
            }
        };

        pending_events.extend(cmd_events);
        self.apply_post_transition(pending_events, direct_reply, ts_ms);
    }

    fn handle_telemetry_tick(&mut self) {
        let sample = self.telemetry.sample();
        let now_inst = TokioInstant::now();
        let elapsed_ms = now_inst
            .saturating_duration_since(self.last_sample_at)
            .as_millis() as u64;
        let ts_ms = self
            .last_clock_ms
            .saturating_add(elapsed_ms)
            .max(sample.timestamp_ms);
        self.last_clock_ms = ts_ms;
        self.last_sample_at = now_inst;
        self.last_idle_sample = self.idle_telemetry.sample_idle();
        let prev_pressure_state = self.controller.state;
        self.controller = step(
            &self.controller,
            &sample,
            &self.topology,
            &self.config.policy,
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

        let prev_budget = self.budget.clone();
        let new_budget = compute_budget(
            &self.topology,
            &self.controller,
            &self.config.policy,
            &self.state.overrides,
            self.state.active_holders.len(),
            self.state.queue_head_wait_ms(ts_ms),
        );
        let (next_state, tick_events) = self.state.on_budget_update_with_policy(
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

        for holder in &self.state.active_holders {
            if holder.role == SlotRole::Backfill && holder.qos == QosTier::Background {
                let root = holder.child_pid.unwrap_or(holder.pid);
                let _ = self.process_tree.apply_background_qos(root);
            }
        }

        if !self.state.active_holders.is_empty() {
            let now_inst = TokioInstant::now();
            let due = self
                .last_health_sample_at
                .is_none_or(|prev| now_inst.duration_since(prev) >= self.health_sample_interval);
            if due {
                self.last_health_sample_at = Some(now_inst);
                let holder_roots: Vec<(u64, u32)> = self
                    .state
                    .active_holders
                    .iter()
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
            self.last_health_sample_at = None;
        }

        let active_builds = self.telemetry.count_active_build_processes();
        if let Ok(recovered) = self
            .jobserver
            .check_and_recover_leaks(active_builds, StdInstant::now())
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

/// Run the single-threaded async daemon actor loop until `options.shutdown` is cancelled or
/// `SIGINT`/`SIGTERM` is received (when `options.install_signals` is enabled).
pub async fn run_daemon_async(
    config: DaemonConfig,
    telemetry: Arc<dyn TelemetrySource>,
    idle_telemetry: Arc<dyn IdleTelemetry>,
    process_tree: Arc<dyn ProcessTreeController>,
    process_tree_sampler: Arc<dyn ProcessTreeSampler>,
    options: AsyncDaemonOptions,
) -> io::Result<()> {
    let AsyncDaemonOptions {
        shutdown,
        pressure_notify,
        mut ready,
        install_signals,
        status_signal,
    } = options;

    if let Some(parent) = config.paths.socket_path.parent() {
        ensure_runtime_dir(parent)?;
    }
    if let Some(parent) = config.paths.status_file.parent() {
        ensure_runtime_dir(parent)?;
    }
    if config.paths.socket_path.exists() {
        cleanup_socket_file(&config.paths.socket_path);
    }

    let listener = match UnixListener::bind(&config.paths.socket_path) {
        Ok(l) => l,
        Err(e) => {
            if let Some(r) = ready.take() {
                let _ = r.send(Err(io::Error::new(e.kind(), e.to_string())));
            }
            return Err(e);
        }
    };

    let topology = telemetry.topology();
    let last_sample = telemetry.sample();
    let last_idle_sample = idle_telemetry.sample_idle();
    let controller = ControllerState::new(&last_sample, &topology, &config.policy);
    let state = GateState::new();
    let budget = compute_budget(
        &topology,
        &controller,
        &config.policy,
        &state.overrides,
        state.active_holders.len(),
        state.queue_head_wait_ms(last_sample.timestamp_ms),
    );

    let jobserver = match FifoJobserver::create(
        config.paths.jobserver_fifo.clone(),
        budget.jobserver_token_target,
    ) {
        Ok(js) => js.with_leak_grace(config.leak_grace),
        Err(e) => {
            cleanup_socket_file(&config.paths.socket_path);
            if let Some(r) = ready.take() {
                let _ = r.send(Err(io::Error::new(e.kind(), e.to_string())));
            }
            return Err(e);
        }
    };

    let tick_dur = config.tick_interval.max(Duration::from_millis(1));
    let health_sample_interval =
        Duration::from_millis(config.policy.health.sample_interval_ms.max(100));
    let ring_capacity = config.policy.events.ring_capacity.max(16);
    let (event_tx, _) = broadcast::channel::<GateDomainEvent>(ring_capacity);

    let mut actor = DaemonActor {
        config,
        telemetry,
        idle_telemetry,
        process_tree,
        process_tree_sampler,
        status_signal,
        topology,
        last_clock_ms: last_sample.timestamp_ms,
        last_sample,
        last_sample_at: TokioInstant::now(),
        last_idle_sample,
        controller,
        state,
        budget,
        jobserver,
        started_at_ms: now_ms(),
        daemon_pid: std::process::id(),
        clients: HashMap::new(),
        slot_fifos: HashMap::new(),
        health_sample_interval,
        last_health_sample_at: None,
        event_ring: EventRingBuffer::new(ring_capacity),
        event_tx,
        episode_tracker: EventEpisodeTracker::new(),
        subscribers: BTreeMap::new(),
    };

    actor.publish();
    if let Some(r) = ready.take() {
        let _ = r.send(Ok(()));
    }

    let (cmd_tx, mut cmd_rx) = mpsc::channel::<DaemonCommand>(CMD_CHANNEL_CAPACITY);
    let mut connections: JoinSet<()> = JoinSet::new();
    let mut next_client_id: u64 = 1;

    let mut tick_interval = tokio::time::interval_at(TokioInstant::now() + tick_dur, tick_dur);
    tick_interval.set_missed_tick_behavior(MissedTickBehavior::Skip);

    let mut sigint = if install_signals {
        Some(unix_signal(SignalKind::interrupt())?)
    } else {
        None
    };
    let mut sigterm = if install_signals {
        Some(unix_signal(SignalKind::terminate())?)
    } else {
        None
    };

    // Every select! branch below is strictly cancellation-safe:
    // - CancellationToken::cancelled, UnixListener::accept, mpsc::Receiver::recv,
    //   Notify::notified, Interval::tick, Signal::recv, and JoinSet::join_next.
    loop {
        tokio::select! {
            () = shutdown.cancelled() => {
                break;
            }
            _ = async {
                if let Some(ref mut s) = sigint {
                    s.recv().await
                } else {
                    std::future::pending::<Option<()>>().await
                }
            } => {
                shutdown.cancel();
                break;
            }
            _ = async {
                if let Some(ref mut s) = sigterm {
                    s.recv().await
                } else {
                    std::future::pending::<Option<()>>().await
                }
            } => {
                shutdown.cancel();
                break;
            }
            accept_res = listener.accept() => {
                match accept_res {
                    Ok((stream, _)) => {
                        let client_id = next_client_id;
                        next_client_id = next_client_id.wrapping_add(1).max(1);
                        let conn_tx = cmd_tx.clone();
                        let conn_shutdown = shutdown.child_token();
                        connections.spawn(handle_client_connection_async(
                            client_id,
                            stream,
                            conn_tx,
                            conn_shutdown,
                        ));
                    }
                    Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                    Err(_) => {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                }
            }
            maybe_cmd = cmd_rx.recv() => {
                let Some(cmd) = maybe_cmd else {
                    break;
                };
                actor.handle_command(cmd);
            }
            () = pressure_notify.notified() => {
                actor.handle_telemetry_tick();
            }
            _ = tick_interval.tick() => {
                actor.handle_telemetry_tick();
            }
            Some(_) = connections.join_next(), if !connections.is_empty() => {}
        }
    }

    shutdown.cancel();
    actor.clients.clear();
    let _ = tokio::time::timeout(SHUTDOWN_DRAIN_TIMEOUT, async {
        while connections.join_next().await.is_some() {}
    })
    .await;
    connections.abort_all();

    // Explicitly clean up socket and all per-slot FIFOs before returning.
    let socket_path = actor.config.paths.socket_path.clone();
    actor.slot_fifos.clear();
    drop(actor);
    cleanup_socket_file(&socket_path);
    Ok(())
}

fn cleanup_socket_file(path: &Path) {
    let _ = fs::remove_file(path);
}

fn resize_active_slot_fifos(
    slot_fifos: &mut HashMap<u64, FifoJobserver>,
    state: &GateState,
    budget: &ResourceBudget,
) {
    for holder in &state.active_holders {
        if let Some(fifo) = slot_fifos.get_mut(&holder.id) {
            let target = match holder.role {
                SlotRole::Primary => budget.primary_fifo_tokens,
                SlotRole::Backfill => budget.backfill_fifo_tokens,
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
            GateEvent::Promote { .. } | GateEvent::SetBackgroundQos { .. } => {}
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

async fn send_json_line_async(
    framed: &mut Framed<UnixStream, LinesCodec>,
    msg: &ServerMessage,
) -> io::Result<()> {
    let encoded =
        serde_json::to_string(msg).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    framed
        .send(encoded)
        .await
        .map_err(|e| io::Error::other(e.to_string()))
}

async fn handle_client_connection_async(
    client_id: u64,
    stream: UnixStream,
    tx: mpsc::Sender<DaemonCommand>,
    shutdown: CancellationToken,
) {
    let mut framed = Framed::new(stream, LinesCodec::new_with_max_length(MAX_FRAME_LEN));

    let first_line = tokio::select! {
        () = shutdown.cancelled() => return,
        frame = framed.next() => match frame {
            Some(Ok(line)) => line,
            Some(Err(LinesCodecError::MaxLineLengthExceeded)) => {
                let _ = send_json_line_async(
                    &mut framed,
                    &ServerMessage::Error {
                        message: format!("request line exceeds {MAX_FRAME_LEN} byte limit"),
                    },
                )
                .await;
                return;
            }
            Some(Err(_)) | None => return,
        }
    };

    let request: ClientRequest = match serde_json::from_str(first_line.trim()) {
        Ok(req) => req,
        Err(err) => {
            let _ = send_json_line_async(
                &mut framed,
                &ServerMessage::Error {
                    message: format!("invalid request: {err}"),
                },
            )
            .await;
            return;
        }
    };

    match request {
        ClientRequest::Ping => {
            let _ = send_json_line_async(
                &mut framed,
                &ServerMessage::Pong {
                    pid: std::process::id(),
                },
            )
            .await;
        }
        ClientRequest::SetCap {
            heavy_slots,
            jobserver_tokens,
            reset,
        } => {
            let (reply_tx, reply_rx) = oneshot::channel();
            if tx
                .send(DaemonCommand::SetCap {
                    heavy_slots,
                    jobserver_tokens,
                    reset,
                    reply: reply_tx,
                })
                .await
                .is_ok()
            {
                if let Ok(Ok(msg)) = tokio::time::timeout(Duration::from_secs(5), reply_rx).await {
                    let _ = send_json_line_async(&mut framed, &msg).await;
                }
            }
        }
        ClientRequest::SetOverride {
            heavy_slots,
            primary_slots,
            backfill_slots,
            jobserver_tokens,
            pause_classes,
            ttl_ms,
            actor,
            reason,
        } => {
            let (reply_tx, reply_rx) = oneshot::channel();
            let patch = OverridePatch {
                heavy_slots,
                primary_slots,
                backfill_slots,
                jobserver_tokens,
                pause_classes,
                resume_classes: Vec::new(),
                reset_all: false,
                ttl_ms,
                actor,
                reason,
            };
            if tx
                .send(DaemonCommand::SetOverride {
                    patch,
                    reply: reply_tx,
                })
                .await
                .is_ok()
            {
                if let Ok(Ok(msg)) = tokio::time::timeout(Duration::from_secs(5), reply_rx).await {
                    let _ = send_json_line_async(&mut framed, &msg).await;
                }
            }
        }
        ClientRequest::ClearOverride {
            reset_all,
            resume_classes,
            actor,
            reason,
        } => {
            let (reply_tx, reply_rx) = oneshot::channel();
            if tx
                .send(DaemonCommand::ClearOverride {
                    reset_all,
                    resume_classes,
                    actor,
                    reason,
                    reply: reply_tx,
                })
                .await
                .is_ok()
            {
                if let Ok(Ok(msg)) = tokio::time::timeout(Duration::from_secs(5), reply_rx).await {
                    let _ = send_json_line_async(&mut framed, &msg).await;
                }
            }
        }
        ClientRequest::Reprioritize {
            request_id,
            priority_class,
            allow_backfill,
            actor,
            reason,
        } => {
            let (reply_tx, reply_rx) = oneshot::channel();
            if tx
                .send(DaemonCommand::Reprioritize {
                    request_id,
                    priority_class,
                    allow_backfill,
                    actor,
                    reason,
                    reply: reply_tx,
                })
                .await
                .is_ok()
            {
                if let Ok(Ok(msg)) = tokio::time::timeout(Duration::from_secs(5), reply_rx).await {
                    let _ = send_json_line_async(&mut framed, &msg).await;
                }
            }
        }
        ClientRequest::CancelQueued {
            request_id,
            actor,
            reason,
        } => {
            let (reply_tx, reply_rx) = oneshot::channel();
            if tx
                .send(DaemonCommand::CancelQueued {
                    request_id,
                    actor,
                    reason,
                    reply: reply_tx,
                })
                .await
                .is_ok()
            {
                if let Ok(Ok(msg)) = tokio::time::timeout(Duration::from_secs(5), reply_rx).await {
                    let _ = send_json_line_async(&mut framed, &msg).await;
                }
            }
        }
        ClientRequest::TryAcquireIdle {
            pid,
            command,
            min_human_idle_ms,
            require_ac,
            headless_is_idle,
            provenance,
        } => {
            let (reply_tx, reply_rx) = oneshot::channel();
            if tx
                .send(DaemonCommand::TryAcquireIdle {
                    client_id,
                    pid,
                    command,
                    idle_req: IdleAdmissionRequest {
                        min_human_idle_ms,
                        require_ac,
                        headless_is_idle,
                    },
                    provenance,
                    reply: reply_tx,
                })
                .await
                .is_err()
            {
                return;
            }

            let Ok(Ok(msg)) = tokio::time::timeout(Duration::from_secs(5), reply_rx).await else {
                return;
            };
            let granted = matches!(msg, ServerMessage::Granted { .. });
            if send_json_line_async(&mut framed, &msg).await.is_err() {
                if granted {
                    let _ = tx
                        .send(DaemonCommand::Release {
                            client_id,
                            exit_code: None,
                        })
                        .await;
                }
                return;
            }
            if !granted {
                return;
            }

            // Hold the single-flight idle lease until client EOF (clean exit or SIGKILL).
            let mut exit_code: Option<i32> = None;
            loop {
                tokio::select! {
                    () = shutdown.cancelled() => break,
                    frame = framed.next() => match frame {
                        Some(Ok(follow_up)) => {
                            if let Ok(ClientRequest::ReportExitStatus { exit_code: code }) =
                                serde_json::from_str::<ClientRequest>(follow_up.trim())
                            {
                                exit_code = Some(code);
                            }
                        }
                        Some(Err(_)) | None => break,
                    }
                }
            }

            let _ = tx
                .send(DaemonCommand::Release {
                    client_id,
                    exit_code,
                })
                .await;
        }
        ClientRequest::ReportChildPid { .. } | ClientRequest::ReportExitStatus { .. } => {
            let _ = send_json_line_async(
                &mut framed,
                &ServerMessage::Error {
                    message: "follow-up status reports must follow acquire on the same connection"
                        .to_string(),
                },
            )
            .await;
        }
        ClientRequest::Subscribe {
            where_expr,
            since_seq,
            cooldown_ms,
        } => {
            let query = match CompiledEventQuery::compile(where_expr.as_deref(), cooldown_ms) {
                Ok(q) => q,
                Err(err) => {
                    let _ = send_json_line_async(
                        &mut framed,
                        &ServerMessage::Error {
                            message: err.to_string(),
                        },
                    )
                    .await;
                    return;
                }
            };

            let (reply_tx, reply_rx) = oneshot::channel();
            if tx
                .send(DaemonCommand::Subscribe {
                    client_id,
                    where_expr: query.raw_expr().to_string(),
                    since_seq,
                    reply: reply_tx,
                })
                .await
                .is_err()
            {
                return;
            }

            let Ok(Ok(reg_res)) = tokio::time::timeout(Duration::from_secs(5), reply_rx).await
            else {
                return;
            };
            let mut reg = match reg_res {
                Ok(reg) => reg,
                Err(message) => {
                    let _ =
                        send_json_line_async(&mut framed, &ServerMessage::Error { message }).await;
                    return;
                }
            };

            if send_json_line_async(
                &mut framed,
                &ServerMessage::Subscribed {
                    subscriber_id: reg.subscriber_id,
                    where_expr: query.raw_expr().to_string(),
                    latest_seq: reg.latest_seq,
                },
            )
            .await
            .is_err()
            {
                let _ = tx.send(DaemonCommand::Unsubscribe { client_id }).await;
                return;
            }

            let mut last_seq_sent: u64 = 0;
            let mut cooldown = SubscriberCooldown::new(query.cooldown_ms());

            if let Some(replay) = reg.replay.take() {
                if replay.dropped > 0 {
                    if send_json_line_async(
                        &mut framed,
                        &ServerMessage::Lagged {
                            dropped: replay.dropped,
                        },
                    )
                    .await
                    .is_err()
                    {
                        let _ = tx.send(DaemonCommand::Unsubscribe { client_id }).await;
                        return;
                    }
                    let _ = tx.try_send(DaemonCommand::SubscriberStats {
                        client_id,
                        delivered_delta: 0,
                        last_event_seq: None,
                        lagged_delta: replay.dropped,
                    });
                }

                for event in replay.events {
                    let seq = event.seq;
                    let kind = event.kind();
                    let ts = event.timestamp_ms;
                    if seq > last_seq_sent && query.matches(&event) && cooldown.allow(kind, ts) {
                        if send_json_line_async(
                            &mut framed,
                            &ServerMessage::Event {
                                event: Box::new(event),
                            },
                        )
                        .await
                        .is_err()
                        {
                            let _ = tx.send(DaemonCommand::Unsubscribe { client_id }).await;
                            return;
                        }
                        last_seq_sent = seq;
                        let _ = tx.try_send(DaemonCommand::SubscriberStats {
                            client_id,
                            delivered_delta: 1,
                            last_event_seq: Some(seq),
                            lagged_delta: 0,
                        });
                    } else if seq > last_seq_sent {
                        last_seq_sent = seq;
                    }
                }
            }

            loop {
                tokio::select! {
                    () = shutdown.cancelled() => break,
                    recv = reg.rx.recv() => match recv {
                        Ok(event) => {
                            let seq = event.seq;
                            if seq <= last_seq_sent {
                                continue;
                            }
                            last_seq_sent = seq;
                            let kind = event.kind();
                            let ts = event.timestamp_ms;
                            if query.matches(&event) && cooldown.allow(kind, ts) {
                                if send_json_line_async(
                                    &mut framed,
                                    &ServerMessage::Event {
                                        event: Box::new(event),
                                    },
                                )
                                .await
                                .is_err()
                                {
                                    break;
                                }
                                let _ = tx.try_send(DaemonCommand::SubscriberStats {
                                    client_id,
                                    delivered_delta: 1,
                                    last_event_seq: Some(seq),
                                    lagged_delta: 0,
                                });
                            }
                        }
                        Err(broadcast::error::RecvError::Lagged(dropped)) => {
                            if send_json_line_async(
                                &mut framed,
                                &ServerMessage::Lagged { dropped },
                            )
                            .await
                            .is_err()
                            {
                                break;
                            }
                            let _ = tx.try_send(DaemonCommand::SubscriberStats {
                                client_id,
                                delivered_delta: 0,
                                last_event_seq: None,
                                lagged_delta: dropped,
                            });
                        }
                        Err(broadcast::error::RecvError::Closed) => break,
                    },
                    frame = framed.next() => match frame {
                        Some(Ok(_)) => continue,
                        Some(Err(_)) | None => break,
                    }
                }
            }

            let _ = tx.send(DaemonCommand::Unsubscribe { client_id }).await;
        }
        ClientRequest::Acquire {
            pid,
            command,
            priority_class,
            task_epoch_ms,
            allow_backfill,
            ancestor_pids,
            provenance,
        } => {
            let (queued_tx, mut queued_rx) = mpsc::channel(CLIENT_OUTBOX_CAPACITY);
            let (decision_tx, decision_rx) = oneshot::channel();
            if tx
                .send(DaemonCommand::Acquire {
                    client_id,
                    pid,
                    command,
                    priority_class,
                    task_epoch_ms,
                    allow_backfill,
                    ancestor_pids,
                    provenance,
                    outbox: ClientOutbox {
                        queued_tx,
                        decision_tx: Some(decision_tx),
                    },
                })
                .await
                .is_err()
            {
                return;
            }

            // Multiplex the lossless admission decision (`Granted` / `Reentrant` / `Denied`),
            // bounded advisory `Queued` updates (stopped once admitted), and inbound follow-ups
            // (`ReportChildPid`, `ReportExitStatus`) until client EOF (clean exit or SIGKILL).
            let mut decision_rx = Some(decision_rx);
            let mut admitted = false;
            let mut exit_code: Option<i32> = None;
            loop {
                tokio::select! {
                    () = shutdown.cancelled() => break,
                    res = async {
                        match decision_rx.as_mut() {
                            Some(rx) => rx.await,
                            None => std::future::pending().await,
                        }
                    }, if decision_rx.is_some() => {
                        decision_rx = None;
                        match res {
                            Ok(msg) => {
                                let is_terminal_exit = matches!(
                                    msg,
                                    ServerMessage::Reentrant { .. } | ServerMessage::Denied { .. }
                                );
                                if send_json_line_async(&mut framed, &msg).await.is_err()
                                    || is_terminal_exit
                                {
                                    break;
                                }
                                admitted = true;
                            }
                            Err(_) => break,
                        }
                    }
                    maybe_msg = queued_rx.recv(), if !admitted => match maybe_msg {
                        Some(msg) => {
                            if send_json_line_async(&mut framed, &msg).await.is_err() {
                                break;
                            }
                        }
                        None => {
                            if decision_rx.is_none() {
                                break;
                            }
                        }
                    },
                    frame = framed.next() => match frame {
                        Some(Ok(follow_up)) => {
                            match serde_json::from_str::<ClientRequest>(follow_up.trim()) {
                                Ok(ClientRequest::ReportChildPid { pid: child_pid }) => {
                                    let _ = tx
                                        .send(DaemonCommand::ReportChildPid {
                                            client_id,
                                            child_pid,
                                        })
                                        .await;
                                }
                                Ok(ClientRequest::ReportExitStatus { exit_code: code }) => {
                                    exit_code = Some(code);
                                }
                                _ => {}
                            }
                        }
                        Some(Err(LinesCodecError::MaxLineLengthExceeded)) => {
                            let _ = send_json_line_async(
                                &mut framed,
                                &ServerMessage::Error {
                                    message: format!("request line exceeds {MAX_FRAME_LEN} byte limit"),
                                },
                            )
                            .await;
                            break;
                        }
                        Some(Err(_)) | None => break,
                    }
                }
            }

            let _ = tx
                .send(DaemonCommand::Release {
                    client_id,
                    exit_code,
                })
                .await;
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn build_status_snapshot(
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
    topology: crate::core::HardwareTopology,
    subscribers: Vec<SubscriberSummary>,
) -> StatusSnapshot {
    StatusSnapshot {
        schema_version: STATUS_SCHEMA_VERSION,
        updated_at_ms: now_ms(),
        daemon_pid,
        started_at_ms,
        socket_path: paths.socket_path.to_string_lossy().into_owned(),
        jobserver_fifo_path: paths.jobserver_fifo.to_string_lossy().into_owned(),
        heavy_slots: HeavySlotsStatus {
            active: state.active_holders.len(),
            limit: budget.heavy_slot_limit,
            primary_limit: budget.primary_slot_limit,
            backfill_limit: budget.backfill_slot_limit,
            backfill_blocked_reason: budget.backfill_block_reason.clone(),
            queued: state.queue.len(),
            cap_override: state.overrides.heavy_slots_value(),
            estimated_slot_duration_ms: state.median_slot_duration_ms(),
            holders: state.active_holders.clone(),
            queue: state.queue.clone(),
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

/// Write `status.json` atomically via sibling temp file + rename so readers never observe partial JSON.
pub fn write_status_atomic(path: &Path, snapshot: &StatusSnapshot) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        ensure_runtime_dir(parent)?;
    }
    let tmp_name = format!(
        ".{}.tmp.{}",
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("status.json"),
        std::process::id()
    );
    let tmp_path = path.with_file_name(tmp_name);
    let payload = serde_json::to_vec_pretty(snapshot)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    fs::write(&tmp_path, payload)?;
    fs::rename(&tmp_path, path)?;
    Ok(())
}
