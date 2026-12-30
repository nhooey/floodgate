mod actor;
mod connection;
mod status;

pub use actor::MonotonicClock;
pub use connection::MAX_FRAME_LEN;
pub use status::write_status_atomic;

use actor::{DaemonActor, DaemonCommand};
use connection::handle_client_connection_async;
use status::StatusSignal;

use crate::core::{
    ControllerState, GateState, IdleTelemetrySnapshot, PolicyConfig, compute_budget,
};
use crate::idle::{IdleTelemetry, NativeIdleTelemetry};
use crate::jobserver::FifoJobserver;
use crate::paths::{GatePaths, ensure_runtime_dir, is_dir_private_owner_only};
use crate::process_tree::{NativeProcessTreeSampler, ProcessTreeSampler};
use crate::telemetry::{TelemetrySource, now_ms};
use std::fs::{self, DirBuilder};
use std::io;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Duration;
use tokio::net::UnixListener;
use tokio::signal::unix::{SignalKind, signal as unix_signal};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::JoinSet;
use tokio::time::{Instant as TokioInstant, MissedTickBehavior};
use tokio_util::sync::CancellationToken;

const CMD_CHANNEL_CAPACITY: usize = 256;
const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_millis(100);
const IDLE_REFRESH_INTERVAL_MS: u64 = 5_000;

/// Production monotonic millisecond clock backed by Tokio's monotonic clock so both real
/// execution and `#[tokio::test(start_paused = true)]` share one deterministic timeline.
struct TokioMonotonicClock {
    origin: TokioInstant,
    base_ms: u64,
}

impl TokioMonotonicClock {
    fn new(base_ms: u64) -> Self {
        Self {
            origin: TokioInstant::now(),
            base_ms,
        }
    }
}

impl MonotonicClock for TokioMonotonicClock {
    fn now_ms(&self) -> u64 {
        let elapsed = u64::try_from(self.origin.elapsed().as_millis()).unwrap_or(u64::MAX);
        self.base_ms.saturating_add(elapsed)
    }
}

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
    spawn_daemon_with_samplers(
        config,
        telemetry,
        idle_telemetry,
        Arc::new(NativeProcessTreeSampler),
    )
}

/// Start the daemon on a background thread with explicit telemetry and process-tree health sampler
/// (used by deterministic integration tests).
pub fn spawn_daemon_with_samplers(
    config: DaemonConfig,
    telemetry: Arc<dyn TelemetrySource>,
    idle_telemetry: Arc<dyn IdleTelemetry>,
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
    let process_tree_sampler: Arc<dyn ProcessTreeSampler> = Arc::new(NativeProcessTreeSampler);

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .enable_time()
        .build()?;
    rt.block_on(run_daemon_async(
        config,
        telemetry,
        idle_telemetry,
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

/// Run the single-threaded async daemon actor loop until `options.shutdown` is cancelled or
/// `SIGINT`/`SIGTERM` is received (when `options.install_signals` is enabled).
pub async fn run_daemon_async(
    config: DaemonConfig,
    telemetry: Arc<dyn TelemetrySource>,
    idle_telemetry: Arc<dyn IdleTelemetry>,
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

    if let Some(parent) = config.paths.status_file.parent() {
        if !parent.as_os_str().is_empty() && !parent.exists() {
            ensure_runtime_dir(parent)?;
        }
    }

    let listener = match bind_unix_socket_hardened(&config.paths.socket_path) {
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
    let last_idle_sample = {
        let idle_tel = idle_telemetry.clone();
        tokio::task::spawn_blocking(move || idle_tel.sample_idle())
            .await
            .unwrap_or_default()
    };
    let controller = ControllerState::new(&last_sample, &topology, &config.policy);
    let state = GateState::with_estimator(
        config.policy.concurrency.eta_window,
        config.policy.concurrency.eta_decay,
    );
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
    let clock: Arc<dyn MonotonicClock> =
        Arc::new(TokioMonotonicClock::new(last_sample.timestamp_ms));
    let mut last_idle_refresh_ms = clock.now_ms();

    let mut actor = DaemonActor::new(
        config,
        telemetry,
        process_tree_sampler,
        clock,
        status_signal,
        topology,
        last_sample,
        last_idle_sample,
        controller,
        state,
        budget,
        jobserver,
        now_ms(),
        std::process::id(),
    );

    actor.publish();
    let watchdog_period = if install_signals {
        sd_notify_bridge::notify_ready(&actor.systemd_status_summary());
        sd_notify_bridge::watchdog_interval().map(|half| tick_dur.min(half))
    } else {
        None
    };
    if let Some(r) = ready.take() {
        let _ = r.send(Ok(()));
    }

    let (cmd_tx, mut cmd_rx) = mpsc::channel::<DaemonCommand>(CMD_CHANNEL_CAPACITY);
    let mut connections: JoinSet<()> = JoinSet::new();
    let mut next_client_id: u64 = 1;
    let mut idle_refresh: Option<(u64, tokio::task::JoinHandle<IdleTelemetrySnapshot>)> = None;

    let mut tick_interval = tokio::time::interval_at(TokioInstant::now() + tick_dur, tick_dur);
    tick_interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut watchdog_timer = watchdog_period.map(|period| {
        let mut iv = tokio::time::interval_at(TokioInstant::now() + period, period);
        iv.set_missed_tick_behavior(MissedTickBehavior::Skip);
        iv
    });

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
    //   Notify::notified, Interval::tick, Signal::recv, JoinHandle::await, and JoinSet::join_next.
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
                        let conn_idle = idle_telemetry.clone();
                        let conn_shutdown = shutdown.child_token();
                        connections.spawn(handle_client_connection_async(
                            client_id,
                            stream,
                            conn_tx,
                            conn_idle,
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
                let now_mono = actor.current_timestamp_ms();
                let refresh_due = actor.has_active_idle_lease()
                    || now_mono.saturating_sub(last_idle_refresh_ms) >= IDLE_REFRESH_INTERVAL_MS;
                if idle_refresh.is_none() && refresh_due {
                    last_idle_refresh_ms = now_mono;
                    let idle_tel = idle_telemetry.clone();
                    let started_gen = actor.idle_sample_generation();
                    idle_refresh = Some((
                        started_gen,
                        tokio::task::spawn_blocking(move || idle_tel.sample_idle()),
                    ));
                }
            }
            _ = async {
                match watchdog_timer.as_mut() {
                    Some(iv) => iv.tick().await,
                    None => std::future::pending().await,
                }
            }, if watchdog_timer.is_some() => {
                if install_signals {
                    sd_notify_bridge::notify_watchdog(&actor.systemd_status_summary());
                }
            }
            idle_res = async {
                match idle_refresh.as_mut() {
                    Some((_, handle)) => handle.await,
                    None => std::future::pending().await,
                }
            }, if idle_refresh.is_some() => {
                if let Some((started_gen, _)) = idle_refresh.take() {
                    if let Ok(snap) = idle_res {
                        actor.update_idle_sample(snap, started_gen);
                    }
                }
            }
            Some(_) = connections.join_next(), if !connections.is_empty() => {}
        }
    }

    shutdown.cancel();
    if install_signals {
        sd_notify_bridge::notify_stopping("shutting down");
    }
    if let Some((_, handle)) = idle_refresh.take() {
        handle.abort();
    }
    actor.clear_for_shutdown();
    let _ = tokio::time::timeout(SHUTDOWN_DRAIN_TIMEOUT, async {
        while connections.join_next().await.is_some() {}
    })
    .await;
    connections.abort_all();

    // Explicitly clean up socket and all per-slot FIFOs before returning.
    let socket_path = actor.config.paths.socket_path.clone();
    drop(actor);
    cleanup_socket_file(&socket_path);
    Ok(())
}

fn cleanup_socket_file(path: &Path) {
    let _ = fs::remove_file(path);
}

static SOCKET_TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Bind `socket_path` with mode `0600` without exposing a permissive permission window.
///
/// - If `parent` does not exist, it is created with `DirBuilderExt::mode(0o700)`.
/// - If `parent` is already an owner-only private directory (`mode & 0o077 == 0`), bind directly
///   and set mode `0o600`.
/// - Otherwise (`parent` is a shared directory such as `/tmp` or a `0755` directory), bind inside
///   a sibling `0700` temporary directory, `set_permissions(0o600)`, atomically `fs::rename` onto
///   `socket_path`, and remove the temporary directory.
fn bind_unix_socket_hardened(socket_path: &Path) -> io::Result<UnixListener> {
    let parent = socket_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));

    if !parent.exists() {
        ensure_runtime_dir(parent)?;
    }

    if is_dir_private_owner_only(parent)? {
        if socket_path.exists() {
            cleanup_socket_file(socket_path);
        }
        let listener = UnixListener::bind(socket_path)?;
        if let Err(err) = fs::set_permissions(socket_path, fs::Permissions::from_mode(0o600)) {
            drop(listener);
            cleanup_socket_file(socket_path);
            return Err(err);
        }
        return Ok(listener);
    }

    // Shared directory path: stage socket inside a sibling 0700 temp directory before atomic rename.
    let pid = std::process::id();
    let mut tmp_dir = None;
    for _ in 0..32 {
        let seq = SOCKET_TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let candidate = parent.join(format!(".fg-{pid}-{seq}"));
        match DirBuilder::new().mode(0o700).create(&candidate) {
            Ok(()) => {
                let _ = fs::set_permissions(&candidate, fs::Permissions::from_mode(0o700));
                tmp_dir = Some(candidate);
                break;
            }
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(err) => return Err(err),
        }
    }
    let tmp_dir = tmp_dir.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::AlreadyExists,
            "failed to allocate private temporary directory for Unix socket bind",
        )
    })?;
    let tmp_sock = tmp_dir.join("s");
    let bind_res = (|| -> io::Result<UnixListener> {
        let listener = UnixListener::bind(&tmp_sock)?;
        fs::set_permissions(&tmp_sock, fs::Permissions::from_mode(0o600))?;
        fs::rename(&tmp_sock, socket_path)?;
        Ok(listener)
    })();
    if bind_res.is_err() {
        let _ = fs::remove_file(&tmp_sock);
    }
    let _ = fs::remove_dir(&tmp_dir);
    bind_res
}

#[cfg(target_os = "linux")]
mod sd_notify_bridge {
    use sd_notify::NotifyState;
    use std::time::Duration;

    fn is_active() -> bool {
        sd_notify::booted().unwrap_or(false)
    }

    pub(super) fn watchdog_interval() -> Option<Duration> {
        if !is_active() {
            return None;
        }
        sd_notify::watchdog_enabled().map(|period| (period / 2).max(Duration::from_millis(100)))
    }

    pub(super) fn notify_ready(status: &str) {
        if is_active() {
            let _ = sd_notify::notify(&[NotifyState::Ready, NotifyState::Status(status)]);
        }
    }

    pub(super) fn notify_watchdog(status: &str) {
        if is_active() {
            let _ = sd_notify::notify(&[NotifyState::Watchdog, NotifyState::Status(status)]);
        }
    }

    pub(super) fn notify_stopping(status: &str) {
        if is_active() {
            let _ = sd_notify::notify(&[NotifyState::Stopping, NotifyState::Status(status)]);
        }
    }
}

#[cfg(not(target_os = "linux"))]
mod sd_notify_bridge {
    use std::time::Duration;

    pub(super) fn watchdog_interval() -> Option<Duration> {
        None
    }

    pub(super) fn notify_ready(_status: &str) {}
    pub(super) fn notify_watchdog(_status: &str) {}
    pub(super) fn notify_stopping(_status: &str) {}
}
