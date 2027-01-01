use super::{DaemonActor, resize_active_slot_fifos};
use crate::core::{GateEventPayload, compute_budget, step_with_observation};

impl DaemonActor {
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

#[cfg(test)]
mod tests {
    use super::super::tests::{CountingSampler, CountingTelemetry, FakeClock, make_test_actor};
    use super::super::{ClientOutbox, DaemonActor, DaemonCommand, MonotonicClock};
    use crate::core::{
        ControllerState, GateState, HardwareTopology, IdleTelemetrySnapshot, JobProvenance,
        MemoryPressure, PolicyConfig, PressureState, PriorityClass, QueueBlockReason,
        TelemetrySnapshot, ThermalState, compute_budget,
    };
    use crate::daemon::DaemonConfig;
    use crate::format::{DaemonStatusRead, format_status};
    use crate::jobserver::FifoJobserver;
    use crate::paths::GatePaths;
    use crate::protocol::{ServerMessage, StatusSnapshot};
    use crate::telemetry::TelemetrySource;
    use nix::fcntl::{OFlag, open};
    use nix::sys::stat::Mode;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tokio::sync::{mpsc, oneshot};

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
    fn backward_or_fixed_telemetry_timestamps_never_freeze_controller_or_underflow_elapsed() {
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
    fn tick_wakes_cooldown_blocked_waiter_even_when_telemetry_is_unchanged() {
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
            throttle_ratio: Mutex<Option<f64>>,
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
            throttle_ratio: Mutex::new(Some(0.8)),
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
