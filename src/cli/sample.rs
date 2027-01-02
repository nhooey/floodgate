use floodgate::config::Config;
use floodgate::core::{ControllerState, step};
use floodgate::telemetry::{NativeTelemetry, TelemetrySource};
use std::io::{self, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Instant;

pub(crate) fn run_sample(
    config: &Config,
    interval_str: &str,
    duration_str: &str,
    jsonl: bool,
) -> Result<(), String> {
    let interval = humantime::parse_duration(interval_str)
        .map_err(|e| format!("invalid --interval '{interval_str}': {e}"))?;
    if interval.is_zero() {
        return Err("--interval must be greater than 0".to_string());
    }
    let duration = humantime::parse_duration(duration_str)
        .map_err(|e| format!("invalid --duration '{duration_str}': {e}"))?;

    let shutdown = Arc::new(AtomicBool::new(false));
    let _ = signal_hook::flag::register(signal_hook::consts::SIGINT, shutdown.clone());
    let _ = signal_hook::flag::register(signal_hook::consts::SIGTERM, shutdown.clone());

    let telemetry =
        NativeTelemetry::new(None).with_build_process_names(config.build_process_names.clone());
    let topology = telemetry.topology();
    let policy = config.policy();

    let first = telemetry.sample();
    let mut controller = ControllerState::new(&first, &topology, &policy);
    let start = Instant::now();
    let mut stdout = io::stdout().lock();

    let mut emit = |snap: &floodgate::core::TelemetrySnapshot,
                    ctrl: &ControllerState|
     -> Result<(), String> {
        let signals = ctrl.signals(&policy);
        if jsonl {
            let record = serde_json::json!({
                "timestamp_ms": snap.timestamp_ms,
                "state": ctrl.state,
                "raw_state": signals.raw_state,
                "signals": signals,
                "telemetry": snap,
            });
            let line = serde_json::to_string(&record).map_err(|e| e.to_string())?;
            writeln!(stdout, "{line}").map_err(|e| e.to_string())?;
        } else {
            writeln!(
                stdout,
                "ts={} state={} raw={} kernel={} cpu={} swap_in={:.1}MiB/s swap_out={:.1}MiB/s decomp={:.1}MiB/s headroom={}",
                snap.timestamp_ms,
                ctrl.state,
                signals.raw_state,
                snap.raw_pressure_level,
                snap.cpu_utilization
                    .map_or_else(|| "n/a".to_string(), |u| format!("{:.1}%", u * 100.0)),
                signals.swapin_mib_per_s,
                signals.swapout_mib_per_s,
                signals.decompress_mib_per_s,
                signals
                    .swap_headroom_gib
                    .map_or_else(|| "n/a".to_string(), |h| format!("{h:.1}GiB")),
            )
            .map_err(|e| e.to_string())?;
        }
        stdout.flush().map_err(|e| e.to_string())
    };

    emit(&first, &controller)?;

    while !shutdown.load(Ordering::SeqCst) && start.elapsed() < duration {
        let remaining = duration.saturating_sub(start.elapsed());
        let sleep_for = interval.min(remaining);
        if sleep_for.is_zero() {
            break;
        }
        thread::sleep(sleep_for);
        if shutdown.load(Ordering::SeqCst) {
            break;
        }
        let snap = telemetry.sample();
        controller = step(&controller, &snap, &topology, &policy);
        emit(&snap, &controller)?;
    }

    Ok(())
}
