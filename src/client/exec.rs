use super::{
    ENV_ACTIVE, ENV_ROLE, ENV_SLOT_ID, ENV_TASK_EPOCH, ENV_TASKPOLICY_BIN, is_permission_denied,
};
use crate::core::QosTier;
use crate::protocol::ClientRequest;
use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;
use std::env;
use std::io::{self, Write};
use std::os::unix::net::UnixStream;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

/// Exit code returned by macOS `/usr/sbin/taskpolicy -b` when `setpriority()` fails with `EPERM`
/// inside `sandbox-exec` (sysexits `EX_SOFTWARE`).
const TASKPOLICY_EPERM_EXIT_CODE: i32 = 70;

pub(super) struct SlotEnv<'a> {
    pub(super) slot_id: Option<u64>,
    pub(super) role: &'a str,
    pub(super) task_epoch_ms: Option<u64>,
    pub(super) extra_env: Vec<(String, Option<String>)>,
}

fn probe_taskpolicy(bin: &Path, args: &[&str]) -> bool {
    let probe_cmd = if Path::new("/usr/bin/true").exists() {
        "/usr/bin/true"
    } else {
        "true"
    };
    match Command::new(bin)
        .args(args)
        .arg(probe_cmd)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
    {
        Ok(status) => status.success(),
        Err(_) => false,
    }
}

fn resolve_taskpolicy_invocation(bin: &Path, qos: QosTier) -> Option<Vec<&'static str>> {
    match qos {
        QosTier::Default => None,
        QosTier::Utility => {
            if probe_taskpolicy(bin, &["-c", "utility"]) {
                Some(vec!["-c", "utility"])
            } else {
                eprintln!(
                    "floodgate: warning: taskpolicy -c utility unavailable (likely sandboxed); executing command directly"
                );
                None
            }
        }
        QosTier::Background => {
            if probe_taskpolicy(bin, &["-b"]) {
                Some(vec!["-b"])
            } else if probe_taskpolicy(bin, &["-c", "utility"]) {
                eprintln!(
                    "floodgate: warning: taskpolicy -b denied (exit {TASKPOLICY_EPERM_EXIT_CODE} / EPERM, likely sandboxed); falling back to taskpolicy -c utility"
                );
                Some(vec!["-c", "utility"])
            } else {
                eprintln!(
                    "floodgate: warning: taskpolicy -b and -c utility unavailable (likely sandboxed); executing command directly"
                );
                None
            }
        }
    }
}

fn apply_slot_env(cmd: &mut Command, slot_env: Option<&SlotEnv<'_>>) {
    if let Some(env_meta) = slot_env {
        cmd.env(ENV_ACTIVE, "1");
        cmd.env(ENV_ROLE, env_meta.role);
        if let Some(slot_id) = env_meta.slot_id {
            cmd.env(ENV_SLOT_ID, slot_id.to_string());
        }
        if let Some(epoch_ms) = env_meta.task_epoch_ms {
            cmd.env(ENV_TASK_EPOCH, epoch_ms.to_string());
        }
        for (key, value) in &env_meta.extra_env {
            match value {
                Some(val) => {
                    cmd.env(key, val);
                }
                None => {
                    cmd.env_remove(key);
                }
            }
        }
    }
}

fn send_best_effort_request(stream: &mut UnixStream, req: &ClientRequest) {
    if let Ok(mut encoded) = serde_json::to_string(req) {
        encoded.push('\n');
        let _ = stream.write_all(encoded.as_bytes());
        let _ = stream.flush();
    }
}

fn report_child_pid(stream: &mut UnixStream, pid: u32) {
    send_best_effort_request(stream, &ClientRequest::ReportChildPid { pid });
}

pub(super) fn report_exit_status(stream: &mut UnixStream, exit_code: i32) {
    send_best_effort_request(stream, &ClientRequest::ReportExitStatus { exit_code });
}

pub(super) fn spawn_and_forward_signals(
    command: &[String],
    arg0: Option<&str>,
    qos: QosTier,
    no_taskpolicy: bool,
    slot_env: Option<SlotEnv<'_>>,
    held_stream: Option<&mut UnixStream>,
) -> io::Result<i32> {
    let custom_taskpolicy = env::var_os(ENV_TASKPOLICY_BIN)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from);
    let use_taskpolicy = (cfg!(target_os = "macos") || custom_taskpolicy.is_some())
        && !no_taskpolicy
        && env::var_os("FLOODGATE_NO_TASKPOLICY").is_none_or(|v| v != "1");

    let taskpolicy_bin = custom_taskpolicy.unwrap_or_else(|| PathBuf::from("/usr/sbin/taskpolicy"));
    let taskpolicy_args = if use_taskpolicy {
        resolve_taskpolicy_invocation(&taskpolicy_bin, qos)
    } else {
        None
    };

    let build_direct = || {
        let mut c = Command::new(&command[0]);
        if let Some(name) = arg0 {
            c.arg0(name);
        }
        c.args(&command[1..]);
        c
    };

    let mut cmd = if let Some(ref tp_args) = taskpolicy_args {
        let mut c = Command::new(&taskpolicy_bin);
        c.args(tp_args);
        c.arg(&command[0]);
        c.args(&command[1..]);
        c
    } else {
        build_direct()
    };

    apply_slot_env(&mut cmd, slot_env.as_ref());

    cmd.stdin(Stdio::inherit())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit());

    let mut child = match cmd.spawn() {
        Ok(child) => child,
        Err(err)
            if taskpolicy_args.is_some()
                && (is_permission_denied(&err) || err.kind() == io::ErrorKind::NotFound) =>
        {
            eprintln!(
                "floodgate: warning: failed to launch taskpolicy ({err}); executing command directly"
            );
            let mut fallback = build_direct();
            apply_slot_env(&mut fallback, slot_env.as_ref());
            fallback
                .stdin(Stdio::inherit())
                .stdout(Stdio::inherit())
                .stderr(Stdio::inherit())
                .spawn()?
        }
        Err(err) => return Err(err),
    };
    let raw_child_pid = child.id();
    if let Some(stream) = held_stream {
        report_child_pid(stream, raw_child_pid);
    }
    let child_pid = Pid::from_raw(raw_child_pid as i32);

    let got_int = Arc::new(AtomicBool::new(false));
    let got_term = Arc::new(AtomicBool::new(false));
    let _ = signal_hook::flag::register(signal_hook::consts::SIGINT, got_int.clone());
    let _ = signal_hook::flag::register(signal_hook::consts::SIGTERM, got_term.clone());

    loop {
        if got_int.swap(false, Ordering::SeqCst) {
            let _ = kill(child_pid, Signal::SIGINT);
        }
        if got_term.swap(false, Ordering::SeqCst) {
            let _ = kill(child_pid, Signal::SIGTERM);
        }

        if let Some(status) = child.try_wait()? {
            return Ok(status_to_exit_code(status));
        }
        thread::sleep(Duration::from_millis(10));
    }
}

fn status_to_exit_code(status: std::process::ExitStatus) -> i32 {
    if let Some(code) = status.code() {
        code
    } else if let Some(sig) = status.signal() {
        128 + sig
    } else {
        1
    }
}

pub fn exit_code_from_i32(code: i32) -> ExitCode {
    ExitCode::from(code.clamp(0, 255) as u8)
}
