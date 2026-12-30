use crate::support::{FakeTelemetry, start_test_daemon, wait_for_status};
use floodgate::client::{DaemonStatusRead, read_status, send_override_update};
use nix::fcntl::{OFlag, open};
use nix::sys::stat::Mode;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use tempfile::TempDir;

#[test]
fn jobserver_fifo_token_pool_resizes_and_recovers_leaked_tokens() {
    let tmp = TempDir::new().unwrap();
    let telemetry = FakeTelemetry::nominal();
    telemetry.set_active_builds(1);
    let (paths, handle) = start_test_daemon(&tmp, telemetry.clone(), 2);

    let raw_fd = open(
        &paths.jobserver_fifo,
        OFlag::O_RDWR | OFlag::O_NONBLOCK,
        Mode::empty(),
    )
    .expect("open jobserver fifo");
    let fd = unsafe { OwnedFd::from_raw_fd(raw_fd) };

    let mut buf = [0u8; 2];
    let n = unsafe { libc::read(fd.as_raw_fd(), buf.as_mut_ptr().cast(), buf.len()) };
    assert_eq!(n, 2, "should acquire 2 tokens from initial pool of 10");

    wait_for_status(&handle, &paths, |s| {
        s.jobserver.available == 8 && s.jobserver.in_use == 2
    });

    telemetry.set_active_builds(0);

    wait_for_status(&handle, &paths, |s| {
        s.jobserver.available == 10 && s.jobserver.in_use == 0
    });

    let resp = send_override_update(
        &paths.socket_path,
        None,
        Some(3),
        Vec::new(),
        Some(60_000),
        "test".to_string(),
        "shrink jobserver tokens".to_string(),
    )
    .unwrap();
    assert_eq!(resp.jobserver_token_target, 3);
    if let DaemonStatusRead::Online(s) = read_status(&paths) {
        assert_eq!(s.jobserver.pool_size, 3);
        assert_eq!(s.jobserver.available, 3);
    } else {
        panic!("expected online status");
    }

    drop(fd);
    handle.stop().unwrap();
}
