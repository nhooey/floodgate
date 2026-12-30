use crate::core::{compute_jobserver_delta, compute_leaked_tokens};
use crate::paths::ensure_runtime_dir;
use crate::protocol::JobserverStatus;
use nix::fcntl::{OFlag, open};
use nix::sys::stat::Mode;
use nix::unistd::mkfifo;
use std::fs;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::path::{Path, PathBuf};
use std::time::Duration;

const DEFAULT_LEAK_GRACE_MS: u64 = 3_000;

/// GNU Make 4.4 FIFO jobserver (`--jobserver-auth=fifo:<path>`) with dynamic token sizing
/// and dead-holder token recovery.
pub struct FifoJobserver {
    path: PathBuf,
    read_fd: OwnedFd,
    write_fd: OwnedFd,
    pool_size: usize,
    target: usize,
    leak_observed_since_ms: Option<u64>,
    leak_grace_ms: u64,
}

impl FifoJobserver {
    pub fn create(path: PathBuf, initial_tokens: usize) -> io::Result<Self> {
        if let Some(parent) = path.parent() {
            ensure_runtime_dir(parent)?;
        }
        if path.exists() {
            fs::remove_file(&path)?;
        }
        mkfifo(&path, Mode::from_bits_truncate(0o600)).map_err(io::Error::from)?;

        // Open O_RDONLY | O_NONBLOCK first, then O_WRONLY | O_NONBLOCK so both ends stay open
        // (POSIX-compliant on macOS and Linux; avoids O_RDWR FIFO quirks with FIONREAD).
        let raw_read_fd = open(
            &path,
            OFlag::O_RDONLY | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC,
            Mode::empty(),
        )
        .map_err(io::Error::from)?;
        let read_fd = unsafe { OwnedFd::from_raw_fd(raw_read_fd) };

        let raw_write_fd = open(
            &path,
            OFlag::O_WRONLY | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC,
            Mode::empty(),
        )
        .map_err(io::Error::from)?;
        let write_fd = unsafe { OwnedFd::from_raw_fd(raw_write_fd) };

        let target = initial_tokens.max(1);
        let mut js = Self {
            path,
            read_fd,
            write_fd,
            pool_size: 0,
            target,
            leak_observed_since_ms: None,
            leak_grace_ms: DEFAULT_LEAK_GRACE_MS,
        };
        js.resize(target)?;
        Ok(js)
    }

    pub fn with_leak_grace(mut self, grace: Duration) -> Self {
        self.leak_grace_ms = u64::try_from(grace.as_millis()).unwrap_or(u64::MAX);
        self
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn pool_size(&self) -> usize {
        self.pool_size
    }

    /// Adjust the token pool toward `new_target` without ever blocking.
    /// When shrinking while tokens are checked out, drains whatever is currently available
    /// and continues draining on subsequent ticks as tokens are returned.
    pub fn resize(&mut self, new_target: usize) -> io::Result<()> {
        let target = new_target.max(1);
        self.target = target;
        let delta = compute_jobserver_delta(self.pool_size, target);

        if delta > 0 {
            let written = self.write_tokens(delta as usize)?;
            self.pool_size += written;
        } else if delta < 0 {
            let drained = self.drain_tokens((-delta) as usize)?;
            self.pool_size = self.pool_size.saturating_sub(drained);
        }
        Ok(())
    }

    /// Recover leaked tokens if no build processes are alive for at least `leak_grace_ms`
    /// on the injected monotonic millisecond clock.
    pub fn check_and_recover_leaks(
        &mut self,
        active_build_processes: usize,
        now_ms: u64,
    ) -> io::Result<usize> {
        let readable = self.readable_tokens();
        self.recover_leaks_given_readable(readable, active_build_processes, now_ms)
    }

    /// Recover leaked tokens while invoking `count_active_builds` ONLY when
    /// `readable_tokens() < pool_size`, avoiding OS process scans on idle ticks.
    pub fn check_and_recover_leaks_with<F>(
        &mut self,
        now_ms: u64,
        count_active_builds: F,
    ) -> io::Result<usize>
    where
        F: FnOnce() -> usize,
    {
        let readable = self.readable_tokens();
        if readable >= self.pool_size {
            self.leak_observed_since_ms = None;
            return Ok(0);
        }
        let active_build_processes = count_active_builds();
        self.recover_leaks_given_readable(readable, active_build_processes, now_ms)
    }

    fn recover_leaks_given_readable(
        &mut self,
        readable: usize,
        active_build_processes: usize,
        now_ms: u64,
    ) -> io::Result<usize> {
        let leaked = compute_leaked_tokens(self.pool_size, readable, active_build_processes);

        if leaked == 0 {
            self.leak_observed_since_ms = None;
            return Ok(0);
        }

        match self.leak_observed_since_ms {
            None => {
                self.leak_observed_since_ms = Some(now_ms);
                Ok(0)
            }
            Some(since_ms) if now_ms.saturating_sub(since_ms) >= self.leak_grace_ms => {
                let written = self.write_tokens(leaked)?;
                self.leak_observed_since_ms = None;
                Ok(written)
            }
            Some(_) => Ok(0),
        }
    }

    pub fn readable_tokens(&self) -> usize {
        let mut bytes: libc::c_int = 0;
        let rc = unsafe { libc::ioctl(self.read_fd.as_raw_fd(), libc::FIONREAD, &mut bytes) };
        if rc == 0 && bytes >= 0 {
            return bytes as usize;
        }
        let mut st: libc::stat = unsafe { std::mem::zeroed() };
        let fstat_rc = unsafe { libc::fstat(self.read_fd.as_raw_fd(), &mut st) };
        if fstat_rc == 0 && st.st_size >= 0 {
            st.st_size as usize
        } else {
            0
        }
    }

    pub fn status(&self, cap_override: Option<usize>) -> JobserverStatus {
        let available = self.readable_tokens().min(self.pool_size);
        let in_use = self.pool_size.saturating_sub(available);
        JobserverStatus {
            in_use,
            available,
            target: self.target,
            pool_size: self.pool_size,
            cap_override,
        }
    }

    fn write_tokens(&self, count: usize) -> io::Result<usize> {
        if count == 0 {
            return Ok(0);
        }
        let buf = vec![b'+'; count];
        let mut total = 0;
        while total < count {
            let n = unsafe {
                libc::write(
                    self.write_fd.as_raw_fd(),
                    buf[total..].as_ptr().cast(),
                    count - total,
                )
            };
            if n > 0 {
                total += n as usize;
            } else if n < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::WouldBlock {
                    break;
                }
                return Err(err);
            } else {
                break;
            }
        }
        Ok(total)
    }

    fn drain_tokens(&self, count: usize) -> io::Result<usize> {
        if count == 0 {
            return Ok(0);
        }
        let mut buf = vec![0u8; count];
        let mut total = 0;
        while total < count {
            let n = unsafe {
                libc::read(
                    self.read_fd.as_raw_fd(),
                    buf[total..].as_mut_ptr().cast(),
                    count - total,
                )
            };
            if n > 0 {
                total += n as usize;
            } else if n < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::WouldBlock {
                    break;
                }
                return Err(err);
            } else {
                break;
            }
        }
        Ok(total)
    }
}

impl Drop for FifoJobserver {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn leak_check_skips_process_scan_when_all_tokens_readable_and_recovers_on_monotonic_clock() {
        let tmp = tempfile::tempdir().unwrap();
        let fifo_path = tmp.path().join("jobserver.fifo");
        let mut js = FifoJobserver::create(fifo_path, 4)
            .unwrap()
            .with_leak_grace(Duration::from_millis(500));

        assert_eq!(js.pool_size(), 4);
        assert_eq!(js.readable_tokens(), 4);

        let scan_calls = AtomicUsize::new(0);
        let recovered = js
            .check_and_recover_leaks_with(1_000, || {
                scan_calls.fetch_add(1, Ordering::SeqCst);
                0
            })
            .unwrap();
        assert_eq!(recovered, 0);
        assert_eq!(scan_calls.load(Ordering::SeqCst), 0);

        // Drain 2 tokens to simulate a dead build worker leaking tokens.
        assert_eq!(js.drain_tokens(2).unwrap(), 2);
        assert_eq!(js.readable_tokens(), 2);

        // First observation starts grace window at t=1_000.
        let r1 = js
            .check_and_recover_leaks_with(1_000, || {
                scan_calls.fetch_add(1, Ordering::SeqCst);
                0
            })
            .unwrap();
        assert_eq!(r1, 0);
        assert_eq!(scan_calls.load(Ordering::SeqCst), 1);

        // Still inside 500ms grace at t=1_499.
        let r2 = js
            .check_and_recover_leaks_with(1_499, || {
                scan_calls.fetch_add(1, Ordering::SeqCst);
                0
            })
            .unwrap();
        assert_eq!(r2, 0);
        assert_eq!(scan_calls.load(Ordering::SeqCst), 2);

        // Grace elapsed at t=1_500 -> 2 tokens replenished.
        let r3 = js
            .check_and_recover_leaks_with(1_500, || {
                scan_calls.fetch_add(1, Ordering::SeqCst);
                0
            })
            .unwrap();
        assert_eq!(r3, 2);
        assert_eq!(scan_calls.load(Ordering::SeqCst), 3);
        assert_eq!(js.readable_tokens(), 4);

        // Back to full pool -> zero scans on subsequent idle checks.
        let r4 = js
            .check_and_recover_leaks_with(2_000, || {
                scan_calls.fetch_add(1, Ordering::SeqCst);
                0
            })
            .unwrap();
        assert_eq!(r4, 0);
        assert_eq!(scan_calls.load(Ordering::SeqCst), 3);
    }
}
