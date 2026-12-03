//! The pidfile locates a possible daemon. The singleton flock proves its home and the
//! pidfd keeps that process identity stable through the graceful and forced stop.
use std::fs;
use std::io;
use std::os::fd::OwnedFd;
use std::os::unix::fs::MetadataExt;
use std::time::Instant;

use rustix::event::{poll, PollFd, PollFlags, Timespec};
use rustix::io::Errno;
use rustix::process::{pidfd_open, pidfd_send_signal, Pid, PidfdFlags, Signal};

use super::{read_pid, DaemonPaths, DEFAULT_STOP_GRACE, FORCE_STOP_GRACE};

pub(super) struct Owner {
    pub(super) pid: u32,
    handle: OwnedFd,
}

impl Owner {
    pub(super) fn for_home(paths: &DaemonPaths) -> io::Result<Option<Self>> {
        let Some(pid) = read_pid(&paths.pid_file)? else {
            return Ok(None);
        };
        let process = i32::try_from(pid)
            .ok()
            .and_then(Pid::from_raw)
            .ok_or_else(|| io::Error::other("invalid daemon PID"))?;
        let handle = match pidfd_open(process, PidfdFlags::empty()) {
            Ok(handle) => handle,
            Err(Errno::SRCH) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let metadata = fs::symlink_metadata(&paths.lock_file)?;
        if metadata.is_file() && metadata.nlink() == 1 {
            let id = format!(
                "{:02x}:{:02x}:{}",
                libc::major(metadata.dev()),
                libc::minor(metadata.dev()),
                metadata.ino()
            );
            let pid_text = pid.to_string();
            let locks = fs::read_to_string("/proc/locks")?;
            for line in locks.lines() {
                // Skip the kernel's lock index. Pending locks have an extra "->" field.
                if line
                    .split_ascii_whitespace()
                    .skip(1)
                    .eq(["FLOCK", "ADVISORY", "WRITE", &pid_text, &id, "0", "EOF"])
                {
                    return Ok(Some(Self { pid, handle }));
                }
            }
        }
        Err(io::Error::other(format!(
            "PID {pid} does not own the singleton lock for {}",
            paths.home.display()
        )))
    }

    /// A detached daemon can inherit another service's environment. On modern systemd
    /// SYSTEMD_EXEC_PID identifies the process actually exec'd by the manager.
    pub(super) fn systemd_invocation(&self) -> io::Result<Option<String>> {
        let environment = fs::read(format!("/proc/{}/environ", self.pid))?;
        let mut invocation = None;
        for entry in environment.split(|byte| *byte == 0) {
            if let Some(pid) = entry.strip_prefix(b"SYSTEMD_EXEC_PID=") {
                if pid != self.pid.to_string().as_bytes() {
                    return Ok(None);
                }
            }
            if let Some(id) = entry.strip_prefix(b"INVOCATION_ID=") {
                if id.len() == 32 && id.iter().all(u8::is_ascii_hexdigit) {
                    invocation = std::str::from_utf8(id).ok().map(str::to_owned);
                }
            }
        }
        Ok(invocation)
    }

    fn signal(&self, signal: Signal) -> io::Result<()> {
        match pidfd_send_signal(&self.handle, signal) {
            Ok(()) | Err(Errno::SRCH) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    pub(super) fn kill_if_running(&self) -> io::Result<()> {
        self.signal(Signal::KILL)
    }

    pub(super) fn stop(&self, force: bool) -> io::Result<()> {
        self.signal(Signal::TERM)?;
        let grace = if force {
            FORCE_STOP_GRACE
        } else {
            DEFAULT_STOP_GRACE
        };
        let deadline = Instant::now() + grace;
        let mut watch = [PollFd::new(&self.handle, PollFlags::IN)];
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let timeout = Timespec::try_from(remaining).expect("bounded stop timeout");
            match poll(&mut watch, Some(&timeout)) {
                Ok(0) if force => return self.kill_if_running(),
                Ok(_) => return Ok(()),
                Err(Errno::INTR) => continue,
                Err(error) => return Err(error.into()),
            }
        }
    }
}
