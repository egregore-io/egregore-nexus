//! Process facts only. The daemon checks the interactive shell, package and parent chain.
use crate::operator_provenance::{windows_arguments, windows_command_line};
use std::{
    io,
    mem::{size_of, size_of_val},
    os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle},
    path::{Path, PathBuf},
};
use windows_sys::{
    Wdk::System::Threading::{NtQueryInformationProcess, ProcessBasicInformation},
    Win32::{
        Foundation::{FILETIME, HANDLE, WAIT_TIMEOUT},
        Security::{
            GetLengthSid, GetTokenInformation, TokenSessionId, TokenUser, TOKEN_QUERY, TOKEN_USER,
        },
        System::Threading::{
            GetCurrentProcess, GetProcessTimes, OpenProcess, OpenProcessToken,
            QueryFullProcessImageNameW, WaitForSingleObject, PROCESS_BASIC_INFORMATION,
            PROCESS_NAME_WIN32, PROCESS_QUERY_LIMITED_INFORMATION, PROCESS_SYNCHRONIZE,
        },
    },
};

pub(crate) struct WindowsDesktopPeer {
    handle: OwnedHandle,
    facts: Facts,
}

#[derive(PartialEq)]
struct Facts {
    pid: u32,
    parent: u32,
    start: u64,
    user: UserSession,
    image: PathBuf,
    argv: Vec<String>,
}

#[derive(PartialEq)]
struct UserSession {
    sid: Vec<u8>,
    session: u32,
}

fn refused() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "desktop peer could not be verified",
    )
}

impl WindowsDesktopPeer {
    pub(crate) fn capture(pid: u32) -> io::Result<Self> {
        if pid == 0 {
            return Err(refused());
        }
        // SAFETY: query and synchronize only, non-inheritable.
        let raw = unsafe {
            OpenProcess(
                PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_SYNCHRONIZE,
                0,
                pid,
            )
        };
        if raw.is_null() {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: the successful open transfers one process handle.
        let handle = unsafe { OwnedHandle::from_raw_handle(raw) };
        let facts = inspect(&handle, pid)?;
        Ok(Self { handle, facts })
    }

    pub(crate) fn recheck(&self) -> io::Result<()> {
        if inspect(&self.handle, self.pid())? != self.facts {
            return Err(refused());
        }
        Ok(())
    }

    pub(crate) fn pid(&self) -> u32 {
        self.facts.pid
    }
    pub(crate) fn parent_pid(&self) -> u32 {
        self.facts.parent
    }
    pub(crate) fn start_ticks(&self) -> u64 {
        self.facts.start
    }
    pub(crate) fn session_id(&self) -> u32 {
        self.facts.user.session
    }
    pub(crate) fn image(&self) -> &Path {
        &self.facts.image
    }
    pub(crate) fn argv(&self) -> &[String] {
        &self.facts.argv
    }
}

fn user_session(process: HANDLE) -> io::Result<UserSession> {
    let mut token = std::ptr::null_mut();
    // SAFETY: process is held by the caller or is the current process pseudo-handle.
    if unsafe { OpenProcessToken(process, TOKEN_QUERY, &mut token) } == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: successful OpenProcessToken returned a new handle.
    let token = unsafe { OwnedHandle::from_raw_handle(token) };
    let mut written = 0;
    let mut session = 0u32;
    // SAFETY: TokenSessionId writes one DWORD.
    if unsafe {
        GetTokenInformation(
            token.as_raw_handle(),
            TokenSessionId,
            (&raw mut session).cast(),
            size_of::<u32>() as u32,
            &mut written,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    if written != 4 || session == u32::MAX {
        return Err(refused());
    }

    // Aligned room for TOKEN_USER and its inline SID (maximum 68 bytes).
    let mut storage = [0usize; 32];
    // SAFETY: storage is writable for the declared size and aligned for TOKEN_USER.
    if unsafe {
        GetTokenInformation(
            token.as_raw_handle(),
            TokenUser,
            storage.as_mut_ptr().cast(),
            size_of_val(&storage) as u32,
            &mut written,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    if !(size_of::<TOKEN_USER>()..=size_of_val(&storage)).contains(&(written as usize)) {
        return Err(refused());
    }
    // SAFETY: TokenUser succeeded, so the SID belongs to storage and remains valid until copied.
    let sid = unsafe {
        let ptr = (*storage.as_ptr().cast::<TOKEN_USER>()).User.Sid;
        if ptr.is_null() {
            return Err(refused());
        }
        std::slice::from_raw_parts(ptr.cast::<u8>(), GetLengthSid(ptr) as usize).to_vec()
    };
    if sid.is_empty() {
        return Err(refused());
    }
    Ok(UserSession { sid, session })
}

fn inspect(handle: &OwnedHandle, pid: u32) -> io::Result<Facts> {
    let raw = handle.as_raw_handle();
    let user = user_session(raw)?;
    // SAFETY: the process pseudo-handle needs no cleanup.
    if user != user_session(unsafe { GetCurrentProcess() })? {
        return Err(refused());
    }
    let mut basic = PROCESS_BASIC_INFORMATION::default();
    let mut written = 0;
    // SAFETY: basic is a writable native process information record.
    let status = unsafe {
        NtQueryInformationProcess(
            raw,
            ProcessBasicInformation,
            (&raw mut basic).cast(),
            size_of_val(&basic) as u32,
            &mut written,
        )
    };
    if status < 0
        || written as usize != size_of_val(&basic)
        || basic.UniqueProcessId != pid as usize
    {
        return Err(refused());
    }
    let parent = u32::try_from(basic.InheritedFromUniqueProcessId).map_err(|_| refused())?;
    let [mut created, mut exit, mut kernel, mut cpu] = [FILETIME::default(); 4];
    // SAFETY: independent writable FILETIMEs and a held process.
    if unsafe { GetProcessTimes(raw, &mut created, &mut exit, &mut kernel, &mut cpu) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let start = (u64::from(created.dwHighDateTime) << 32) | u64::from(created.dwLowDateTime);
    let mut path = vec![0u16; 32768];
    let mut len = path.len() as u32;
    // SAFETY: len is the writable capacity in UTF-16 units.
    if unsafe { QueryFullProcessImageNameW(raw, PROCESS_NAME_WIN32, path.as_mut_ptr(), &mut len) }
        == 0
    {
        return Err(io::Error::last_os_error());
    }
    let image = PathBuf::from(String::from_utf16(&path[..len as usize]).map_err(|_| refused())?);
    let line = windows_command_line(handle).ok_or_else(refused)?;
    let argv = windows_arguments(&line)
        .ok_or_else(refused)?
        .into_iter()
        .map(|arg| arg.into_string().map_err(|_| refused()))
        .collect::<io::Result<Vec<_>>>()?;
    if start == 0 || !image.is_absolute() || argv.first().is_none_or(String::is_empty) {
        return Err(refused());
    }
    // SAFETY: zero-time wait on the same held object, including after all mutable reads.
    if unsafe { WaitForSingleObject(raw, 0) } != WAIT_TIMEOUT {
        return Err(refused());
    }
    Ok(Facts {
        pid,
        parent,
        start,
        user,
        image,
        argv,
    })
}

// Keep read handles denying writes but allowing installer replacement. The
// file IDs cannot be reused while the old objects are held. A replacement
// therefore requires fresh hashes, without hashing both binaries per call.
pub(super) struct PinnedImage {
    file: std::fs::File,
    pub(super) id: (u32, u32, u32),
}

impl PinnedImage {
    pub(super) fn open(path: &Path) -> Option<Self> {
        Self::open_shared(path, true)
    }

    // An account write is short-lived. Keep this exact file in place
    // from before CreateProcess until the grant is dropped.
    pub(super) fn lock_provider(path: &Path, max_bytes: u64) -> Option<Self> {
        let image = Self::open_shared(path, false)?;
        (image.file.metadata().ok()?.len() <= max_bytes).then_some(image)
    }

    fn open_shared(path: &Path, allow_delete: bool) -> Option<Self> {
        use std::os::windows::{fs::OpenOptionsExt, io::AsRawHandle};
        use windows_sys::Win32::Storage::FileSystem::{
            GetFileInformationByHandle, BY_HANDLE_FILE_INFORMATION, FILE_ATTRIBUTE_REPARSE_POINT,
            FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_DELETE, FILE_SHARE_READ,
        };
        let file = std::fs::OpenOptions::new()
            .read(true)
            .share_mode(FILE_SHARE_READ | if allow_delete { FILE_SHARE_DELETE } else { 0 })
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)
            .ok()?;
        let mut info = BY_HANDLE_FILE_INFORMATION::default();
        // SAFETY: file owns the handle and info is writable for the call.
        if unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) } == 0
            || info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0
            || (info.nFileIndexHigh == 0 && info.nFileIndexLow == 0)
            || !file.metadata().ok()?.is_file()
        {
            return None;
        }
        Some(Self {
            file,
            id: (
                info.dwVolumeSerialNumber,
                info.nFileIndexHigh,
                info.nFileIndexLow,
            ),
        })
    }

    pub(super) fn digest(&mut self) -> Option<String> {
        use sha2::{Digest, Sha256};
        let mut hash = Sha256::new();
        let count = std::io::copy(&mut self.file, &mut hash).ok()?;
        (count != 0).then(|| hex::encode(hash.finalize()))
    }
}

// The task definition alone cannot establish which process launched this tray.
mod schedule;

// Ask the local SCM for the live Schedule service and reject a recycled PID.
fn schedule_pid() -> Option<u32> {
    use windows_sys::Win32::System::Services::*;
    let mut status = SERVICE_STATUS_PROCESS::default();
    let mut needed = 0;
    // SAFETY: local read-only SCM handles, closed once below. The output buffer
    // is the documented structure for SC_STATUS_PROCESS_INFO.
    unsafe {
        let manager = OpenSCManagerW(std::ptr::null(), std::ptr::null(), SC_MANAGER_CONNECT);
        if manager.is_null() {
            return None;
        }
        let service = OpenServiceW(manager, windows_sys::w!("Schedule"), SERVICE_QUERY_STATUS);
        CloseServiceHandle(manager);
        if service.is_null() {
            return None;
        }
        let ok = QueryServiceStatusEx(
            service,
            SC_STATUS_PROCESS_INFO,
            (&raw mut status).cast(),
            size_of_val(&status) as u32,
            &mut needed,
        );
        CloseServiceHandle(service);
        (ok != 0 && status.dwCurrentState == SERVICE_RUNNING && status.dwProcessId != 0)
            .then_some(status.dwProcessId)
    }
}

pub(super) fn scheduled_supervisor(tray: &WindowsDesktopPeer) -> Result<(), &'static str> {
    let daemon = WindowsDesktopPeer::capture(std::process::id())
        .map_err(|_| "tray daemon identity unavailable")?;
    if tray.session_id() == 0
        || daemon.parent_pid() != tray.pid()
        || daemon.start_ticks() <= tray.start_ticks()
    {
        return Err("tray daemon parent mismatch");
    }
    let pid = schedule_pid().ok_or("tray Schedule service unavailable")?;
    if tray.parent_pid() != pid {
        return Err("tray Schedule parent mismatch");
    }
    // SAFETY: process metadata only. A successful open transfers ownership.
    let raw = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
    let handle = if raw.is_null() {
        // SAFETY: read the calling thread error before any other Windows API.
        let error = unsafe { windows_sys::Win32::Foundation::GetLastError() };
        if error != windows_sys::Win32::Foundation::ERROR_ACCESS_DENIED {
            tracing::warn!(win32_error = error, "Schedule process handle unavailable");
            return Err("tray Schedule process unavailable");
        }
        // Access denial is expected for an interactive user. Only the log is
        // once per daemon. The live identity checks still run on every call.
        static REPORTED: std::sync::Once = std::sync::Once::new();
        REPORTED.call_once(|| {
            tracing::info!(
                win32_error = error,
                "Checking Schedule creation time with system snapshots"
            );
        });
        None
    } else {
        // SAFETY: OpenProcess returned a new, non-null handle.
        Some(unsafe { OwnedHandle::from_raw_handle(raw) })
    };
    let birth = schedule::snapshot(pid, tray, &daemon).ok_or("tray Schedule snapshot invalid")?;
    if let Some(handle) = handle.as_ref() {
        let [mut created, mut exit, mut kernel, mut cpu] = [FILETIME::default(); 4];
        // SAFETY: held process handle and four writable, independent FILETIMEs.
        if unsafe {
            GetProcessTimes(
                handle.as_raw_handle(),
                &mut created,
                &mut exit,
                &mut kernel,
                &mut cpu,
            )
        } == 0
        {
            return Err("tray Schedule creation time unavailable");
        }
        let ticks = (u64::from(created.dwHighDateTime) << 32) | u64::from(created.dwLowDateTime);
        if ticks != birth {
            return Err("tray Schedule creation time mismatch");
        }
    }
    if schedule_pid() != Some(pid) || schedule::snapshot(pid, tray, &daemon) != Some(birth) {
        return Err("tray Schedule generation changed");
    }
    if schedule_pid() != Some(pid) {
        return Err("tray Schedule identity changed");
    }
    Ok(())
}
