use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

#[cfg(unix)]
use std::path::{Path, PathBuf};
#[cfg(unix)]
use tokio::net::{UnixListener, UnixStream};

#[cfg(windows)]
use tokio::net::windows::named_pipe::{
    ClientOptions, NamedPipeClient, NamedPipeServer, PipeMode, ServerOptions,
};

/// Cross-platform local IPC stream (Unix domain socket on Unix, Named Pipe on Windows).
pub enum MuxStream {
    #[cfg(unix)]
    Unix(UnixStream),
    #[cfg(windows)]
    ServerPipe(NamedPipeServer),
    #[cfg(windows)]
    ClientPipe(NamedPipeClient),
}

impl MuxStream {
    pub async fn connect(path: &str) -> io::Result<Self> {
        #[cfg(unix)]
        {
            Ok(Self::Unix(UnixStream::connect(path).await?))
        }
        #[cfg(windows)]
        {
            let client = ClientOptions::new().open(path)?;
            Ok(Self::ClientPipe(client))
        }
    }

    /// Return the kernel-attested peer PID (`SO_PEERCRED` / `LOCAL_PEERPID`) when available.
    pub fn peer_pid(&self) -> Option<u32> {
        #[cfg(unix)]
        {
            match self {
                Self::Unix(s) => s
                    .peer_cred()
                    .ok()
                    .and_then(|cred| cred.pid())
                    .and_then(|pid| u32::try_from(pid).ok())
                    .filter(|&pid| pid > 0),
            }
        }
        #[cfg(not(unix))]
        {
            None
        }
    }
}

impl AsyncRead for MuxStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match &mut *self {
            #[cfg(unix)]
            Self::Unix(s) => Pin::new(s).poll_read(cx, buf),
            #[cfg(windows)]
            Self::ServerPipe(s) => Pin::new(s).poll_read(cx, buf),
            #[cfg(windows)]
            Self::ClientPipe(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for MuxStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match &mut *self {
            #[cfg(unix)]
            Self::Unix(s) => Pin::new(s).poll_write(cx, buf),
            #[cfg(windows)]
            Self::ServerPipe(s) => Pin::new(s).poll_write(cx, buf),
            #[cfg(windows)]
            Self::ClientPipe(s) => Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut *self {
            #[cfg(unix)]
            Self::Unix(s) => Pin::new(s).poll_flush(cx),
            #[cfg(windows)]
            Self::ServerPipe(s) => Pin::new(s).poll_flush(cx),
            #[cfg(windows)]
            Self::ClientPipe(s) => Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut *self {
            #[cfg(unix)]
            Self::Unix(s) => Pin::new(s).poll_shutdown(cx),
            #[cfg(windows)]
            Self::ServerPipe(s) => Pin::new(s).poll_shutdown(cx),
            #[cfg(windows)]
            Self::ClientPipe(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

/// Read-only probe result for a local `mux-host` IPC endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SocketOwnerProbe {
    /// No socket/pipe exists, or the socket exists with no active listener.
    NoListener,
    /// A live listener accepted a probe connection on the socket/pipe.
    ActiveListener,
    /// The path is a non-socket file or could not be safely verified as dead.
    Indeterminate(String),
}

#[cfg(unix)]
fn probe_unix_socket_nonblocking(socket_path: &Path) -> SocketOwnerProbe {
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::FileTypeExt;

    match std::fs::symlink_metadata(socket_path) {
        Ok(meta) => {
            if !meta.file_type().is_socket() {
                return SocketOwnerProbe::Indeterminate(format!(
                    "non-socket path exists at {}",
                    socket_path.display()
                ));
            }
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => return SocketOwnerProbe::NoListener,
        Err(err) => {
            return SocketOwnerProbe::Indeterminate(format!(
                "unable to stat mux socket {}: {err}",
                socket_path.display()
            ));
        }
    }

    let bytes = socket_path.as_os_str().as_bytes();
    // SAFETY: sockaddr_un is POD and zero-initialized before populating fields.
    let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
    if bytes.is_empty() || bytes.contains(&0) || bytes.len() >= addr.sun_path.len() {
        return SocketOwnerProbe::Indeterminate(format!(
            "unable to verify mux socket {}: path too long or invalid",
            socket_path.display()
        ));
    }
    addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
    for (dst, &src) in addr.sun_path.iter_mut().zip(bytes.iter()) {
        *dst = src as libc::c_char;
    }
    let sun_path_offset =
        (std::ptr::addr_of!(addr.sun_path) as usize) - (std::ptr::addr_of!(addr) as usize);
    let addr_len = (sun_path_offset + bytes.len() + 1) as libc::socklen_t;

    struct FdGuard(libc::c_int);
    impl Drop for FdGuard {
        fn drop(&mut self) {
            // SAFETY: FdGuard uniquely owns this open file descriptor.
            unsafe {
                libc::close(self.0);
            }
        }
    }

    // SAFETY: standard POSIX socket(2) call with validated AF_UNIX/SOCK_STREAM constants.
    let fd = unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_STREAM, 0) };
    if fd < 0 {
        return SocketOwnerProbe::Indeterminate(format!(
            "unable to verify mux socket {}: {}",
            socket_path.display(),
            io::Error::last_os_error()
        ));
    }
    let _fd = FdGuard(fd);
    // SAFETY: fd is a valid open socket descriptor owned by _fd.
    let _ = unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) };
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL, 0) };
    if flags < 0 {
        return SocketOwnerProbe::Indeterminate(format!(
            "unable to verify mux socket {}: {}",
            socket_path.display(),
            io::Error::last_os_error()
        ));
    }
    if unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
        return SocketOwnerProbe::Indeterminate(format!(
            "unable to verify mux socket {}: {}",
            socket_path.display(),
            io::Error::last_os_error()
        ));
    }

    // SAFETY: addr is a zero-initialized, NUL-terminated sockaddr_un of length addr_len.
    let rc = unsafe {
        libc::connect(
            fd,
            std::ptr::addr_of!(addr).cast::<libc::sockaddr>(),
            addr_len,
        )
    };
    if rc == 0 {
        return SocketOwnerProbe::ActiveListener;
    }
    let err = io::Error::last_os_error();
    if matches!(
        err.kind(),
        io::ErrorKind::ConnectionRefused | io::ErrorKind::NotFound
    ) {
        return SocketOwnerProbe::NoListener;
    }
    if err.kind() == io::ErrorKind::WouldBlock || err.raw_os_error() == Some(libc::EINPROGRESS) {
        return SocketOwnerProbe::Indeterminate(format!(
            "mux socket listener backlog full / nonblocking connect would block: {}",
            socket_path.display()
        ));
    }
    SocketOwnerProbe::Indeterminate(format!(
        "unable to verify mux socket {}: {err}",
        socket_path.display()
    ))
}

/// Read-only probe of whether a local `mux-host` socket/pipe currently has a live listener.
///
/// Never creates directories, modifies files, or deletes stale sockets.
pub fn probe_socket_owner(path: &str) -> SocketOwnerProbe {
    #[cfg(unix)]
    {
        probe_unix_socket_nonblocking(Path::new(path))
    }
    #[cfg(windows)]
    {
        match ClientOptions::new().open(path) {
            Ok(_) => SocketOwnerProbe::ActiveListener,
            Err(err) if err.kind() == io::ErrorKind::NotFound => SocketOwnerProbe::NoListener,
            Err(err) => {
                SocketOwnerProbe::Indeterminate(format!("unable to probe mux pipe {path}: {err}"))
            }
        }
    }
}

/// Cross-platform local IPC listener (`0600` Unix socket on Unix, Named Pipe server on Windows).
pub struct MuxListener {
    #[cfg(unix)]
    listener: UnixListener,
    #[cfg(unix)]
    socket_path: PathBuf,
    #[cfg(unix)]
    bound_identity: Option<(u64, u64)>,
    #[cfg(windows)]
    pipe_name: String,
    #[cfg(windows)]
    next_server: Option<NamedPipeServer>,
}

impl MuxListener {
    pub fn bind(path: &str) -> io::Result<Self> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
            let socket_path = PathBuf::from(path);
            if let Some(parent) = socket_path.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            if let Ok(meta) = std::fs::symlink_metadata(&socket_path) {
                if !meta.file_type().is_socket() {
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        format!(
                            "refusing to overwrite non-socket path {}",
                            socket_path.display()
                        ),
                    ));
                }
                // Refuse to clobber a live or indeterminate listener; only clean up a stale dead socket file.
                match probe_unix_socket_nonblocking(&socket_path) {
                    SocketOwnerProbe::NoListener => {
                        let _ = std::fs::remove_file(&socket_path);
                    }
                    SocketOwnerProbe::ActiveListener => {
                        return Err(io::Error::new(
                            io::ErrorKind::AddrInUse,
                            format!(
                                "mux socket already has an active listener: {}",
                                socket_path.display()
                            ),
                        ));
                    }
                    SocketOwnerProbe::Indeterminate(reason) => {
                        return Err(io::Error::new(io::ErrorKind::AddrInUse, reason));
                    }
                }
            }
            let listener = UnixListener::bind(&socket_path)?;
            let _ = std::fs::set_permissions(&socket_path, std::fs::Permissions::from_mode(0o600));
            let bound_identity = std::fs::symlink_metadata(&socket_path)
                .ok()
                .map(|m| (m.dev(), m.ino()));
            Ok(Self {
                listener,
                socket_path,
                bound_identity,
            })
        }
        #[cfg(windows)]
        {
            let server = ServerOptions::new()
                .pipe_mode(PipeMode::Byte)
                .first_pipe_instance(true)
                .create(path)?;
            Ok(Self {
                pipe_name: path.to_owned(),
                next_server: Some(server),
            })
        }
    }

    pub async fn accept(&mut self) -> io::Result<MuxStream> {
        #[cfg(unix)]
        {
            let (stream, _) = self.listener.accept().await?;
            Ok(MuxStream::Unix(stream))
        }
        #[cfg(windows)]
        {
            let server = match self.next_server.take() {
                Some(s) => s,
                None => ServerOptions::new()
                    .pipe_mode(PipeMode::Byte)
                    .create(&self.pipe_name)?,
            };
            server.connect().await?;
            // Immediately arm the next pipe instance so concurrent clients never hit PIPE_BUSY.
            self.next_server = ServerOptions::new()
                .pipe_mode(PipeMode::Byte)
                .create(&self.pipe_name)
                .ok();
            Ok(MuxStream::ServerPipe(server))
        }
    }
}

#[cfg(unix)]
impl Drop for MuxListener {
    fn drop(&mut self) {
        use std::os::unix::fs::MetadataExt;
        // Only unlink if the path still refers to the exact socket inode we bound.
        if let (Some((dev, ino)), Ok(meta)) = (
            self.bound_identity,
            std::fs::symlink_metadata(&self.socket_path),
        ) {
            if (meta.dev(), meta.ino()) == (dev, ino) {
                let _ = std::fs::remove_file(&self.socket_path);
            }
        }
    }
}
