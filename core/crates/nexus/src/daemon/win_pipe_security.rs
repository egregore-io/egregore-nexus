//! Owner-only security descriptors for Windows local named pipes.

/// Build an SDDL string with a protected DACL granting `GENERIC_ALL` exclusively to `user_sid`.
#[allow(dead_code)]
pub(crate) fn owner_only_pipe_sddl(user_sid: &str) -> String {
    format!("D:P(A;;GA;;;{user_sid})")
}

/// Build an SDDL string with a protected inheritable DACL granting `GENERIC_ALL` exclusively to
/// `user_sid`, blocking inherited entries from parent directories (such as a user home folder).
#[allow(dead_code)]
pub(crate) fn owner_only_dir_sddl(user_sid: &str) -> String {
    format!("D:P(A;OICI;GA;;;{user_sid})")
}

/// Return `true` only when `file_owner` equals the current token's user SID or default owner SID.
#[allow(dead_code)]
pub(crate) fn owner_sid_matches_token(
    file_owner: &[u8],
    token_user: &[u8],
    token_owner: &[u8],
) -> bool {
    !file_owner.is_empty() && (file_owner == token_user || file_owner == token_owner)
}

#[cfg(windows)]
mod imp {
    use windows_sys::Win32::Foundation::{
        CloseHandle, GetLastError, LocalFree, ERROR_ALREADY_EXISTS, ERROR_INSUFFICIENT_BUFFER,
        ERROR_SUCCESS, HANDLE, INVALID_HANDLE_VALUE,
    };
    use windows_sys::Win32::Security::Authorization::{
        ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW,
        GetSecurityInfo, SetSecurityInfo, SDDL_REVISION_1, SE_FILE_OBJECT,
    };
    use windows_sys::Win32::Security::{
        GetLengthSid, GetSecurityDescriptorDacl, GetTokenInformation, IsValidSid, TokenOwner,
        TokenUser, ACL, DACL_SECURITY_INFORMATION, OWNER_SECURITY_INFORMATION,
        PROTECTED_DACL_SECURITY_INFORMATION, PSECURITY_DESCRIPTOR, PSID, SECURITY_ATTRIBUTES,
        TOKEN_OWNER, TOKEN_QUERY, TOKEN_USER,
    };
    use windows_sys::Win32::Storage::FileSystem::{
        CreateDirectoryW, CreateFileW, GetFileInformationByHandle, BY_HANDLE_FILE_INFORMATION,
        FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_BACKUP_SEMANTICS,
        FILE_FLAG_OPEN_REPARSE_POINT, FILE_READ_ATTRIBUTES, FILE_SHARE_DELETE, FILE_SHARE_READ,
        FILE_SHARE_WRITE, OPEN_EXISTING, READ_CONTROL, WRITE_DAC,
    };
    use windows_sys::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};

    use super::{owner_only_dir_sddl, owner_only_pipe_sddl, owner_sid_matches_token};

    struct OwnedHandle(HANDLE);

    impl Drop for OwnedHandle {
        fn drop(&mut self) {
            if !self.0.is_null() {
                // SAFETY: `OwnedHandle` exclusively owns a valid Win32 handle.
                unsafe {
                    CloseHandle(self.0);
                }
            }
        }
    }

    struct LocalAllocPtr(*mut core::ffi::c_void);

    impl Drop for LocalAllocPtr {
        fn drop(&mut self) {
            if !self.0.is_null() {
                // SAFETY: `LocalAllocPtr` exclusively owns memory allocated via `LocalAlloc`.
                unsafe {
                    LocalFree(self.0);
                }
            }
        }
    }

    /// RAII wrapper around a self-relative Windows security descriptor granting access only to
    /// the current process user SID.
    pub(crate) struct OwnerOnlySecurityDescriptor {
        sd: PSECURITY_DESCRIPTOR,
    }

    impl Drop for OwnerOnlySecurityDescriptor {
        fn drop(&mut self) {
            if !self.sd.is_null() {
                // SAFETY: `ConvertStringSecurityDescriptorToSecurityDescriptorW` allocates `sd`
                // with `LocalAlloc` and transfers ownership to this wrapper.
                unsafe {
                    LocalFree(self.sd);
                }
            }
        }
    }

    impl OwnerOnlySecurityDescriptor {
        pub(crate) fn for_current_user() -> std::io::Result<Self> {
            let sid = current_process_user_sid()?;
            let sddl = owner_only_pipe_sddl(&sid);
            Self::from_sddl(&sddl)
        }

        pub(crate) fn for_current_user_dir() -> std::io::Result<Self> {
            let sid = current_process_user_sid()?;
            let sddl = owner_only_dir_sddl(&sid);
            Self::from_sddl(&sddl)
        }

        fn dacl_ptr(&self) -> std::io::Result<*mut ACL> {
            let mut present = 0i32;
            let mut dacl: *mut ACL = std::ptr::null_mut();
            let mut defaulted = 0i32;
            // SAFETY: `self.sd` is a valid security descriptor owned by `Self`.
            let ok = unsafe {
                GetSecurityDescriptorDacl(self.sd, &mut present, &mut dacl, &mut defaulted)
            };
            if ok == 0 || present == 0 || dacl.is_null() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "owner-only directory security descriptor missing DACL",
                ));
            }
            Ok(dacl)
        }

        fn from_sddl(sddl: &str) -> std::io::Result<Self> {
            let wide: Vec<u16> = sddl.encode_utf16().chain(std::iter::once(0)).collect();
            let mut sd: PSECURITY_DESCRIPTOR = std::ptr::null_mut();
            // SAFETY: `wide` is NUL-terminated UTF-16 and `sd` points to writable stack storage.
            // On success, ownership of the `LocalAlloc`-allocated descriptor passes to `Self`.
            let ok = unsafe {
                ConvertStringSecurityDescriptorToSecurityDescriptorW(
                    wide.as_ptr(),
                    SDDL_REVISION_1,
                    &mut sd,
                    std::ptr::null_mut(),
                )
            };
            if ok == 0 || sd.is_null() {
                return Err(std::io::Error::last_os_error());
            }
            Ok(Self { sd })
        }

        pub(crate) fn as_security_attributes(&self) -> SECURITY_ATTRIBUTES {
            SECURITY_ATTRIBUTES {
                nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
                lpSecurityDescriptor: self.sd,
                bInheritHandle: 0,
            }
        }
    }

    fn current_process_user_sid() -> std::io::Result<String> {
        let mut raw_token: HANDLE = std::ptr::null_mut();
        // SAFETY: `GetCurrentProcess` returns the pseudo-handle for this process and `raw_token`
        // points to writable stack storage. On success, `OwnedHandle` closes the handle once.
        let opened = unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut raw_token) };
        if opened == 0 {
            return Err(std::io::Error::last_os_error());
        }
        let token = OwnedHandle(raw_token);

        let mut required_len: u32 = 0;
        // SAFETY: probing the required buffer size with a null pointer and zero length.
        let _ = unsafe {
            GetTokenInformation(
                token.0,
                TokenUser,
                std::ptr::null_mut(),
                0,
                &mut required_len,
            )
        };
        // SAFETY: reads this thread's last error set by `GetTokenInformation` above.
        let last_err = unsafe { GetLastError() };
        if required_len == 0 || last_err != ERROR_INSUFFICIENT_BUFFER {
            return Err(std::io::Error::from_raw_os_error(last_err as i32));
        }

        let words = (required_len as usize).div_ceil(std::mem::size_of::<u64>());
        let mut buf: Vec<u64> = vec![0u64; words];
        // SAFETY: `buf` is 8-byte aligned and provides at least `required_len` writable bytes.
        let ok = unsafe {
            GetTokenInformation(
                token.0,
                TokenUser,
                buf.as_mut_ptr().cast(),
                required_len,
                &mut required_len,
            )
        };
        if ok == 0 {
            return Err(std::io::Error::last_os_error());
        }

        // SAFETY: `GetTokenInformation(TokenUser)` succeeded and populated a `TOKEN_USER` header
        // at the start of `buf`.
        let token_user = unsafe { &*(buf.as_ptr().cast::<TOKEN_USER>()) };
        sid_to_string(token_user.User.Sid).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "process user SID could not be formatted",
            )
        })
    }

    fn sid_to_string(sid: PSID) -> Option<String> {
        if sid.is_null() || unsafe { IsValidSid(sid) } == 0 {
            return None;
        }
        let mut raw_sid_str: *mut u16 = std::ptr::null_mut();
        // SAFETY: `sid` was validated above; on success `ConvertSidToStringSidW` allocates a
        // NUL-terminated UTF-16 string via `LocalAlloc`.
        let converted = unsafe { ConvertSidToStringSidW(sid, &mut raw_sid_str) };
        if converted == 0 || raw_sid_str.is_null() {
            return None;
        }
        let _sid_guard = LocalAllocPtr(raw_sid_str.cast());
        let mut len = 0usize;
        // SAFETY: `ConvertSidToStringSidW` guarantees a NUL-terminated UTF-16 buffer.
        unsafe {
            while *raw_sid_str.add(len) != 0 {
                len += 1;
            }
            String::from_utf16(std::slice::from_raw_parts(raw_sid_str, len)).ok()
        }
    }

    fn query_token_buf(token: HANDLE, class: i32) -> std::io::Result<Vec<u64>> {
        let mut required_len: u32 = 0;
        // SAFETY: probing required buffer size with a null pointer and zero length.
        let _ = unsafe {
            GetTokenInformation(token, class, std::ptr::null_mut(), 0, &mut required_len)
        };
        // SAFETY: reads this thread's last error from `GetTokenInformation` above.
        let last_err = unsafe { GetLastError() };
        if required_len == 0 || last_err != ERROR_INSUFFICIENT_BUFFER {
            return Err(std::io::Error::from_raw_os_error(last_err as i32));
        }
        let words = (required_len as usize).div_ceil(std::mem::size_of::<u64>());
        let mut buf: Vec<u64> = vec![0u64; words];
        // SAFETY: `buf` is 8-byte aligned and provides at least `required_len` writable bytes.
        let ok = unsafe {
            GetTokenInformation(
                token,
                class,
                buf.as_mut_ptr().cast(),
                required_len,
                &mut required_len,
            )
        };
        if ok == 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(buf)
    }

    fn sid_to_bytes(sid: PSID) -> Option<Vec<u8>> {
        if sid.is_null() {
            return None;
        }
        // SAFETY: validate SID before reading length and bytes.
        if unsafe { IsValidSid(sid) } == 0 {
            return None;
        }
        // SAFETY: `sid` was validated above.
        let len = unsafe { GetLengthSid(sid) } as usize;
        if len == 0 {
            return None;
        }
        // SAFETY: `sid` is valid for `len` bytes.
        Some(unsafe { std::slice::from_raw_parts(sid.cast::<u8>(), len).to_vec() })
    }

    fn open_dir_nofollow(path: &std::path::Path, access: u32) -> std::io::Result<OwnedHandle> {
        use std::os::windows::ffi::OsStrExt;
        let wide: Vec<u16> = path
            .as_os_str()
            .encode_wide()
            .chain(std::iter::once(0))
            .collect();
        // SAFETY: valid NUL-terminated UTF-16 path opened without following reparse points.
        let raw = unsafe {
            CreateFileW(
                wide.as_ptr(),
                access,
                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                std::ptr::null(),
                OPEN_EXISTING,
                FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
                std::ptr::null_mut(),
            )
        };
        if raw == INVALID_HANDLE_VALUE || raw.is_null() {
            return Err(std::io::Error::last_os_error());
        }
        Ok(OwnedHandle(raw))
    }

    fn protect_existing_user_owned_dir(path: &std::path::Path) -> std::io::Result<()> {
        let handle = open_dir_nofollow(path, READ_CONTROL | WRITE_DAC | FILE_READ_ATTRIBUTES)?;
        // SAFETY: zero-initialized struct populated by `GetFileInformationByHandle`.
        let mut info: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
        if unsafe { GetFileInformationByHandle(handle.0, &mut info) } == 0 {
            return Err(std::io::Error::last_os_error());
        }
        if (info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0
            || (info.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY) == 0
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                format!(
                    "refusing to change ACL on reparse point or non-directory: {}",
                    path.display()
                ),
            ));
        }

        let mut raw_token: HANDLE = std::ptr::null_mut();
        if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut raw_token) } == 0 {
            return Err(std::io::Error::last_os_error());
        }
        let token = OwnedHandle(raw_token);
        let user_buf = query_token_buf(token.0, TokenUser)?;
        let owner_buf = query_token_buf(token.0, TokenOwner)?;
        // SAFETY: buffers hold valid `TOKEN_USER` and `TOKEN_OWNER` structs.
        let token_user_sid = unsafe { (*(user_buf.as_ptr().cast::<TOKEN_USER>())).User.Sid };
        let token_owner_sid = unsafe { (*(owner_buf.as_ptr().cast::<TOKEN_OWNER>())).Owner };

        let mut file_owner_sid: PSID = std::ptr::null_mut();
        let mut file_sd: PSECURITY_DESCRIPTOR = std::ptr::null_mut();
        // SAFETY: querying owner SID on an open handle without following reparse points.
        let get_rc = unsafe {
            GetSecurityInfo(
                handle.0,
                SE_FILE_OBJECT,
                OWNER_SECURITY_INFORMATION,
                &mut file_owner_sid,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                &mut file_sd,
            )
        };
        if get_rc != ERROR_SUCCESS {
            return Err(std::io::Error::from_raw_os_error(get_rc as i32));
        }
        let _sd_guard = LocalAllocPtr(file_sd.cast());

        let (Some(file_bytes), Some(user_bytes), Some(owner_bytes)) = (
            sid_to_bytes(file_owner_sid),
            sid_to_bytes(token_user_sid),
            sid_to_bytes(token_owner_sid),
        ) else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "could not validate directory owner SID",
            ));
        };
        if !owner_sid_matches_token(&file_bytes, &user_bytes, &owner_bytes) {
            let owner_label =
                sid_to_string(file_owner_sid).unwrap_or_else(|| "unknown".to_string());
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                format!(
                    "refusing to modify ACL on directory {} owned by SID {} (expected current user)",
                    path.display(),
                    owner_label
                ),
            ));
        }

        let sd = OwnerOnlySecurityDescriptor::for_current_user_dir()?;
        let dacl = sd.dacl_ptr()?;
        // SAFETY: applies protected owner-only DACL on the validated open directory handle.
        let set_rc = unsafe {
            SetSecurityInfo(
                handle.0,
                SE_FILE_OBJECT,
                DACL_SECURITY_INFORMATION | PROTECTED_DACL_SECURITY_INFORMATION,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                dacl,
                std::ptr::null_mut(),
            )
        };
        if set_rc != ERROR_SUCCESS {
            return Err(std::io::Error::from_raw_os_error(set_rc as i32));
        }
        Ok(())
    }

    /// Create `path` with a protected owner-only DACL (so it never inherits foreign ACEs from a
    /// user home folder), or tighten an existing directory only when it belongs to the current
    /// user and is not a reparse point.
    pub fn ensure_private_dir_win32(path: &std::path::Path) -> std::io::Result<()> {
        use std::os::windows::ffi::OsStrExt;
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() && !parent.exists() {
                std::fs::create_dir_all(parent)?;
            }
        }
        if !path.exists() {
            let sd = OwnerOnlySecurityDescriptor::for_current_user_dir()?;
            let mut sa = sd.as_security_attributes();
            let wide: Vec<u16> = path
                .as_os_str()
                .encode_wide()
                .chain(std::iter::once(0))
                .collect();
            // SAFETY: `wide` is NUL-terminated and `sa.lpSecurityDescriptor` outlives this call.
            let ok = unsafe { CreateDirectoryW(wide.as_ptr(), &mut sa) };
            if ok != 0 {
                return Ok(());
            }
            let err = std::io::Error::last_os_error();
            if err.raw_os_error() != Some(ERROR_ALREADY_EXISTS as i32) {
                return Err(err);
            }
        }
        protect_existing_user_owned_dir(path)
    }

    /// Create a byte-mode local Windows named pipe restricted to the current user SID with remote
    /// clients rejected.
    pub(crate) fn create_owner_only_pipe(
        name: &str,
        first_instance: bool,
    ) -> std::io::Result<tokio::net::windows::named_pipe::NamedPipeServer> {
        use tokio::net::windows::named_pipe::{PipeMode, ServerOptions};

        let sd = OwnerOnlySecurityDescriptor::for_current_user()?;
        let mut sa = sd.as_security_attributes();
        let mut opts = ServerOptions::new();
        opts.pipe_mode(PipeMode::Byte)
            .first_pipe_instance(first_instance)
            .reject_remote_clients(true);
        // SAFETY: `sa` points to a valid `SECURITY_ATTRIBUTES` whose descriptor (`sd`) remains
        // alive for the full duration of the synchronous `CreateNamedPipeW` call.
        unsafe { opts.create_with_security_attributes_raw(name, (&raw mut sa).cast()) }
    }
}

#[cfg(windows)]
pub(crate) use imp::create_owner_only_pipe;
#[cfg(windows)]
pub use imp::ensure_private_dir_win32;

#[cfg(test)]
mod tests {
    use super::{owner_only_dir_sddl, owner_only_pipe_sddl, owner_sid_matches_token};

    #[test]
    fn owner_only_pipe_sddl_builds_protected_dacl_for_user_sid() {
        assert_eq!(
            owner_only_pipe_sddl("S-1-5-21-1000-2000-3000-1001"),
            "D:P(A;;GA;;;S-1-5-21-1000-2000-3000-1001)"
        );
    }

    #[test]
    fn owner_only_dir_sddl_and_owner_match_helper() {
        assert_eq!(
            owner_only_dir_sddl("S-1-5-21-1000-2000-3000-1001"),
            "D:P(A;OICI;GA;;;S-1-5-21-1000-2000-3000-1001)"
        );
        assert!(owner_sid_matches_token(&[1, 2], &[1, 2], &[3, 4]));
        assert!(owner_sid_matches_token(&[3, 4], &[1, 2], &[3, 4]));
        assert!(!owner_sid_matches_token(&[5, 6], &[1, 2], &[3, 4]));
        assert!(!owner_sid_matches_token(&[], &[1, 2], &[3, 4]));
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn create_owner_only_pipe_round_trips_bytes() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::windows::named_pipe::ClientOptions;

        let name = format!(
            r"\\.\pipe\nexus-owner-only-pipe-test-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        );
        let mut server = super::create_owner_only_pipe(&name, true).expect("create pipe server");
        let accept = tokio::spawn(async move {
            server.connect().await.expect("client connects");
            let mut buf = [0u8; 4];
            server.read_exact(&mut buf).await.expect("read ping");
            assert_eq!(&buf, b"ping");
            server.write_all(b"pong").await.expect("write pong");
            server.flush().await.expect("flush pong");
        });

        let mut client = ClientOptions::new().open(&name).expect("open pipe client");
        client.write_all(b"ping").await.expect("write ping");
        client.flush().await.expect("flush ping");
        let mut reply = [0u8; 4];
        client.read_exact(&mut reply).await.expect("read pong");
        assert_eq!(&reply, b"pong");

        accept.await.expect("server task finishes");
    }
}
