//! Restored historical read-side manifest/path helpers; no installation, secret or route writers.

use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

use crate::NexusError;

/// Room for a native proxy program that brings its own TLS, SQLite and decompression.
pub const MAX_PROXY_INSTALLATION_FILE_BYTES: usize = 5 * 1024 * 1024;

pub use nexus_contracts::ProxyCapability;

/// Generate a fresh 128-bit opaque control identifier (32 lowercase hex chars per `schemas/v1/protocol.json`).
pub fn new_proxy_opaque_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

/// Unframed SHA-256 of exact artifact/body bytes, encoded with the shared hex crate.
/// Unlike input_receipt::sha256_hex_parts, this must not add length framing: the
/// external Control v1 and package manifests hash raw bytes (including non-UTF8 files).
pub fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// Validate that a grant/binding path segment is safe and free of traversal or separators.
pub fn validate_proxy_id_segment(id: &str, label: &str) -> Result<(), NexusError> {
    if id.is_empty()
        || id.len() > 128
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(NexusError::Invalid(format!(
            "{label} must be 1..=128 bytes of [A-Za-z0-9_-]"
        )));
    }
    Ok(())
}

/// Normalize a relative proxy package path to canonical `'/'`-separated form so package manifests
/// and `package.json` `bin` entries match identically on Windows (`bin\nexus-proxy.mjs`) and Unix
/// (`bin/nexus-proxy.mjs`). Rejects empty paths, leading/trailing/duplicate separators, drive
/// prefixes, traversal (`..`), interior `.`, and control characters.
pub fn normalize_proxy_package_rel_str(raw: &str) -> Result<String, NexusError> {
    let invalid = || NexusError::Invalid("invalid relative proxy package path".into());
    if raw.is_empty()
        || raw.len() > 4096
        || raw.bytes().any(|b| b < 0x20 || b == 0x7f)
        || raw.starts_with('/')
        || raw.starts_with('\\')
    {
        return Err(invalid());
    }
    let bytes = raw.as_bytes();
    if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        return Err(invalid());
    }
    let mut parts: Vec<&str> = Vec::new();
    let mut saw_real_segment = false;
    for segment in raw.split(['/', '\\']) {
        if segment == "." && !saw_real_segment {
            continue;
        }
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(invalid());
        }
        saw_real_segment = true;
        parts.push(segment);
    }
    if parts.is_empty() {
        return Err(invalid());
    }
    Ok(parts.join("/"))
}

/// Normalize a relative filesystem `Path` inside a proxy package to canonical `'/'`-separated form.
pub fn normalize_proxy_package_rel_path(path: &Path) -> Result<String, NexusError> {
    let raw = path
        .to_str()
        .ok_or_else(|| NexusError::Invalid("non-utf8 path in proxy package".into()))?;
    normalize_proxy_package_rel_str(raw)
}

/// Join a validated relative proxy package path onto `base` using the host OS separator.
pub fn join_proxy_package_rel_path(base: &Path, raw_rel: &str) -> Result<PathBuf, NexusError> {
    let normalized = normalize_proxy_package_rel_str(raw_rel)?;
    let mut out = base.to_path_buf();
    for segment in normalized.split('/') {
        out.push(segment);
    }
    Ok(out)
}

/// Strip Windows verbatim (`\\?\` / `\\?\UNC\`) path prefixes returned by `std::fs::canonicalize`
/// so persisted config and boundary checks use ordinary Windows paths (`C:\...`, `\\server\share`).
pub fn strip_windows_verbatim_str(raw: &str) -> String {
    if raw.get(..8).is_some_and(|prefix| prefix.eq_ignore_ascii_case(r"\\?\UNC\")) {
        return format!(r"\\{}", &raw[8..]);
    }
    if let Some(rest) = raw.strip_prefix(r"\\?\") {
        return rest.to_owned();
    }
    raw.to_owned()
}

/// Strip Windows verbatim (`\\?\` / `\\?\UNC\`) prefixes from a `Path`.
pub fn strip_windows_verbatim_path(path: &Path) -> PathBuf {
    match path.to_str() {
        Some(raw) => PathBuf::from(strip_windows_verbatim_str(raw)),
        None => path.to_path_buf(),
    }
}

/// Compare two Windows paths for canonical equality, normalizing `\\?\` verbatim prefixes,
/// separator direction, ASCII case, and redundant trailing separators (while keeping drive roots
/// such as `C:\`).
pub fn windows_canonical_paths_match(requested: &str, canonical: &str) -> bool {
    fn normalize_one(raw: &str) -> String {
        let mut s = strip_windows_verbatim_str(raw)
            .replace('/', "\\")
            .to_ascii_lowercase();
        while s.len() > 3 && s.ends_with('\\') {
            s.pop();
        }
        s
    }
    normalize_one(requested) == normalize_one(canonical)
}

/// Read bounded owner-controlled proxy installation bytes from one regular file descriptor.
/// Private manifests/keys require 0600 on Unix; public package files may be 0644 but never
/// group/world writable. The caller supplies canonical absolute paths; symlink aliases are not
/// authority. Platforms without canonical path/file verification refuse instead of claiming
/// verified installation.
pub fn read_proxy_owned_file(
    path: &Path,
    maximum: usize,
    private: bool,
) -> Result<Vec<u8>, NexusError> {
    #[cfg(not(any(unix, windows)))]
    {
        let _ = (path, maximum, private);
        return Err(NexusError::Invalid(
            "proxy file ownership cannot be verified on this platform".into(),
        ));
    }
    #[cfg(windows)]
    {
        use std::io::Read;
        use std::os::windows::fs::OpenOptionsExt;
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::Foundation::HANDLE;
        use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT;
        let refuse = || {
            NexusError::Invalid(
                "proxy installation file is not bounded, canonical and owner-controlled".into(),
            )
        };
        if maximum == 0 || maximum > MAX_PROXY_INSTALLATION_FILE_BYTES {
            return Err(refuse());
        }
        let metadata = proxy_owned_path_metadata(path, private)?;
        if !metadata.is_file() {
            return Err(refuse());
        }
        let file = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)
            .map_err(|error| {
                if error.kind() == std::io::ErrorKind::NotFound {
                    NexusError::NotFound("registered proxy installation file".into())
                } else {
                    refuse()
                }
            })?;
        // Verify owner, DACL, reparse status, file type, and link count on the open handle
        // before reading any bytes.
        win32_acl::verify_handle_security(file.as_raw_handle() as HANDLE, private, true)
            .map_err(|_| refuse())?;
        let metadata = file.metadata().map_err(|_| refuse())?;
        if !metadata.is_file() || metadata.len() > maximum as u64 {
            return Err(refuse());
        }
        let mut bytes = Vec::new();
        file.take(maximum as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| refuse())?;
        if bytes.len() > maximum {
            return Err(refuse());
        }
        Ok(bytes)
    }
    #[cfg(unix)]
    {
        use std::io::Read;
        use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
        let refuse = || {
            NexusError::Invalid(
                "proxy installation file is not bounded, canonical and owner-controlled".into(),
            )
        };
        if maximum == 0 || maximum > MAX_PROXY_INSTALLATION_FILE_BYTES {
            return Err(refuse());
        }
        let metadata = proxy_owned_path_metadata(path, private)?;
        // Reject special nodes before opening. O_NONBLOCK also closes the race in which a
        // regular path is replaced by a FIFO between this check and descriptor acquisition.
        if !metadata.is_file() {
            return Err(refuse());
        }
        let file = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK)
            .open(path)
            .map_err(|error| {
                if error.kind() == std::io::ErrorKind::NotFound {
                    NexusError::NotFound("registered proxy installation file".into())
                } else {
                    refuse()
                }
            })?;
        let metadata = file.metadata().map_err(|_| refuse())?;
        let unsafe_bits = if private { 0o077 } else { 0o022 };
        if !metadata.is_file()
            || metadata.uid() != unsafe { libc::geteuid() }
            || metadata.mode() & unsafe_bits != 0
            || metadata.len() > maximum as u64
        {
            return Err(refuse());
        }
        let mut bytes = Vec::new();
        file.take(maximum as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| refuse())?;
        if bytes.len() > maximum {
            return Err(refuse());
        }
        Ok(bytes)
    }
}

/// Shared canonical path/ownership proof for the proxy reader and its bounded package walk.
/// Inspect every prefix without following symlinks, so a dangling symlink is an invalid
/// identity rather than a genuinely absent installed artifact. No paths enter error messages.
pub fn proxy_owned_path_metadata(
    path: &Path,
    private: bool,
) -> Result<std::fs::Metadata, NexusError> {
    #[cfg(not(any(unix, windows)))]
    {
        let _ = (path, private);
        return Err(NexusError::Invalid(
            "proxy ownership cannot be verified on this platform".into(),
        ));
    }
    #[cfg(windows)]
    {
        let invalid = || {
            NexusError::Invalid(
                "proxy installation path is not canonical and owner-controlled".into(),
            )
        };
        if !path.is_absolute() || path.as_os_str().len() > 4096 {
            return Err(invalid());
        }
        let mut prefix = PathBuf::new();
        let mut last = None;
        for component in path.components() {
            match component {
                std::path::Component::Prefix(p) => {
                    prefix.push(p.as_os_str());
                    continue;
                }
                std::path::Component::RootDir => prefix.push(component.as_os_str()),
                std::path::Component::Normal(part) => prefix.push(part),
                _ => return Err(invalid()),
            }
            let metadata = std::fs::symlink_metadata(&prefix).map_err(|error| {
                if error.kind() == std::io::ErrorKind::NotFound {
                    NexusError::NotFound("registered proxy installation path".into())
                } else {
                    invalid()
                }
            })?;
            if metadata.file_type().is_symlink() || (prefix != path && !metadata.is_dir()) {
                return Err(invalid());
            }
            last = Some(metadata);
        }
        let metadata = last.ok_or_else(invalid)?;
        if !metadata.is_file() && !metadata.is_dir() {
            return Err(invalid());
        }
        let canonical = std::fs::canonicalize(path).map_err(|_| invalid())?;
        let requested_str = path.to_str().ok_or_else(invalid)?;
        let canonical_str = canonical.to_str().ok_or_else(invalid)?;
        if !windows_canonical_paths_match(requested_str, canonical_str) {
            return Err(invalid());
        }
        win32_acl::verify_path_security(path, private).map_err(|_| invalid())?;
        Ok(metadata)
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let invalid = || {
            NexusError::Invalid(
                "proxy installation path is not canonical and owner-controlled".into(),
            )
        };
        if !path.is_absolute() || path.as_os_str().len() > 4096 {
            return Err(invalid());
        }
        let mut prefix = PathBuf::new();
        let mut last = None;
        for component in path.components() {
            match component {
                std::path::Component::RootDir => prefix.push("/"),
                std::path::Component::Normal(part) => prefix.push(part),
                _ => return Err(invalid()),
            }
            let metadata = std::fs::symlink_metadata(&prefix).map_err(|error| {
                if error.kind() == std::io::ErrorKind::NotFound {
                    NexusError::NotFound("registered proxy installation path".into())
                } else {
                    invalid()
                }
            })?;
            if metadata.file_type().is_symlink() || (prefix != path && !metadata.is_dir()) {
                return Err(invalid());
            }
            last = Some(metadata);
        }
        let metadata = last.ok_or_else(invalid)?;
        let unsafe_bits = if private { 0o077 } else { 0o022 };
        if (!metadata.is_file() && !metadata.is_dir())
            || metadata.uid() != unsafe { libc::geteuid() }
            || metadata.mode() & unsafe_bits != 0
            || std::fs::canonicalize(path)
                .map_err(|_| invalid())?
                .as_os_str()
                != path.as_os_str()
        {
            return Err(invalid());
        }
        Ok(metadata)
    }
}

#[cfg_attr(not(any(windows, test)), allow(dead_code))]
const WIN32_ACCESS_ALLOWED_ACE_TYPE: u8 = 0;
#[cfg_attr(not(any(windows, test)), allow(dead_code))]
const WIN32_ACCESS_DENIED_ACE_TYPE: u8 = 1;
#[cfg_attr(not(any(windows, test)), allow(dead_code))]
const WIN32_ACCESS_ALLOWED_OBJECT_ACE_TYPE: u8 = 5;
#[cfg_attr(not(any(windows, test)), allow(dead_code))]
const WIN32_ACCESS_DENIED_OBJECT_ACE_TYPE: u8 = 6;
#[cfg_attr(not(any(windows, test)), allow(dead_code))]
const WIN32_ACCESS_ALLOWED_CALLBACK_ACE_TYPE: u8 = 9;
#[cfg_attr(not(any(windows, test)), allow(dead_code))]
const WIN32_ACCESS_DENIED_CALLBACK_ACE_TYPE: u8 = 10;
#[cfg_attr(not(any(windows, test)), allow(dead_code))]
const WIN32_ACCESS_ALLOWED_CALLBACK_OBJECT_ACE_TYPE: u8 = 11;
#[cfg_attr(not(any(windows, test)), allow(dead_code))]
const WIN32_ACCESS_DENIED_CALLBACK_OBJECT_ACE_TYPE: u8 = 12;
#[cfg_attr(not(any(windows, test)), allow(dead_code))]
const WIN32_INHERIT_ONLY_ACE_FLAG: u8 = 0x08;

/// Strict rights denied to untrusted SIDs on private files and directories (mirrors Unix 0600).
#[cfg_attr(not(any(windows, test)), allow(dead_code))]
const WIN32_PRIVATE_DISALLOWED_MASK: u32 = 0x0001 // FILE_READ_DATA
    | 0x0002 // FILE_WRITE_DATA
    | 0x0004 // FILE_APPEND_DATA
    | 0x0008 // FILE_READ_EA
    | 0x0010 // FILE_WRITE_EA
    | 0x0020 // FILE_EXECUTE
    | 0x0040 // FILE_DELETE_CHILD
    | 0x0001_0000 // DELETE
    | 0x0004_0000 // WRITE_DAC
    | 0x0008_0000 // WRITE_OWNER
    | 0x1000_0000 // GENERIC_ALL
    | 0x2000_0000 // GENERIC_EXECUTE
    | 0x4000_0000 // GENERIC_WRITE
    | 0x8000_0000; // GENERIC_READ

/// Write/delete/ownership rights denied to untrusted SIDs on non-private package files (0644).
#[cfg_attr(not(any(windows, test)), allow(dead_code))]
const WIN32_PUBLIC_WRITE_DISALLOWED_MASK: u32 = 0x0002 // FILE_WRITE_DATA
    | 0x0004 // FILE_APPEND_DATA
    | 0x0040 // FILE_DELETE_CHILD
    | 0x0001_0000 // DELETE
    | 0x0004_0000 // WRITE_DAC
    | 0x0008_0000 // WRITE_OWNER
    | 0x1000_0000 // GENERIC_ALL
    | 0x4000_0000; // GENERIC_WRITE

#[cfg_attr(not(any(windows, test)), allow(dead_code))]
fn win32_disallowed_mask(private: bool) -> u32 {
    if private {
        WIN32_PRIVATE_DISALLOWED_MASK
    } else {
        WIN32_PUBLIC_WRITE_DISALLOWED_MASK
    }
}

/// Return `true` when an ACE in a strict Windows DACL must be refused.
#[cfg_attr(not(any(windows, test)), allow(dead_code))]
fn win32_should_refuse_ace(
    ace_type: u8,
    ace_flags: u8,
    mask: u32,
    sid_trusted: bool,
    disallowed_mask: u32,
) -> bool {
    if ace_flags & WIN32_INHERIT_ONLY_ACE_FLAG != 0 {
        return false;
    }
    if matches!(
        ace_type,
        WIN32_ACCESS_DENIED_ACE_TYPE
            | WIN32_ACCESS_DENIED_OBJECT_ACE_TYPE
            | WIN32_ACCESS_DENIED_CALLBACK_ACE_TYPE
            | WIN32_ACCESS_DENIED_CALLBACK_OBJECT_ACE_TYPE
    ) {
        return false;
    }
    if matches!(
        ace_type,
        WIN32_ACCESS_ALLOWED_OBJECT_ACE_TYPE | WIN32_ACCESS_ALLOWED_CALLBACK_OBJECT_ACE_TYPE
    ) {
        return true;
    }
    if matches!(
        ace_type,
        WIN32_ACCESS_ALLOWED_ACE_TYPE | WIN32_ACCESS_ALLOWED_CALLBACK_ACE_TYPE
    ) {
        return mask & disallowed_mask != 0 && !sid_trusted;
    }
    true
}

#[cfg(windows)]
mod win32_acl {
    use std::ffi::c_void;
    use std::os::windows::ffi::OsStrExt;
    use std::path::Path;

    use windows_sys::Win32::Foundation::{
        CloseHandle, LocalFree, ERROR_SUCCESS, FALSE, HANDLE, INVALID_HANDLE_VALUE,
    };
    use windows_sys::Win32::Security::Authorization::{
        ConvertStringSidToSidW, GetSecurityInfo, SE_FILE_OBJECT,
    };
    use windows_sys::Win32::Security::{
        EqualSid, GetAce, GetAclInformation, GetTokenInformation, IsValidAcl, IsValidSid,
        AclSizeInformation, ACCESS_ALLOWED_ACE, ACE_HEADER, ACL, ACL_SIZE_INFORMATION,
        DACL_SECURITY_INFORMATION, OWNER_SECURITY_INFORMATION, PSECURITY_DESCRIPTOR, PSID,
        TOKEN_OWNER, TOKEN_QUERY, TOKEN_USER, TokenOwner, TokenUser,
    };
    use windows_sys::Win32::Storage::FileSystem::{
        CreateFileW, GetFileInformationByHandle, BY_HANDLE_FILE_INFORMATION,
        FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_BACKUP_SEMANTICS,
        FILE_FLAG_OPEN_REPARSE_POINT, FILE_READ_ATTRIBUTES, FILE_SHARE_DELETE, FILE_SHARE_READ,
        FILE_SHARE_WRITE, OPEN_EXISTING, READ_CONTROL,
    };
    use windows_sys::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};

    use super::{
        win32_disallowed_mask, win32_should_refuse_ace, WIN32_ACCESS_ALLOWED_ACE_TYPE,
        WIN32_ACCESS_ALLOWED_CALLBACK_ACE_TYPE, WIN32_INHERIT_ONLY_ACE_FLAG,
    };

    const TRUSTED_INSTALLER_SID: &str = "S-1-5-80-956008885-3418522649-1831038044-1853292631-2271478464";

    struct OwnedHandle(HANDLE);

    impl Drop for OwnedHandle {
        fn drop(&mut self) {
            if !self.0.is_null() && self.0 != INVALID_HANDLE_VALUE {
                // SAFETY: exclusively owns a valid Win32 handle.
                unsafe {
                    CloseHandle(self.0);
                }
            }
        }
    }

    struct LocalMem(*mut c_void);

    impl Drop for LocalMem {
        fn drop(&mut self) {
            if !self.0.is_null() {
                // SAFETY: allocated by Windows APIs using `LocalAlloc`.
                unsafe {
                    LocalFree(self.0);
                }
            }
        }
    }

    struct TokenInfo {
        _buf: Vec<u64>,
        sid: PSID,
    }

    fn equal_sid(a: PSID, b: PSID) -> bool {
        if a.is_null() || b.is_null() {
            return false;
        }
        // SAFETY: validate both SID pointers before calling `EqualSid`.
        unsafe { IsValidSid(a) != FALSE && IsValidSid(b) != FALSE && EqualSid(a, b) != FALSE }
    }

    fn sid_matches_sddl(sid: PSID, sddl: &str) -> bool {
        let wide: Vec<u16> = sddl.encode_utf16().chain(std::iter::once(0)).collect();
        let mut target: PSID = std::ptr::null_mut();
        // SAFETY: `wide` is NUL-terminated; `target` is freed by `LocalMem`.
        if unsafe { ConvertStringSidToSidW(wide.as_ptr(), &mut target) } == FALSE
            || target.is_null()
        {
            return false;
        }
        let _guard = LocalMem(target.cast());
        equal_sid(sid, target)
    }

    fn is_system_or_admin(sid: PSID) -> bool {
        sid_matches_sddl(sid, "S-1-5-18") || sid_matches_sddl(sid, "S-1-5-32-544")
    }

    fn is_trusted_installer(sid: PSID) -> bool {
        sid_matches_sddl(sid, TRUSTED_INSTALLER_SID)
    }

    fn current_token_sid(class: i32) -> Option<TokenInfo> {
        let mut raw_token: HANDLE = std::ptr::null_mut();
        // SAFETY: `GetCurrentProcess` returns a pseudo-handle; `OwnedHandle` closes `raw_token`.
        if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut raw_token) } == FALSE {
            return None;
        }
        let token = OwnedHandle(raw_token);
        let mut needed = 0u32;
        // SAFETY: querying required buffer size with null buffer.
        unsafe { GetTokenInformation(token.0, class, std::ptr::null_mut(), 0, &mut needed) };
        if needed == 0 {
            return None;
        }
        let words = (needed as usize).div_ceil(std::mem::size_of::<u64>());
        let mut buf = vec![0u64; words];
        let byte_len = (words * std::mem::size_of::<u64>()) as u32;
        // SAFETY: `buf` is 8-byte aligned and large enough for `needed` bytes.
        let ok = unsafe {
            GetTokenInformation(
                token.0,
                class,
                buf.as_mut_ptr().cast(),
                byte_len,
                &mut needed,
            )
        };
        if ok == FALSE {
            return None;
        }
        let sid = if class == TokenUser {
            // SAFETY: `GetTokenInformation` populated `TOKEN_USER`.
            unsafe { (*buf.as_ptr().cast::<TOKEN_USER>()).User.Sid }
        } else {
            // SAFETY: `GetTokenInformation` populated `TOKEN_OWNER`.
            unsafe { (*buf.as_ptr().cast::<TOKEN_OWNER>()).Owner }
        };
        if sid.is_null() || unsafe { IsValidSid(sid) } == FALSE {
            return None;
        }
        Some(TokenInfo { _buf: buf, sid })
    }

    fn sid_trusted_for_owner(
        owner: PSID,
        user: &TokenInfo,
        default_owner: Option<&TokenInfo>,
        private: bool,
    ) -> bool {
        equal_sid(owner, user.sid)
            || default_owner.is_some_and(|def| equal_sid(owner, def.sid))
            || is_system_or_admin(owner)
            || (!private && is_trusted_installer(owner))
    }

    fn sid_trusted_for_ace(sid: PSID, user: &TokenInfo, private: bool) -> bool {
        equal_sid(sid, user.sid)
            || is_system_or_admin(sid)
            || (!private && is_trusted_installer(sid))
    }

    pub(super) fn verify_handle_security(
        handle: HANDLE,
        private: bool,
        expect_file: bool,
    ) -> Result<(), ()> {
        // SAFETY: zero-initialized output struct populated by `GetFileInformationByHandle`.
        let mut info: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
        if unsafe { GetFileInformationByHandle(handle, &mut info) } == FALSE {
            return Err(());
        }
        if (info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
            return Err(());
        }
        if expect_file
            && ((info.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY) != 0
                || (private && info.nNumberOfLinks != 1))
        {
            return Err(());
        }
        let user = current_token_sid(TokenUser).ok_or(())?;
        let default_owner = current_token_sid(TokenOwner);

        let mut owner: PSID = std::ptr::null_mut();
        let mut dacl: *mut ACL = std::ptr::null_mut();
        let mut sd: PSECURITY_DESCRIPTOR = std::ptr::null_mut();
        // SAFETY: `handle` is valid with `READ_CONTROL`; `sd` is freed by `LocalMem`.
        let status = unsafe {
            GetSecurityInfo(
                handle,
                SE_FILE_OBJECT,
                OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION,
                &mut owner,
                std::ptr::null_mut(),
                &mut dacl,
                std::ptr::null_mut(),
                &mut sd,
            )
        };
        if status != ERROR_SUCCESS || sd.is_null() {
            return Err(());
        }
        let _sd_guard = LocalMem(sd);
        if owner.is_null()
            || unsafe { IsValidSid(owner) } == FALSE
            || !sid_trusted_for_owner(owner, &user, default_owner.as_ref(), private)
        {
            return Err(());
        }
        // Reject NULL DACLs, which grant unrestricted access to everyone.
        if dacl.is_null() || unsafe { IsValidAcl(dacl) } == FALSE {
            return Err(());
        }
        let mut size_info = ACL_SIZE_INFORMATION {
            AceCount: 0,
            AclBytesInUse: 0,
            AclBytesFree: 0,
        };
        // SAFETY: `dacl` was validated above.
        if unsafe {
            GetAclInformation(
                dacl,
                std::ptr::addr_of_mut!(size_info).cast(),
                std::mem::size_of::<ACL_SIZE_INFORMATION>() as u32,
                AclSizeInformation,
            )
        } == FALSE
        {
            return Err(());
        }
        let disallowed_mask = win32_disallowed_mask(private);
        let sid_offset = std::mem::offset_of!(ACCESS_ALLOWED_ACE, SidStart);
        for index in 0..size_info.AceCount {
            let mut ace_ptr: *mut c_void = std::ptr::null_mut();
            // SAFETY: `index < AceCount` for valid `dacl`.
            if unsafe { GetAce(dacl, index, &mut ace_ptr) } == FALSE || ace_ptr.is_null() {
                return Err(());
            }
            // SAFETY: `GetAce` returns at least an `ACE_HEADER`.
            let header = unsafe { ace_ptr.cast::<ACE_HEADER>().read_unaligned() };
            if header.AceFlags & WIN32_INHERIT_ONLY_ACE_FLAG != 0 {
                continue;
            }
            if matches!(
                header.AceType,
                WIN32_ACCESS_ALLOWED_ACE_TYPE | WIN32_ACCESS_ALLOWED_CALLBACK_ACE_TYPE
            ) {
                if (header.AceSize as usize) < sid_offset + 8 {
                    return Err(());
                }
                // SAFETY: `AceSize` covers `Mask` and the minimum 8-byte SID header.
                let mask = unsafe { ace_ptr.cast::<ACCESS_ALLOWED_ACE>().read_unaligned().Mask };
                let sid = unsafe { ace_ptr.cast::<u8>().add(sid_offset).cast::<c_void>() };
                let sid_ok = unsafe { IsValidSid(sid) } != FALSE
                    && sid_trusted_for_ace(sid, &user, private);
                if win32_should_refuse_ace(
                    header.AceType,
                    header.AceFlags,
                    mask,
                    sid_ok,
                    disallowed_mask,
                ) {
                    return Err(());
                }
            } else if win32_should_refuse_ace(
                header.AceType,
                header.AceFlags,
                0,
                false,
                disallowed_mask,
            ) {
                return Err(());
            }
        }
        Ok(())
    }

    pub(super) fn verify_path_security(path: &Path, private: bool) -> Result<(), ()> {
        let wide: Vec<u16> = path
            .as_os_str()
            .encode_wide()
            .chain(std::iter::once(0))
            .collect();
        // SAFETY: NUL-terminated UTF-16 path opened without following reparse points.
        let raw = unsafe {
            CreateFileW(
                wide.as_ptr(),
                READ_CONTROL | FILE_READ_ATTRIBUTES,
                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                std::ptr::null(),
                OPEN_EXISTING,
                FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
                std::ptr::null_mut(),
            )
        };
        if raw.is_null() || raw == INVALID_HANDLE_VALUE {
            return Err(());
        }
        let handle = OwnedHandle(raw);
        verify_handle_security(handle.0, private, false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn win32_acl_policy_enforces_private_read_and_public_write_masks() {
        let priv_mask = win32_disallowed_mask(true);
        let pub_mask = win32_disallowed_mask(false);
        // Private files refuse read, write, and full control for untrusted SIDs.
        assert!(win32_should_refuse_ace(
            WIN32_ACCESS_ALLOWED_ACE_TYPE,
            0,
            0x0012_0089, // FILE_READ_DATA | READ_CONTROL | SYNCHRONIZE | ...
            false,
            priv_mask,
        ));
        assert!(win32_should_refuse_ace(
            WIN32_ACCESS_ALLOWED_ACE_TYPE,
            0,
            0x001F_01FF, // FullControl
            false,
            priv_mask,
        ));
        // Non-private package files allow read/execute for untrusted SIDs, refuse write/delete.
        assert!(!win32_should_refuse_ace(
            WIN32_ACCESS_ALLOWED_ACE_TYPE,
            0,
            0x0012_00A9, // ReadAndExecute
            false,
            pub_mask,
        ));
        assert!(win32_should_refuse_ace(
            WIN32_ACCESS_ALLOWED_ACE_TYPE,
            0,
            0x0000_0002, // FILE_WRITE_DATA
            false,
            pub_mask,
        ));
        // Trusted SIDs, inherit-only ACEs, and deny ACEs are allowed; object/unknown refused.
        assert!(!win32_should_refuse_ace(
            WIN32_ACCESS_ALLOWED_ACE_TYPE,
            0,
            0x001F_01FF,
            true,
            priv_mask,
        ));
        assert!(!win32_should_refuse_ace(
            WIN32_ACCESS_ALLOWED_ACE_TYPE,
            WIN32_INHERIT_ONLY_ACE_FLAG,
            0x001F_01FF,
            false,
            priv_mask,
        ));
        assert!(!win32_should_refuse_ace(
            WIN32_ACCESS_DENIED_ACE_TYPE,
            0,
            0x001F_01FF,
            false,
            priv_mask,
        ));
        assert!(win32_should_refuse_ace(
            WIN32_ACCESS_ALLOWED_OBJECT_ACE_TYPE,
            0,
            0,
            false,
            priv_mask,
        ));
        assert!(win32_should_refuse_ace(17, 0, 0, false, priv_mask));
    }
}
