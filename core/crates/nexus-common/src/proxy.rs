//! Restored historical read-side manifest/path helpers; no installation, secret or route writers.

use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

use crate::NexusError;

pub const MAX_PROXY_INSTALLATION_FILE_BYTES: usize = 4 * 1024 * 1024;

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

/// Read bounded owner-controlled proxy installation bytes from one regular file descriptor.
/// Private manifests/keys require 0600; public package files may be 0644 but never group/world
/// writable. The caller supplies canonical absolute paths; symlink aliases are not authority.
/// Platforms without this Unix ownership proof refuse instead of claiming verified installation.
pub fn read_proxy_owned_file(
    path: &Path,
    maximum: usize,
    private: bool,
) -> Result<Vec<u8>, NexusError> {
    #[cfg(not(unix))]
    {
        let _ = (path, maximum, private);
        return Err(NexusError::Invalid(
            "proxy file ownership cannot be verified on this platform".into(),
        ));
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
    #[cfg(not(unix))]
    {
        let _ = (path, private);
        return Err(NexusError::Invalid(
            "proxy ownership cannot be verified on this platform".into(),
        ));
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
