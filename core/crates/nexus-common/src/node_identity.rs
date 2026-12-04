//! Deterministic node UUID (`UUIDv5`) derived from the host OS machine identity.
//!
//! Never reads or writes a persisted random UUID (`node.json`) and never falls back to a
//! generated UUID: if no valid OS machine identity is readable, derivation fails closed
//! with a diagnostic naming the checked source(s).

use std::fs;
use std::io::{Error, ErrorKind, Result};
use std::path::Path;
#[cfg(any(target_os = "macos", target_os = "windows"))]
use std::process::Command;

use sha1::{Digest, Sha1};
use uuid::Uuid;

/// Canonical string representation of [`NEXUS_NODE_ID_NAMESPACE`].
///
/// Computed once as `UUIDv5(DNS_NAMESPACE, "nexus.egregorelabs.io")` per RFC 4122.
pub const NEXUS_NODE_ID_NAMESPACE_STR: &str = "74b636d3-9bbe-587f-8484-5d5ff381b070";

/// Fixed RFC 4122 namespace UUID used to hash OS machine IDs into Nexus node IDs.
pub const NEXUS_NODE_ID_NAMESPACE: Uuid = Uuid::from_u128(0x74b636d3_9bbe_587f_8484_5d5ff381b070);

/// Ordered Linux OS machine-identity sources checked when deriving the local node ID.
pub const LINUX_MACHINE_ID_PATHS: &[&str] = &[
    "/etc/machine-id",
    "/var/lib/dbus/machine-id",
    "/sys/class/dmi/id/product_uuid",
    "/sys/devices/virtual/dmi/id/product_uuid",
];

const REJECTED_PLACEHOLDERS: &[&str] = &[
    "uninitialized",
    "default",
    "unknown",
    "none",
    "localhost",
    "to be filled by o.e.m.",
    "not specified",
    "not set",
];

/// Validate and normalize a canonical hyphenated UUID (`8-4-4-4-12` hex).
pub fn parse_canonical_node_uuid(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.len() != 36 {
        return None;
    }
    let parsed = Uuid::parse_str(trimmed).ok()?;
    let canonical = parsed.hyphenated().to_string();
    if canonical.eq_ignore_ascii_case(trimmed) {
        Some(canonical)
    } else {
        None
    }
}

/// Canonicalize a raw OS machine ID and reject empty, short, or known cloned/placeholder values.
pub fn canonicalize_machine_id(raw: &str) -> Option<String> {
    let without_trailing_nul = raw.trim_end_matches('\0');
    if without_trailing_nul.contains('\0') {
        return None;
    }
    let trimmed = without_trailing_nul.trim().to_ascii_lowercase();
    if trimmed.len() < 8 {
        return None;
    }
    if REJECTED_PLACEHOLDERS.contains(&trimmed.as_str()) {
        return None;
    }
    let collapsed: String = trimmed.chars().filter(|c| *c != '-').collect();
    if collapsed.is_empty()
        || collapsed.bytes().all(|b| b == b'0')
        || collapsed.bytes().all(|b| b == b'f')
    {
        return None;
    }
    Some(trimmed)
}

/// Deterministically derive a canonical lowercase RFC 4122 UUIDv5 from a raw OS machine ID.
pub fn derive_node_id_from_machine_id(raw_machine_id: &str) -> Result<String> {
    let canonical = canonicalize_machine_id(raw_machine_id).ok_or_else(|| {
        Error::new(
            ErrorKind::InvalidData,
            "OS machine ID is empty, too short, or a known placeholder/cloned value",
        )
    })?;

    let mut hasher = Sha1::new();
    hasher.update(NEXUS_NODE_ID_NAMESPACE.as_bytes());
    hasher.update(canonical.as_bytes());
    let digest = hasher.finalize();

    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x50;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;

    Ok(Uuid::from_bytes(bytes).hyphenated().to_string())
}

/// Derive the local node UUID deterministically from the host OS machine identity.
///
/// Fails closed with an error naming the checked OS source(s) if no valid machine ID is
/// available; never invents or persists a fallback UUID.
pub fn derive_node_id() -> Result<String> {
    #[cfg(target_os = "linux")]
    {
        let paths: Vec<&Path> = LINUX_MACHINE_ID_PATHS.iter().map(Path::new).collect();
        return derive_node_id_from_linux_files(&paths);
    }

    #[cfg(target_os = "macos")]
    {
        let output = Command::new("ioreg")
            .args(["-rd1", "-c", "IOPlatformExpertDevice"])
            .output()
            .map_err(|err| {
                Error::new(
                    err.kind(),
                    format!(
                        "cannot derive node ID on macOS: failed to execute `ioreg -rd1 -c IOPlatformExpertDevice` to read IOPlatformUUID: {err}"
                    ),
                )
            })?;
        if !output.status.success() {
            return Err(Error::other(format!(
                "cannot derive node ID on macOS: `ioreg -rd1 -c IOPlatformExpertDevice` exited with {} while reading IOPlatformUUID",
                output.status
            )));
        }
        let stdout = String::from_utf8_lossy(&output.stdout);
        let raw = parse_macos_io_platform_uuid(&stdout).ok_or_else(|| {
            Error::new(
                ErrorKind::NotFound,
                "cannot derive node ID on macOS: IOPlatformUUID was not present in `ioreg -rd1 -c IOPlatformExpertDevice` output",
            )
        })?;
        return derive_node_id_from_machine_id(&raw).map_err(|err| {
            Error::new(
                err.kind(),
                format!(
                    "cannot derive node ID on macOS: IOPlatformUUID from `ioreg -rd1 -c IOPlatformExpertDevice` is invalid ({err})"
                ),
            )
        });
    }

    #[cfg(target_os = "windows")]
    {
        let output = match Command::new("reg")
            .args([
                "query",
                r"HKLM\SOFTWARE\Microsoft\Cryptography",
                "/v",
                "MachineGuid",
                "/reg:64",
            ])
            .output()
        {
            Ok(out) if out.status.success() => out,
            Ok(_) => Command::new("reg")
                .args([
                    "query",
                    r"HKLM\SOFTWARE\Microsoft\Cryptography",
                    "/v",
                    "MachineGuid",
                ])
                .output()
                .map_err(|err| {
                    Error::new(
                        err.kind(),
                        format!(
                            "cannot derive node ID on Windows: failed to query MachineGuid in HKLM\\SOFTWARE\\Microsoft\\Cryptography via `reg query`: {err}"
                        ),
                    )
                })?,
            Err(err) => {
                return Err(Error::new(
                    err.kind(),
                    format!(
                        "cannot derive node ID on Windows: failed to query MachineGuid in HKLM\\SOFTWARE\\Microsoft\\Cryptography via `reg query`: {err}"
                    ),
                ))
            }
        };
        if !output.status.success() {
            return Err(Error::new(
                ErrorKind::NotFound,
                format!(
                    "cannot derive node ID on Windows: MachineGuid was not found in HKLM\\SOFTWARE\\Microsoft\\Cryptography (`reg query` exited with {})",
                    output.status
                ),
            ));
        }
        let stdout = String::from_utf8_lossy(&output.stdout);
        let raw = parse_windows_machine_guid(&stdout).ok_or_else(|| {
            Error::new(
                ErrorKind::NotFound,
                "cannot derive node ID on Windows: MachineGuid was missing from HKLM\\SOFTWARE\\Microsoft\\Cryptography `reg query` output",
            )
        })?;
        return derive_node_id_from_machine_id(&raw).map_err(|err| {
            Error::new(
                err.kind(),
                format!(
                    "cannot derive node ID on Windows: MachineGuid in HKLM\\SOFTWARE\\Microsoft\\Cryptography is invalid ({err})"
                ),
            )
        });
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
    {
        Err(Error::new(
            ErrorKind::Unsupported,
            "cannot derive node ID: unsupported OS (expected Linux /etc/machine-id or DMI product_uuid, macOS IOPlatformUUID, or Windows MachineGuid)",
        ))
    }
}

/// Testable helper implementing Linux ordered fallback across machine-id and DMI `product_uuid` files.
#[doc(hidden)]
pub fn derive_node_id_from_linux_files(paths: &[&Path]) -> Result<String> {
    let mut diagnostics = Vec::with_capacity(paths.len());
    for path in paths {
        match fs::read_to_string(path) {
            Ok(raw) => match derive_node_id_from_machine_id(&raw) {
                Ok(node_id) => return Ok(node_id),
                Err(_) => diagnostics.push(format!(
                    "{}: invalid or placeholder machine ID",
                    path.display()
                )),
            },
            Err(err) => diagnostics.push(format!("{}: {err}", path.display())),
        }
    }
    Err(Error::new(
        ErrorKind::NotFound,
        format!(
            "cannot derive node ID on Linux: no valid machine identity found (checked {})",
            diagnostics.join("; ")
        ),
    ))
}

/// Parse `"IOPlatformUUID" = "..."` from `ioreg -rd1 -c IOPlatformExpertDevice` output.
#[doc(hidden)]
pub fn parse_macos_io_platform_uuid(output: &str) -> Option<String> {
    for line in output.lines() {
        let Some(key_pos) = line.find("\"IOPlatformUUID\"") else {
            continue;
        };
        let rest = &line[key_pos + "\"IOPlatformUUID\"".len()..];
        let Some(eq_pos) = rest.find('=') else {
            continue;
        };
        let after_eq = rest[eq_pos + 1..].trim_start();
        if let Some(after_open) = after_eq.strip_prefix('"') {
            if let Some(end_quote) = after_open.find('"') {
                return Some(after_open[..end_quote].to_string());
            }
        }
    }
    None
}

/// Parse `MachineGuid    REG_SZ    <guid>` from Windows `reg query` output.
#[doc(hidden)]
pub fn parse_windows_machine_guid(output: &str) -> Option<String> {
    for line in output.lines() {
        let trimmed = line.trim();
        let Some(rest) = strip_prefix_ignore_ascii_case(trimmed, "MachineGuid") else {
            continue;
        };
        if !rest.starts_with(char::is_whitespace) {
            continue;
        }
        let after_key = rest.trim_start();
        let mut parts = after_key.splitn(2, char::is_whitespace);
        let reg_type = parts.next().unwrap_or("");
        if !reg_type.to_ascii_uppercase().starts_with("REG_") {
            continue;
        }
        let value = parts.next().unwrap_or("").trim();
        if !value.is_empty() {
            return Some(value.to_string());
        }
    }
    None
}

fn strip_prefix_ignore_ascii_case<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
    if s.len() < prefix.len() {
        return None;
    }
    let (head, tail) = s.split_at(prefix.len());
    if head.eq_ignore_ascii_case(prefix) {
        Some(tail)
    } else {
        None
    }
}
