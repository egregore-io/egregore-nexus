use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use nexus_common::node_identity::{
    derive_node_id_from_linux_files, parse_macos_io_platform_uuid, parse_windows_machine_guid,
};
use nexus_common::{
    canonicalize_machine_id, derive_node_id, derive_node_id_from_machine_id,
    parse_canonical_node_uuid, NEXUS_NODE_ID_NAMESPACE_STR,
};

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "nexus-node-id-{label}-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        ));
        fs::create_dir_all(&dir).unwrap();
        Self { path: dir }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

#[test]
fn name_based_uuid_namespace_and_cross_language_parity_vector_are_pinned() {
    assert_eq!(
        NEXUS_NODE_ID_NAMESPACE_STR,
        "74b636d3-9bbe-587f-8484-5d5ff381b070"
    );

    let derived = derive_node_id_from_machine_id("test-machine-id-0123456789abcdef").unwrap();
    assert_eq!(derived, "9e84c36b-1e22-5da4-bf86-128e47ff9edf");
    assert_eq!(parse_canonical_node_uuid(&derived), Some(derived.clone()));

    // Whitespace, uppercase, and trailing NUL canonicalize identically.
    let noisy = derive_node_id_from_machine_id("  TEST-MACHINE-ID-0123456789ABCDEF \n\0").unwrap();
    assert_eq!(noisy, derived);

    let other = derive_node_id_from_machine_id("test-machine-id-fedcba9876543210").unwrap();
    assert_ne!(other, derived);
}

#[test]
fn rejects_empty_short_and_known_cloned_or_placeholder_machine_ids() {
    let invalid_cases = [
        "",
        "   \n\t  ",
        "short7",
        "00000000000000000000000000000000",
        "00000000-0000-0000-0000-000000000000",
        "ffffffffffffffffffffffffffffffff",
        "FFFFFFFF-FFFF-FFFF-FFFF-FFFFFFFFFFFF",
        "uninitialized",
        "uninitialized\n",
        "default",
        "unknown",
        "none",
        "localhost",
        "To Be Filled By O.E.M.",
        "Not Specified",
        "Not Set",
        "abc\0def123456",
    ];

    for raw in invalid_cases {
        assert_eq!(
            canonicalize_machine_id(raw),
            None,
            "expected machine ID {raw:?} to be rejected"
        );
        let err = derive_node_id_from_machine_id(raw)
            .expect_err("placeholder/invalid machine ID must fail closed");
        assert_eq!(err.kind(), ErrorKind::InvalidData);
    }
}

#[test]
fn linux_fallback_prefers_valid_sources_and_fails_closed_naming_missing_sources() {
    let dir = TempDir::new("linux-fallback");
    let etc_machine_id = dir.path().join("etc-machine-id");
    let dbus_machine_id = dir.path().join("dbus-machine-id");
    let dmi_product_uuid = dir.path().join("dmi-product-uuid");

    // 1. Missing + uninitialized earlier sources fall back to DMI product_uuid.
    fs::write(&etc_machine_id, "uninitialized\n").unwrap();
    fs::write(&dmi_product_uuid, "11223344-5566-7788-99AA-BBCCDDEEFF00\n").unwrap();
    let from_dmi =
        derive_node_id_from_linux_files(&[&etc_machine_id, &dbus_machine_id, &dmi_product_uuid])
            .unwrap();
    assert_eq!(
        from_dmi,
        derive_node_id_from_machine_id("11223344-5566-7788-99aa-bbccddeeff00").unwrap()
    );

    // 2. Valid dbus machine-id takes precedence over DMI product_uuid.
    fs::write(&dbus_machine_id, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n").unwrap();
    let from_dbus =
        derive_node_id_from_linux_files(&[&etc_machine_id, &dbus_machine_id, &dmi_product_uuid])
            .unwrap();
    assert_eq!(
        from_dbus,
        derive_node_id_from_machine_id("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa").unwrap()
    );

    // 3. Valid /etc/machine-id takes precedence over all later sources.
    fs::write(&etc_machine_id, "test-machine-id-0123456789abcdef\n").unwrap();
    let from_etc =
        derive_node_id_from_linux_files(&[&etc_machine_id, &dbus_machine_id, &dmi_product_uuid])
            .unwrap();
    assert_eq!(from_etc, "9e84c36b-1e22-5da4-bf86-128e47ff9edf");

    // 4. All sources missing or placeholder -> fails closed and names every checked source.
    fs::write(&etc_machine_id, "00000000000000000000000000000000\n").unwrap();
    fs::remove_file(&dbus_machine_id).unwrap();
    fs::write(&dmi_product_uuid, "ffffffff-ffff-ffff-ffff-ffffffffffff\n").unwrap();
    let err =
        derive_node_id_from_linux_files(&[&etc_machine_id, &dbus_machine_id, &dmi_product_uuid])
            .expect_err("all invalid/missing sources must fail closed");
    assert_eq!(err.kind(), ErrorKind::NotFound);
    let msg = err.to_string();
    assert!(msg.contains(&etc_machine_id.display().to_string()), "{msg}");
    assert!(
        msg.contains(&dbus_machine_id.display().to_string()),
        "{msg}"
    );
    assert!(
        msg.contains(&dmi_product_uuid.display().to_string()),
        "{msg}"
    );
}

#[test]
fn parses_macos_ioreg_and_windows_reg_query_outputs() {
    let ioreg_sample = r#"
+-o Root  <class IORegistryEntry, id 0x100000100, retain 25>
  {
    "IOPlatformSystemSleepPolicy" = <...>
    "IOPlatformUUID" = "A1B2C3D4-E5F6-4789-ABCD-0123456789EF"
    "model" = <"Mac14,2">
  }
"#;
    assert_eq!(
        parse_macos_io_platform_uuid(ioreg_sample).as_deref(),
        Some("A1B2C3D4-E5F6-4789-ABCD-0123456789EF")
    );
    assert_eq!(parse_macos_io_platform_uuid("no platform uuid"), None);

    let reg_sample = "\r\nHKEY_LOCAL_MACHINE\\SOFTWARE\\Microsoft\\Cryptography\r\n    MachineGuid    REG_SZ    12345678-90ab-cdef-1234-567890abcdef\r\n\r\n";
    assert_eq!(
        parse_windows_machine_guid(reg_sample).as_deref(),
        Some("12345678-90ab-cdef-1234-567890abcdef")
    );
    assert_eq!(
        parse_windows_machine_guid("HKEY_LOCAL_MACHINE\\SOFTWARE\\Microsoft\\Cryptography\r\n"),
        None
    );
}

#[test]
fn host_derive_node_id_is_deterministic_across_calls() {
    match derive_node_id() {
        Ok(first) => {
            assert_eq!(parse_canonical_node_uuid(&first), Some(first.clone()));
            assert_eq!(derive_node_id().unwrap(), first);
        }
        Err(err) => {
            let msg = err.to_string();
            assert!(
                msg.contains("/etc/machine-id")
                    || msg.contains("IOPlatformUUID")
                    || msg.contains("MachineGuid"),
                "missing-source error must name checked OS sources: {msg}"
            );
        }
    }
}
