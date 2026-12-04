use std::collections::HashSet;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Barrier};

use nexus_common::{
    load_or_create_node_id, node_identity_path, parse_canonical_node_uuid, read_node_id,
    NODE_IDENTITY_VERSION,
};

struct TempHome {
    path: PathBuf,
}

impl TempHome {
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

impl Drop for TempHome {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

#[test]
fn load_or_create_node_id_creates_private_canonical_file_and_is_idempotent() {
    let home = TempHome::new("create");
    assert_eq!(read_node_id(home.path()).unwrap(), None);

    let first = load_or_create_node_id(home.path()).unwrap();
    assert_eq!(parse_canonical_node_uuid(&first), Some(first.clone()));

    let path = node_identity_path(home.path());
    let raw = fs::read_to_string(&path).unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(parsed["version"], NODE_IDENTITY_VERSION);
    assert_eq!(parsed["nodeId"], first);

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "node.json must be mode 0600, got {mode:o}");
    }

    let second = load_or_create_node_id(home.path()).unwrap();
    assert_eq!(second, first);
    assert_eq!(read_node_id(home.path()).unwrap(), Some(first));
}

#[test]
fn load_or_create_node_id_handles_concurrent_creation_without_clobbering() {
    let home = TempHome::new("race");
    let thread_count = 8;
    let barrier = Arc::new(Barrier::new(thread_count));
    let mut handles = Vec::with_capacity(thread_count);

    for _ in 0..thread_count {
        let dir = home.path().to_path_buf();
        let gate = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            gate.wait();
            load_or_create_node_id(&dir).unwrap()
        }));
    }

    let ids: Vec<String> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    let unique: HashSet<&String> = ids.iter().collect();
    assert_eq!(unique.len(), 1, "all racing threads must agree on one UUID");
    assert_eq!(read_node_id(home.path()).unwrap().as_ref(), Some(&ids[0]));
}

#[test]
fn load_or_create_node_id_refuses_corrupt_or_invalid_files_without_regenerating() {
    let cases = [
        "{not-json",
        r#"{"version":2,"nodeId":"11111111-1111-4111-8111-111111111111"}"#,
        r#"{"version":1,"nodeId":""}"#,
        r#"{"version":1,"nodeId":"not-a-uuid"}"#,
        r#"{"version":1,"nodeId":"11111111111141118111111111111111"}"#,
    ];

    for (idx, body) in cases.iter().enumerate() {
        let home = TempHome::new(&format!("corrupt-{idx}"));
        let path = node_identity_path(home.path());
        fs::write(&path, body).unwrap();

        let err = load_or_create_node_id(home.path()).expect_err("corrupt node.json must fail");
        assert_eq!(err.kind(), ErrorKind::InvalidData);
        assert_eq!(
            fs::read_to_string(&path).unwrap(),
            *body,
            "corrupt node.json must never be overwritten"
        );
    }
}

#[test]
fn unsupported_hardlink_fallback_publishes_atomically_via_lock_and_rename_without_clobbering() {
    let home = TempHome::new("fallback-rename");
    let thread_count = 8;
    let barrier = Arc::new(Barrier::new(thread_count));
    let mut handles = Vec::with_capacity(thread_count);

    for _ in 0..thread_count {
        let dir = home.path().to_path_buf();
        let gate = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            gate.wait();
            nexus_common::node_identity::load_or_create_node_id_with_linker(&dir, |_tmp, _dst| {
                Err(std::io::Error::new(
                    ErrorKind::Unsupported,
                    "hard links unsupported on test fs",
                ))
            })
            .unwrap()
        }));
    }

    let ids: Vec<String> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    let unique: HashSet<&String> = ids.iter().collect();
    assert_eq!(
        unique.len(),
        1,
        "all racing fallback threads must agree on one UUID"
    );
    let path = node_identity_path(home.path());
    assert_eq!(read_node_id(home.path()).unwrap().as_ref(), Some(&ids[0]));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "node.json must be mode 0600, got {mode:o}");
    }
    assert!(
        !home.path().join(".node.json.init.lock").exists(),
        "init lock must be cleaned up after fallback publish"
    );
}
