// SPDX-License-Identifier: Apache-2.0
//! Agent-scoped v5 `.pact` storage backed directly by `pactree::PactAppendWriter`.

use crate::codec::{
    agent_recording_identity, encode_batch_records, multi_batch_identity, source_identity,
    validate_binding, validate_event,
};
use crate::gap::{encode_gap_record, gap_batch_identity, validate_gap};
use crate::protocol::{
    RecorderError, Result, decode_json, encode_response, is_hex_64, require, require_fields,
    validate_checkpoint, validate_identifier_str,
};
use pactree::{
    PactAppendExtensionBatch, PactAppendFailure, PactAppendOptions, PactAppendOutcome,
    PactAppendReceipt, PactAppendWriter, PactExtensionRecord, PactFileVersion, PactMemoryOptions,
};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::Read;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};

pub const AGENT_MANIFEST_VERSION: u64 = 5;
pub const AGENT_PACT_FILENAME: &str = "agent.pact";
pub const SESSION_PACT_FILENAME: &str = "session.pact";

pub fn check_private_path(path: &Path, is_dir: bool) -> Result<()> {
    let meta = fs::symlink_metadata(path).map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            RecorderError::new("recording_missing")
        } else {
            RecorderError::new("unsafe_path")
        }
    })?;
    require(!meta.file_type().is_symlink(), "unsafe_path")?;
    if is_dir {
        require(meta.is_dir(), "unsafe_path")?;
    } else {
        require(meta.is_file(), "unsafe_path")?;
    }
    let uid = unsafe { libc::geteuid() };
    require(meta.uid() == uid, "unsafe_path")?;
    require((meta.mode() & 0o077) == 0, "unsafe_path")?;
    Ok(())
}

pub fn prepare_root(root: &Path, create: bool) -> Result<PathBuf> {
    require(root.is_absolute(), "unsafe_path")?;
    require(
        !root
            .components()
            .any(|c| matches!(c, std::path::Component::ParentDir)),
        "unsafe_path",
    )?;
    if create && !root.exists() {
        fs::create_dir_all(root).map_err(|_| RecorderError::new("unsafe_path"))?;
        let _ = fs::set_permissions(root, fs::Permissions::from_mode(0o700));
    }
    check_private_path(root, true)?;
    Ok(root.to_path_buf())
}

pub fn atomic_write_private_json(path: &Path, value: &Value) -> Result<()> {
    let bytes = encode_response(value)?;
    let parent = path
        .parent()
        .ok_or_else(|| RecorderError::new("unsafe_path"))?;
    let tmp_name = format!(
        ".{}.{}.{}.tmp",
        path.file_name().and_then(|n| n.to_str()).unwrap_or("json"),
        std::process::id(),
        uuid::Uuid::new_v4().simple()
    );
    let tmp_path = parent.join(tmp_name);
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&tmp_path)
        .map_err(|_| RecorderError::new("recorder_failure"))?;
    let write_res = (|| -> std::io::Result<()> {
        use std::io::Write as _;
        file.write_all(&bytes)?;
        file.sync_all()?;
        Ok(())
    })();
    if write_res.is_err() {
        let _ = fs::remove_file(&tmp_path);
        return Err(RecorderError::new("recorder_failure"));
    }
    drop(file);
    if fs::rename(&tmp_path, path).is_err() {
        let _ = fs::remove_file(&tmp_path);
        return Err(RecorderError::new("recorder_failure"));
    }
    sync_dir(parent);
    Ok(())
}

fn sync_dir(dir: &Path) {
    if let Ok(d) = File::open(dir) {
        let _ = d.sync_all();
    }
}

pub struct OwnershipLock {
    _file: File,
}

impl OwnershipLock {
    pub fn acquire(directory: &Path) -> Result<Self> {
        let lock_path = directory.join(".lock");
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&lock_path)
            .map_err(|_| RecorderError::new("recording_locked"))?;
        let meta = file
            .metadata()
            .map_err(|_| RecorderError::new("recording_locked"))?;
        let uid = unsafe { libc::geteuid() };
        require(
            meta.is_file() && meta.uid() == uid && (meta.mode() & 0o077) == 0 && meta.nlink() == 1,
            "unsafe_path",
        )?;
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if rc != 0 {
            return Err(RecorderError::new("recording_locked"));
        }
        Ok(Self { _file: file })
    }
}

pub fn validate_agent_manifest(
    value: &Value,
    directory: &Path,
    recording_id: &str,
    gateway: Option<&str>,
    agent_id: Option<&str>,
) -> Result<()> {
    let obj = value
        .as_object()
        .ok_or_else(|| RecorderError::new("corrupt_state"))?;
    let required = [
        "version",
        "recording_id",
        "gateway",
        "agent_id",
        "native_path",
        "file_identity",
        "branch_id",
    ];
    for key in required {
        require(obj.contains_key(key), "corrupt_state")?;
    }
    for key in obj.keys() {
        require(
            required.contains(&key.as_str()) || key == "session_branches",
            "corrupt_state",
        )?;
    }
    require(
        obj["version"].as_u64() == Some(AGENT_MANIFEST_VERSION),
        "corrupt_state",
    )?;
    require(
        obj["recording_id"].as_str() == Some(recording_id),
        "binding_mismatch",
    )?;
    let m_gw = obj["gateway"]
        .as_str()
        .ok_or_else(|| RecorderError::new("binding_mismatch"))?;
    let m_agent = obj["agent_id"]
        .as_str()
        .ok_or_else(|| RecorderError::new("binding_mismatch"))?;
    validate_binding(&json!({
        "gateway": m_gw,
        "agentId": m_agent,
        "sessionId": "configuration",
    }))?;
    if let Some(gw) = gateway {
        require(m_gw == gw, "binding_mismatch")?;
    }
    if let Some(aid) = agent_id {
        require(m_agent == aid, "binding_mismatch")?;
    }
    require(
        agent_recording_identity(m_gw, m_agent)? == recording_id,
        "binding_mismatch",
    )?;
    let expected_native = directory.join("pact").join(AGENT_PACT_FILENAME);
    require(
        obj["native_path"].as_str() == expected_native.to_str()
            && obj["branch_id"].as_str() == Some("main"),
        "binding_mismatch",
    )?;
    let fid = obj["file_identity"]
        .as_str()
        .ok_or_else(|| RecorderError::new("corrupt_state"))?;
    require(is_hex_64(fid), "corrupt_state")?;
    if let Some(sb) = obj.get("session_branches") {
        let sb_obj = sb
            .as_object()
            .ok_or_else(|| RecorderError::new("corrupt_state"))?;
        for (k, v) in sb_obj {
            validate_identifier_str(k, false)?;
            let bv = v
                .as_str()
                .ok_or_else(|| RecorderError::new("corrupt_state"))?;
            validate_identifier_str(bv, false)?;
        }
    }
    Ok(())
}

pub fn validate_manifest(
    value: &Value,
    directory: &Path,
    recording_id: &str,
    source: &str,
) -> Result<()> {
    let obj = value
        .as_object()
        .ok_or_else(|| RecorderError::new("corrupt_state"))?;
    require_fields(
        obj,
        &[
            "version",
            "recording_id",
            "source",
            "native_path",
            "file_identity",
            "branch_id",
        ],
    )
    .map_err(|_| RecorderError::new("corrupt_state"))?;
    let ver = obj["version"]
        .as_u64()
        .ok_or_else(|| RecorderError::new("corrupt_state"))?;
    require(matches!(ver, 1 | 2 | 3 | 4), "corrupt_state")?;
    require(
        obj["recording_id"].as_str() == Some(recording_id)
            && obj["source"].as_str() == Some(source)
            && obj["branch_id"].as_str() == Some("main"),
        "binding_mismatch",
    )?;
    let expected_native = directory.join("pact").join(SESSION_PACT_FILENAME);
    require(
        obj["native_path"].as_str() == expected_native.to_str(),
        "binding_mismatch",
    )?;
    let fid = obj["file_identity"]
        .as_str()
        .ok_or_else(|| RecorderError::new("corrupt_state"))?;
    require(is_hex_64(fid), "corrupt_state")?;
    Ok(())
}

pub fn read_json_file(path: &Path, limit: usize) -> Result<Value> {
    check_private_path(path, false)?;
    let bytes = fs::read(path).map_err(|_| RecorderError::new("corrupt_state"))?;
    require(bytes.len() <= limit, "corrupt_state")?;
    decode_json(&bytes).map_err(|_| RecorderError::new("corrupt_state"))
}

fn version_to_json(v: &PactFileVersion) -> Value {
    json!({
        "file_identity": hex::encode(v.file_identity),
        "generation": v.generation,
        "branch_id": v.branch_id,
        "revision": v.revision,
    })
}

fn receipt_to_json(r: &PactAppendReceipt) -> Value {
    json!({
        "version": version_to_json(&r.version),
        "transaction_id": r.transaction_id,
        "source": r.source,
        "batch_id": r.batch_id,
        "request_digest": hex::encode(r.request_digest),
        "checkpoint": r.checkpoint,
        "row_ids": r.row_ids,
    })
}

fn map_append_failure(err: PactAppendFailure) -> RecorderError {
    match err.category() {
        "idempotency_conflict" => RecorderError::new("idempotency_conflict"),
        "stale_version" | "checkpoint_mismatch" | "version_conflict" => {
            RecorderError::new("stale_version")
        }
        "invalid_input" => RecorderError::new("invalid_request"),
        "resource_unavailable" => RecorderError::new("recording_locked"),
        _ => RecorderError::new("recorder_failure"),
    }
}

fn values_to_extension_records(records: Vec<Value>) -> Result<Vec<PactExtensionRecord>> {
    records
        .into_iter()
        .map(|v| serde_json::from_value(v).map_err(|_| RecorderError::new("invalid_request")))
        .collect()
}

fn check_fence_identity(path: &Path, is_dir: bool) -> std::result::Result<(u64, u64), &'static str> {
    let meta = fs::symlink_metadata(path).map_err(|_| "recording_permissions_invalid")?;
    if meta.file_type().is_symlink() {
        return Err("recording_permissions_invalid");
    }
    if is_dir {
        if !meta.is_dir() {
            return Err("recording_permissions_invalid");
        }
    } else if !meta.is_file() || meta.nlink() != 1 {
        return Err("recording_permissions_invalid");
    }
    let uid = unsafe { libc::geteuid() };
    if meta.uid() != uid || (meta.mode() & 0o077) != 0 {
        return Err("recording_permissions_invalid");
    }
    Ok((meta.dev(), meta.ino()))
}

fn try_fcntl_write_lock(fd: i32) -> std::result::Result<(), i32> {
    let fl = libc::flock {
        l_type: libc::F_WRLCK as i16,
        l_whence: libc::SEEK_SET as i16,
        l_start: 0,
        l_len: 0,
        l_pid: 0,
    };
    let rc = unsafe { libc::fcntl(fd, libc::F_SETLK, &fl) };
    if rc == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error().raw_os_error().unwrap_or(0))
    }
}

/// Process-lifetime exclusive POSIX `fcntl(F_SETLK)` write lock on `<root>/.gateway-owner.sqlite3`.
/// Whole-file `F_WRLCK` conflicts cleanly with both SQLite `BEGIN EXCLUSIVE` (Python `ownership.ts`)
/// and other Rust `root-fence` processes, eliminating split-brain during Slice 1 coexistence.
pub fn run_root_fence(root: &Path, lock_file: &str) -> i32 {
    use std::io::Write as _;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    let fail_code = |code: &str| -> i32 {
        let _ = writeln!(std::io::stdout(), "{code}");
        let _ = std::io::stdout().flush();
        1
    };

    if lock_file.is_empty()
        || lock_file == "."
        || lock_file == ".."
        || lock_file.contains('/')
        || lock_file.contains('\\')
        || lock_file.contains('\0')
    {
        return fail_code("recording_root_lock_invalid");
    }

    let root_id = match check_fence_identity(root, true) {
        Ok(id) => id,
        Err(code) => return fail_code(code),
    };

    let lock_path = root.join(lock_file);
    for suffix in ["", "-journal", "-wal", "-shm"] {
        let cand = root.join(format!("{lock_file}{suffix}"));
        if fs::symlink_metadata(&cand).is_ok() {
            if let Err(code) = check_fence_identity(&cand, false) {
                return fail_code(code);
            }
        }
    }

    let file = match OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&lock_path)
    {
        Ok(f) => f,
        Err(_) => return fail_code("recording_root_lock_invalid"),
    };
    let fd_meta = match file.metadata() {
        Ok(m) => m,
        Err(_) => return fail_code("recording_root_lock_invalid"),
    };
    let uid = unsafe { libc::geteuid() };
    if !fd_meta.is_file()
        || fd_meta.uid() != uid
        || (fd_meta.mode() & 0o077) != 0
        || fd_meta.nlink() != 1
    {
        return fail_code("recording_permissions_invalid");
    }
    let _ = file.sync_all();
    let lock_id = (fd_meta.dev(), fd_meta.ino());

    if check_fence_identity(&lock_path, false).ok() != Some(lock_id)
        || check_fence_identity(root, true).ok() != Some(root_id)
    {
        return fail_code("recording_root_owner_changed");
    }

    // 1.0s busy retry loop matching Python ownership.ts.
    let deadline = Instant::now() + Duration::from_secs(1);
    loop {
        match try_fcntl_write_lock(file.as_raw_fd()) {
            Ok(()) => break,
            Err(e) if e == libc::EACCES || e == libc::EAGAIN => {
                if Instant::now() >= deadline {
                    return fail_code("recording_root_owned_or_abandoned");
                }
                if check_fence_identity(&lock_path, false).ok() != Some(lock_id)
                    || check_fence_identity(root, true).ok() != Some(root_id)
                {
                    return fail_code("recording_root_owner_changed");
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(_) => return fail_code("recording_root_lock_invalid"),
        }
    }

    if check_fence_identity(&lock_path, false).ok() != Some(lock_id) {
        return fail_code("recording_root_owner_changed");
    }

    if writeln!(std::io::stdout(), "ready").is_err() || std::io::stdout().flush().is_err() {
        return 1;
    }

    let finished = Arc::new(AtomicBool::new(false));
    let finished_bg = Arc::clone(&finished);
    let _watcher = std::thread::spawn(move || {
        let mut stdin = std::io::stdin().lock();
        let mut buf = [0u8; 64];
        loop {
            match stdin.read(&mut buf) {
                Ok(0) | Err(_) => break,
                Ok(_) => continue,
            }
        }
        finished_bg.store(true, Ordering::Release);
    });

    while !finished.load(Ordering::Acquire) {
        std::thread::sleep(Duration::from_millis(100));
        if finished.load(Ordering::Acquire) {
            break;
        }
        if check_fence_identity(&lock_path, false).ok() != Some(lock_id)
            || check_fence_identity(root, true).ok() != Some(root_id)
        {
            drop(file);
            return 1;
        }
    }
    drop(file);
    0
}

pub struct AgentHookRecorder {
    pub generation: String,
    _lock: OwnershipLock,
    writer: PactAppendWriter,
    checkpoints: HashMap<String, Option<String>>,
}

impl AgentHookRecorder {
    pub fn open_or_create(
        root: &Path,
        gateway: &str,
        agent_id: &str,
        generation: &str,
    ) -> Result<Self> {
        let root = prepare_root(root, true)?;
        let recording_id = agent_recording_identity(gateway, agent_id)?;
        validate_identifier_str(&recording_id, true)?;
        let directory = root.join(&recording_id);
        let pact_dir = directory.join("pact");
        let pact_path = pact_dir.join(AGENT_PACT_FILENAME);
        let manifest_path = directory.join("manifest.json");

        let creating = !directory.exists();
        if creating {
            fs::create_dir(&directory).map_err(|_| RecorderError::new("recorder_failure"))?;
            let _ = fs::set_permissions(&directory, fs::Permissions::from_mode(0o700));
            sync_dir(&root);
            fs::create_dir(&pact_dir).map_err(|_| RecorderError::new("recorder_failure"))?;
            let _ = fs::set_permissions(&pact_dir, fs::Permissions::from_mode(0o700));
            sync_dir(&directory);
        } else {
            check_private_path(&directory, true)?;
            check_private_path(&pact_dir, true)?;
            check_private_path(&pact_path, false)?;
            let manifest = read_json_file(&manifest_path, 16_384)?;
            validate_agent_manifest(
                &manifest,
                &directory,
                &recording_id,
                Some(gateway),
                Some(agent_id),
            )?;
        }

        let lock = OwnershipLock::acquire(&directory)?;
        let options = PactAppendOptions {
            derived_depth: true,
        };
        let mut writer = PactAppendWriter::open_with_options(
            &pact_path,
            "main",
            PactMemoryOptions::default(),
            options,
        )
        .map_err(map_append_failure)?;
        writer.set_automatic_maintenance(false);

        if creating {
            let _ = fs::set_permissions(&pact_path, fs::Permissions::from_mode(0o600));
            sync_dir(&pact_dir);
            let version = writer.version();
            let manifest = json!({
                "version": AGENT_MANIFEST_VERSION,
                "recording_id": recording_id,
                "gateway": gateway,
                "agent_id": agent_id,
                "native_path": pact_path.to_str().ok_or_else(|| RecorderError::new("unsafe_path"))?,
                "file_identity": hex::encode(version.file_identity),
                "branch_id": "main",
            });
            atomic_write_private_json(&manifest_path, &manifest)?;
        } else {
            let manifest = read_json_file(&manifest_path, 16_384)?;
            let expected_fid = hex::encode(writer.version().file_identity);
            require(
                manifest["file_identity"].as_str() == Some(expected_fid.as_str()),
                "native_binding_mismatch",
            )?;
        }

        Ok(Self {
            generation: generation.to_string(),
            _lock: lock,
            writer,
            checkpoints: HashMap::new(),
        })
    }

    fn current_checkpoint(&mut self, source: &str) -> Result<Option<String>> {
        if let Some(cp) = self.checkpoints.get(source) {
            return Ok(cp.clone());
        }
        let cp = self
            .writer
            .checkpoint(source)
            .map_err(map_append_failure)?;
        self.checkpoints.insert(source.to_string(), cp.clone());
        Ok(cp)
    }

    pub fn record(&mut self, binding: &Value, event: &Value) -> Result<Value> {
        let normalized = validate_event(event, binding)?;
        self.record_batch(binding, &[normalized], None)
    }

    pub fn record_batch(
        &mut self,
        binding: &Value,
        events: &[Value],
        checkpoint: Option<&str>,
    ) -> Result<Value> {
        validate_binding(binding)?;
        if let Some(cp) = checkpoint {
            validate_checkpoint(&Value::String(cp.to_string()))?;
        }
        let source = source_identity(binding)?;
        let (normalized, raw_records) = encode_batch_records(binding, events, &self.generation)?;
        let batch_id = multi_batch_identity(binding, &normalized)?;
        let prev_cp = self.current_checkpoint(&source)?;
        let next_cp = checkpoint.map(|s| s.to_string()).or_else(|| prev_cp.clone());
        let records = values_to_extension_records(raw_records)?;

        let batch = PactAppendExtensionBatch {
            source: source.clone(),
            batch_id,
            expected: self.writer.version().clone(),
            previous_checkpoint: prev_cp,
            checkpoint: next_cp.clone(),
            records,
        };
        let outcome = self
            .writer
            .append_extensions(batch)
            .map_err(map_append_failure)?;
        let (status, receipt) = match outcome {
            PactAppendOutcome::Committed(r) => {
                self.checkpoints.insert(source, next_cp);
                ("committed", r)
            }
            PactAppendOutcome::AlreadyCommitted(r) => ("already_committed", r),
        };
        Ok(json!({
            "status": status,
            "receipt": receipt_to_json(&receipt),
        }))
    }

    pub fn record_gap(
        &mut self,
        binding: &Value,
        gap: &Value,
        checkpoint: Option<&str>,
    ) -> Result<Value> {
        validate_binding(binding)?;
        if let Some(cp) = checkpoint {
            validate_checkpoint(&Value::String(cp.to_string()))?;
        }
        let normalized = validate_gap(gap)?;
        let gap_id = normalized["gapId"]
            .as_str()
            .ok_or_else(|| RecorderError::new("invalid_request"))?;
        let source = source_identity(binding)?;
        let batch_id = gap_batch_identity(binding, gap_id)?;
        let record_val = encode_gap_record(binding, &normalized, &self.generation)?;
        let records = values_to_extension_records(vec![record_val])?;
        let prev_cp = self.current_checkpoint(&source)?;
        let next_cp = checkpoint.map(|s| s.to_string()).or_else(|| prev_cp.clone());

        let batch = PactAppendExtensionBatch {
            source: source.clone(),
            batch_id,
            expected: self.writer.version().clone(),
            previous_checkpoint: prev_cp,
            checkpoint: next_cp.clone(),
            records,
        };
        let outcome = self
            .writer
            .append_extensions(batch)
            .map_err(map_append_failure)?;
        let (status, receipt) = match outcome {
            PactAppendOutcome::Committed(r) => {
                self.checkpoints.insert(source, next_cp);
                ("committed", r)
            }
            PactAppendOutcome::AlreadyCommitted(r) => ("already_committed", r),
        };
        Ok(json!({
            "status": status,
            "receipt": receipt_to_json(&receipt),
        }))
    }
}
