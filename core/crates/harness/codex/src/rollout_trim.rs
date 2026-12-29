//! Automatic lossless trimming of oversized Codex rollout JSONL files at the last compaction
//! point, plus fast tail reading of the latest `turn_context.payload.model`.
//!
//! Never call [`trim_rollout_at_last_compaction`] on a rollout belonging to a live, running
//! Codex agent — only when the runtime is stopped (e.g. immediately before a cold `thread/resume`
//! or headless ACP `session/load`).

use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{SystemTime, UNIX_EPOCH};

/// Default rollout size threshold above which automatic trimming runs (100 MiB).
pub const DEFAULT_ROLLOUT_TRIM_THRESHOLD_BYTES: u64 = 100 * 1024 * 1024;

/// Optional environment variable overriding [`DEFAULT_ROLLOUT_TRIM_THRESHOLD_BYTES`].
/// Setting `0` disables automatic rollout trimming.
pub const ROLLOUT_TRIM_THRESHOLD_ENV: &str = "NEXUS_CODEX_ROLLOUT_TRIM_BYTES";

const SCAN_CHUNK_BYTES: usize = 16 * 1024 * 1024;
const MODEL_SCAN_CHUNK_BYTES: usize = 4 * 1024 * 1024;
const IO_BUF_BYTES: usize = 1024 * 1024;

/// Outcome of [`trim_rollout_at_last_compaction`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TrimOutcome {
    /// Trimming disabled (`threshold_bytes == 0`).
    Disabled,
    /// Rollout is smaller than the configured threshold.
    BelowThreshold { bytes: u64, threshold: u64 },
    /// Rollout has no `"type":"compacted"` line after line 1 (`session_meta`).
    NoCompactionPoint,
    /// Rollout was trimmed and the discarded prefix was losslessly archived and verified.
    Trimmed {
        original_bytes: u64,
        trimmed_bytes: u64,
        archived_bytes: u64,
        archive_path: PathBuf,
    },
}

/// Resolve the active rollout trim threshold from [`ROLLOUT_TRIM_THRESHOLD_ENV`] or the default.
pub fn rollout_trim_threshold_bytes() -> u64 {
    std::env::var(ROLLOUT_TRIM_THRESHOLD_ENV)
        .ok()
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_ROLLOUT_TRIM_THRESHOLD_BYTES)
}

/// Find the rollout JSONL file for `thread_id` under `codex_home/sessions`.
///
/// Matches `rollout-...-<thread_id>.jsonl` recursively and picks the most recently modified file
/// if multiple matches exist.
pub fn find_codex_rollout_path(codex_home: &Path, thread_id: &str) -> Option<PathBuf> {
    if thread_id.is_empty() {
        return None;
    }
    let sessions_dir = codex_home.join("sessions");
    if !sessions_dir.is_dir() {
        return None;
    }
    let expected_suffix = format!("-{thread_id}.jsonl");
    let mut best: Option<(SystemTime, PathBuf)> = None;
    let mut stack = vec![sessions_dir];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let Ok(ft) = entry.file_type() else {
                continue;
            };
            let path = entry.path();
            if ft.is_dir() {
                stack.push(path);
            } else if ft.is_file() {
                let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                    continue;
                };
                if name.starts_with("rollout-") && name.ends_with(&expected_suffix) {
                    let mtime = entry
                        .metadata()
                        .and_then(|m| m.modified())
                        .unwrap_or(UNIX_EPOCH);
                    if best.as_ref().is_none_or(|(best_t, _)| mtime >= *best_t) {
                        best = Some((mtime, path));
                    }
                }
            }
        }
    }
    best.map(|(_, p)| p)
}

/// Maximum bytes read from line 1 (`session_meta`) when inspecting rollout metadata.
const SESSION_META_LINE_MAX_BYTES: usize = 1024 * 1024;

/// Read `payload.model_provider` from line 1 (`type == "session_meta"`) of a Codex rollout JSONL.
///
/// Returns `None` if the file cannot be read, line 1 exceeds the bounded cap, or `model_provider`
/// is absent/empty.
pub fn rollout_session_meta_model_provider(rollout_path: &Path) -> Option<String> {
    let file = File::open(rollout_path).ok()?;
    let mut reader = BufReader::new(file.take(SESSION_META_LINE_MAX_BYTES as u64));
    let mut first_line = String::new();
    let bytes = reader.read_line(&mut first_line).ok()?;
    if bytes == 0 {
        return None;
    }
    let parsed: serde_json::Value = serde_json::from_str(first_line.trim()).ok()?;
    if parsed.get("type").and_then(|v| v.as_str()) != Some("session_meta") {
        return None;
    }
    let provider = parsed
        .get("payload")
        .and_then(|p| p.get("model_provider"))
        .and_then(|v| v.as_str())?
        .trim();
    if provider.is_empty() {
        None
    } else {
        Some(provider.to_string())
    }
}

/// Read the latest non-empty `turn_context.payload.model` from `rollout_path` by scanning
/// backwards from EOF.
pub fn latest_rollout_turn_context_model(rollout_path: &Path) -> Option<String> {
    let mut file = File::open(rollout_path).ok()?;
    let file_len = file.metadata().ok()?.len();
    if file_len == 0 {
        return None;
    }

    let mut end = file_len;
    let mut carry = Vec::<u8>::new();

    while end > 0 {
        let start = end.saturating_sub(MODEL_SCAN_CHUNK_BYTES as u64);
        let len = (end - start) as usize;
        let mut buf = vec![0u8; len];
        file.seek(SeekFrom::Start(start)).ok()?;
        file.read_exact(&mut buf).ok()?;

        // Combine current chunk with carried partial head from the previously read (later) chunk.
        if !carry.is_empty() {
            buf.extend_from_slice(&carry);
            carry.clear();
        }

        // If start > 0, the bytes before the first '\n' belong to an incomplete line; carry them
        // to the next (earlier) chunk.
        let complete_start = if start > 0 {
            match buf.iter().position(|&b| b == b'\n') {
                Some(nl) => {
                    carry.extend_from_slice(&buf[..nl]);
                    nl + 1
                }
                None => {
                    carry = buf;
                    end = start;
                    continue;
                }
            }
        } else {
            0
        };

        for line in buf[complete_start..].rsplit(|&b| b == b'\n') {
            let line = trim_cr(line);
            if line.is_empty() {
                continue;
            }
            if !contains_subslice(line, b"\"turn_context\"") {
                continue;
            }
            if let Some(model) = parse_turn_context_model(line) {
                return Some(model);
            }
        }

        end = start;
    }

    if !carry.is_empty() {
        let line = trim_cr(&carry);
        if contains_subslice(line, b"\"turn_context\"") {
            return parse_turn_context_model(line);
        }
    }

    None
}

/// Losslessly trim `rollout_path` at its last `"type":"compacted"` line when its size is at least
/// `threshold_bytes`.
///
/// Keeps line 1 (`session_meta`) + everything from the last `"compacted"` line through EOF.
/// Archives the discarded middle prefix (`orig[first_line_end..cut_offset]`) via `zstd` to a
/// sibling `.pre-trim-<unix_ms>.zst` file and verifies the archive byte-for-byte via `zstd -dc`
/// before atomically replacing `rollout_path`.
pub fn trim_rollout_at_last_compaction(
    rollout_path: &Path,
    threshold_bytes: u64,
) -> io::Result<TrimOutcome> {
    if threshold_bytes == 0 {
        return Ok(TrimOutcome::Disabled);
    }
    let orig_size = fs::metadata(rollout_path)?.len();
    if orig_size < threshold_bytes {
        return Ok(TrimOutcome::BelowThreshold {
            bytes: orig_size,
            threshold: threshold_bytes,
        });
    }

    // 1. Read line 1 (session_meta) verbatim.
    let first_line = {
        let f = File::open(rollout_path)?;
        let mut reader = BufReader::new(f);
        let mut line = Vec::new();
        let n = reader.read_until(b'\n', &mut line)?;
        if n == 0 || !line.ends_with(b"\n") {
            return Ok(TrimOutcome::NoCompactionPoint);
        }
        line
    };
    let first_line_end = first_line.len() as u64;
    if first_line_end >= orig_size {
        return Ok(TrimOutcome::NoCompactionPoint);
    }

    // 2. Scan backwards for the last `"type":"compacted"` line strictly after line 1.
    let Some(cut_offset) = find_last_compacted_offset(rollout_path, orig_size, first_line_end)?
    else {
        return Ok(TrimOutcome::NoCompactionPoint);
    };
    if cut_offset <= first_line_end {
        return Ok(TrimOutcome::NoCompactionPoint);
    }

    let archived_bytes = cut_offset - first_line_end;
    let ts_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    let stem = rollout_path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("rollout");
    let parent = rollout_path.parent().unwrap_or_else(|| Path::new("."));
    let archive_base = parent.join(format!("{stem}.pre-trim-{ts_ms}"));
    let trim_tmp = parent.join(format!("{stem}.trim-{ts_ms}.jsonl.tmp"));

    // 3 & 4. Stream discarded prefix [first_line_end..cut_offset] to a lossless archive (preferring
    //        zstd, falling back to gzip when zstd is not installed on PATH) and verify the archive
    //        byte-for-byte against the original slice BEFORE replacing the live rollout file.
    let archive_path =
        archive_and_verify_slice(rollout_path, first_line_end, archived_bytes, &archive_base)?;

    // 5. Write trimmed rollout (line 1 + [cut_offset..orig_size]) to temp file, fsync, and atomic
    //    rename over `rollout_path`.
    let trimmed_bytes = match write_trimmed_rollout(
        rollout_path,
        &first_line,
        cut_offset,
        orig_size - cut_offset,
        &trim_tmp,
    ) {
        Ok(n) => n,
        Err(err) => {
            let _ = fs::remove_file(&trim_tmp);
            return Err(err);
        }
    };
    if let Err(err) = fs::rename(&trim_tmp, rollout_path) {
        let _ = fs::remove_file(&trim_tmp);
        return Err(err);
    }

    Ok(TrimOutcome::Trimmed {
        original_bytes: orig_size,
        trimmed_bytes,
        archived_bytes,
        archive_path,
    })
}

/// Best-effort automatic rollout trim using [`rollout_trim_threshold_bytes`].
/// Logs outcome and never fails the caller.
pub fn try_auto_trim_codex_rollout(rollout_path: &Path) -> Option<TrimOutcome> {
    let threshold = rollout_trim_threshold_bytes();
    match trim_rollout_at_last_compaction(rollout_path, threshold) {
        Ok(outcome) => {
            if let TrimOutcome::Trimmed {
                original_bytes,
                trimmed_bytes,
                archived_bytes,
                ref archive_path,
            } = outcome
            {
                tracing::info!(
                    rollout = %rollout_path.display(),
                    archive = %archive_path.display(),
                    original_bytes,
                    trimmed_bytes,
                    archived_bytes,
                    "codex rollout trimmed at last compaction point"
                );
            }
            Some(outcome)
        }
        Err(err) => {
            tracing::warn!(
                rollout = %rollout_path.display(),
                error = %err,
                "codex rollout auto-trim failed; proceeding with untrimmed rollout"
            );
            None
        }
    }
}

fn find_last_compacted_offset(
    rollout_path: &Path,
    file_len: u64,
    first_line_end: u64,
) -> io::Result<Option<u64>> {
    let mut file = File::open(rollout_path)?;
    let mut end = file_len;
    // Partial line head carried from the start of the previously scanned (later) chunk, together
    // with the exact file offset where that line ends (not needed; we track line start directly).
    let mut carry = Vec::<u8>::new();

    while end > first_line_end {
        let start = end
            .saturating_sub(SCAN_CHUNK_BYTES as u64)
            .max(first_line_end);
        let len = (end - start) as usize;
        let mut buf = vec![0u8; len];
        file.seek(SeekFrom::Start(start))?;
        file.read_exact(&mut buf)?;

        if !carry.is_empty() {
            buf.extend_from_slice(&carry);
            carry.clear();
        }

        // If `start > first_line_end`, bytes before the first '\n' are the tail of a line that
        // begins before `start`; carry them into the earlier chunk.
        let complete_start = if start > first_line_end {
            match buf.iter().position(|&b| b == b'\n') {
                Some(nl) => {
                    carry.extend_from_slice(&buf[..nl]);
                    nl + 1
                }
                None => {
                    carry = buf;
                    end = start;
                    continue;
                }
            }
        } else {
            0
        };

        // Iterate complete lines in `buf[complete_start..]` from the back while tracking their
        // exact byte start offset in the file.
        let mut cursor = buf.len();
        while cursor > complete_start {
            // Skip trailing '\n' at cursor - 1.
            let line_end = if buf[cursor - 1] == b'\n' {
                cursor - 1
            } else {
                cursor
            };
            let line_start = match buf[complete_start..line_end]
                .iter()
                .rposition(|&b| b == b'\n')
            {
                Some(rel_nl) => complete_start + rel_nl + 1,
                None => complete_start,
            };
            let line = trim_cr(&buf[line_start..line_end]);
            if !line.is_empty() && is_compacted_entry(line) {
                return Ok(Some(start + line_start as u64));
            }
            if line_start == complete_start {
                break;
            }
            cursor = line_start;
        }

        end = start;
    }

    if !carry.is_empty() {
        let line = trim_cr(&carry);
        if is_compacted_entry(line) {
            return Ok(Some(first_line_end));
        }
    }

    Ok(None)
}

fn is_compacted_entry(line: &[u8]) -> bool {
    if !contains_subslice(line, b"\"compacted\"") {
        return false;
    }
    let Ok(val) = serde_json::from_slice::<serde_json::Value>(line) else {
        return false;
    };
    val.get("type").and_then(|v| v.as_str()) == Some("compacted")
}

fn parse_turn_context_model(line: &[u8]) -> Option<String> {
    let val = serde_json::from_slice::<serde_json::Value>(line).ok()?;
    if val.get("type").and_then(|v| v.as_str()) != Some("turn_context") {
        return None;
    }
    val.get("payload")
        .and_then(|p| p.get("model"))
        .and_then(|m| m.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

#[derive(Clone, Copy)]
enum ArchiveCodec {
    Zstd,
    Gzip,
}

impl ArchiveCodec {
    fn extension(self) -> &'static str {
        match self {
            Self::Zstd => "zst",
            Self::Gzip => "gz",
        }
    }

    fn spawn_compress(self, archive_tmp: &Path) -> io::Result<std::process::Child> {
        match self {
            Self::Zstd => Command::new("zstd")
                .args(["-q", "-3", "-T2", "-f", "-o"])
                .arg(archive_tmp)
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn(),
            Self::Gzip => {
                let out_file = File::create(archive_tmp)?;
                Command::new("gzip")
                    .args(["-c", "-1"])
                    .stdin(Stdio::piped())
                    .stdout(Stdio::from(out_file))
                    .stderr(Stdio::piped())
                    .spawn()
            }
        }
    }

    fn spawn_decompress(self, archive_tmp: &Path) -> io::Result<std::process::Child> {
        match self {
            Self::Zstd => Command::new("zstd")
                .args(["-q", "-dc"])
                .arg(archive_tmp)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn(),
            Self::Gzip => Command::new("gzip")
                .args(["-dc"])
                .arg(archive_tmp)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn(),
        }
    }
}

fn archive_and_verify_slice(
    rollout_path: &Path,
    offset: u64,
    length: u64,
    archive_base: &Path,
) -> io::Result<PathBuf> {
    let mut last_not_found: Option<io::Error> = None;
    for codec in [ArchiveCodec::Zstd, ArchiveCodec::Gzip] {
        let ext = codec.extension();
        let archive_path = PathBuf::from(format!("{}.{ext}", archive_base.display()));
        let archive_tmp = PathBuf::from(format!("{}.{ext}.tmp", archive_base.display()));
        match write_compressed_slice(codec, rollout_path, offset, length, &archive_tmp) {
            Ok(()) => {
                if let Err(err) =
                    verify_compressed_slice_exact(codec, rollout_path, offset, length, &archive_tmp)
                {
                    let _ = fs::remove_file(&archive_tmp);
                    return Err(err);
                }
                fs::rename(&archive_tmp, &archive_path)?;
                return Ok(archive_path);
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                let _ = fs::remove_file(&archive_tmp);
                last_not_found = Some(err);
                continue;
            }
            Err(err) => {
                let _ = fs::remove_file(&archive_tmp);
                return Err(err);
            }
        }
    }
    Err(last_not_found.unwrap_or_else(|| io::Error::other("neither zstd nor gzip found on PATH")))
}

fn write_compressed_slice(
    codec: ArchiveCodec,
    rollout_path: &Path,
    offset: u64,
    length: u64,
    archive_tmp: &Path,
) -> io::Result<()> {
    let mut child = codec.spawn_compress(archive_tmp)?;

    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| io::Error::other("compressor stdin unavailable"))?;
    let mut src = File::open(rollout_path)?;
    src.seek(SeekFrom::Start(offset))?;
    let mut limited = src.take(length);
    let mut buf = vec![0u8; IO_BUF_BYTES];
    let mut written = 0u64;
    let copy_res: io::Result<()> = loop {
        match limited.read(&mut buf) {
            Ok(0) => break Ok(()),
            Ok(n) => {
                if let Err(e) = stdin.write_all(&buf[..n]) {
                    break Err(e);
                }
                written += n as u64;
            }
            Err(e) => break Err(e),
        }
    };
    drop(stdin);
    let output = child.wait_with_output()?;
    copy_res?;
    if !output.status.success() {
        return Err(io::Error::other(format!(
            "{} compression failed (status={}): {}",
            codec.extension(),
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    if written != length {
        return Err(io::Error::other(format!(
            "archived {written} bytes, expected {length}"
        )));
    }
    Ok(())
}

fn verify_compressed_slice_exact(
    codec: ArchiveCodec,
    rollout_path: &Path,
    offset: u64,
    length: u64,
    archive_tmp: &Path,
) -> io::Result<()> {
    let mut child = codec.spawn_decompress(archive_tmp)?;

    let mut stdout = child
        .stdout
        .take()
        .ok_or_else(|| io::Error::other("decompressor stdout unavailable"))?;
    let mut src = File::open(rollout_path)?;
    src.seek(SeekFrom::Start(offset))?;

    let mut orig_buf = vec![0u8; IO_BUF_BYTES];
    let mut dec_buf = vec![0u8; IO_BUF_BYTES];
    let mut remaining = length;

    let verify_res: io::Result<()> = (|| {
        while remaining > 0 {
            let want = (remaining as usize).min(IO_BUF_BYTES);
            src.read_exact(&mut orig_buf[..want])?;
            stdout.read_exact(&mut dec_buf[..want])?;
            if orig_buf[..want] != dec_buf[..want] {
                return Err(io::Error::other(
                    "archive verification mismatch against original rollout prefix",
                ));
            }
            remaining -= want as u64;
        }
        // Ensure decompressed stream has no extra trailing bytes.
        let mut extra = [0u8; 1];
        if stdout.read(&mut extra)? != 0 {
            return Err(io::Error::other(
                "archive decompressed more bytes than expected",
            ));
        }
        Ok(())
    })();

    drop(stdout);
    let output = child.wait_with_output()?;
    verify_res?;
    if !output.status.success() {
        return Err(io::Error::other(format!(
            "{} decompression verification failed (status={}): {}",
            codec.extension(),
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    Ok(())
}

fn write_trimmed_rollout(
    rollout_path: &Path,
    first_line: &[u8],
    cut_offset: u64,
    tail_len: u64,
    trim_tmp: &Path,
) -> io::Result<u64> {
    let mut out = File::create(trim_tmp)?;
    out.write_all(first_line)?;
    let mut src = File::open(rollout_path)?;
    src.seek(SeekFrom::Start(cut_offset))?;
    let mut limited = src.take(tail_len);
    let mut buf = vec![0u8; IO_BUF_BYTES];
    let mut copied = 0u64;
    loop {
        let n = limited.read(&mut buf)?;
        if n == 0 {
            break;
        }
        out.write_all(&buf[..n])?;
        copied += n as u64;
    }
    if copied != tail_len {
        return Err(io::Error::other(format!(
            "trimmed rollout tail truncated: copied {copied} bytes, expected {tail_len}"
        )));
    }
    out.sync_all()?;
    Ok(first_line.len() as u64 + copied)
}

fn trim_cr(line: &[u8]) -> &[u8] {
    line.strip_suffix(b"\r").unwrap_or(line)
}

fn contains_subslice(haystack: &[u8], needle: &[u8]) -> bool {
    if needle.is_empty() {
        return true;
    }
    haystack.windows(needle.len()).any(|w| w == needle)
}

/// Outcome of migrating a Codex thread's recorded `model_provider` to `"nexus_proxy"` (T-1864).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodexProviderMigrationOutcome {
    /// No rollout file found under `codex_home/sessions` for `thread_id` (fresh or absent thread).
    RolloutNotFound,
    /// Both the rollout `session_meta.payload.model_provider` and any matching `state_*.sqlite`
    /// `threads.model_provider` row are already `"nexus_proxy"`.
    AlreadyNexusProxy { rollout_path: PathBuf },
    /// Migrated rollout line 1 and/or `state_*.sqlite` rows to `"nexus_proxy"` after creating
    /// verified backups under `<codex_home>/backups/provider-migration/`.
    Migrated {
        from_provider: String,
        rollout_path: PathBuf,
        rollout_backup_path: Option<PathBuf>,
        updated_sqlite_dbs: Vec<PathBuf>,
        sqlite_backup_paths: Vec<PathBuf>,
    },
}

/// Enumerate Codex `state_*.sqlite` database files directly inside `codex_home`.
pub fn list_codex_state_sqlite_files(codex_home: &Path) -> Vec<PathBuf> {
    let Ok(entries) = fs::read_dir(codex_home) else {
        return Vec::new();
    };
    let mut dbs: Vec<PathBuf> = entries
        .flatten()
        .filter_map(|entry| {
            let ft = entry.file_type().ok()?;
            if !ft.is_file() {
                return None;
            }
            let name = entry.file_name().to_str()?.to_string();
            if name.starts_with("state") && name.ends_with(".sqlite") {
                Some(entry.path())
            } else {
                None
            }
        })
        .collect();
    dbs.sort();
    dbs
}

fn ensure_private_dir(dir: &Path) -> Result<(), String> {
    if !dir.exists() {
        let mut builder = fs::DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt as _;
            builder.mode(0o700);
        }
        builder
            .create(dir)
            .map_err(|e| format!("create directory {}: {e}", dir.display()))?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let _ = fs::set_permissions(dir, fs::Permissions::from_mode(0o700));
    }
    Ok(())
}

fn copy_file_private_synced(src: &Path, dst: &Path) -> Result<(), String> {
    let mut reader =
        File::open(src).map_err(|e| format!("open {} for backup: {e}", src.display()))?;
    let mut opts = fs::OpenOptions::new();
    opts.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.mode(0o600);
    }
    let mut writer = opts
        .open(dst)
        .map_err(|e| format!("create backup {}: {e}", dst.display()))?;
    io::copy(&mut reader, &mut writer)
        .map_err(|e| format!("copy {} -> {}: {e}", src.display(), dst.display()))?;
    writer
        .sync_all()
        .map_err(|e| format!("sync backup {}: {e}", dst.display()))?;
    Ok(())
}

async fn sqlite_vacuum_into(src_db: &Path, dst_db: &Path) -> Result<(), String> {
    if dst_db.exists() {
        let _ = fs::remove_file(dst_db);
    }
    let db = libsql::Builder::new_local(src_db)
        .build()
        .await
        .map_err(|e| format!("open sqlite {}: {e}", src_db.display()))?;
    let conn = db
        .connect()
        .map_err(|e| format!("connect sqlite {}: {e}", src_db.display()))?;
    let _ = conn.execute("PRAGMA busy_timeout = 5000", ()).await;
    let dst_str = dst_db
        .to_str()
        .ok_or_else(|| format!("non-UTF-8 sqlite destination path {}", dst_db.display()))?;
    conn.execute("VACUUM INTO ?1", libsql::params![dst_str])
        .await
        .map_err(|e| format!("VACUUM INTO {}: {e}", dst_db.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let _ = fs::set_permissions(dst_db, fs::Permissions::from_mode(0o600));
    }
    Ok(())
}

async fn read_sqlite_thread_model_provider(
    db_path: &Path,
    thread_id: &str,
) -> Result<Option<String>, String> {
    let db = libsql::Builder::new_local(db_path)
        .build()
        .await
        .map_err(|e| format!("open sqlite {}: {e}", db_path.display()))?;
    let conn = db
        .connect()
        .map_err(|e| format!("connect sqlite {}: {e}", db_path.display()))?;
    let _ = conn.execute("PRAGMA busy_timeout = 5000", ()).await;
    let mut table_rows = conn
        .query(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'threads' LIMIT 1",
            (),
        )
        .await
        .map_err(|e| format!("inspect tables in {}: {e}", db_path.display()))?;
    if table_rows
        .next()
        .await
        .map_err(|e| format!("read table check in {}: {e}", db_path.display()))?
        .is_none()
    {
        return Ok(None);
    }
    let mut rows = conn
        .query(
            "SELECT model_provider FROM threads WHERE id = ?1 LIMIT 1",
            libsql::params![thread_id],
        )
        .await
        .map_err(|e| format!("query threads.model_provider in {}: {e}", db_path.display()))?;
    let Some(row) = rows
        .next()
        .await
        .map_err(|e| format!("read thread row in {}: {e}", db_path.display()))?
    else {
        return Ok(None);
    };
    let val: Option<String> = row.get(0).map_err(|e| {
        format!(
            "decode threads.model_provider in {}: {e}",
            db_path.display()
        )
    })?;
    Ok(val.map(|s| s.trim().to_string()).filter(|s| !s.is_empty()))
}

async fn update_sqlite_thread_model_provider(
    db_path: &Path,
    thread_id: &str,
    provider: &str,
) -> Result<u64, String> {
    let db = libsql::Builder::new_local(db_path)
        .build()
        .await
        .map_err(|e| format!("open sqlite {}: {e}", db_path.display()))?;
    let conn = db
        .connect()
        .map_err(|e| format!("connect sqlite {}: {e}", db_path.display()))?;
    let _ = conn.execute("PRAGMA busy_timeout = 5000", ()).await;
    let updated = conn
        .execute(
            "UPDATE threads SET model_provider = ?1 WHERE id = ?2 AND COALESCE(model_provider, '') != ?1",
            libsql::params![provider, thread_id],
        )
        .await
        .map_err(|e| format!("update threads.model_provider in {}: {e}", db_path.display()))?;
    Ok(updated)
}

fn rewrite_rollout_session_meta_provider_atomic(
    rollout_path: &Path,
    new_provider: &str,
) -> Result<(), String> {
    let src_file = File::open(rollout_path)
        .map_err(|e| format!("open rollout {}: {e}", rollout_path.display()))?;
    let mut reader = BufReader::with_capacity(IO_BUF_BYTES, src_file);
    let mut first_line = String::new();
    let bytes = reader
        .read_line(&mut first_line)
        .map_err(|e| format!("read rollout line 1 {}: {e}", rollout_path.display()))?;
    if bytes == 0 {
        return Err(format!("rollout {} is empty", rollout_path.display()));
    }
    if bytes > SESSION_META_LINE_MAX_BYTES {
        return Err(format!(
            "rollout {} line 1 exceeds bounded cap ({bytes} bytes)",
            rollout_path.display()
        ));
    }
    let mut parsed: serde_json::Value = serde_json::from_str(first_line.trim())
        .map_err(|e| format!("parse rollout line 1 JSON {}: {e}", rollout_path.display()))?;
    if parsed.get("type").and_then(|v| v.as_str()) != Some("session_meta") {
        return Err(format!(
            "rollout {} line 1 is not session_meta",
            rollout_path.display()
        ));
    }
    let payload = parsed
        .get_mut("payload")
        .and_then(|v| v.as_object_mut())
        .ok_or_else(|| {
            format!(
                "rollout {} session_meta missing payload object",
                rollout_path.display()
            )
        })?;
    payload.insert(
        "model_provider".to_string(),
        serde_json::Value::String(new_provider.to_string()),
    );
    let mut updated_line = serde_json::to_string(&parsed)
        .map_err(|e| format!("serialize updated session_meta: {e}"))?;
    updated_line.push('\n');

    let parent = rollout_path
        .parent()
        .ok_or_else(|| format!("rollout {} has no parent directory", rollout_path.display()))?;
    let tmp_path = parent.join(format!(
        ".rollout-migrate-{}.tmp",
        uuid::Uuid::new_v4().simple()
    ));

    let write_res: Result<(), String> = (|| {
        let mut opts = fs::OpenOptions::new();
        opts.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            opts.mode(0o600);
        }
        let mut out = opts
            .open(&tmp_path)
            .map_err(|e| format!("create temp rollout {}: {e}", tmp_path.display()))?;
        out.write_all(updated_line.as_bytes())
            .map_err(|e| format!("write updated session_meta: {e}"))?;
        io::copy(&mut reader, &mut out).map_err(|e| format!("stream copy rollout tail: {e}"))?;
        out.sync_all()
            .map_err(|e| format!("sync temp rollout {}: {e}", tmp_path.display()))?;
        Ok(())
    })();

    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(err);
    }

    if let Err(err) = fs::rename(&tmp_path, rollout_path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(format!(
            "atomic replace rollout {}: {err}",
            rollout_path.display()
        ));
    }
    Ok(())
}

/// Migrate a legacy Codex thread in `codex_home` from its pre-proxy `model_provider` (e.g.
/// `"openai"`) to `"nexus_proxy"`, preserving the full conversation history and creating verified
/// backups under `<codex_home>/backups/provider-migration/` BEFORE mutating any file (T-1864).
///
/// Updates BOTH:
/// 1. Rollout JSONL line 1 `session_meta.payload.model_provider` (streaming atomic rewrite), AND
/// 2. Every `codex_home/state_*.sqlite` `threads.model_provider` row matching `thread_id`.
///
/// Codex (`codex app-server` / `codex-acp`) checks both sources on `thread/resume` and rejects
/// resume with `-32600` if they disagree. Updating only the rollout fails resume; updating both
/// resumes the exact same thread under `modelProvider = "nexus_proxy"`.
pub async fn migrate_codex_thread_to_nexus_proxy(
    codex_home: &Path,
    thread_id: &str,
) -> Result<CodexProviderMigrationOutcome, String> {
    let trimmed_tid = thread_id.trim();
    if trimmed_tid.is_empty() {
        return Err("cannot migrate Codex thread with empty thread_id".into());
    }
    let Some(rollout_path) = find_codex_rollout_path(codex_home, trimmed_tid) else {
        return Ok(CodexProviderMigrationOutcome::RolloutNotFound);
    };

    let rollout_provider = rollout_session_meta_model_provider(&rollout_path);
    let rollout_needs_update = rollout_provider.as_deref() != Some("nexus_proxy");

    let sqlite_dbs = list_codex_state_sqlite_files(codex_home);
    let mut sqlite_targets: Vec<(PathBuf, String)> = Vec::new();
    for db_path in sqlite_dbs {
        if let Some(db_provider) = read_sqlite_thread_model_provider(&db_path, trimmed_tid).await? {
            if db_provider != "nexus_proxy" {
                sqlite_targets.push((db_path, db_provider));
            }
        }
    }

    if !rollout_needs_update && sqlite_targets.is_empty() {
        return Ok(CodexProviderMigrationOutcome::AlreadyNexusProxy { rollout_path });
    }

    let from_provider = rollout_provider
        .clone()
        .filter(|p| p != "nexus_proxy")
        .or_else(|| sqlite_targets.first().map(|(_, p)| p.clone()))
        .unwrap_or_else(|| "unknown".to_string());

    let backup_dir = codex_home.join("backups").join("provider-migration");
    ensure_private_dir(&backup_dir)?;
    let epoch_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    let unique = uuid::Uuid::new_v4().simple().to_string();
    let short_uid = &unique[..8];

    // 1. Back up rollout + matching state_*.sqlite files BEFORE any mutation.
    let rollout_backup_path = if rollout_needs_update {
        let file_name = rollout_path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("rollout.jsonl");
        let bak = backup_dir.join(format!(
            "{file_name}.pre-nexus-proxy-{epoch_ms}-{short_uid}.bak"
        ));
        copy_file_private_synced(&rollout_path, &bak)?;
        Some(bak)
    } else {
        None
    };

    let mut sqlite_backup_paths = Vec::new();
    for (db_path, _) in &sqlite_targets {
        let db_name = db_path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("state.sqlite");
        let bak = backup_dir.join(format!(
            "{db_name}.pre-nexus-proxy-{epoch_ms}-{short_uid}.bak"
        ));
        sqlite_vacuum_into(db_path, &bak).await?;
        sqlite_backup_paths.push(bak);
    }

    // 2. Rewrite rollout line 1 atomically.
    if rollout_needs_update {
        rewrite_rollout_session_meta_provider_atomic(&rollout_path, "nexus_proxy")?;
    }

    // 3. Update state_*.sqlite rows; roll back rollout if SQLite update fails.
    let mut updated_sqlite_dbs = Vec::new();
    for (db_path, _) in &sqlite_targets {
        if let Err(err) =
            update_sqlite_thread_model_provider(db_path, trimmed_tid, "nexus_proxy").await
        {
            if let Some(ref bak) = rollout_backup_path {
                let _ = fs::copy(bak, &rollout_path);
            }
            return Err(err);
        }
        updated_sqlite_dbs.push(db_path.clone());
    }

    // 4. Verify post-condition on both rollout and SQLite.
    if rollout_session_meta_model_provider(&rollout_path).as_deref() != Some("nexus_proxy") {
        if let Some(ref bak) = rollout_backup_path {
            let _ = fs::copy(bak, &rollout_path);
        }
        return Err(format!(
            "post-migration verification failed: {} still does not record model_provider=nexus_proxy",
            rollout_path.display()
        ));
    }
    for db_path in &updated_sqlite_dbs {
        let verified = read_sqlite_thread_model_provider(db_path, trimmed_tid).await?;
        if verified.as_deref() != Some("nexus_proxy") {
            return Err(format!(
                "post-migration verification failed: {} thread {} still has model_provider={:?}",
                db_path.display(),
                trimmed_tid,
                verified
            ));
        }
    }

    Ok(CodexProviderMigrationOutcome::Migrated {
        from_provider,
        rollout_path,
        rollout_backup_path,
        updated_sqlite_dbs,
        sqlite_backup_paths,
    })
}

/// Returns `true` iff `db_path` has a `backfill_state` table containing a row with
/// `status = 'complete'`. Used to detect empty/aborted stub `state_*.sqlite` files left behind
/// by interrupted startups so they are automatically re-seeded from a complete source snapshot.
async fn sqlite_backfill_is_complete(db_path: &Path) -> bool {
    let Ok(db) = libsql::Builder::new_local(db_path).build().await else {
        return false;
    };
    let Ok(conn) = db.connect() else {
        return false;
    };
    let _ = conn.execute("PRAGMA busy_timeout = 5000", ()).await;
    let Ok(mut table_rows) = conn
        .query(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'backfill_state' LIMIT 1",
            (),
        )
        .await
    else {
        return false;
    };
    if table_rows.next().await.ok().flatten().is_none() {
        return false;
    }
    let Ok(mut rows) = conn
        .query(
            "SELECT 1 FROM backfill_state WHERE status = 'complete' LIMIT 1",
            (),
        )
        .await
    else {
        return false;
    };
    rows.next().await.ok().flatten().is_some()
}

/// Safely provision `source_codex_home/state_*.sqlite` into an isolated `target_codex_home` using
/// SQLite online snapshot (`VACUUM INTO`) + atomic rename (T-1864).
///
/// Why online snapshot instead of a bare symlink: SQLite computes `-wal`/`-shm` paths by string
/// concatenation on the opened path without calling `realpath`, so bare symlinks across multiple
/// Codex processes risk WAL divergence. A WAL-safe `VACUUM INTO` snapshot copies `backfill_state`
/// and `threads` in milliseconds so `codex app-server` / `codex-acp` never re-indexes gigabytes
/// of `sessions/` on startup (`ACP initialize` finishes in `<1s`), while keeping each isolated
/// `CODEX_HOME`'s WAL completely private.
pub async fn sync_codex_state_sqlite_into_isolated_home(
    source_codex_home: &Path,
    target_codex_home: &Path,
    target_thread_id: Option<&str>,
) -> Result<Vec<PathBuf>, String> {
    if source_codex_home == target_codex_home {
        return Ok(Vec::new());
    }
    let source_dbs = list_codex_state_sqlite_files(source_codex_home);
    let mut synced = Vec::new();
    for src_db in source_dbs {
        let Some(name) = src_db.file_name() else {
            continue;
        };
        let dst_db = target_codex_home.join(name);
        let mut should_sync = !dst_db.exists();
        if !should_sync
            && !sqlite_backfill_is_complete(&dst_db).await
            && sqlite_backfill_is_complete(&src_db).await
        {
            should_sync = true;
        }
        if !should_sync {
            if let Some(tid) = target_thread_id.map(str::trim).filter(|t| !t.is_empty()) {
                // If target DB is missing the thread we are about to resume, or still has a stale
                // non-nexus_proxy provider while source was already migrated, refresh it cleanly.
                let dst_provider = read_sqlite_thread_model_provider(&dst_db, tid)
                    .await
                    .ok()
                    .flatten();
                let src_provider = read_sqlite_thread_model_provider(&src_db, tid)
                    .await
                    .ok()
                    .flatten();
                if dst_provider.is_none() && src_provider.is_some() {
                    should_sync = true;
                } else if dst_provider.as_deref() != Some("nexus_proxy")
                    && src_provider.as_deref() == Some("nexus_proxy")
                {
                    let _ = update_sqlite_thread_model_provider(&dst_db, tid, "nexus_proxy").await;
                }
            }
        }
        if should_sync {
            let tmp = target_codex_home.join(format!(
                ".{}.sync-{}.tmp",
                name.to_string_lossy(),
                uuid::Uuid::new_v4().simple()
            ));
            if let Err(err) = sqlite_vacuum_into(&src_db, &tmp).await {
                let _ = fs::remove_file(&tmp);
                return Err(err);
            }
            // Remove any stale WAL/SHM sidecars in target before atomically replacing the DB.
            let _ = fs::remove_file(format!("{}-wal", dst_db.display()));
            let _ = fs::remove_file(format!("{}-shm", dst_db.display()));
            if let Err(err) = fs::rename(&tmp, &dst_db) {
                let _ = fs::remove_file(&tmp);
                return Err(format!(
                    "atomic install synced sqlite {}: {err}",
                    dst_db.display()
                ));
            }
            synced.push(dst_db);
        }
    }
    Ok(synced)
}
