//! Response-model and token-usage facts from Antigravity `transcript_full.jsonl` `PLANNER_RESPONSE`
//! records.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use nexus_agent::adapter::{
    AdapterTelemetryCapability, AdapterTelemetryReportingProfile, NativeModelReportingProfile,
};
use nexus_contracts::model_report::{ModelEvidenceField, ModelEvidenceValue, NativeModelUpdate};
use nexus_contracts::telemetry::{
    ContextObservation, ContextTokenValue, NativeTelemetryUpdate, NativeTelemetryValue,
    TelemetryCounter, TelemetryId, TelemetryMetadata, TelemetryProvenance, TelemetryTimestamp,
    TokenUsageObservation, TokenUsageScope,
};
use nexus_contracts::{
    ModelEvidenceCapability, ModelInvalidReason, ModelObservation, ModelObservationSource,
    ModelReportBackend, ModelUnknownReason,
};
use serde_json::Value;

/// One opened transcript file (or bounded tail slice) and its OS identity.
pub struct AntigravityTranscriptRead {
    path: PathBuf,
    handle: Arc<same_file::Handle>,
    start_offset: u64,
    file_len: u64,
    bytes: Vec<u8>,
}

/// Append-only continuity checkpoint over a transcript file.
pub struct AntigravityTranscriptCheckpoint {
    path: PathBuf,
    handle: Option<Arc<same_file::Handle>>,
    len: usize,
    digest: [u8; 32],
    hasher: sha2::Sha256,
}

impl AntigravityTranscriptRead {
    /// Open and read the full regular, non-symlink transcript file atomically with its OS handle.
    pub fn open(path: &Path) -> std::io::Result<Self> {
        Self::open_tail(path, 0, usize::MAX)
    }

    /// Open a regular, non-symlink transcript file, seek directly to `start_offset`, and read at
    /// most `max_bytes` bytes so steady-state polls avoid reading or re-hashing historical bytes.
    pub fn open_tail(path: &Path, start_offset: u64, max_bytes: usize) -> std::io::Result<Self> {
        use std::io::{Read, Seek, SeekFrom};
        let mut opts = std::fs::OpenOptions::new();
        opts.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.custom_flags(libc::O_NOFOLLOW);
        }
        let mut file = opts.open(path)?;
        let meta = file.metadata()?;
        if !meta.file_type().is_file() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                format!("refusing non-regular transcript file {}", path.display()),
            ));
        }
        let file_len = meta.len();
        let clamped_start = start_offset.min(file_len);
        if clamped_start > 0 {
            file.seek(SeekFrom::Start(clamped_start))?;
        }
        let mut bytes = Vec::new();
        if max_bytes == usize::MAX {
            file.read_to_end(&mut bytes)?;
        } else {
            (&mut file).take(max_bytes as u64).read_to_end(&mut bytes)?;
        }
        Ok(Self {
            path: path.to_owned(),
            handle: Arc::new(same_file::Handle::from_file(file)?),
            start_offset: clamped_start,
            file_len,
            bytes,
        })
    }

    pub fn len(&self) -> u64 {
        self.start_offset + self.bytes.len() as u64
    }

    pub fn file_len(&self) -> u64 {
        self.file_len
    }

    pub fn start_offset(&self) -> u64 {
        self.start_offset
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Extract all `PLANNER_RESPONSE` model/usage facts starting at or after byte `floor`.
    pub fn response_models_after(
        &self,
        conversation_id: &str,
        floor: u64,
    ) -> Vec<(AntigravityResponseModel, u64)> {
        let mut models = Vec::new();
        let mut consumed = 0usize;
        let mut subslice_base = 0usize;
        let mut stream = serde_json::Deserializer::from_slice(&self.bytes).into_iter::<Value>();
        loop {
            let mut start = subslice_base + stream.byte_offset();
            while self.bytes.get(start).is_some_and(u8::is_ascii_whitespace) {
                start += 1;
            }
            match stream.next() {
                Some(Ok(value)) => {
                    consumed = subslice_base + stream.byte_offset();
                    let abs_start = self.start_offset + start as u64;
                    let abs_end = self.start_offset + consumed as u64;
                    if abs_start >= floor {
                        if let Some(model) = parse_response_model(&value, conversation_id) {
                            models.push((model, abs_end));
                        }
                    }
                }
                Some(Err(err)) if err.is_eof() => break,
                Some(Err(_)) => {
                    if let Some(nl) = self.bytes[consumed..].iter().position(|&b| b == b'\n') {
                        consumed += nl + 1;
                        subslice_base = consumed;
                        stream = serde_json::Deserializer::from_slice(&self.bytes[subslice_base..])
                            .into_iter::<Value>();
                    } else {
                        break;
                    }
                }
                None => break,
            }
        }
        models
    }

    pub fn checkpoint(&self) -> AntigravityTranscriptCheckpoint {
        use sha2::Digest;
        let mut hasher = sha2::Sha256::new();
        hasher.update(&self.bytes);
        let digest = hasher.clone().finalize().into();
        AntigravityTranscriptCheckpoint {
            path: self.path.clone(),
            handle: Some(self.handle.clone()),
            len: self.start_offset as usize + self.bytes.len(),
            digest,
            hasher,
        }
    }

    /// Advance `previous` incrementally using only the newly appended bytes in `self`, avoiding
    /// re-reading or re-hashing historical prefix bytes.
    pub fn checkpoint_continuing(
        &self,
        previous: &AntigravityTranscriptCheckpoint,
    ) -> AntigravityTranscriptCheckpoint {
        use sha2::Digest;
        if self.start_offset == 0 {
            return self.checkpoint();
        }
        let prev_len = previous.len as u64;
        if self.start_offset <= prev_len && self.len() >= prev_len {
            let delta_start = (prev_len - self.start_offset) as usize;
            let mut hasher = previous.hasher.clone();
            hasher.update(&self.bytes[delta_start..]);
            let digest = hasher.clone().finalize().into();
            return AntigravityTranscriptCheckpoint {
                path: self.path.clone(),
                handle: Some(self.handle.clone()),
                len: self.len() as usize,
                digest,
                hasher,
            };
        }
        self.checkpoint()
    }

    pub fn continues(&self, previous: &AntigravityTranscriptCheckpoint) -> bool {
        use sha2::Digest;
        if self.path != previous.path {
            return false;
        }
        if !previous
            .handle
            .as_ref()
            .is_none_or(|handle| &self.handle == handle)
        {
            return false;
        }
        if self.start_offset == 0 {
            return self.bytes.get(..previous.len).is_some_and(|prefix| {
                <[u8; 32]>::from(sha2::Sha256::digest(prefix)) == previous.digest
            });
        }
        // Tail read starting at or before `previous.len` over the exact same OS file handle
        // (same inode) where the file has not been truncated below `previous.len`.
        previous.handle.is_some()
            && self.file_len >= previous.len as u64
            && self.start_offset <= previous.len as u64
    }
}

impl AntigravityTranscriptCheckpoint {
    pub fn capture(path: &Path) -> std::io::Result<Self> {
        use sha2::Digest;
        use std::io::Read;
        let mut opts = std::fs::OpenOptions::new();
        opts.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.custom_flags(libc::O_NOFOLLOW);
        }
        match opts.open(path) {
            Ok(mut file) => {
                let meta = file.metadata()?;
                if !meta.file_type().is_file() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::PermissionDenied,
                        format!("refusing non-regular transcript file {}", path.display()),
                    ));
                }
                let mut hasher = sha2::Sha256::new();
                let mut len = 0usize;
                let mut buf = [0u8; 64 * 1024];
                loop {
                    let read = file.read(&mut buf)?;
                    if read == 0 {
                        break;
                    }
                    hasher.update(&buf[..read]);
                    len = len.saturating_add(read);
                }
                let digest = hasher.clone().finalize().into();
                Ok(Self {
                    path: path.to_owned(),
                    handle: Some(Arc::new(same_file::Handle::from_file(file)?)),
                    len,
                    digest,
                    hasher,
                })
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let hasher = sha2::Sha256::new();
                let digest = hasher.clone().finalize().into();
                Ok(Self {
                    path: path.to_owned(),
                    handle: None,
                    len: 0,
                    digest,
                    hasher,
                })
            }
            Err(error) => Err(error),
        }
    }

    /// Capture an empty checkpoint at byte 0 for a freshly discovered conversation transcript so
    /// the first turn's `PLANNER_RESPONSE` is admitted even if written before the first poll.
    pub fn fresh_from_zero(path: &Path) -> Self {
        use sha2::Digest;
        let hasher = sha2::Sha256::new();
        let digest = hasher.clone().finalize().into();
        Self {
            path: path.to_owned(),
            handle: None,
            len: 0,
            digest,
            hasher,
        }
    }

    pub fn matches_path(&self, path: &Path) -> bool {
        self.path == path
    }

    pub fn is_missing(&self) -> bool {
        self.handle.is_none()
    }

    pub fn byte_floor(&self) -> u64 {
        self.len as u64
    }
}

/// Native transcript source selected for model reporting.
pub struct CapturedAntigravityResponseSource {
    root: String,
    checkpoint: AntigravityTranscriptCheckpoint,
}

impl CapturedAntigravityResponseSource {
    pub fn root(&self) -> &str {
        &self.root
    }

    pub fn into_checkpoint(self) -> AntigravityTranscriptCheckpoint {
        self.checkpoint
    }
}

/// Capture an Antigravity transcript source from the hook log or persisted runtime state,
/// pinned strictly under `$HOME/.gemini/antigravity-cli/brain/<conversation_id>/...`.
pub fn capture_response_source(
    hook_path: &Path,
    after_hook_offset: u64,
    retained_root: Option<&str>,
    stored_source: Option<(&str, &Path)>,
) -> std::io::Result<Option<CapturedAntigravityResponseSource>> {
    let default_root = crate::native::bridge::default_brain_root();
    capture_response_source_in_brain_root(
        hook_path,
        after_hook_offset,
        retained_root,
        stored_source,
        default_root.as_deref(),
    )
}

/// Bounded chunk size for streaming hook-log discovery without `read_to_end`.
const HOOK_SCAN_CHUNK_BYTES: usize = 64 * 1024;
/// Maximum buffered bytes for any single incomplete hook-log JSON object.
const MAX_HOOK_PENDING_OBJECT_BYTES: usize = 4 * 1024 * 1024;
/// Maximum total hook-log bytes scanned in one source-discovery call.
const MAX_HOOK_SCAN_BYTES: u64 = 16 * 1024 * 1024;

/// Capture an Antigravity transcript source pinned strictly beneath `brain_root/<conversation_id>`.
pub fn capture_response_source_in_brain_root(
    hook_path: &Path,
    after_hook_offset: u64,
    retained_root: Option<&str>,
    stored_source: Option<(&str, &Path)>,
    brain_root: Option<&Path>,
) -> std::io::Result<Option<CapturedAntigravityResponseSource>> {
    use std::io::{Read, Seek, SeekFrom};

    let Some(brain_root) = brain_root else {
        return Ok(None);
    };
    let seek_start = if retained_root.is_none() {
        after_hook_offset
    } else {
        0
    };
    let mut pinned_root: Option<String> = retained_root
        .filter(|r| crate::native::bridge::validate_conversation_id(r))
        .map(str::to_string);
    let mut saw_session_start = false;
    let mut selected: Option<(String, PathBuf, bool)> = None;

    match open_regular_hook_file(hook_path) {
        Ok(mut file) => {
            let file_len = file.metadata()?.len();
            let base_offset = if seek_start <= file_len {
                seek_start
            } else {
                0
            };
            // When the unread hook log exceeds MAX_HOOK_SCAN_BYTES, tail-scan the last
            // MAX_HOOK_SCAN_BYTES instead of scanning from offset 0 and slicing mid-line at the
            // cap. When `retained_root` is absent, first establish the authoritative parent root
            // from the head starting at `base_offset` (bounded by MAX_HOOK_PENDING_OBJECT_BYTES)
            // so a tail-first child subagent hook can never hijack the runtime's root; if no
            // valid root can be established from the head prefix, fail closed (`Ok(None)`).
            let tail_window = file_len.saturating_sub(base_offset) > MAX_HOOK_SCAN_BYTES;
            if tail_window && pinned_root.is_none() {
                if base_offset > 0 {
                    file.seek(SeekFrom::Start(base_offset))?;
                }
                let mut head_pending: Vec<u8> = Vec::new();
                let mut head_base = base_offset;
                let mut head_scanned: usize = 0;
                let mut head_chunk = [0u8; HOOK_SCAN_CHUNK_BYTES];
                'head_probe: while head_scanned < MAX_HOOK_PENDING_OBJECT_BYTES {
                    let to_read = head_chunk
                        .len()
                        .min(MAX_HOOK_PENDING_OBJECT_BYTES - head_scanned);
                    let read = file.read(&mut head_chunk[..to_read])?;
                    if read == 0 {
                        break;
                    }
                    head_scanned += read;
                    head_pending.extend_from_slice(&head_chunk[..read]);
                    let mut consumed = 0usize;
                    let mut subslice_base = 0usize;
                    let mut stream =
                        serde_json::Deserializer::from_slice(&head_pending).into_iter::<Value>();
                    while let Some(item) = stream.next() {
                        let value = match item {
                            Ok(v) => {
                                consumed = subslice_base + stream.byte_offset();
                                v
                            }
                            Err(err) if err.is_eof() => break,
                            Err(_) => {
                                if let Some(nl) =
                                    head_pending[consumed..].iter().position(|&b| b == b'\n')
                                {
                                    consumed += nl + 1;
                                    subslice_base = consumed;
                                    stream = serde_json::Deserializer::from_slice(
                                        &head_pending[subslice_base..],
                                    )
                                    .into_iter::<Value>();
                                    continue;
                                }
                                break;
                            }
                        };
                        let offset = head_base + consumed as u64;
                        if offset <= after_hook_offset {
                            continue;
                        }
                        let record = crate::native::transcript::parse_hook_record(&value, offset);
                        if !record.valid {
                            continue;
                        }
                        let Some(conv_id) = record.conversation_id else {
                            continue;
                        };
                        if record.event.as_deref() == Some("SessionStart") {
                            saw_session_start = true;
                        }
                        if let Some(raw_path) = record.transcript_path {
                            if let Some(validated_path) =
                                crate::native::bridge::validate_transcript_path_under_brain_root(
                                    brain_root,
                                    &conv_id,
                                    Path::new(&raw_path),
                                )
                            {
                                selected =
                                    Some((conv_id.clone(), validated_path, saw_session_start));
                            }
                        }
                        pinned_root = Some(conv_id);
                        break 'head_probe;
                    }
                    if consumed > 0 {
                        head_pending.drain(..consumed);
                        head_base += consumed as u64;
                    }
                }
                if pinned_root.is_none() {
                    return Ok(None);
                }
            }
            let scan_start = if tail_window {
                file_len - MAX_HOOK_SCAN_BYTES
            } else {
                base_offset
            };
            let mut skipping_partial_head = false;
            if tail_window {
                file.seek(SeekFrom::Start(scan_start - 1))?;
                let mut prev = [0u8; 1];
                let prev_read = file.read(&mut prev)?;
                skipping_partial_head = prev_read == 0 || prev[0] != b'\n';
            } else if scan_start > 0 {
                file.seek(SeekFrom::Start(scan_start))?;
            }
            let mut pending: Vec<u8> = Vec::new();
            let mut pending_base = scan_start;
            let mut scanned: u64 = 0;
            let mut chunk = [0u8; HOOK_SCAN_CHUNK_BYTES];
            loop {
                let remaining_budget = MAX_HOOK_SCAN_BYTES.saturating_sub(scanned);
                let to_read = (chunk.len() as u64).min(remaining_budget) as usize;
                let (read, hit_scan_cap, at_real_eof) = if to_read == 0 {
                    // Distinguish hitting MAX_HOOK_SCAN_BYTES while more file bytes remain from
                    // reaching genuine OS EOF so a cap-sliced line is never conflated with an
                    // in-progress writer flush.
                    let mut probe = [0u8; 1];
                    let more_bytes = file.read(&mut probe)? > 0;
                    (0usize, more_bytes, !more_bytes)
                } else {
                    let n = file.read(&mut chunk[..to_read])?;
                    (n, false, n == 0)
                };
                if read > 0 {
                    scanned = scanned.saturating_add(read as u64);
                    pending.extend_from_slice(&chunk[..read]);
                }

                if skipping_partial_head {
                    if let Some(nl) = pending.iter().position(|&b| b == b'\n') {
                        pending.drain(..=nl);
                        pending_base += (nl + 1) as u64;
                        skipping_partial_head = false;
                    } else {
                        pending_base += pending.len() as u64;
                        pending.clear();
                        if hit_scan_cap || at_real_eof {
                            break;
                        }
                        continue;
                    }
                }

                let mut consumed = 0usize;
                let mut subslice_base = 0usize;
                let mut stream =
                    serde_json::Deserializer::from_slice(&pending).into_iter::<Value>();
                let mut hit_eof_partial = false;
                let mut hit_cap_partial = false;
                while let Some(item) = stream.next() {
                    let value = match item {
                        Ok(v) => {
                            consumed = subslice_base + stream.byte_offset();
                            v
                        }
                        Err(err) if err.is_eof() => {
                            if hit_scan_cap {
                                hit_cap_partial = true;
                            } else {
                                hit_eof_partial = true;
                            }
                            break;
                        }
                        Err(_) => {
                            if let Some(nl) = pending[consumed..].iter().position(|&b| b == b'\n') {
                                consumed += nl + 1;
                                subslice_base = consumed;
                                stream =
                                    serde_json::Deserializer::from_slice(&pending[subslice_base..])
                                        .into_iter::<Value>();
                                continue;
                            }
                            if hit_scan_cap {
                                hit_cap_partial = true;
                                break;
                            }
                            if !at_real_eof && pending.len() < MAX_HOOK_PENDING_OBJECT_BYTES {
                                break;
                            }
                            return Err(std::io::Error::new(
                                std::io::ErrorKind::InvalidData,
                                "malformed Antigravity hook log",
                            ));
                        }
                    };
                    let offset = pending_base + consumed as u64;
                    let record = crate::native::transcript::parse_hook_record(&value, offset);
                    if !record.valid {
                        continue;
                    }
                    let Some(conv_id) = record.conversation_id else {
                        continue;
                    };
                    if retained_root.is_none() && offset <= after_hook_offset {
                        continue;
                    }
                    // Pin to the first valid conversation id seen so subagent hooks with a different
                    // conversationId cannot hijack model reporting onto a foreign transcript.
                    // When no explicit `retained_root` was requested, a verified root `SessionStart`
                    // (`rootConversationId == conversationId`) rotates the root (e.g. account switch
                    // or new conversation after a 429) without letting subagents hijack it.
                    let is_verified_root_start = record.event.as_deref() == Some("SessionStart")
                        && record.root_conversation_id.as_deref() == Some(conv_id.as_str());
                    if let Some(root) = pinned_root.as_deref() {
                        if conv_id != root {
                            if retained_root.is_none() && is_verified_root_start {
                                pinned_root = Some(conv_id.clone());
                                saw_session_start = true;
                                selected = None;
                            } else {
                                continue;
                            }
                        }
                    } else {
                        pinned_root = Some(conv_id.clone());
                    }
                    // Preserve fresh-start marker across subsequent hooks (e.g. SessionStart without
                    // transcriptPath followed by PreInvocation with transcriptPath) for the same root.
                    if record.event.as_deref() == Some("SessionStart") {
                        saw_session_start = true;
                    }
                    let Some(raw_path) = record.transcript_path else {
                        continue;
                    };
                    let Some(validated_path) =
                        crate::native::bridge::validate_transcript_path_under_brain_root(
                            brain_root,
                            &conv_id,
                            Path::new(&raw_path),
                        )
                    else {
                        continue;
                    };
                    let is_fresh_start = saw_session_start
                        || record.event.as_deref() == Some("SessionStart")
                        || selected.as_ref().is_some_and(|(_, _, fresh)| *fresh);
                    selected = Some((conv_id, validated_path, is_fresh_start));
                }

                if consumed > 0 {
                    pending.drain(..consumed);
                    pending_base += consumed as u64;
                }
                if pending.len() > MAX_HOOK_PENDING_OBJECT_BYTES {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "oversized Antigravity hook log record",
                    ));
                }
                if hit_scan_cap || hit_cap_partial {
                    break;
                }
                if at_real_eof {
                    if hit_eof_partial {
                        return Ok(None);
                    }
                    break;
                }
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }

    if let Some((root, path, is_fresh_start)) = selected {
        let checkpoint = if is_fresh_start && retained_root.is_none() {
            AntigravityTranscriptCheckpoint::fresh_from_zero(&path)
        } else {
            AntigravityTranscriptCheckpoint::capture(&path)?
        };
        return Ok(Some(CapturedAntigravityResponseSource { root, checkpoint }));
    }
    if let Some((stored_root, path)) =
        stored_source.filter(|(root, _)| Some(*root) == retained_root)
    {
        if let Some(validated) = crate::native::bridge::validate_transcript_path_under_brain_root(
            brain_root,
            stored_root,
            path,
        ) {
            return Ok(Some(CapturedAntigravityResponseSource {
                root: stored_root.to_string(),
                checkpoint: AntigravityTranscriptCheckpoint::capture(&validated)?,
            }));
        }
    }
    Ok(None)
}

fn open_regular_hook_file(path: &Path) -> std::io::Result<std::fs::File> {
    let meta = std::fs::symlink_metadata(path)?;
    if !meta.file_type().is_file() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            format!("refusing non-regular hook log {}", path.display()),
        ));
    }
    let mut opts = std::fs::OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW);
    }
    let file = opts.open(path)?;
    if !file.metadata()?.file_type().is_file() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            format!("refusing non-regular hook log {}", path.display()),
        ));
    }
    Ok(file)
}

/// Native model, token-usage, and context-occupancy reporting profile for headed Antigravity.
pub fn profile() -> NativeModelReportingProfile {
    NativeModelReportingProfile::new(
        ModelReportBackend::new("antigravity.transcript").unwrap(),
        ModelEvidenceCapability::Unverified,
        ModelEvidenceCapability::Unverified,
        ModelEvidenceCapability::Supported,
    )
    .unwrap()
    .with_telemetry(AdapterTelemetryReportingProfile::new(
        AdapterTelemetryCapability::new(
            ModelEvidenceCapability::Supported,
            Some(ModelObservationSource::new("antigravity.transcript.planner.usage").unwrap()),
        )
        .unwrap(),
        AdapterTelemetryCapability::new(
            ModelEvidenceCapability::Supported,
            Some(ModelObservationSource::new("antigravity.transcript.planner.context").unwrap()),
        )
        .unwrap(),
        AdapterTelemetryCapability::new(ModelEvidenceCapability::Unverified, None).unwrap(),
    ))
}

/// Response-level token usage parsed from one `PLANNER_RESPONSE` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AntigravityResponseUsage {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cache_read_tokens: Option<u64>,
}

impl AntigravityResponseUsage {
    pub fn update(&self, root: &str, observed_at: i64) -> NativeTelemetryUpdate {
        let decode = || {
            let value = TokenUsageObservation {
                metadata: TelemetryMetadata {
                    native_session_id: TelemetryId::new(root).ok()?,
                    observed_at: TelemetryTimestamp::new(observed_at).ok()?,
                    native_reported_at: None,
                    source: ModelObservationSource::new("antigravity.transcript.planner.usage")
                        .ok()?,
                },
                scope: TokenUsageScope::LastResponse,
                counter_id: TelemetryId::new("antigravity.transcript.planner.usage").ok()?,
                native_turn_id: None,
                reset_id: None,
                model: None,
                total_tokens: None,
                input_tokens: Some(TelemetryCounter::new(self.input_tokens).ok()?),
                output_tokens: Some(TelemetryCounter::new(self.output_tokens).ok()?),
                cache_read_tokens: self
                    .cache_read_tokens
                    .map(TelemetryCounter::new)
                    .transpose()
                    .ok()?,
                cache_write_tokens: None,
                reasoning_tokens: None,
            };
            value.validate().ok()?;
            Some(value)
        };
        NativeTelemetryUpdate::Usage {
            native_session_id: root.to_owned(),
            value: decode().map_or(
                NativeTelemetryValue::Invalid,
                NativeTelemetryValue::Observed,
            ),
        }
    }

    /// Build a `used_tokens`-only context occupancy observation (`input_tokens + cache_read_tokens`)
    /// without fabricating a model context capacity limit. Returns `None` when both are zero.
    pub fn context_update(&self, root: &str, observed_at: i64) -> Option<NativeTelemetryUpdate> {
        let used_tokens = self
            .input_tokens
            .saturating_add(self.cache_read_tokens.unwrap_or(0));
        if used_tokens == 0 {
            return None;
        }
        let decode = || {
            let basis =
                TelemetryId::new("antigravity.transcript:last-planner-input-and-cache-read")
                    .ok()?;
            let value = ContextObservation {
                metadata: TelemetryMetadata {
                    native_session_id: TelemetryId::new(root).ok()?,
                    observed_at: TelemetryTimestamp::new(observed_at).ok()?,
                    native_reported_at: None,
                    source: ModelObservationSource::new("antigravity.transcript.planner.context")
                        .ok()?,
                },
                model: None,
                effective_capacity_tokens: None,
                used_tokens: Some(ContextTokenValue {
                    value: TelemetryCounter::new(used_tokens).ok()?,
                    provenance: TelemetryProvenance::Estimated,
                    basis: Some(basis),
                }),
                remaining_tokens: None,
                used_percent: None,
                remaining_percent: None,
                output_reserve_tokens: None,
                compaction_count: None,
                reset_id: None,
            };
            value.validate().ok()?;
            Some(value)
        };
        Some(NativeTelemetryUpdate::Context {
            native_session_id: root.to_owned(),
            value: decode().map_or(
                NativeTelemetryValue::Invalid,
                NativeTelemetryValue::Observed,
            ),
        })
    }
}

/// Response-model fact parsed from one `PLANNER_RESPONSE` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AntigravityResponseModel {
    pub native_session_id: String,
    pub native_message_id: String,
    pub model: Result<Option<String>, ModelInvalidReason>,
    pub native_reported_at: Option<i64>,
    pub usage: Option<AntigravityResponseUsage>,
}

impl AntigravityResponseModel {
    pub fn update(&self, observed_at: i64) -> NativeModelUpdate {
        let value = match &self.model {
            Ok(Some(model)) => {
                let observation = ModelObservation {
                    model_id: model.clone(),
                    provider_id: None,
                    source: ModelObservationSource::new("antigravity.transcript.planner").unwrap(),
                    observed_at,
                    native_session_id: Some(self.native_session_id.clone()),
                    native_turn_id: None,
                    native_message_id: Some(self.native_message_id.clone()),
                    native_reported_at: self.native_reported_at,
                };
                if observation.validate().is_ok() {
                    ModelEvidenceValue::Observed(observation)
                } else {
                    ModelEvidenceValue::Invalid(ModelInvalidReason::MalformedNativeMetadata)
                }
            }
            Ok(None) => ModelEvidenceValue::Unknown(ModelUnknownReason::AwaitingNativeMetadata),
            Err(reason) => ModelEvidenceValue::Invalid(*reason),
        };
        NativeModelUpdate {
            native_session_id: self.native_session_id.clone(),
            field: ModelEvidenceField::ResponseReported,
            value,
        }
    }
}

/// Parse a `PLANNER_RESPONSE` transcript row into a model/usage fact.
pub fn parse_response_model(
    value: &Value,
    conversation_id: &str,
) -> Option<AntigravityResponseModel> {
    if conversation_id.trim().is_empty() {
        return None;
    }
    if value.get("type")?.as_str()? != "PLANNER_RESPONSE" {
        return None;
    }
    if value.get("source").and_then(Value::as_str) != Some("MODEL") {
        return None;
    }
    let step_index = value.get("step_index")?.as_u64()?;
    let mut model = match value.get("model") {
        None => Ok(None),
        Some(Value::String(m)) if !m.trim().is_empty() => Ok(Some(m.clone())),
        Some(_) => Err(ModelInvalidReason::MalformedNativeMetadata),
    };
    let native_reported_at = match value.get("created_at") {
        None => None,
        Some(Value::String(raw)) => {
            match time::OffsetDateTime::parse(raw, &time::format_description::well_known::Rfc3339) {
                Ok(ts) => i64::try_from(ts.unix_timestamp_nanos().div_euclid(1_000_000)).ok(),
                Err(_) => {
                    model = Err(ModelInvalidReason::MalformedNativeMetadata);
                    None
                }
            }
        }
        Some(_) => {
            model = Err(ModelInvalidReason::MalformedNativeMetadata);
            None
        }
    };
    let usage = match (
        value.get("input_tokens").and_then(Value::as_u64),
        value.get("output_tokens").and_then(Value::as_u64),
    ) {
        (Some(input_tokens), Some(output_tokens)) if input_tokens > 0 || output_tokens > 0 => {
            Some(AntigravityResponseUsage {
                input_tokens,
                output_tokens,
                cache_read_tokens: value.get("cache_read_tokens").and_then(Value::as_u64),
            })
        }
        _ => None,
    };

    Some(AntigravityResponseModel {
        native_session_id: conversation_id.to_string(),
        native_message_id: format!("step-{step_index}"),
        model,
        native_reported_at,
        usage,
    })
}
