//! Response-model facts from root native assistant records; not configured/requested models.
use nexus_agent::adapter::NativeModelReportingProfile;
use nexus_contracts::model_report::{ModelEvidenceField, ModelEvidenceValue, NativeModelUpdate};
use nexus_contracts::{
    ModelEvidenceCapability, ModelInvalidReason, ModelObservation, ModelObservationSource,
    ModelReportBackend, ModelUnknownReason,
};
use serde_json::Value;

/// Fixed block size for chained checkpoint hashes over transcript prefixes.
pub const CONTINUITY_BLOCK_SIZE: usize = 64 * 1024;
/// Bounded edge sample size (first 4 KiB and last 4 KiB before `checked_offset`) used for O(1)
/// continuity checks without full-file reads or double SHA-256 on the hot path.
pub const CONTINUITY_SAMPLE_BYTES: usize = 4096;
const CHAIN_GENESIS: [u8; 32] = [0u8; 32];
const MAX_TAIL_CACHE_ENTRIES: usize = 256;
const MAX_RESCAN_BUFFER_BYTES: usize = 4 * 1024 * 1024;

/// Chained SHA-256 hashes over fixed `CONTINUITY_BLOCK_SIZE` blocks plus the trailing partial
/// block. Each full block hash commits to the previous block's hash (`SHA256(prev || block)`),
/// allowing O(1) verification of any individual block as well as streaming full-prefix validation.
#[derive(Clone)]
struct BlockChainState {
    block_chain: Vec<[u8; 32]>,
    partial_len: usize,
    partial_hasher: sha2::Sha256,
    partial_digest: [u8; 32],
}

impl BlockChainState {
    fn new() -> Self {
        use sha2::Digest;
        let mut partial_hasher = sha2::Sha256::new();
        partial_hasher.update(CHAIN_GENESIS);
        let partial_digest = partial_hasher.clone().finalize().into();
        Self {
            block_chain: Vec::new(),
            partial_len: 0,
            partial_hasher,
            partial_digest,
        }
    }

    fn update(&mut self, mut bytes: &[u8]) {
        use sha2::Digest;
        while !bytes.is_empty() {
            let space = CONTINUITY_BLOCK_SIZE - self.partial_len;
            let take = space.min(bytes.len());
            self.partial_hasher.update(&bytes[..take]);
            self.partial_len += take;
            bytes = &bytes[take..];
            if self.partial_len == CONTINUITY_BLOCK_SIZE {
                let block_digest: [u8; 32] = self.partial_hasher.clone().finalize().into();
                self.block_chain.push(block_digest);
                self.partial_hasher = sha2::Sha256::new();
                self.partial_hasher.update(block_digest);
                self.partial_len = 0;
            }
        }
        self.partial_digest = self.partial_hasher.clone().finalize().into();
    }

    fn prev_chain_for(&self, block_index: usize) -> [u8; 32] {
        if block_index == 0 {
            CHAIN_GENESIS
        } else {
            self.block_chain[block_index - 1]
        }
    }

    fn verify_full_block(&self, file: &std::fs::File, block_index: usize, buf: &mut [u8]) -> bool {
        use sha2::Digest;
        let Some(expected) = self.block_chain.get(block_index) else {
            return false;
        };
        let offset = (block_index as u64).saturating_mul(CONTINUITY_BLOCK_SIZE as u64);
        if read_exact_at_file(file, offset, &mut buf[..CONTINUITY_BLOCK_SIZE]).is_err() {
            return false;
        }
        let mut hasher = sha2::Sha256::new();
        hasher.update(self.prev_chain_for(block_index));
        hasher.update(&buf[..CONTINUITY_BLOCK_SIZE]);
        let actual: [u8; 32] = hasher.finalize().into();
        actual == *expected
    }

    fn verify_partial_block(&self, file: &std::fs::File, buf: &mut [u8]) -> bool {
        use sha2::Digest;
        if self.partial_len == 0 {
            return true;
        }
        let offset = (self.block_chain.len() as u64).saturating_mul(CONTINUITY_BLOCK_SIZE as u64);
        if read_exact_at_file(file, offset, &mut buf[..self.partial_len]).is_err() {
            return false;
        }
        let mut hasher = sha2::Sha256::new();
        hasher.update(self.prev_chain_for(self.block_chain.len()));
        hasher.update(&buf[..self.partial_len]);
        let actual: [u8; 32] = hasher.finalize().into();
        actual == self.partial_digest
    }
}

/// One opened transcript (or bounded tail slice) and its OS identity. The handle and bytes have
/// the same origin; consumers cannot construct a source witness from a later path-only lookup.
pub struct ClaudeTranscriptRead {
    path: std::path::PathBuf,
    handle: std::sync::Arc<same_file::Handle>,
    start_offset: u64,
    file_len: u64,
    bytes: Vec<u8>,
    /// Cached absolute byte offset after the last complete JSON value in `bytes`.
    scanned_end: std::sync::OnceLock<u64>,
}

/// Append-only continuity evidence. Retaining the handle keeps the original file resource alive;
/// the incremental SHA-256 hasher, chained 64 KiB block hashes, and 4 KiB edge samples advance
/// only over complete parsed records without re-hashing historical prefix bytes. Hot-path
/// `continues` checks path, OS handle identity, monotonic bounds, and O(1) edge samples (or
/// full in-memory slice when `start_offset == 0`); full-prefix chained-block + SHA-256
/// verification remains available via `verify_full_prefix` / `verify_full_prefix_rate_limited`
/// for off-hot-path scrubs and cold-start restoration.
#[derive(Clone)]
pub struct ClaudeTranscriptCheckpoint {
    path: std::path::PathBuf,
    handle: Option<std::sync::Arc<same_file::Handle>>,
    len: usize,
    digest: [u8; 32],
    hasher: sha2::Sha256,
    blocks: BlockChainState,
    prefix_sample: Vec<u8>,
    boundary_tail_sample: Vec<u8>,
}

/// Platform-portable file identity (`(dev, ino)` on Unix, creation timestamp fallback elsewhere).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TranscriptFileId {
    #[cfg(unix)]
    Unix { dev: u64, ino: u64 },
    #[cfg(not(unix))]
    Fallback {
        created: Option<std::time::SystemTime>,
    },
}

impl TranscriptFileId {
    pub fn from_metadata(meta: &std::fs::Metadata) -> Self {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            Self::Unix {
                dev: meta.dev(),
                ino: meta.ino(),
            }
        }
        #[cfg(not(unix))]
        {
            Self::Fallback {
                created: meta.created().ok(),
            }
        }
    }

    pub fn is_reliable(&self) -> bool {
        #[cfg(unix)]
        {
            true
        }
        #[cfg(not(unix))]
        {
            matches!(self, Self::Fallback { created: Some(_) })
        }
    }
}

fn sha256_bytes(bytes: &[u8]) -> [u8; 32] {
    use sha2::Digest;
    sha2::Sha256::digest(bytes).into()
}

pub(crate) fn open_regular_transcript_file(
    path: &std::path::Path,
) -> std::io::Result<(std::fs::File, std::fs::Metadata)> {
    let mut opts = std::fs::OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW);
    }
    let file = opts.open(path)?;
    let meta = file.metadata()?;
    if !meta.file_type().is_file() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            format!("refusing non-regular transcript file {}", path.display()),
        ));
    }
    Ok((file, meta))
}

pub(crate) fn update_edge_samples(
    prefix: &mut Vec<u8>,
    boundary: &mut Vec<u8>,
    prev_len: u64,
    delta: &[u8],
) {
    if delta.is_empty() {
        return;
    }
    let new_len = prev_len.saturating_add(delta.len() as u64);
    if new_len > CONTINUITY_SAMPLE_BYTES as u64 {
        if delta.len() >= CONTINUITY_SAMPLE_BYTES {
            boundary.clear();
            boundary.extend_from_slice(&delta[delta.len() - CONTINUITY_SAMPLE_BYTES..]);
        } else if prev_len > CONTINUITY_SAMPLE_BYTES as u64 {
            let keep = CONTINUITY_SAMPLE_BYTES - delta.len();
            let drop = boundary.len().saturating_sub(keep);
            boundary.drain(..drop);
            boundary.extend_from_slice(delta);
        } else {
            let start = (new_len as usize) - CONTINUITY_SAMPLE_BYTES;
            let prev_prefix_len = (prev_len as usize).min(prefix.len());
            boundary.clear();
            if start < prev_prefix_len {
                boundary.extend_from_slice(&prefix[start..prev_prefix_len]);
            }
            boundary.extend_from_slice(delta);
        }
    }
    if prefix.len() < CONTINUITY_SAMPLE_BYTES {
        let need = CONTINUITY_SAMPLE_BYTES - prefix.len();
        let take = need.min(delta.len());
        prefix.extend_from_slice(&delta[..take]);
    }
}

pub(crate) fn verify_edge_samples(
    file: &std::fs::File,
    checked_len: u64,
    prefix: &[u8],
    boundary: &[u8],
) -> (bool, u64) {
    if checked_len == 0 {
        return (true, 0);
    }
    let Ok(meta) = file.metadata() else {
        return (false, 0);
    };
    if meta.len() < checked_len {
        return (false, 0);
    }
    let prefix_len = (checked_len as usize).min(CONTINUITY_SAMPLE_BYTES);
    if prefix.len() != prefix_len {
        return (false, 0);
    }
    let mut buf = [0u8; CONTINUITY_SAMPLE_BYTES];
    let mut bytes_read = 0u64;
    if read_exact_at_file(file, 0, &mut buf[..prefix_len]).is_err() {
        return (false, 0);
    }
    bytes_read += prefix_len as u64;
    if buf[..prefix_len] != *prefix {
        return (false, bytes_read);
    }
    if checked_len > CONTINUITY_SAMPLE_BYTES as u64 {
        if boundary.len() != CONTINUITY_SAMPLE_BYTES {
            return (false, bytes_read);
        }
        let boundary_offset = checked_len - CONTINUITY_SAMPLE_BYTES as u64;
        if read_exact_at_file(file, boundary_offset, &mut buf[..CONTINUITY_SAMPLE_BYTES]).is_err() {
            return (false, bytes_read);
        }
        bytes_read += CONTINUITY_SAMPLE_BYTES as u64;
        if buf[..CONTINUITY_SAMPLE_BYTES] != *boundary {
            return (false, bytes_read);
        }
    }
    (true, bytes_read)
}

fn floor_resume_offset(bytes: &[u8], start_offset: u64, floor: u64) -> Result<usize, usize> {
    if floor <= start_offset {
        return Ok(0);
    }
    let rel = usize::try_from(floor - start_offset)
        .unwrap_or(bytes.len())
        .min(bytes.len());
    let line_start = bytes[..rel]
        .iter()
        .rposition(|&b| b == b'\n')
        .map_or(0, |pos| pos + 1);
    if bytes[line_start..rel].iter().all(u8::is_ascii_whitespace) {
        return Ok(rel);
    }
    if let Some(nl) = bytes[rel..].iter().position(|&b| b == b'\n') {
        Ok(rel + nl + 1)
    } else {
        Err(line_start)
    }
}

fn read_chunked_up_to(
    file: &mut std::fs::File,
    max_bytes: usize,
) -> std::io::Result<(Vec<u8>, bool)> {
    use std::io::Read;
    if max_bytes == 0 {
        let mut probe = [0u8; 1];
        let mut cloned = file.try_clone()?;
        let more = cloned.read(&mut probe)? > 0;
        return Ok((Vec::new(), !more));
    }
    let mut out = Vec::new();
    let mut chunk = [0u8; CONTINUITY_BLOCK_SIZE];
    let mut saw_eof = false;
    while out.len() < max_bytes {
        let want = (max_bytes - out.len()).min(chunk.len());
        let n = file.read(&mut chunk[..want])?;
        if n == 0 {
            saw_eof = true;
            break;
        }
        out.extend_from_slice(&chunk[..n]);
    }
    if !saw_eof && out.len() >= max_bytes {
        let mut probe = [0u8; 1];
        let n = file.read(&mut probe)?;
        saw_eof = n == 0;
    }
    Ok((out, saw_eof))
}

fn read_exact_at_file(file: &std::fs::File, offset: u64, buf: &mut [u8]) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        file.read_exact_at(buf, offset)
    }
    #[cfg(not(unix))]
    {
        use std::io::{Read, Seek, SeekFrom};
        let mut cloned = file.try_clone()?;
        cloned.seek(SeekFrom::Start(offset))?;
        cloned.read_exact(buf)
    }
}

impl ClaudeTranscriptRead {
    /// Model ownership has its own admission floor, independent of the display cursor.
    pub fn response_models_after(&self, floor: u64) -> Vec<(ClaudeResponseModel, u64)> {
        self.response_models_after_with_scanned_end(floor).0
    }

    /// Parse response-model facts at or after `floor` and return the absolute byte offset after
    /// the last complete JSON value (or newline-skipped corrupt line) in `self`. Trailing
    /// partial/EOF bytes are excluded so the caller re-reads them once completed.
    pub fn response_models_after_with_scanned_end(
        &self,
        floor: u64,
    ) -> (Vec<(ClaudeResponseModel, u64)>, u64) {
        let (models, end) = self.scan_models_and_end(floor);
        let _ = self.scanned_end.set(end);
        (models, end)
    }

    fn scan_models_and_end(&self, floor: u64) -> (Vec<(ClaudeResponseModel, u64)>, u64) {
        self.scan_models_and_end_mode(floor, true)
    }

    fn scan_models_and_end_mode(
        &self,
        floor: u64,
        collect_models: bool,
    ) -> (Vec<(ClaudeResponseModel, u64)>, u64) {
        let resume = match floor_resume_offset(&self.bytes, self.start_offset, floor) {
            Ok(idx) => idx,
            Err(incomplete_start) => {
                return (Vec::new(), self.start_offset + incomplete_start as u64);
            }
        };
        let mut models = Vec::new();
        let mut consumed = resume;
        let mut subslice_base = resume;
        let mut stream =
            serde_json::Deserializer::from_slice(&self.bytes[subslice_base..]).into_iter::<Value>();
        loop {
            let mut start = subslice_base + stream.byte_offset();
            while self.bytes.get(start).is_some_and(u8::is_ascii_whitespace) {
                start += 1;
            }
            match stream.next() {
                Some(Ok(value)) => {
                    consumed = subslice_base + stream.byte_offset();
                    if collect_models {
                        let abs_start = self.start_offset + start as u64;
                        let abs_end = self.start_offset + consumed as u64;
                        if abs_start >= floor {
                            if let Some(mut model) = parse_response_model(&value) {
                                model.transcript_start = Some(abs_start);
                                models.push((model, abs_end));
                            }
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
                None => {
                    while consumed < self.bytes.len() && self.bytes[consumed].is_ascii_whitespace()
                    {
                        consumed += 1;
                    }
                    break;
                }
            }
        }
        (models, self.start_offset + consumed as u64)
    }

    /// Metadata-only root turn facts beyond the same captured admission floor as model facts.
    /// Offsets refer to this opened source, never to a second path-only read. Terminal consumers
    /// must additionally call `continues` before admitting an interruption as a live boundary.
    pub fn native_turn_records_after(
        &self,
        floor: u64,
    ) -> (
        Vec<(crate::native::turn_observation::ClaudeNativeTurnRecord, u64)>,
        bool,
    ) {
        let Ok(resume) = floor_resume_offset(&self.bytes, self.start_offset, floor) else {
            return (Vec::new(), false);
        };
        let mut records = Vec::new();
        let mut stream =
            serde_json::Deserializer::from_slice(&self.bytes[resume..]).into_iter::<Value>();
        loop {
            let mut start = resume + stream.byte_offset();
            while self.bytes.get(start).is_some_and(u8::is_ascii_whitespace) {
                start += 1;
            }
            match stream.next() {
                Some(Ok(value)) => {
                    let end = self.start_offset + (resume + stream.byte_offset()) as u64;
                    if self.start_offset + start as u64 >= floor {
                        if let Some(record) =
                            crate::native::turn_observation::parse_native_turn_record(&value)
                        {
                            records.push((record, end));
                        }
                    }
                }
                // The display/model scanner can recover after corrupt lines. This independent
                // completeness flag must not be replaced with that scanner's EOF watermark:
                // unread metadata may contain a newer input after an earlier interruption.
                Some(Err(_)) => return (records, false),
                None => return (records, true),
            }
        }
    }

    /// Absolute byte offset reached after the last complete JSON value in this slice.
    pub fn scanned_end(&self) -> u64 {
        *self
            .scanned_end
            .get_or_init(|| self.scan_models_and_end_mode(self.start_offset, false).1)
    }

    pub fn open(path: &std::path::Path) -> std::io::Result<Self> {
        Self::open_tail(path, 0, usize::MAX)
    }

    /// Open a regular, non-symlink transcript file, seek directly to `start_offset`, and read at
    /// most `max_bytes` bytes so steady-state polls avoid reading or re-hashing historical bytes.
    pub fn open_tail(
        path: &std::path::Path,
        start_offset: u64,
        max_bytes: usize,
    ) -> std::io::Result<Self> {
        use std::io::{Seek, SeekFrom};
        let (mut file, meta) = open_regular_transcript_file(path)?;
        let file_len = meta.len();
        let clamped_start = start_offset.min(file_len);
        if clamped_start > 0 {
            file.seek(SeekFrom::Start(clamped_start))?;
        }
        let (bytes, _) = read_chunked_up_to(&mut file, max_bytes)?;
        Ok(Self {
            path: path.to_owned(),
            handle: std::sync::Arc::new(same_file::Handle::from_file(file)?),
            start_offset: clamped_start,
            file_len,
            bytes,
            scanned_end: std::sync::OnceLock::new(),
        })
    }

    /// Incremental stat+seek read driven by a persistent [`ClaudeTranscriptTailCache`].
    pub fn open_incremental(
        cache: &mut ClaudeTranscriptTailCache,
        path: &std::path::Path,
        max_bytes: usize,
    ) -> std::io::Result<ClaudeIncrementalRead> {
        cache.read_incremental(path, max_bytes)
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

    pub fn checkpoint(&self) -> ClaudeTranscriptCheckpoint {
        use sha2::Digest;
        let mut hasher = sha2::Sha256::new();
        let mut blocks = BlockChainState::new();
        let mut prefix_sample = Vec::new();
        let mut boundary_tail_sample = Vec::new();
        let mut tracked_len = 0u64;
        if self.start_offset > 0 {
            let mut offset = 0u64;
            let mut buf = vec![0u8; CONTINUITY_BLOCK_SIZE];
            while offset < self.start_offset {
                let want = ((self.start_offset - offset) as usize).min(CONTINUITY_BLOCK_SIZE);
                if read_exact_at_file(self.handle.as_file(), offset, &mut buf[..want]).is_err() {
                    break;
                }
                let chunk = &buf[..want];
                hasher.update(chunk);
                blocks.update(chunk);
                update_edge_samples(
                    &mut prefix_sample,
                    &mut boundary_tail_sample,
                    tracked_len,
                    chunk,
                );
                tracked_len += want as u64;
                offset += want as u64;
            }
        }
        hasher.update(&self.bytes);
        blocks.update(&self.bytes);
        update_edge_samples(
            &mut prefix_sample,
            &mut boundary_tail_sample,
            tracked_len,
            &self.bytes,
        );
        let digest = hasher.clone().finalize().into();
        let total_len = self.start_offset as usize + self.bytes.len();
        ClaudeTranscriptCheckpoint {
            path: self.path.clone(),
            handle: Some(self.handle.clone()),
            len: total_len,
            digest,
            hasher,
            blocks,
            prefix_sample,
            boundary_tail_sample,
        }
    }

    fn checkpoint_to(&self, target_end: u64) -> ClaudeTranscriptCheckpoint {
        use sha2::Digest;
        let clamped_end = target_end.min(self.len());
        let mut hasher = sha2::Sha256::new();
        let mut blocks = BlockChainState::new();
        let mut prefix_sample = Vec::new();
        let mut boundary_tail_sample = Vec::new();
        let mut tracked_len = 0u64;
        let prefix_end = self.start_offset.min(clamped_end);
        if prefix_end > 0 {
            let mut offset = 0u64;
            let mut buf = vec![0u8; CONTINUITY_BLOCK_SIZE];
            while offset < prefix_end {
                let want = ((prefix_end - offset) as usize).min(CONTINUITY_BLOCK_SIZE);
                if read_exact_at_file(self.handle.as_file(), offset, &mut buf[..want]).is_err() {
                    break;
                }
                let chunk = &buf[..want];
                hasher.update(chunk);
                blocks.update(chunk);
                update_edge_samples(
                    &mut prefix_sample,
                    &mut boundary_tail_sample,
                    tracked_len,
                    chunk,
                );
                tracked_len += want as u64;
                offset += want as u64;
            }
        }
        if clamped_end > self.start_offset {
            let tail_len = (clamped_end - self.start_offset) as usize;
            let slice = &self.bytes[..tail_len.min(self.bytes.len())];
            hasher.update(slice);
            blocks.update(slice);
            update_edge_samples(
                &mut prefix_sample,
                &mut boundary_tail_sample,
                tracked_len,
                slice,
            );
        }
        let digest = hasher.clone().finalize().into();
        ClaudeTranscriptCheckpoint {
            path: self.path.clone(),
            handle: Some(self.handle.clone()),
            len: clamped_end as usize,
            digest,
            hasher,
            blocks,
            prefix_sample,
            boundary_tail_sample,
        }
    }

    /// Advance `previous` incrementally using only newly appended **complete** records in `self`
    /// (up to `self.scanned_end()`), never checkpointing incomplete trailing bytes and never
    /// re-hashing historical prefix bytes.
    pub fn checkpoint_continuing(
        &self,
        previous: &ClaudeTranscriptCheckpoint,
    ) -> ClaudeTranscriptCheckpoint {
        use sha2::Digest;
        let target_end = self.scanned_end().min(self.len());
        let prev_len = previous.len as u64;
        if self.start_offset <= prev_len {
            if target_end <= prev_len {
                if previous.handle.is_some() {
                    return previous.clone();
                }
                return ClaudeTranscriptCheckpoint {
                    path: self.path.clone(),
                    handle: Some(self.handle.clone()),
                    len: previous.len,
                    digest: previous.digest,
                    hasher: previous.hasher.clone(),
                    blocks: previous.blocks.clone(),
                    prefix_sample: previous.prefix_sample.clone(),
                    boundary_tail_sample: previous.boundary_tail_sample.clone(),
                };
            }
            let delta_start = (prev_len - self.start_offset) as usize;
            let delta_end = (target_end - self.start_offset) as usize;
            let delta = &self.bytes[delta_start..delta_end];
            let mut hasher = previous.hasher.clone();
            hasher.update(delta);
            let digest = hasher.clone().finalize().into();
            let mut blocks = previous.blocks.clone();
            blocks.update(delta);
            let mut prefix_sample = previous.prefix_sample.clone();
            let mut boundary_tail_sample = previous.boundary_tail_sample.clone();
            update_edge_samples(
                &mut prefix_sample,
                &mut boundary_tail_sample,
                prev_len,
                delta,
            );
            return ClaudeTranscriptCheckpoint {
                path: self.path.clone(),
                handle: Some(self.handle.clone()),
                len: target_end as usize,
                digest,
                hasher,
                blocks,
                prefix_sample,
                boundary_tail_sample,
            };
        }
        self.checkpoint_to(target_end)
    }

    /// Fast path/handle/bounds check without reading historical prefix bytes.
    ///
    /// This is NOT sufficient to admit or emit any model or telemetry observation; callers MUST
    /// call [`Self::continues`] before emitting anything derived from the transcript.
    pub fn continues_metadata(&self, previous: &ClaudeTranscriptCheckpoint) -> bool {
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
            return self.file_len >= previous.len as u64;
        }
        previous.handle.is_some()
            && self.file_len >= previous.len as u64
            && self.start_offset <= previous.len as u64
    }

    /// Hot-path O(1) continuity check: verifies path, OS file handle identity, monotonic bounds,
    /// and either the in-memory `[0..previous.len]` SHA-256 (when `start_offset == 0` covers it) or
    /// the bounded 4 KiB prefix + 4 KiB pre-offset boundary tail samples via positioned reads.
    /// Full-prefix chained-block + SHA-256 verification stays off the hot path via
    /// [`ClaudeTranscriptCheckpoint::verify_full_prefix_rate_limited`].
    pub fn continues(&self, previous: &ClaudeTranscriptCheckpoint) -> bool {
        if !self.continues_metadata(previous) {
            return false;
        }
        if previous.len == 0 {
            return true;
        }
        if self.start_offset == 0 && self.bytes.len() >= previous.len {
            return sha256_bytes(&self.bytes[..previous.len]) == previous.digest;
        }
        verify_edge_samples(
            self.handle.as_file(),
            previous.len as u64,
            &previous.prefix_sample,
            &previous.boundary_tail_sample,
        )
        .0
    }
}

impl ClaudeTranscriptCheckpoint {
    pub fn capture(path: &std::path::Path) -> std::io::Result<Self> {
        use sha2::Digest;
        use std::io::Read;
        match open_regular_transcript_file(path) {
            Ok((mut file, _meta)) => {
                let mut hasher = sha2::Sha256::new();
                let mut blocks = BlockChainState::new();
                let mut prefix_sample = Vec::new();
                let mut boundary_tail_sample = Vec::new();
                let mut len = 0usize;
                let mut buf = vec![0u8; CONTINUITY_BLOCK_SIZE];
                loop {
                    let read = file.read(&mut buf)?;
                    if read == 0 {
                        break;
                    }
                    let chunk = &buf[..read];
                    hasher.update(chunk);
                    blocks.update(chunk);
                    update_edge_samples(
                        &mut prefix_sample,
                        &mut boundary_tail_sample,
                        len as u64,
                        chunk,
                    );
                    len = len.saturating_add(read);
                }
                let digest = hasher.clone().finalize().into();
                Ok(Self {
                    path: path.to_owned(),
                    handle: Some(std::sync::Arc::new(same_file::Handle::from_file(file)?)),
                    len,
                    digest,
                    hasher,
                    blocks,
                    prefix_sample,
                    boundary_tail_sample,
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
                    blocks: BlockChainState::new(),
                    prefix_sample: Vec::new(),
                    boundary_tail_sample: Vec::new(),
                })
            }
            Err(error) => Err(error),
        }
    }

    /// Cold-start persisted checkpoint verification: stream-hash `[0..offset]` in a single
    /// `CONTINUITY_BLOCK_SIZE` pass without allocating `offset` bytes at once, verify against
    /// `expected_digest`, and return `Some(checkpoint)` seeded with incremental `Sha256`, chained
    /// block hashes, and 4 KiB edge samples if it matches (`None` on truncation or mismatch).
    pub fn capture_verified_prefix(
        path: &std::path::Path,
        offset: u64,
        expected_digest: [u8; 32],
    ) -> std::io::Result<Option<Self>> {
        use sha2::Digest;
        use std::io::Read;
        let (mut file, meta) = open_regular_transcript_file(path)?;
        if meta.len() < offset {
            return Ok(None);
        }
        let mut hasher = sha2::Sha256::new();
        let mut blocks = BlockChainState::new();
        let mut prefix_sample = Vec::new();
        let mut boundary_tail_sample = Vec::new();
        let mut remaining = offset;
        let mut tracked = 0u64;
        let mut buf = vec![0u8; CONTINUITY_BLOCK_SIZE];
        while remaining > 0 {
            let want = (remaining as usize).min(CONTINUITY_BLOCK_SIZE);
            let read = file.read(&mut buf[..want])?;
            if read == 0 {
                return Ok(None);
            }
            let chunk = &buf[..read];
            hasher.update(chunk);
            blocks.update(chunk);
            update_edge_samples(
                &mut prefix_sample,
                &mut boundary_tail_sample,
                tracked,
                chunk,
            );
            tracked += read as u64;
            remaining -= read as u64;
        }
        let digest: [u8; 32] = hasher.clone().finalize().into();
        if digest != expected_digest {
            return Ok(None);
        }
        let len = usize::try_from(offset).map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "offset overflow")
        })?;
        Ok(Some(Self {
            path: path.to_owned(),
            handle: Some(std::sync::Arc::new(same_file::Handle::from_file(file)?)),
            len,
            digest,
            hasher,
            blocks,
            prefix_sample,
            boundary_tail_sample,
        }))
    }

    pub fn digest(&self) -> [u8; 32] {
        self.digest
    }

    /// Verify every byte of `0..self.len` on the retained OS file handle against both the chained
    /// block hashes and the full-prefix SHA-256 digest. Fails closed on truncation, read error,
    /// or any single-byte modification anywhere in the prefix.
    pub fn verify_full_prefix(&self) -> bool {
        let never_cancel = std::sync::atomic::AtomicBool::new(false);
        self.verify_full_prefix_rate_limited(usize::MAX, std::time::Duration::ZERO, &never_cancel)
            .unwrap_or(false)
    }

    /// Rate-limited full-prefix verification over `0..self.len` on the retained OS file handle.
    /// Reads in `CONTINUITY_BLOCK_SIZE` chunks via positioned reads (`pread` on Unix), sleeping
    /// `pause` after every `max_bytes_per_step` bytes and returning `None` if `cancel` is set.
    /// Returns `Some(true)` iff every chained block hash and the full-prefix SHA-256 digest match,
    /// or `Some(false)` on any discrepancy or truncation.
    pub fn verify_full_prefix_rate_limited(
        &self,
        max_bytes_per_step: usize,
        pause: std::time::Duration,
        cancel: &std::sync::atomic::AtomicBool,
    ) -> Option<bool> {
        let Some(handle) = self.handle.as_ref() else {
            return Some(self.len == 0);
        };
        self.verify_full_prefix_on_file_rate_limited(
            handle.as_file(),
            max_bytes_per_step,
            pause,
            cancel,
        )
    }

    fn verify_full_prefix_on_file_rate_limited(
        &self,
        file: &std::fs::File,
        max_bytes_per_step: usize,
        pause: std::time::Duration,
        cancel: &std::sync::atomic::AtomicBool,
    ) -> Option<bool> {
        use sha2::Digest;
        use std::sync::atomic::Ordering;
        let Ok(meta) = file.metadata() else {
            return Some(false);
        };
        if meta.len() < self.len as u64 {
            return Some(false);
        }
        if self.len == 0 {
            return Some(true);
        }
        let step_limit = max_bytes_per_step.max(CONTINUITY_BLOCK_SIZE);
        let mut full_hasher = sha2::Sha256::new();
        let mut buf = vec![0u8; CONTINUITY_BLOCK_SIZE];
        let mut step_bytes = 0usize;

        for idx in 0..self.blocks.block_chain.len() {
            if cancel.load(Ordering::Relaxed) {
                return None;
            }
            if !self.blocks.verify_full_block(file, idx, &mut buf) {
                return Some(false);
            }
            full_hasher.update(&buf[..CONTINUITY_BLOCK_SIZE]);
            step_bytes = step_bytes.saturating_add(CONTINUITY_BLOCK_SIZE);
            if !pause.is_zero() && step_bytes >= step_limit {
                step_bytes = 0;
                std::thread::sleep(pause);
            }
        }
        if self.blocks.partial_len > 0 {
            if cancel.load(Ordering::Relaxed) {
                return None;
            }
            if !self.blocks.verify_partial_block(file, &mut buf) {
                return Some(false);
            }
            full_hasher.update(&buf[..self.blocks.partial_len]);
        }
        let actual_digest: [u8; 32] = full_hasher.finalize().into();
        Some(actual_digest == self.digest)
    }
    pub fn matches_path(&self, path: &std::path::Path) -> bool {
        self.path == path
    }
    pub fn is_missing(&self) -> bool {
        self.handle.is_none()
    }
    /// Snapshot the end of this same opened transcript for a new selection request.
    pub fn current_byte_floor(&self) -> Option<u64> {
        // The reporter verifies source identity and prefix continuity on its next read.
        // This is only a watermark, so a metadata read on its captured handle suffices.
        self.handle
            .as_ref()?
            .as_file()
            .metadata()
            .ok()
            .map(|metadata| metadata.len())
    }
    pub fn byte_floor(&self) -> u64 {
        self.len as u64
    }
}

/// Telemetry counters from one [`ClaudeTranscriptTailCache::read_incremental`] poll.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ClaudeTranscriptReadStats {
    pub bytes_read: u64,
    pub bytes_hashed: u64,
    pub bytes_parsed: u64,
    pub stat_skipped: bool,
    pub continuity_ok: bool,
    pub full_rescan: bool,
}

/// Result of one [`ClaudeTranscriptTailCache::read_incremental`] poll.
pub struct ClaudeIncrementalRead {
    pub read: Option<ClaudeTranscriptRead>,
    pub checked_offset: u64,
    pub file_len: u64,
    pub continues: bool,
    pub complete: bool,
    pub stats: ClaudeTranscriptReadStats,
}

/// Per-path incremental tail state tracking file identity, `checked_offset`, `modified`,
/// bounded 4 KiB edge samples, and an incremental `Sha256` + `BlockChainState` up to
/// `checked_offset`.
#[derive(Clone)]
pub struct ClaudeTranscriptCursor {
    path: std::path::PathBuf,
    file_id: TranscriptFileId,
    checked_offset: u64,
    observed_file_len: u64,
    modified: Option<std::time::SystemTime>,
    last_read_saw_eof: bool,
    prefix_sample: Vec<u8>,
    boundary_tail_sample: Vec<u8>,
    hasher: sha2::Sha256,
    blocks: BlockChainState,
    digest: [u8; 32],
    handle: std::sync::Arc<same_file::Handle>,
}

impl ClaudeTranscriptCursor {
    pub fn path(&self) -> &std::path::Path {
        &self.path
    }

    pub fn file_id(&self) -> TranscriptFileId {
        self.file_id
    }

    pub fn checked_offset(&self) -> u64 {
        self.checked_offset
    }

    pub fn observed_file_len(&self) -> u64 {
        self.observed_file_len
    }

    pub fn digest(&self) -> [u8; 32] {
        self.digest
    }

    /// Materialize a [`ClaudeTranscriptCheckpoint`] in O(1) by cloning the incremental hasher
    /// and edge samples without re-reading any file bytes.
    pub fn to_checkpoint(&self) -> ClaudeTranscriptCheckpoint {
        ClaudeTranscriptCheckpoint {
            path: self.path.clone(),
            handle: Some(self.handle.clone()),
            len: self.checked_offset as usize,
            digest: self.digest,
            hasher: self.hasher.clone(),
            blocks: self.blocks.clone(),
            prefix_sample: self.prefix_sample.clone(),
            boundary_tail_sample: self.boundary_tail_sample.clone(),
        }
    }
}

/// Bounded per-path cache enabling O(0) `stat`-skip when idle, O(1) edge-sample continuity +
/// seek+delta parsing on append, and bounded streaming rescan on replacement/truncation/rewrite.
#[derive(Default)]
pub struct ClaudeTranscriptTailCache {
    entries: std::collections::HashMap<std::path::PathBuf, ClaudeTranscriptCursor>,
    order: std::collections::VecDeque<std::path::PathBuf>,
}

impl ClaudeTranscriptTailCache {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn invalidate(&mut self, path: &std::path::Path) {
        self.entries.remove(path);
        self.order.retain(|candidate| candidate != path);
    }

    pub fn cursor_for(&self, path: &std::path::Path) -> Option<&ClaudeTranscriptCursor> {
        self.entries.get(path)
    }

    pub fn checkpoint_for(&self, path: &std::path::Path) -> Option<ClaudeTranscriptCheckpoint> {
        self.entries
            .get(path)
            .map(ClaudeTranscriptCursor::to_checkpoint)
    }

    fn insert_cursor(&mut self, cursor: ClaudeTranscriptCursor) {
        let path = cursor.path.clone();
        if !self.entries.contains_key(&path) {
            self.order.push_back(path.clone());
        }
        self.entries.insert(path, cursor);
        while self.entries.len() > MAX_TAIL_CACHE_ENTRIES {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            self.entries.remove(&oldest);
        }
    }

    /// Seed the incremental tail cache from a persisted `(offset, expected_digest)` checkpoint
    /// after daemon restart using a single bounded 64 KiB streaming pass over `[0..offset]`.
    /// Returns `Ok(false)` if the file was truncated or its prefix digest disagrees.
    pub fn seed_from_persisted(
        &mut self,
        path: &std::path::Path,
        offset: u64,
        expected_digest: [u8; 32],
    ) -> std::io::Result<bool> {
        let Some(cp) =
            ClaudeTranscriptCheckpoint::capture_verified_prefix(path, offset, expected_digest)?
        else {
            self.invalidate(path);
            return Ok(false);
        };
        let Some(handle) = cp.handle else {
            return Ok(false);
        };
        let meta = handle.as_file().metadata()?;
        let file_len = meta.len();
        let cursor = ClaudeTranscriptCursor {
            path: path.to_owned(),
            file_id: TranscriptFileId::from_metadata(&meta),
            checked_offset: offset,
            observed_file_len: file_len,
            modified: meta.modified().ok(),
            last_read_saw_eof: offset >= file_len,
            prefix_sample: cp.prefix_sample,
            boundary_tail_sample: cp.boundary_tail_sample,
            hasher: cp.hasher,
            blocks: cp.blocks,
            digest: cp.digest,
            handle,
        };
        self.insert_cursor(cursor);
        Ok(true)
    }

    /// Perform one incremental stat+seek poll on `path`, reading at most `max_bytes` of new data.
    pub fn read_incremental(
        &mut self,
        path: &std::path::Path,
        max_bytes: usize,
    ) -> std::io::Result<ClaudeIncrementalRead> {
        use sha2::Digest;
        use std::io::{Seek, SeekFrom};

        if let Some(prev) = self.entries.get(path).cloned() {
            let stat_meta = std::fs::symlink_metadata(path)?;
            if !stat_meta.file_type().is_file() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    format!("refusing non-regular transcript file {}", path.display()),
                ));
            }
            let stat_id = TranscriptFileId::from_metadata(&stat_meta);
            let stat_len = stat_meta.len();
            let stat_mod = stat_meta.modified().ok();
            if stat_id.is_reliable()
                && stat_id == prev.file_id
                && stat_len == prev.observed_file_len
                && stat_mod.is_some()
                && stat_mod == prev.modified
                && (prev.checked_offset == stat_len || prev.last_read_saw_eof)
            {
                return Ok(ClaudeIncrementalRead {
                    read: None,
                    checked_offset: prev.checked_offset,
                    file_len: stat_len,
                    continues: true,
                    complete: prev.checked_offset >= stat_len,
                    stats: ClaudeTranscriptReadStats {
                        stat_skipped: true,
                        continuity_ok: true,
                        ..Default::default()
                    },
                });
            }

            let (mut file, fmeta) = open_regular_transcript_file(path)?;
            let actual_id = TranscriptFileId::from_metadata(&fmeta);
            let actual_len = fmeta.len();
            let actual_mod = fmeta.modified().ok();
            let same_file = if actual_id.is_reliable() && prev.file_id.is_reliable() {
                actual_id == prev.file_id
            } else {
                let opened_handle = same_file::Handle::from_file(file.try_clone()?)?;
                opened_handle == *prev.handle
            };
            if !same_file || actual_len < prev.checked_offset {
                let (read, cursor, stats) = rescan_streaming_from_zero(
                    &mut file, path, &fmeta, actual_id, max_bytes, false,
                )?;
                let checked_offset = cursor.checked_offset;
                self.insert_cursor(cursor);
                return Ok(ClaudeIncrementalRead {
                    read: Some(read),
                    checked_offset,
                    file_len: actual_len,
                    continues: false,
                    complete: checked_offset >= actual_len,
                    stats,
                });
            }

            let (edges_ok, edge_bytes) = verify_edge_samples(
                &file,
                prev.checked_offset,
                &prev.prefix_sample,
                &prev.boundary_tail_sample,
            );
            if !edges_ok {
                file.seek(SeekFrom::Start(0))?;
                let (read, cursor, mut stats) = rescan_streaming_from_zero(
                    &mut file, path, &fmeta, actual_id, max_bytes, false,
                )?;
                stats.bytes_read = stats.bytes_read.saturating_add(edge_bytes);
                let checked_offset = cursor.checked_offset;
                self.insert_cursor(cursor);
                return Ok(ClaudeIncrementalRead {
                    read: Some(read),
                    checked_offset,
                    file_len: actual_len,
                    continues: false,
                    complete: checked_offset >= actual_len,
                    stats,
                });
            }

            if actual_len == prev.checked_offset {
                let mut updated = prev;
                updated.observed_file_len = actual_len;
                updated.modified = actual_mod;
                updated.last_read_saw_eof = true;
                self.insert_cursor(updated);
                return Ok(ClaudeIncrementalRead {
                    read: None,
                    checked_offset: prev.checked_offset,
                    file_len: actual_len,
                    continues: true,
                    complete: true,
                    stats: ClaudeTranscriptReadStats {
                        bytes_read: edge_bytes,
                        continuity_ok: true,
                        ..Default::default()
                    },
                });
            }

            if prev.checked_offset > 0 {
                file.seek(SeekFrom::Start(prev.checked_offset))?;
            }
            let (bytes, saw_eof) = read_chunked_up_to(&mut file, max_bytes)?;
            let bytes_read = edge_bytes.saturating_add(bytes.len() as u64);
            let bytes_parsed = bytes.len() as u64;
            let read = ClaudeTranscriptRead {
                path: path.to_owned(),
                handle: std::sync::Arc::new(same_file::Handle::from_file(file)?),
                start_offset: prev.checked_offset,
                file_len: actual_len,
                bytes,
                scanned_end: std::sync::OnceLock::new(),
            };
            let new_checked = read.scanned_end().min(read.len());
            let mut updated = prev;
            let mut bytes_hashed = 0u64;
            if new_checked > updated.checked_offset {
                let delta_len = (new_checked - updated.checked_offset) as usize;
                let delta = &read.bytes[..delta_len];
                updated.hasher.update(delta);
                updated.blocks.update(delta);
                updated.digest = updated.hasher.clone().finalize().into();
                update_edge_samples(
                    &mut updated.prefix_sample,
                    &mut updated.boundary_tail_sample,
                    updated.checked_offset,
                    delta,
                );
                updated.checked_offset = new_checked;
                bytes_hashed = delta_len as u64;
            }
            updated.observed_file_len = actual_len;
            updated.modified = actual_mod;
            updated.last_read_saw_eof = saw_eof;
            updated.handle = read.handle.clone();
            let checked_offset = updated.checked_offset;
            self.insert_cursor(updated);
            return Ok(ClaudeIncrementalRead {
                read: Some(read),
                checked_offset,
                file_len: actual_len,
                continues: true,
                complete: checked_offset >= actual_len,
                stats: ClaudeTranscriptReadStats {
                    bytes_read,
                    bytes_hashed,
                    bytes_parsed,
                    stat_skipped: false,
                    continuity_ok: true,
                    full_rescan: false,
                },
            });
        }

        let (mut file, fmeta) = open_regular_transcript_file(path)?;
        let actual_id = TranscriptFileId::from_metadata(&fmeta);
        let actual_len = fmeta.len();
        let (read, cursor, stats) =
            rescan_streaming_from_zero(&mut file, path, &fmeta, actual_id, max_bytes, true)?;
        let checked_offset = cursor.checked_offset;
        self.insert_cursor(cursor);
        Ok(ClaudeIncrementalRead {
            read: Some(read),
            checked_offset,
            file_len: actual_len,
            continues: true,
            complete: checked_offset >= actual_len,
            stats,
        })
    }
}

fn scan_complete_json_len(slice: &[u8]) -> usize {
    let mut consumed = 0usize;
    let mut subslice_base = 0usize;
    let mut stream = serde_json::Deserializer::from_slice(slice).into_iter::<Value>();
    loop {
        match stream.next() {
            Some(Ok(_)) => {
                consumed = subslice_base + stream.byte_offset();
            }
            Some(Err(err)) if err.is_eof() => break,
            Some(Err(_)) => {
                if let Some(nl) = slice[consumed..].iter().position(|&b| b == b'\n') {
                    consumed += nl + 1;
                    subslice_base = consumed;
                    stream = serde_json::Deserializer::from_slice(&slice[subslice_base..])
                        .into_iter::<Value>();
                } else {
                    break;
                }
            }
            None => {
                while consumed < slice.len() && slice[consumed].is_ascii_whitespace() {
                    consumed += 1;
                }
                break;
            }
        }
    }
    consumed
}

fn rescan_streaming_from_zero(
    file: &mut std::fs::File,
    path: &std::path::Path,
    meta: &std::fs::Metadata,
    file_id: TranscriptFileId,
    max_bytes: usize,
    initial_open: bool,
) -> std::io::Result<(
    ClaudeTranscriptRead,
    ClaudeTranscriptCursor,
    ClaudeTranscriptReadStats,
)> {
    use sha2::Digest;
    use std::io::Read;

    let file_len = meta.len();
    let modified = meta.modified().ok();
    if max_bytes < usize::MAX {
        let (bytes, saw_eof) = read_chunked_up_to(file, max_bytes)?;
        let bytes_read = bytes.len() as u64;
        let read = ClaudeTranscriptRead {
            path: path.to_owned(),
            handle: std::sync::Arc::new(same_file::Handle::from_file(file.try_clone()?)?),
            start_offset: 0,
            file_len,
            bytes,
            scanned_end: std::sync::OnceLock::new(),
        };
        let checked_offset = read.scanned_end().min(read.len());
        let committed = &read.bytes[..checked_offset as usize];
        let mut hasher = sha2::Sha256::new();
        let mut blocks = BlockChainState::new();
        let mut prefix_sample = Vec::new();
        let mut boundary_tail_sample = Vec::new();
        hasher.update(committed);
        blocks.update(committed);
        update_edge_samples(&mut prefix_sample, &mut boundary_tail_sample, 0, committed);
        let digest = hasher.clone().finalize().into();
        let cursor = ClaudeTranscriptCursor {
            path: path.to_owned(),
            file_id,
            checked_offset,
            observed_file_len: file_len,
            modified,
            last_read_saw_eof: saw_eof,
            prefix_sample,
            boundary_tail_sample,
            hasher,
            blocks,
            digest,
            handle: read.handle.clone(),
        };
        let stats = ClaudeTranscriptReadStats {
            bytes_read,
            bytes_hashed: checked_offset,
            bytes_parsed: bytes_read,
            stat_skipped: false,
            continuity_ok: initial_open,
            full_rescan: !initial_open,
        };
        return Ok((read, cursor, stats));
    }

    let mut chunk = [0u8; CONTINUITY_BLOCK_SIZE];
    let mut pending = Vec::new();
    let mut all_bytes = (file_len <= MAX_RESCAN_BUFFER_BYTES as u64).then(Vec::new);
    let mut hasher = sha2::Sha256::new();
    let mut blocks = BlockChainState::new();
    let mut prefix_sample = Vec::new();
    let mut boundary_tail_sample = Vec::new();
    let mut checked_offset = 0u64;
    let mut bytes_read = 0u64;
    let mut bytes_parsed = 0u64;
    let mut at_eof = false;
    loop {
        let n = file.read(&mut chunk)?;
        at_eof = n == 0;
        if n > 0 {
            bytes_read = bytes_read.saturating_add(n as u64);
            if let Some(ref mut buf) = all_bytes {
                if buf.len().saturating_add(n) <= MAX_RESCAN_BUFFER_BYTES {
                    buf.extend_from_slice(&chunk[..n]);
                } else {
                    all_bytes = None;
                }
            }
            pending.extend_from_slice(&chunk[..n]);
        }
        let scan_end = if at_eof {
            pending.len()
        } else if let Some(last_nl) = pending.iter().rposition(|&b| b == b'\n') {
            last_nl + 1
        } else {
            0
        };
        if scan_end > 0 {
            bytes_parsed = bytes_parsed.saturating_add(scan_end as u64);
            let consumed = scan_complete_json_len(&pending[..scan_end]);
            if consumed > 0 {
                let committed = &pending[..consumed];
                hasher.update(committed);
                blocks.update(committed);
                update_edge_samples(
                    &mut prefix_sample,
                    &mut boundary_tail_sample,
                    checked_offset,
                    committed,
                );
                checked_offset = checked_offset.saturating_add(consumed as u64);
                pending.drain(..consumed);
            }
        }
        if at_eof || pending.len() > MAX_RESCAN_BUFFER_BYTES {
            break;
        }
    }
    let digest = hasher.clone().finalize().into();
    let handle = std::sync::Arc::new(same_file::Handle::from_file(file.try_clone()?)?);
    let (start_offset, read_bytes) = match all_bytes {
        Some(buf) => (0, buf),
        None => (checked_offset, pending),
    };
    let read = ClaudeTranscriptRead {
        path: path.to_owned(),
        handle: handle.clone(),
        start_offset,
        file_len,
        bytes: read_bytes,
        scanned_end: std::sync::OnceLock::new(),
    };
    let cursor = ClaudeTranscriptCursor {
        path: path.to_owned(),
        file_id,
        checked_offset,
        observed_file_len: file_len,
        modified,
        last_read_saw_eof: at_eof,
        prefix_sample,
        boundary_tail_sample,
        hasher,
        blocks,
        digest,
        handle,
    };
    let stats = ClaudeTranscriptReadStats {
        bytes_read,
        bytes_hashed: checked_offset,
        bytes_parsed,
        stat_skipped: false,
        continuity_ok: initial_open,
        full_rescan: !initial_open,
    };
    Ok((read, cursor, stats))
}

/// Native source selected before prompt submission. Callers cannot synthesize its root or
/// replace the selected path with a later display/runtime lookup.
pub struct CapturedClaudeResponseSource {
    root: String,
    checkpoint: ClaudeTranscriptCheckpoint,
}

impl CapturedClaudeResponseSource {
    pub fn root(&self) -> &str {
        &self.root
    }
    pub fn into_checkpoint(self) -> ClaudeTranscriptCheckpoint {
        self.checkpoint
    }
}

pub fn capture_response_source(
    hook_path: &std::path::Path,
    after_hook_offset: u64,
    retained_root: Option<&str>,
    stored_source: Option<(&str, &std::path::Path)>,
) -> std::io::Result<Option<CapturedClaudeResponseSource>> {
    capture_response_source_inner(
        hook_path,
        after_hook_offset,
        retained_root,
        stored_source,
        false,
    )
}

/// Capture a Claude response source for a cold `--resume <seed>` respawn.
///
/// A single unambiguous fresh `SessionStart` appended after `after_hook_offset` may supersede
/// `resume_seed` (for example when Claude rotates or forks its native session ID on resume),
/// while two conflicting fresh `SessionStart` IDs after `after_hook_offset` still fail closed.
/// Until a fresh post-offset `SessionStart` confirms `resume_seed` or rotates to a new root,
/// returns `Ok(None)` (`Pending`) rather than eagerly falling back to historical hooks or
/// `stored_source`.
pub fn capture_response_source_for_resume(
    hook_path: &std::path::Path,
    after_hook_offset: u64,
    resume_seed: Option<&str>,
    stored_source: Option<(&str, &std::path::Path)>,
) -> std::io::Result<Option<CapturedClaudeResponseSource>> {
    capture_response_source_inner(
        hook_path,
        after_hook_offset,
        resume_seed,
        stored_source,
        true,
    )
}

fn parse_session_start_transcript(
    value: &Value,
    offset: u64,
    invalid: &impl Fn() -> std::io::Error,
) -> std::io::Result<Option<(String, Option<std::path::PathBuf>)>> {
    let record = crate::native::transcript::parse_hook_record(value, offset);
    if !record.valid || record.kind.as_deref() != Some("SessionStart") {
        return Ok(None);
    }
    let Some(root) = record.session_id else {
        return Ok(None);
    };
    let mut path: Option<&str> = None;
    for object in [value, value.get("payload").unwrap_or(value)] {
        for field in ["transcript_path", "transcriptPath"] {
            if let Some(raw) = object.get(field) {
                let next = raw
                    .as_str()
                    .filter(|s| !s.trim().is_empty())
                    .ok_or_else(invalid)?;
                if path.is_some_and(|prior| prior != next) {
                    return Err(invalid());
                }
                path = Some(next);
            }
        }
    }
    Ok(Some((root, path.map(Into::into))))
}

fn capture_response_source_inner(
    hook_path: &std::path::Path,
    after_hook_offset: u64,
    retained_root: Option<&str>,
    stored_source: Option<(&str, &std::path::Path)>,
    allow_fresh_rotation: bool,
) -> std::io::Result<Option<CapturedClaudeResponseSource>> {
    let bytes = match std::fs::read(hook_path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(error) => return Err(error),
    };
    let invalid = || {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "ambiguous Claude model source admission",
        )
    };
    let split = (after_hook_offset as usize).min(bytes.len());
    let mut fresh_selected: Option<(String, std::path::PathBuf)> = None;
    let mut fresh_root: Option<String> = None;

    // Parse fresh records strictly from `split..` so a truncated historical line written before
    // `after_hook_offset` can never swallow or poison a fresh `SessionStart` after respawn.
    let mut fresh_stream =
        serde_json::Deserializer::from_slice(&bytes[split..]).into_iter::<Value>();
    while let Some(item) = fresh_stream.next() {
        let value = match item {
            Ok(value) => value,
            // The native hook appends one record in pieces. A trailing unfinished record
            // grants no source authority, including over an earlier complete candidate.
            Err(error) if error.is_eof() => return Ok(None),
            Err(_) => return Err(invalid()),
        };
        let offset = (split + fresh_stream.byte_offset()) as u64;
        let Some((root, path)) = parse_session_start_transcript(&value, offset, &invalid)? else {
            continue;
        };
        if allow_fresh_rotation {
            if fresh_root.as_ref().is_some_and(|prior| prior != &root) {
                return Err(invalid());
            }
            fresh_root = Some(root.clone());
            if let Some(path) = path {
                fresh_selected = Some((root, path));
            }
            continue;
        }
        if let Some(retained) = retained_root {
            if root != retained {
                return Err(invalid());
            }
        }
        if let Some(path) = path {
            if fresh_selected
                .as_ref()
                .is_some_and(|(prior, _)| prior != &root)
            {
                return Err(invalid());
            }
            fresh_selected = Some((root, path));
        }
    }

    let allow_historical_fallback =
        !allow_fresh_rotation || (fresh_root.is_some() && fresh_root.as_deref() == retained_root);

    let mut historical_selected: Option<(String, std::path::PathBuf)> = None;
    if fresh_selected.is_none() && allow_historical_fallback {
        if let Some(retained) = retained_root {
            // Historical prefix strictly before `split`: scan line-bounded JSON objects for the
            // exact retained root, skipping any truncated line left behind by a prior dead run.
            let prefix = &bytes[..split];
            let mut base = 0usize;
            while base < prefix.len() {
                let mut stream =
                    serde_json::Deserializer::from_slice(&prefix[base..]).into_iter::<Value>();
                let mut hit_err = false;
                while let Some(item) = stream.next() {
                    match item {
                        Ok(value) => {
                            let offset = (base + stream.byte_offset()) as u64;
                            if let Ok(Some((root, Some(path)))) =
                                parse_session_start_transcript(&value, offset, &invalid)
                            {
                                if root == retained {
                                    historical_selected = Some((root, path));
                                }
                            }
                        }
                        Err(_) => {
                            let err_at = base + stream.byte_offset();
                            if let Some(rel_nl) = prefix[err_at..].iter().position(|&b| b == b'\n')
                            {
                                base = err_at + rel_nl + 1;
                            } else {
                                base = prefix.len();
                            }
                            hit_err = true;
                            break;
                        }
                    }
                }
                if !hit_err {
                    break;
                }
            }
        }
    }

    let resolved = fresh_selected.or(historical_selected).or_else(|| {
        allow_historical_fallback
            .then_some(stored_source)
            .flatten()
            .filter(|(root, _)| Some(*root) == retained_root)
            .map(|(stored_root, path)| (stored_root.into(), path.to_owned()))
    });
    resolved
        .map(|(root, path)| {
            Ok(CapturedClaudeResponseSource {
                root,
                checkpoint: ClaudeTranscriptCheckpoint::capture(&path)?,
            })
        })
        .transpose()
}

pub fn profile() -> NativeModelReportingProfile {
    NativeModelReportingProfile::new(
        ModelReportBackend::new("claude.transcript").unwrap(),
        ModelEvidenceCapability::Unverified,
        ModelEvidenceCapability::Unverified,
        ModelEvidenceCapability::Supported,
    )
    .unwrap()
    .with_telemetry(nexus_agent::adapter::AdapterTelemetryReportingProfile::new(
        nexus_agent::adapter::AdapterTelemetryCapability::new(
            ModelEvidenceCapability::Supported,
            Some(ModelObservationSource::new("claude.transcript.assistant.usage").unwrap()),
        )
        .unwrap(),
        nexus_agent::adapter::AdapterTelemetryCapability::new(
            ModelEvidenceCapability::Supported,
            Some(ModelObservationSource::new(super::statusline::SOURCE).unwrap()),
        )
        .unwrap(),
        nexus_agent::adapter::AdapterTelemetryCapability::new(
            ModelEvidenceCapability::Supported,
            Some(ModelObservationSource::new(super::statusline::SOURCE).unwrap()),
        )
        .unwrap(),
    ))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaudeResponseModel {
    /// Absolute record start in a verified transcript read.
    pub transcript_start: Option<u64>,
    pub native_session_id: String,
    pub native_message_id: String,
    pub model: Result<Option<String>, ModelInvalidReason>,
    pub native_reported_at: Option<i64>,
    pub usage: Option<super::response_usage::ClaudeResponseUsage>,
}

impl ClaudeResponseModel {
    pub fn update(&self, observed_at: i64) -> NativeModelUpdate {
        let value = match &self.model {
            Ok(Some(model)) => {
                let observation = ModelObservation {
                    model_id: model.clone(),
                    provider_id: None,
                    source: ModelObservationSource::new("claude.transcript.assistant").unwrap(),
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

pub fn parse_response_model(value: &Value) -> Option<ClaudeResponseModel> {
    if value.get("type")?.as_str()? != "assistant"
        || value.get("isSidechain")?.as_bool()? != false
        || value.get("agentId").is_some_and(|agent| !agent.is_null())
    {
        return None;
    }
    let session = value
        .get("sessionId")?
        .as_str()
        .filter(|id| !id.trim().is_empty())?;
    if value
        .get("session_id")
        .is_some_and(|id| id.as_str() != Some(session))
    {
        return None;
    }
    let message = value.get("message")?;
    if message.get("type")?.as_str()? != "message" || message.get("role")?.as_str()? != "assistant"
    {
        return None;
    }
    let id = message
        .get("id")?
        .as_str()
        .filter(|id| !id.trim().is_empty())?;
    if message.get("model").and_then(Value::as_str) == Some("<synthetic>") {
        return None;
    }
    let mut model = match message.get("model") {
        None => Ok(None),
        Some(Value::String(model)) if !model.trim().is_empty() => Ok(Some(model.clone())),
        Some(_) => Err(ModelInvalidReason::MalformedNativeMetadata),
    };
    let native_reported_at = match value.get("timestamp") {
        None => None,
        Some(Value::String(raw)) => {
            match time::OffsetDateTime::parse(raw, &time::format_description::well_known::Rfc3339) {
                Ok(time) => {
                    match i64::try_from(time.unix_timestamp_nanos().div_euclid(1_000_000)) {
                        Ok(millis) => Some(millis),
                        Err(_) => {
                            model = Err(ModelInvalidReason::MalformedNativeMetadata);
                            None
                        }
                    }
                }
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
    Some(ClaudeResponseModel {
        transcript_start: None,
        native_session_id: session.into(),
        native_message_id: id.into(),
        model,
        native_reported_at,
        usage: super::response_usage::parse(value, message),
    })
}
