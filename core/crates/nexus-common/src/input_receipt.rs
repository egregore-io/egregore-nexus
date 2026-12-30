//! Delivery identities in native records, trusted receipt authority, and freshness fences.

use std::borrow::Cow;
use std::collections::{HashSet, VecDeque};
use std::fmt::Write as _;

use sha2::{Digest, Sha256};

// Count visible characters after removing whitespace. This also permits the bare
// `<nexus-batch>` header when only one registered input can match it.
const MIN_QUEUE_PREFIX_CHARS: usize = 12;

/// Maximum consumed row identities retained per lane per binding lifetime.
pub const ROW_IDENTITY_FENCE_LIMIT: usize = 4096;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum InputId<'a> {
    Bus(&'a str),
}

/// Trusted origin-carried receipt policy. Never inferred from arbitrary prompt content.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum InputReceiptKind {
    /// Bus delivery whose native record must carry every expected Bus message ID.
    BusEnvelope { expected_ids: Vec<String> },
    /// Operator, direct, steer, or compact prompt whose native record must match the full
    /// normalized prompt even when the prompt quotes `<nexus ... id="...">` text.
    ExactPrompt,
}

impl InputReceiptKind {
    pub fn exact_prompt() -> Self {
        Self::ExactPrompt
    }

    /// Construct trusted Bus authority from a Bus-rendered envelope. Only trusted Bus entrypoints
    /// may invoke this constructor.
    pub fn bus_from_envelope(text: &str) -> Self {
        let mut expected_ids: Vec<String> = record_ids(text)
            .into_iter()
            .map(|id| match id {
                InputId::Bus(id) => id.to_owned(),
            })
            .collect();
        expected_ids.sort_unstable();
        expected_ids.dedup();
        if expected_ids.is_empty() {
            Self::ExactPrompt
        } else {
            Self::BusEnvelope { expected_ids }
        }
    }

    /// Construct trusted Bus authority directly from explicit Bus message IDs.
    pub fn bus_from_ids<'a>(ids: impl IntoIterator<Item = &'a str>) -> Self {
        let mut expected_ids: Vec<String> = ids
            .into_iter()
            .filter(|id| !id.is_empty())
            .map(str::to_owned)
            .collect();
        expected_ids.sort_unstable();
        expected_ids.dedup();
        if expected_ids.is_empty() {
            Self::ExactPrompt
        } else {
            Self::BusEnvelope { expected_ids }
        }
    }

    pub fn is_bus(&self) -> bool {
        matches!(self, Self::BusEnvelope { expected_ids } if !expected_ids.is_empty())
    }

    pub fn expected_ids(&self) -> &[String] {
        match self {
            Self::BusEnvelope { expected_ids } => expected_ids,
            Self::ExactPrompt => &[],
        }
    }
}

/// Normalize CRLF (`\r\n`) and lone CR (`\r`) line endings to LF (`\n`).
pub fn normalize_line_endings(text: &str) -> Cow<'_, str> {
    if !text.contains('\r') {
        return Cow::Borrowed(text);
    }
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\r' {
            if chars.peek() == Some(&'\n') {
                chars.next();
            }
            out.push('\n');
        } else {
            out.push(ch);
        }
    }
    Cow::Owned(out)
}

/// Exact text equality after normalizing line endings (`\r\n` / `\r` -> `\n`), preserving all
/// leading/trailing spaces and blank lines.
pub fn exact_normalized_match(expected: &str, observed: &str) -> bool {
    normalize_line_endings(expected) == normalize_line_endings(observed)
}

/// Exact text equality after normalizing line endings, allowing at most one PTY-added trailing LF
/// (`\n`) on `observed` without trimming spaces or extra blank lines.
pub fn exact_normalized_with_optional_trailing_lf(expected: &str, observed: &str) -> bool {
    let expected = normalize_line_endings(expected);
    let observed = normalize_line_endings(observed);
    observed == expected || observed.strip_suffix('\n') == Some(expected.as_ref())
}

/// Bus message IDs in a native record. Match the whole delimited `id="m_..."` attribute,
/// including when a renderer wraps or surrounds the message or the operator adds text.
pub fn record_ids(text: &str) -> HashSet<InputId<'_>> {
    text.match_indices("<nexus")
        .filter_map(|(start, _)| {
            let rest = &text[start + "<nexus".len()..];
            if !rest.starts_with(char::is_whitespace) {
                return None;
            }
            // A queue preview can stop within the opening tag, after the complete id.
            let attrs = rest.split(['<', '>']).next()?;
            let (before, tail) = attrs.split_once("id=\"")?;
            if !before.ends_with(char::is_whitespace) {
                return None;
            }
            let (id, _) = tail.split_once('"')?;
            let suffix = id.strip_prefix("m_")?;
            (!suffix.is_empty()
                && suffix
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-')))
            .then_some(InputId::Bus(id))
        })
        .collect()
}

/// Whether the row shows any complete expected Bus ID. Soft wraps may split an otherwise
/// contiguous marker.
pub fn queue_carries_expected_ids(expected_ids: &[String], row: &str) -> bool {
    if expected_ids.is_empty() {
        return false;
    }
    let visible: String = row.chars().filter(|ch| !ch.is_whitespace()).collect();
    expected_ids
        .iter()
        .any(|id| visible.contains(&format!("id=\"{id}\"")))
}

/// The normalized leading text of a registered input visible in an ID-less queue preview.
/// This is queue evidence only. A complete ID, even for another input, takes precedence.
pub fn queue_preview_prefix(written: &str, row: &str) -> Option<String> {
    let visible: String = row.chars().filter(|ch| !ch.is_whitespace()).collect();
    if !record_ids(row).is_empty() || !record_ids(&visible).is_empty() {
        return None;
    }
    let prefix = visible
        .strip_suffix("...")
        .or_else(|| visible.strip_suffix('…'))
        .unwrap_or(&visible);
    (prefix.chars().count() >= MIN_QUEUE_PREFIX_CHARS && starts_with_queue_prefix(written, prefix))
        .then(|| prefix.to_owned())
}

/// Check the preview against all still-unaccepted registrations for the binding.
pub fn unique_queue_prefix<'a>(
    written: &str,
    prefix: &str,
    pending: impl Iterator<Item = &'a str>,
) -> bool {
    let mut matches = pending.filter(|text| starts_with_queue_prefix(text, prefix));
    matches
        .next()
        .is_some_and(|text| exact_normalized_with_optional_trailing_lf(text, written))
        && matches.next().is_none()
}

fn starts_with_queue_prefix(text: &str, prefix: &str) -> bool {
    let mut text = text.chars().filter(|ch| !ch.is_whitespace());
    prefix.chars().all(|ch| text.next() == Some(ch))
}

/// Whether `observed` carries every expected Bus ID.
pub fn carries_expected_ids(expected_ids: &[String], observed: &HashSet<InputId<'_>>) -> bool {
    !expected_ids.is_empty()
        && expected_ids
            .iter()
            .all(|id| observed.contains(&InputId::Bus(id.as_str())))
}

/// Match an observed native record against an expected input using trusted origin authority.
pub fn matches_input_with_kind(kind: &InputReceiptKind, expected: &str, observed: &str) -> bool {
    match kind {
        InputReceiptKind::BusEnvelope { expected_ids } if !expected_ids.is_empty() => {
            carries_expected_ids(expected_ids, &record_ids(observed))
        }
        InputReceiptKind::BusEnvelope { .. } | InputReceiptKind::ExactPrompt => {
            exact_normalized_match(expected, observed)
        }
    }
}

/// Parsed native row timestamp preserving its sub-second resolution quantum.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RowTimestamp {
    pub unix_ns: i128,
    pub has_subsecond: bool,
    /// Resolution quantum in nanoseconds (`1_000_000_000` for whole seconds, `1_000_000` for
    /// 3-digit milliseconds, `1_000` for microseconds, `1` for nanoseconds).
    pub precision_ns: i128,
}

impl RowTimestamp {
    pub fn from_millis(at_ms: u64) -> Self {
        Self {
            unix_ns: i128::from(at_ms) * 1_000_000,
            has_subsecond: true,
            precision_ns: 1_000_000,
        }
    }

    pub fn from_unix_ns(unix_ns: i128, has_subsecond: bool) -> Self {
        Self {
            unix_ns,
            has_subsecond,
            precision_ns: if has_subsecond { 1 } else { 1_000_000_000 },
        }
    }

    /// True only when this timestamp is provably strictly newer than `baseline_ns`.
    /// Truncated timestamps (`precision_ns > 1`, such as whole-second `"…Z"` or millisecond
    /// `"….717Z"`) must fall in a strictly later quantum so copied historical rows from the same
    /// truncated bucket are never promoted into fresh proof when no same-inode byte-offset fence
    /// exists (for example across file rotation).
    pub fn is_strictly_after(&self, baseline_ns: i128) -> bool {
        let quantum = self.precision_ns.max(1);
        if quantum > 1 {
            self.unix_ns.div_euclid(quantum) > baseline_ns.div_euclid(quantum)
        } else {
            self.unix_ns > baseline_ns
        }
    }

    /// Freshness check for same-file monotonic appends (`row_end_offset > after_offset`).
    ///
    /// Because the byte-offset fence already proves the row was appended past the pre-paste EOF
    /// of the same file, truncated timestamps (`precision_ns > 1`, including whole-second
    /// `"2026-01-15T12:00:00Z"` and millisecond `"2026-01-15T12:00:00.717Z"` stamps from
    /// `Date.prototype.toISOString()`) are accepted in the same truncated bucket or later
    /// (`row_bucket >= baseline_bucket`), while strictly older buckets are still rejected.
    /// Nanosecond-precision timestamps (`precision_ns == 1`) require `unix_ns > baseline_ns`.
    pub fn is_not_before_for_same_file_append(&self, baseline_ns: i128) -> bool {
        let quantum = self.precision_ns.max(1);
        if quantum > 1 {
            self.unix_ns.div_euclid(quantum) >= baseline_ns.div_euclid(quantum)
        } else {
            self.unix_ns > baseline_ns
        }
    }
}

/// Parse an RFC 3339 timestamp string into [`RowTimestamp`], distinguishing whole-second
/// timestamps from sub-second timestamps.
pub fn parse_rfc3339_timestamp(raw: &str) -> Option<RowTimestamp> {
    let bytes = raw.as_bytes();
    if bytes.len() < 20 {
        return None;
    }
    let year: i64 = raw.get(0..4)?.parse().ok()?;
    if bytes[4] != b'-' || bytes[7] != b'-' || !matches!(bytes[10], b'T' | b't') {
        return None;
    }
    let month: u32 = raw.get(5..7)?.parse().ok()?;
    let day: u32 = raw.get(8..10)?.parse().ok()?;
    if bytes[13] != b':' || bytes[16] != b':' {
        return None;
    }
    let hour: u32 = raw.get(11..13)?.parse().ok()?;
    let minute: u32 = raw.get(14..16)?.parse().ok()?;
    let second: u32 = raw.get(17..19)?.parse().ok()?;
    if !(1..=12).contains(&month) || hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let max_day = days_in_month(year, month);
    if !(1..=max_day).contains(&day) {
        return None;
    }

    let mut pos = 19usize;
    let mut nanos: u32 = 0;
    let mut has_subsecond = false;
    let mut precision_ns: i128 = 1_000_000_000;
    if bytes.get(pos) == Some(&b'.') {
        pos += 1;
        let frac_start = pos;
        let mut scale = 100_000_000u32;
        while let Some(&b) = bytes.get(pos) {
            if !b.is_ascii_digit() {
                break;
            }
            if scale > 0 {
                nanos += u32::from(b - b'0') * scale;
                precision_ns = i128::from(scale);
                scale /= 10;
            }
            pos += 1;
        }
        if pos == frac_start {
            return None;
        }
        has_subsecond = true;
    }

    let tz = raw.get(pos..)?;
    let offset_secs: i64 = match tz {
        "Z" | "z" => 0,
        _ => {
            let sign = match tz.as_bytes().first() {
                Some(b'+') => 1i64,
                Some(b'-') => -1i64,
                _ => return None,
            };
            if tz.len() != 6 || tz.as_bytes()[3] != b':' {
                return None;
            }
            let tz_h: i64 = tz.get(1..3)?.parse().ok()?;
            let tz_m: i64 = tz.get(4..6)?.parse().ok()?;
            if tz_h > 23 || tz_m > 59 {
                return None;
            }
            sign * (tz_h * 3_600 + tz_m * 60)
        }
    };

    let days = days_from_civil(year, month, day);
    let total_secs =
        days * 86_400 + i64::from(hour) * 3_600 + i64::from(minute) * 60 + i64::from(second)
            - offset_secs;
    let unix_ns = i128::from(total_secs) * 1_000_000_000 + i128::from(nanos);
    Some(RowTimestamp {
        unix_ns,
        has_subsecond,
        precision_ns,
    })
}

fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            let leap =
                (year.rem_euclid(4) == 0 && year.rem_euclid(100) != 0) || year.rem_euclid(400) == 0;
            if leap {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

/// Howard Hinnant's days-from-civil algorithm (`1970-01-01` -> `0`).
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let m = i64::from(month);
    let d = i64::from(day);
    let y = year - i64::from(m <= 2);
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Shared native-record continuity check based strictly on file identity and monotonic byte
/// append sequence — never on wall-clock timestamps.
///
/// - Same file identity (`Some(before) == Some(actual)` or synthetic `(None, None)`): admits
///   strictly post-fence appends (`row_end_offset > after_offset`, `row_end_offset > 0`),
///   invariant to earlier, equal, or later row timestamps.
/// - File rotation, missing baseline identity, or missing byte offset (`row_end_offset == 0`):
///   returns `false` so callers require explicit embedded IDs or independent structural continuity
///   instead of admitting copied/replayed rows from timestamps.
pub fn row_is_fresh_for_pending(
    before_file_id: Option<&str>,
    after_offset: u64,
    _registered_at_ns: i128,
    row_file_id: Option<&str>,
    row_end_offset: u64,
    _row_timestamp: Option<RowTimestamp>,
) -> bool {
    if row_end_offset == 0 || row_end_offset <= after_offset {
        return false;
    }
    match (before_file_id, row_file_id) {
        (Some(before), Some(actual)) => before == actual,
        (None, None) => true,
        _ => false,
    }
}

/// True when a row lies at or before the Enter byte fence on the same file identity.
/// Such rows were already present before Enter and must never credit a pending input,
/// even when they carry matching text or embedded IDs.
pub fn row_is_pre_fence_on_same_file(
    before_file_id: Option<&str>,
    after_offset: u64,
    row_file_id: Option<&str>,
    row_end_offset: u64,
) -> bool {
    row_end_offset > 0
        && row_end_offset <= after_offset
        && match (before_file_id, row_file_id) {
            (Some(before), Some(actual)) => before == actual,
            (None, None) => true,
            _ => false,
        }
}

/// Advance a pending input's transcript file identity and byte EOF fence at the Enter boundary
/// right before releasing receipts:
/// - Same file identity: advance `pending_after_offset` monotonically (`max`) so any matching row
///   appended during paste (even in the same millisecond as Enter) is excluded by byte offset.
/// - New or rotated file identity: pin the new file identity and its pre-Enter EOF, preserving
///   strict rotation checks if the file rotates again after Enter.
/// - Missing or unobserved file (`None`): clear any stale file identity and offset so a post-Enter
///   file must satisfy strict `>` timestamp freshness.
pub fn refresh_transcript_fence_at_enter(
    pending_file_id: &mut Option<String>,
    pending_after_offset: &mut u64,
    current_file_id: Option<&str>,
    current_eof: u64,
) {
    match (pending_file_id.as_deref(), current_file_id) {
        (Some(prev_id), Some(curr_id)) if prev_id == curr_id => {
            *pending_after_offset = (*pending_after_offset).max(current_eof);
        }
        (_, Some(curr_id)) => {
            *pending_file_id = Some(curr_id.to_owned());
            *pending_after_offset = current_eof;
        }
        (_, None) => {
            *pending_file_id = None;
            *pending_after_offset = 0;
        }
    }
}

/// Collision-free SHA-256 hex digest of length-framed parts for persistent row identities.
pub fn sha256_hex_parts(parts: &[&str]) -> String {
    let mut hasher = Sha256::new();
    for part in parts {
        hasher.update((part.len() as u64).to_le_bytes());
        hasher.update(part.as_bytes());
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for byte in digest {
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}

/// Bounded persistent single-consumption fence preventing repeated/copied transcript rows from
/// crediting multiple registrations across tailer resets and file rotations.
#[derive(Default, Debug)]
pub struct RowIdentityFence {
    exact_consumed: HashSet<String>,
    exact_order: VecDeque<String>,
    bus_consumed: HashSet<String>,
    bus_order: VecDeque<String>,
}

impl RowIdentityFence {
    pub fn is_exact_consumed(&self, row_identity: &str) -> bool {
        self.exact_consumed.contains(row_identity)
    }

    pub fn is_bus_consumed(&self, row_identity: &str) -> bool {
        self.bus_consumed.contains(row_identity)
    }

    pub fn is_consumed(&self, kind: &InputReceiptKind, row_identity: &str) -> bool {
        if kind.is_bus() {
            self.is_bus_consumed(row_identity)
        } else {
            self.is_exact_consumed(row_identity)
        }
    }

    pub fn record_exact(&mut self, row_identity: String) {
        Self::insert_bounded(
            &mut self.exact_consumed,
            &mut self.exact_order,
            row_identity,
        );
    }

    pub fn record_bus(&mut self, row_identity: String) {
        Self::insert_bounded(&mut self.bus_consumed, &mut self.bus_order, row_identity);
    }

    pub fn record(&mut self, kind: &InputReceiptKind, row_identity: String) {
        if kind.is_bus() {
            self.record_bus(row_identity);
        } else {
            self.record_exact(row_identity);
        }
    }

    fn insert_bounded(
        set: &mut HashSet<String>,
        order: &mut VecDeque<String>,
        row_identity: String,
    ) {
        if !set.insert(row_identity.clone()) {
            return;
        }
        order.push_back(row_identity);
        while order.len() > ROW_IDENTITY_FENCE_LIMIT {
            if let Some(oldest) = order.pop_front() {
                set.remove(&oldest);
            }
        }
    }
}
