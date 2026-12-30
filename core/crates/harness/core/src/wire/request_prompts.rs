//! Bounded-memory streaming extractor for model HTTP request bodies.
//!
//! Parses arbitrarily large (5 MiB+) Anthropic Messages, OpenAI Chat/Responses, and Google
//! `:generateContent` JSON request bodies incrementally across `RequestPiece` chunks without
//! buffering megabytes of `system`, `tools`, `assistant`, `image`, or raw `tool_result` data.
//!
//! Used by both proxy-first delivery confirmation and request classification (`Chat` vs `Helper`,
//! `Compaction`, `Suggestion`, `Check`) so there is a single shared wire parser in
//! `nexus-harness-core::wire`.

use serde_json::Value;

use super::{header_value, prompt_text_sha256, strip_system_reminders, RequestKind, WireFormat};

/// Maximum decoded bytes kept for a single user-authored prompt string (prevents unbounded
/// memory if a single prompt is huge while easily accommodating normal & multi-attachment prompts).
const MAX_SINGLE_PROMPT_BYTES: usize = 256 * 1024;
/// Maximum decoded bytes kept from `system` / `instructions` for request classification.
const MAX_SYSTEM_PREFIX_BYTES: usize = 2 * 1024;
/// Maximum raw JSON bytes buffered for top-level `metadata` object parsing.
const MAX_METADATA_JSON_BYTES: usize = 16 * 1024;
/// Maximum nesting depth tracked before marking malformed.
const MAX_JSON_DEPTH: usize = 64;
/// Maximum extracted user prompts kept per request (protects against pathological inputs).
const MAX_EXTRACTED_PROMPTS: usize = 4_096;

const REMINDER_OPEN: &str = "<system-reminder>";
const REMINDER_CLOSE: &str = "</system-reminder>";
const MID_TURN_USER_HEADER: &str = "The user sent a new message while you were working:";
const MID_TURN_USER_FOOTERS: &[&str] = &[
    "Address this before completing your current task.",
    "Address the message above as you continue this turn.",
];

/// One user-authored prompt slot extracted from a model request body in conversation order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScannedUserPrompt {
    /// 0-based index of the containing element in `messages`, `input`, or `contents`.
    pub message_index: usize,
    /// 0-based slot index within that message (multiple queued prompts can share one message).
    pub slot_index: usize,
    /// User-authored text (stripped of unrelated `<system-reminder>` wrappers; when extracted
    /// from Claude's mid-turn reminder wrapper, only the inner user message is kept).
    pub text: String,
    /// True when extracted from a Claude mid-turn queued-message `<system-reminder>` block
    /// (inside a `tool_result` or sibling `text` block).
    pub from_mid_turn_reminder: bool,
}

/// Structural summary produced incrementally from a proxied model request body.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScannedRequestPrompts {
    pub model: Option<String>,
    pub max_tokens: Option<u64>,
    pub has_tools: bool,
    pub system_prefix: String,
    pub system_head_sha256: Option<String>,
    pub metadata: Option<serde_json::Map<String, Value>>,
    pub has_any_messages: bool,
    pub message_count: usize,
    pub last_user_message_index: Option<usize>,
    pub prompts: Vec<ScannedUserPrompt>,
    pub is_json: bool,
    pub complete: bool,
    pub malformed: bool,
}

/// Extract Claude mid-turn user-prompt text from the inner body of a `<system-reminder>` tag.
/// Returns `None` for every non-user reminder (`CLAUDE.md`, `cwd=`, file notices, hook notes).
pub fn parse_mid_turn_user_reminder_body(inner: &str) -> Option<String> {
    let trimmed = inner.trim();
    let rest = trimmed.strip_prefix(MID_TURN_USER_HEADER)?;
    let mut body = rest.trim();
    for footer in MID_TURN_USER_FOOTERS {
        if let Some(stripped) = body.strip_suffix(footer) {
            body = stripped.trim();
        }
    }
    (!body.is_empty()).then(|| body.to_owned())
}

/// Extract all Claude mid-turn user-message `<system-reminder>` blocks from `raw` in order.
/// Raw text outside a balanced `<system-reminder>` carrying [`MID_TURN_USER_HEADER`] is ignored
/// (critical for `tool_result` content so raw tool stdout never matches a pending prompt).
pub fn extract_mid_turn_reminders(raw: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut rest = raw;
    while let Some(start) = rest.find(REMINDER_OPEN) {
        let after_open = &rest[start + REMINDER_OPEN.len()..];
        let Some(end) = after_open.find(REMINDER_CLOSE) else {
            break;
        };
        if let Some(prompt) = parse_mid_turn_user_reminder_body(&after_open[..end]) {
            out.push(prompt);
        }
        rest = &after_open[end + REMINDER_CLOSE.len()..];
    }
    out
}

/// Extract user-authored prompt slots from a plain user text string (outside `tool_result`):
/// - Any embedded mid-turn user `<system-reminder>` blocks are emitted as separate slots.
/// - Any remaining plain text after stripping all `<system-reminder>...</system-reminder>` blocks
///   is emitted as a plain user prompt slot.
fn extract_user_text_slots(raw: &str, out: &mut Vec<(String, bool)>) {
    let reminders = extract_mid_turn_reminders(raw);
    let plain = strip_system_reminders(raw);
    if !plain.trim().is_empty() {
        out.push((plain, false));
    }
    for rem in reminders {
        out.push((rem, true));
    }
}

/// Bounded streaming extractor for `<system-reminder>...</system-reminder>` mid-turn user blocks
/// inside arbitrarily large `tool_result` strings (O(1) memory even for 10 MiB tool stdout).
#[derive(Debug, Default)]
struct StreamingReminderExtractor {
    in_reminder: bool,
    /// Small rolling tail used only when outside a reminder to detect `<system-reminder>` split
    /// across UTF-8 / escape boundaries.
    tail: String,
    /// Current reminder body being accumulated (capped at `MAX_SINGLE_PROMPT_BYTES`).
    buf: String,
    overflowed: bool,
    found: Vec<String>,
}

impl StreamingReminderExtractor {
    fn reset(&mut self) {
        self.in_reminder = false;
        self.tail.clear();
        self.buf.clear();
        self.overflowed = false;
        self.found.clear();
    }

    fn push_char(&mut self, ch: char) {
        if !self.in_reminder {
            self.tail.push(ch);
            if self.tail.ends_with(REMINDER_OPEN) {
                self.in_reminder = true;
                self.tail.clear();
                self.buf.clear();
                self.overflowed = false;
            } else if self.tail.len() > REMINDER_OPEN.len() * 2 {
                // Keep only the last `REMINDER_OPEN.len()` bytes on a char boundary.
                let keep_from = self.tail.len() - REMINDER_OPEN.len();
                let boundary = (keep_from..self.tail.len())
                    .find(|&idx| self.tail.is_char_boundary(idx))
                    .unwrap_or(self.tail.len());
                self.tail.drain(..boundary);
            }
            return;
        }

        if !self.overflowed {
            if self.buf.len() + ch.len_utf8() <= MAX_SINGLE_PROMPT_BYTES + REMINDER_CLOSE.len() {
                self.buf.push(ch);
            } else {
                self.overflowed = true;
                self.tail.clear();
            }
        }
        if self.overflowed {
            // Even on overflow, watch for `</system-reminder>` so we resume scanning cleanly.
            self.tail.push(ch);
            if self.tail.ends_with(REMINDER_CLOSE) {
                self.in_reminder = false;
                self.tail.clear();
                self.buf.clear();
                self.overflowed = false;
            } else if self.tail.len() > REMINDER_CLOSE.len() * 2 {
                let keep_from = self.tail.len() - REMINDER_CLOSE.len();
                let boundary = (keep_from..self.tail.len())
                    .find(|&idx| self.tail.is_char_boundary(idx))
                    .unwrap_or(self.tail.len());
                self.tail.drain(..boundary);
            }
            return;
        }

        if self.buf.ends_with(REMINDER_CLOSE) {
            let body_end = self.buf.len() - REMINDER_CLOSE.len();
            if let Some(prompt) = parse_mid_turn_user_reminder_body(&self.buf[..body_end]) {
                if self.found.len() < 64 {
                    self.found.push(prompt);
                }
            }
            self.in_reminder = false;
            self.buf.clear();
        }
    }

    fn take_found(&mut self) -> Vec<String> {
        self.in_reminder = false;
        self.tail.clear();
        self.buf.clear();
        self.overflowed = false;
        std::mem::take(&mut self.found)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ArrayOrigin {
    Messages,
    Input,
    Contents,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BlockKind {
    Text,
    ToolResult,
    Other,
}

#[derive(Debug, Default)]
struct ActiveBlock {
    kind: Option<BlockKind>,
    /// Text extracted from `"text"` / `"input_text"` field (plain or reminder).
    text_field: Option<String>,
    /// Mid-turn reminders extracted from a `"content"` field (for `tool_result`).
    tool_result_reminders: Vec<String>,
    /// Whether this block had any non-text keys (used for Google `parts` safety).
    has_function_or_thought: bool,
}

#[derive(Debug, Default)]
struct ActiveMessage {
    origin: Option<ArrayOrigin>,
    message_index: usize,
    role: Option<String>,
    item_type: Option<String>,
    has_non_user_fields: bool,
    /// Candidate `(text, from_mid_turn_reminder)` slots extracted while streaming this message.
    candidates: Vec<(String, bool)>,
}

impl ActiveMessage {
    fn is_definitely_non_user(&self) -> bool {
        if self.has_non_user_fields {
            return true;
        }
        if let Some(role) = self.role.as_deref() {
            return role != "user";
        }
        if let Some(ty) = self.item_type.as_deref() {
            return !matches!(ty, "message" | "input_text");
        }
        false
    }

    fn is_user_message(&self) -> bool {
        if self.has_non_user_fields {
            return false;
        }
        match self.origin {
            Some(ArrayOrigin::Messages) => self.role.as_deref() == Some("user"),
            Some(ArrayOrigin::Input) => {
                self.role.as_deref() == Some("user")
                    || (self.role.is_none() && self.item_type.as_deref() == Some("input_text"))
            }
            Some(ArrayOrigin::Contents) => self.role.as_deref().is_none_or(|r| r == "user"),
            None => false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ContainerRole {
    RootObject,
    GoogleRequestObject,
    SystemValue,
    ToolsArray,
    MetadataCapture,
    ConversationArray(ArrayOrigin),
    MessageObject,
    ContentArray,
    ContentBlockObject,
    ToolResultContentArray,
    ToolResultSubBlockObject,
    Skip,
}

#[derive(Debug, Clone)]
struct Frame {
    is_object: bool,
    role: ContainerRole,
    expect_key: bool,
    expect_colon: bool,
    expect_value: bool,
    expect_comma_or_end: bool,
    current_key: Option<String>,
    element_count: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StringTarget {
    Key,
    Model,
    SystemPrefix,
    TopLevelFallbackPrompt,
    MessageRole,
    MessageType,
    MessageContentString,
    BlockType,
    BlockText,
    ToolResultContentString,
    Skip,
}

#[derive(Debug, Default)]
struct StringState {
    active: bool,
    target: Option<StringTarget>,
    escape: bool,
    unicode_digits: u8,
    unicode_acc: u16,
    pending_high_surrogate: Option<u16>,
    buf: String,
    utf8_pending: [u8; 4],
    utf8_len: usize,
    utf8_expected: usize,
}

#[derive(Debug, Default)]
struct PrimitiveState {
    active: bool,
    capture_max_tokens: bool,
    capture_block_thought: bool,
    buf: String,
}

/// Incremental bounded-memory JSON scanner for model request bodies.
#[derive(Debug)]
pub struct RequestPromptScanner {
    started: bool,
    is_json: bool,
    complete: bool,
    malformed: bool,
    stack: Vec<Frame>,
    string: StringState,
    primitive: PrimitiveState,
    metadata_buf: String,
    metadata_overflowed: bool,
    metadata_depth: usize,
    active_message: Option<ActiveMessage>,
    active_block: Option<ActiveBlock>,
    reminder_extractor: StreamingReminderExtractor,
    top_level_fallback: Option<String>,
    // Summary fields accumulated during scan:
    model: Option<String>,
    max_tokens: Option<u64>,
    has_tools: bool,
    system_prefix: String,
    metadata: Option<serde_json::Map<String, Value>>,
    has_any_messages: bool,
    message_count: usize,
    last_user_message_index: Option<usize>,
    prompts: Vec<ScannedUserPrompt>,
}

impl Default for RequestPromptScanner {
    fn default() -> Self {
        Self::new()
    }
}

impl RequestPromptScanner {
    pub fn new() -> Self {
        Self {
            started: false,
            is_json: false,
            complete: false,
            malformed: false,
            stack: Vec::with_capacity(16),
            string: StringState::default(),
            primitive: PrimitiveState::default(),
            metadata_buf: String::new(),
            metadata_overflowed: false,
            metadata_depth: 0,
            active_message: None,
            active_block: None,
            reminder_extractor: StreamingReminderExtractor::default(),
            top_level_fallback: None,
            model: None,
            max_tokens: None,
            has_tools: false,
            system_prefix: String::new(),
            metadata: None,
            has_any_messages: false,
            message_count: 0,
            last_user_message_index: None,
            prompts: Vec::new(),
        }
    }

    /// True once the root JSON value has cleanly closed.
    pub fn is_complete(&self) -> bool {
        self.complete && !self.malformed
    }

    /// True if JSON syntax failed or nesting overflowed.
    pub fn is_malformed(&self) -> bool {
        self.malformed
    }

    /// Feed the next slice of raw request body bytes into the scanner.
    pub fn push_bytes(&mut self, bytes: &[u8]) {
        if self.malformed || self.complete {
            return;
        }
        for &b in bytes {
            if self.malformed || self.complete {
                break;
            }
            self.push_byte(b);
        }
    }

    /// Snapshot the scanned summary (can be called once `is_complete()` or at end-of-request).
    pub fn summary(&self) -> ScannedRequestPrompts {
        let mut prompts = self.prompts.clone();
        let mut last_user_message_index = self.last_user_message_index;
        if prompts.is_empty() && !self.has_any_messages {
            if let Some(ref fallback) = self.top_level_fallback {
                let mut slots = Vec::new();
                extract_user_text_slots(fallback, &mut slots);
                for (slot_idx, (text, from_mid)) in slots.into_iter().enumerate() {
                    prompts.push(ScannedUserPrompt {
                        message_index: 0,
                        slot_index: slot_idx,
                        text,
                        from_mid_turn_reminder: from_mid,
                    });
                }
                if !prompts.is_empty() {
                    last_user_message_index = Some(0);
                }
            }
        }
        let system_head_sha256 = if !self.system_prefix.is_empty() {
            let head: String = self.system_prefix.chars().take(512).collect();
            Some(prompt_text_sha256(&head))
        } else {
            None
        };
        ScannedRequestPrompts {
            model: self.model.clone(),
            max_tokens: self.max_tokens,
            has_tools: self.has_tools,
            system_prefix: self.system_prefix.clone(),
            system_head_sha256,
            metadata: self.metadata.clone(),
            has_any_messages: self.has_any_messages,
            message_count: self.message_count,
            last_user_message_index,
            prompts,
            is_json: self.is_json,
            complete: self.complete,
            malformed: self.malformed,
        }
    }

    /// Convenience one-shot helper for a complete byte slice.
    pub fn scan_all(bytes: &[u8]) -> ScannedRequestPrompts {
        let mut scanner = Self::new();
        scanner.push_bytes(bytes);
        scanner.summary()
    }

    fn capture_metadata_byte(&mut self, b: u8) {
        if self.metadata_depth > 0 && !self.metadata_overflowed {
            if self.metadata_buf.len() < MAX_METADATA_JSON_BYTES {
                self.metadata_buf.push(b as char);
            } else {
                self.metadata_overflowed = true;
                self.metadata_buf.clear();
            }
        }
    }

    fn push_byte(&mut self, b: u8) {
        if self.string.active {
            if self.metadata_depth > 0 && !self.metadata_overflowed {
                self.capture_metadata_byte(b);
            }
            self.push_string_byte(b);
            return;
        }
        if self.primitive.active {
            if matches!(b, b' ' | b'\t' | b'\r' | b'\n' | b',' | b'}' | b']') {
                self.finish_primitive();
                // Fall through to process delimiter byte `b`.
            } else {
                if self.metadata_depth > 0 && !self.metadata_overflowed {
                    self.capture_metadata_byte(b);
                }
                if (self.primitive.capture_max_tokens || self.primitive.capture_block_thought)
                    && self.primitive.buf.len() < 32
                {
                    self.primitive.buf.push(b as char);
                }
                return;
            }
        }

        if matches!(b, b' ' | b'\t' | b'\r' | b'\n') {
            if self.metadata_depth > 0 && !self.metadata_overflowed {
                self.capture_metadata_byte(b);
            }
            return;
        }

        if !self.started {
            self.started = true;
            if b == b'{' {
                self.is_json = true;
                self.stack.push(Frame {
                    is_object: true,
                    role: ContainerRole::RootObject,
                    expect_key: true,
                    expect_colon: false,
                    expect_value: false,
                    expect_comma_or_end: false,
                    current_key: None,
                    element_count: 0,
                });
                return;
            }
            if b == b'[' {
                self.is_json = true;
                self.stack.push(Frame {
                    is_object: false,
                    role: ContainerRole::Skip,
                    expect_key: false,
                    expect_colon: false,
                    expect_value: true,
                    expect_comma_or_end: false,
                    current_key: None,
                    element_count: 0,
                });
                return;
            }
            self.is_json = false;
            self.malformed = true;
            return;
        }

        if self.metadata_depth > 0 {
            self.capture_metadata_byte(b);
        }

        let Some(top) = self.stack.last().cloned() else {
            self.malformed = true;
            return;
        };

        if top.is_object {
            if b == b'}' {
                if top.expect_colon || top.expect_value {
                    self.malformed = true;
                    return;
                }
                self.pop_frame();
                return;
            }
            if top.expect_comma_or_end {
                if b == b',' {
                    if let Some(f) = self.stack.last_mut() {
                        f.expect_comma_or_end = false;
                        f.expect_key = true;
                    }
                    return;
                }
                self.malformed = true;
                return;
            }
            if top.expect_key {
                if b == b'"' {
                    self.begin_string(StringTarget::Key);
                    return;
                }
                self.malformed = true;
                return;
            }
            if top.expect_colon {
                if b == b':' {
                    if let Some(f) = self.stack.last_mut() {
                        f.expect_colon = false;
                        f.expect_value = true;
                    }
                    return;
                }
                self.malformed = true;
                return;
            }
            if top.expect_value {
                self.begin_value(b);
                return;
            }
            self.malformed = true;
        } else {
            if b == b']' {
                if top.expect_value && top.element_count > 0 {
                    self.malformed = true;
                    return;
                }
                self.pop_frame();
                return;
            }
            if top.expect_comma_or_end {
                if b == b',' {
                    if let Some(f) = self.stack.last_mut() {
                        f.expect_comma_or_end = false;
                        f.expect_value = true;
                    }
                    return;
                }
                self.malformed = true;
                return;
            }
            if top.expect_value {
                if let Some(f) = self.stack.last_mut() {
                    f.element_count += 1;
                    if f.role == ContainerRole::ToolsArray {
                        self.has_tools = true;
                    }
                }
                self.begin_value(b);
                return;
            }
            self.malformed = true;
        }
    }

    fn begin_value(&mut self, b: u8) {
        let Some(parent) = self.stack.last().cloned() else {
            self.malformed = true;
            return;
        };
        let key = parent.current_key.as_deref();

        match b {
            b'{' => {
                if self.stack.len() >= MAX_JSON_DEPTH {
                    self.malformed = true;
                    return;
                }
                let child_role = self.child_object_role(&parent, key);
                if child_role == ContainerRole::MetadataCapture {
                    self.metadata_depth = 1;
                    self.metadata_overflowed = false;
                    self.metadata_buf.clear();
                    self.metadata_buf.push('{');
                } else if self.metadata_depth > 0 {
                    self.metadata_depth += 1;
                }
                if child_role == ContainerRole::MessageObject {
                    let origin = match parent.role {
                        ContainerRole::ConversationArray(o) => Some(o),
                        _ => None,
                    };
                    let idx = parent.element_count.saturating_sub(1);
                    self.has_any_messages = true;
                    self.message_count = self.message_count.max(idx + 1);
                    self.active_message = Some(ActiveMessage {
                        origin,
                        message_index: idx,
                        ..Default::default()
                    });
                } else if child_role == ContainerRole::ContentBlockObject {
                    self.active_block = Some(ActiveBlock::default());
                }
                self.stack.push(Frame {
                    is_object: true,
                    role: child_role,
                    expect_key: true,
                    expect_colon: false,
                    expect_value: false,
                    expect_comma_or_end: false,
                    current_key: None,
                    element_count: 0,
                });
            }
            b'[' => {
                if self.stack.len() >= MAX_JSON_DEPTH {
                    self.malformed = true;
                    return;
                }
                let child_role = self.child_array_role(&parent, key);
                if self.metadata_depth > 0 {
                    self.metadata_depth += 1;
                }
                self.stack.push(Frame {
                    is_object: false,
                    role: child_role,
                    expect_key: false,
                    expect_colon: false,
                    expect_value: true,
                    expect_comma_or_end: false,
                    current_key: None,
                    element_count: 0,
                });
            }
            b'"' => {
                let target = self.string_value_target(&parent, key);
                if target == StringTarget::ToolResultContentString {
                    self.reminder_extractor.reset();
                }
                self.begin_string(target);
            }
            b'-' | b'0'..=b'9' | b't' | b'f' | b'n' => {
                let capture_max_tokens =
                    parent.role == ContainerRole::RootObject && key == Some("max_tokens");
                let capture_block_thought =
                    parent.role == ContainerRole::ContentBlockObject && key == Some("thought");
                self.primitive.active = true;
                self.primitive.capture_max_tokens = capture_max_tokens;
                self.primitive.capture_block_thought = capture_block_thought;
                self.primitive.buf.clear();
                if capture_max_tokens || capture_block_thought {
                    self.primitive.buf.push(b as char);
                }
            }
            _ => {
                self.malformed = true;
            }
        }
    }

    fn child_object_role(&mut self, parent: &Frame, key: Option<&str>) -> ContainerRole {
        match parent.role {
            ContainerRole::RootObject => match key {
                Some("request") => ContainerRole::GoogleRequestObject,
                Some("metadata") => ContainerRole::MetadataCapture,
                Some("system" | "instructions" | "systemInstruction") => ContainerRole::SystemValue,
                _ => ContainerRole::Skip,
            },
            ContainerRole::GoogleRequestObject => match key {
                Some("systemInstruction") => ContainerRole::SystemValue,
                _ => ContainerRole::Skip,
            },
            ContainerRole::SystemValue => ContainerRole::SystemValue,
            ContainerRole::ConversationArray(_) => ContainerRole::MessageObject,
            ContainerRole::MessageObject => {
                if self
                    .active_message
                    .as_ref()
                    .is_some_and(ActiveMessage::is_definitely_non_user)
                {
                    return ContainerRole::Skip;
                }
                match key {
                    Some("content") => ContainerRole::ContentBlockObject,
                    Some("function_call" | "functionCall") => {
                        if let Some(m) = self.active_message.as_mut() {
                            m.has_non_user_fields = true;
                        }
                        ContainerRole::Skip
                    }
                    _ => ContainerRole::Skip,
                }
            }
            ContainerRole::ContentArray => {
                if self
                    .active_message
                    .as_ref()
                    .is_some_and(ActiveMessage::is_definitely_non_user)
                {
                    ContainerRole::Skip
                } else {
                    ContainerRole::ContentBlockObject
                }
            }
            ContainerRole::ContentBlockObject => {
                if matches!(key, Some("functionCall" | "functionResponse")) {
                    if let Some(blk) = self.active_block.as_mut() {
                        blk.has_function_or_thought = true;
                    }
                }
                ContainerRole::Skip
            }
            ContainerRole::ToolResultContentArray => ContainerRole::ToolResultSubBlockObject,
            ContainerRole::MetadataCapture
            | ContainerRole::ToolsArray
            | ContainerRole::ToolResultSubBlockObject
            | ContainerRole::Skip => ContainerRole::Skip,
        }
    }

    fn child_array_role(&mut self, parent: &Frame, key: Option<&str>) -> ContainerRole {
        match parent.role {
            ContainerRole::RootObject => match key {
                Some("messages") => ContainerRole::ConversationArray(ArrayOrigin::Messages),
                Some("input") => ContainerRole::ConversationArray(ArrayOrigin::Input),
                Some("contents") => ContainerRole::ConversationArray(ArrayOrigin::Contents),
                Some("tools") => ContainerRole::ToolsArray,
                Some("system" | "instructions" | "systemInstruction") => ContainerRole::SystemValue,
                _ => ContainerRole::Skip,
            },
            ContainerRole::GoogleRequestObject => match key {
                Some("contents") => ContainerRole::ConversationArray(ArrayOrigin::Contents),
                Some("tools") => ContainerRole::ToolsArray,
                Some("systemInstruction") => ContainerRole::SystemValue,
                _ => ContainerRole::Skip,
            },
            ContainerRole::SystemValue => ContainerRole::SystemValue,
            ContainerRole::MessageObject => {
                if matches!(key, Some("tool_calls" | "attachments")) {
                    if let Some(m) = self.active_message.as_mut() {
                        m.has_non_user_fields = true;
                    }
                    return ContainerRole::Skip;
                }
                if self
                    .active_message
                    .as_ref()
                    .is_some_and(ActiveMessage::is_definitely_non_user)
                {
                    return ContainerRole::Skip;
                }
                match key {
                    Some("content" | "parts") => ContainerRole::ContentArray,
                    _ => ContainerRole::Skip,
                }
            }
            ContainerRole::ContentBlockObject => {
                // `tool_result.content` can be an array of `{"type": "text", "text": "..."}` blocks.
                // Since `content` might appear before `type: "tool_result"`, scan it with the
                // bounded mid-turn reminder extractor regardless of field order!
                if key == Some("content") {
                    ContainerRole::ToolResultContentArray
                } else {
                    ContainerRole::Skip
                }
            }
            _ => ContainerRole::Skip,
        }
    }

    fn string_value_target(&mut self, parent: &Frame, key: Option<&str>) -> StringTarget {
        match parent.role {
            ContainerRole::RootObject => match key {
                Some("model") => StringTarget::Model,
                Some("system" | "instructions") => StringTarget::SystemPrefix,
                Some("input" | "prompt" | "message" | "text") => {
                    StringTarget::TopLevelFallbackPrompt
                }
                _ => StringTarget::Skip,
            },
            ContainerRole::GoogleRequestObject => match key {
                Some("model") => StringTarget::Model,
                _ => StringTarget::Skip,
            },
            ContainerRole::SystemValue => {
                if !parent.is_object || key == Some("text") {
                    StringTarget::SystemPrefix
                } else {
                    StringTarget::Skip
                }
            }
            ContainerRole::MessageObject => match key {
                Some("role") => StringTarget::MessageRole,
                Some("type") => StringTarget::MessageType,
                Some("tool_call_id") => {
                    if let Some(m) = self.active_message.as_mut() {
                        m.has_non_user_fields = true;
                    }
                    StringTarget::Skip
                }
                Some("content" | "text") => {
                    if self
                        .active_message
                        .as_ref()
                        .is_some_and(ActiveMessage::is_definitely_non_user)
                    {
                        StringTarget::Skip
                    } else {
                        StringTarget::MessageContentString
                    }
                }
                _ => StringTarget::Skip,
            },
            ContainerRole::ContentArray => {
                if self
                    .active_message
                    .as_ref()
                    .is_some_and(ActiveMessage::is_definitely_non_user)
                {
                    StringTarget::Skip
                } else {
                    StringTarget::MessageContentString
                }
            }
            ContainerRole::ContentBlockObject => match key {
                Some("type") => StringTarget::BlockType,
                Some("text" | "input_text") => StringTarget::BlockText,
                Some("content") => StringTarget::ToolResultContentString,
                _ => StringTarget::Skip,
            },
            ContainerRole::ToolResultContentArray => StringTarget::ToolResultContentString,
            ContainerRole::ToolResultSubBlockObject => match key {
                Some("text") => StringTarget::ToolResultContentString,
                _ => StringTarget::Skip,
            },
            _ => StringTarget::Skip,
        }
    }

    fn begin_string(&mut self, target: StringTarget) {
        self.string.active = true;
        self.string.target = Some(target);
        self.string.escape = false;
        self.string.unicode_digits = 0;
        self.string.unicode_acc = 0;
        self.string.pending_high_surrogate = None;
        self.string.buf.clear();
        self.string.utf8_len = 0;
        self.string.utf8_expected = 0;
        if target == StringTarget::ToolResultContentString {
            self.reminder_extractor.reset();
        }
    }

    fn emit_string_char(&mut self, ch: char) {
        let Some(target) = self.string.target else {
            return;
        };
        match target {
            StringTarget::Skip => {}
            StringTarget::Key => {
                if self.string.buf.len() < 64 {
                    self.string.buf.push(ch);
                }
            }
            StringTarget::Model | StringTarget::MessageRole | StringTarget::MessageType
            | StringTarget::BlockType => {
                if self.string.buf.len() < 256 {
                    self.string.buf.push(ch);
                }
            }
            StringTarget::SystemPrefix => {
                if self.system_prefix.len() + ch.len_utf8() <= MAX_SYSTEM_PREFIX_BYTES {
                    self.system_prefix.push(ch);
                }
            }
            StringTarget::ToolResultContentString => {
                self.reminder_extractor.push_char(ch);
            }
            StringTarget::TopLevelFallbackPrompt
            | StringTarget::MessageContentString
            | StringTarget::BlockText => {
                if self.string.buf.len() + ch.len_utf8() <= MAX_SINGLE_PROMPT_BYTES {
                    self.string.buf.push(ch);
                }
            }
        }
    }

    fn push_string_byte(&mut self, b: u8) {
        // Finish any multi-byte UTF-8 sequence in progress first.
        if self.string.utf8_expected > 0 {
            self.string.utf8_pending[self.string.utf8_len] = b;
            self.string.utf8_len += 1;
            if self.string.utf8_len == self.string.utf8_expected {
                let slice = &self.string.utf8_pending[..self.string.utf8_len];
                let ch = std::str::from_utf8(slice)
                    .ok()
                    .and_then(|s| s.chars().next())
                    .unwrap_or('\u{FFFD}');
                self.string.utf8_len = 0;
                self.string.utf8_expected = 0;
                self.emit_string_char(ch);
            }
            return;
        }

        if self.string.unicode_digits > 0 {
            let Some(hex) = (match b {
                b'0'..=b'9' => Some((b - b'0') as u16),
                b'a'..=b'f' => Some((b - b'a' + 10) as u16),
                b'A'..=b'F' => Some((b - b'A' + 10) as u16),
                _ => None,
            }) else {
                self.malformed = true;
                return;
            };
            self.string.unicode_acc = (self.string.unicode_acc << 4) | hex;
            self.string.unicode_digits -= 1;
            if self.string.unicode_digits == 0 {
                let unit = self.string.unicode_acc;
                if let Some(hi) = self.string.pending_high_surrogate.take() {
                    if (0xDC00..=0xDFFF).contains(&unit) {
                        let cp = 0x10000
                            + (((u32::from(hi) - 0xD800) << 10) | (u32::from(unit) - 0xDC00));
                        if let Some(ch) = char::from_u32(cp) {
                            self.emit_string_char(ch);
                        }
                    } else {
                        self.emit_string_char('\u{FFFD}');
                        if (0xD800..=0xDBFF).contains(&unit) {
                            self.string.pending_high_surrogate = Some(unit);
                        } else if let Some(ch) = char::from_u32(u32::from(unit)) {
                            self.emit_string_char(ch);
                        }
                    }
                } else if (0xD800..=0xDBFF).contains(&unit) {
                    self.string.pending_high_surrogate = Some(unit);
                } else if let Some(ch) = char::from_u32(u32::from(unit)) {
                    self.emit_string_char(ch);
                } else {
                    self.emit_string_char('\u{FFFD}');
                }
            }
            return;
        }

        if self.string.escape {
            self.string.escape = false;
            match b {
                b'"' => self.emit_string_char('"'),
                b'\\' => self.emit_string_char('\\'),
                b'/' => self.emit_string_char('/'),
                b'b' => self.emit_string_char('\u{0008}'),
                b'f' => self.emit_string_char('\u{000C}'),
                b'n' => self.emit_string_char('\n'),
                b'r' => self.emit_string_char('\r'),
                b't' => self.emit_string_char('\t'),
                b'u' => {
                    self.string.unicode_digits = 4;
                    self.string.unicode_acc = 0;
                }
                _ => {
                    self.malformed = true;
                }
            }
            return;
        }

        if self.string.pending_high_surrogate.is_some() && b != b'\\' {
            self.string.pending_high_surrogate = None;
            self.emit_string_char('\u{FFFD}');
        }

        match b {
            b'\\' => {
                self.string.escape = true;
            }
            b'"' => {
                self.finish_string();
            }
            0x00..=0x1F => {
                self.malformed = true;
            }
            0x20..=0x7F => {
                self.emit_string_char(b as char);
            }
            0xC0..=0xDF => {
                self.string.utf8_pending[0] = b;
                self.string.utf8_len = 1;
                self.string.utf8_expected = 2;
            }
            0xE0..=0xEF => {
                self.string.utf8_pending[0] = b;
                self.string.utf8_len = 1;
                self.string.utf8_expected = 3;
            }
            0xF0..=0xF7 => {
                self.string.utf8_pending[0] = b;
                self.string.utf8_len = 1;
                self.string.utf8_expected = 4;
            }
            _ => {
                self.emit_string_char('\u{FFFD}');
            }
        }
    }

    fn finish_string(&mut self) {
        self.string.active = false;
        let Some(target) = self.string.target.take() else {
            return;
        };
        let value = std::mem::take(&mut self.string.buf);

        if target == StringTarget::Key {
            if let Some(f) = self.stack.last_mut() {
                f.current_key = Some(value);
                f.expect_key = false;
                f.expect_colon = true;
            }
            return;
        }

        match target {
            StringTarget::Model => {
                let trimmed = value.trim();
                if !trimmed.is_empty() && self.model.is_none() {
                    self.model = Some(trimmed.to_owned());
                }
            }
            StringTarget::SystemPrefix => {
                if !self.system_prefix.is_empty()
                    && !self.system_prefix.ends_with('\n')
                    && self.system_prefix.len() < MAX_SYSTEM_PREFIX_BYTES
                {
                    self.system_prefix.push('\n');
                }
            }
            StringTarget::TopLevelFallbackPrompt => {
                if !value.trim().is_empty() && self.top_level_fallback.is_none() {
                    self.top_level_fallback = Some(value);
                }
            }
            StringTarget::MessageRole => {
                if let Some(m) = self.active_message.as_mut() {
                    m.role = Some(value);
                }
            }
            StringTarget::MessageType => {
                if let Some(m) = self.active_message.as_mut() {
                    m.item_type = Some(value);
                }
            }
            StringTarget::MessageContentString => {
                if let Some(m) = self.active_message.as_mut() {
                    extract_user_text_slots(&value, &mut m.candidates);
                }
            }
            StringTarget::BlockType => {
                if let Some(blk) = self.active_block.as_mut() {
                    blk.kind = Some(match value.as_str() {
                        "text" | "input_text" => BlockKind::Text,
                        "tool_result" => BlockKind::ToolResult,
                        _ => BlockKind::Other,
                    });
                }
            }
            StringTarget::BlockText => {
                if let Some(blk) = self.active_block.as_mut() {
                    blk.text_field = Some(value);
                }
            }
            StringTarget::ToolResultContentString => {
                let found = self.reminder_extractor.take_found();
                if !found.is_empty() {
                    if let Some(blk) = self.active_block.as_mut() {
                        blk.tool_result_reminders.extend(found);
                    }
                }
            }
            StringTarget::Key | StringTarget::Skip => {}
        }

        self.mark_value_complete();
    }

    fn finish_primitive(&mut self) {
        self.primitive.active = false;
        let raw = std::mem::take(&mut self.primitive.buf);
        if self.primitive.capture_max_tokens {
            if let Ok(n) = raw.parse::<u64>() {
                self.max_tokens = Some(n);
            }
        }
        if self.primitive.capture_block_thought && raw == "true" {
            if let Some(blk) = self.active_block.as_mut() {
                blk.has_function_or_thought = true;
            }
        }
        self.primitive.capture_max_tokens = false;
        self.primitive.capture_block_thought = false;
        self.mark_value_complete();
    }

    fn mark_value_complete(&mut self) {
        if let Some(f) = self.stack.last_mut() {
            f.expect_value = false;
            f.expect_comma_or_end = true;
            f.current_key = None;
        }
    }

    fn pop_frame(&mut self) {
        let Some(frame) = self.stack.pop() else {
            self.malformed = true;
            return;
        };

        if self.metadata_depth > 0 {
            self.metadata_depth -= 1;
            if self.metadata_depth == 0 && !self.metadata_overflowed {
                if let Ok(Value::Object(map)) = serde_json::from_str::<Value>(&self.metadata_buf) {
                    self.metadata = Some(map);
                }
                self.metadata_buf.clear();
            }
        }

        match frame.role {
            ContainerRole::ContentBlockObject => {
                if let Some(blk) = self.active_block.take() {
                    if let Some(msg) = self.active_message.as_mut() {
                        if !msg.is_definitely_non_user() {
                            match blk.kind {
                                Some(BlockKind::ToolResult) => {
                                    // ONLY mid-turn user `<system-reminder>` blocks inside
                                    // `tool_result.content` are user-authored prompts — never raw
                                    // tool output.
                                    for rem in blk.tool_result_reminders {
                                        msg.candidates.push((rem, true));
                                    }
                                }
                                Some(BlockKind::Text) | None => {
                                    // Google `parts` omit `"type"` and carry `{"text": "..."}`;
                                    // ignore thought/function parts.
                                    if !blk.has_function_or_thought {
                                        if let Some(text) = blk.text_field {
                                            extract_user_text_slots(&text, &mut msg.candidates);
                                        }
                                    }
                                }
                                Some(BlockKind::Other) => {}
                            }
                        }
                    }
                }
            }
            ContainerRole::MessageObject => {
                if let Some(msg) = self.active_message.take() {
                    if msg.is_user_message() {
                        self.last_user_message_index = Some(msg.message_index);
                        for (slot_idx, (text, from_mid)) in msg.candidates.into_iter().enumerate() {
                            if self.prompts.len() >= MAX_EXTRACTED_PROMPTS {
                                break;
                            }
                            self.prompts.push(ScannedUserPrompt {
                                message_index: msg.message_index,
                                slot_index: slot_idx,
                                text,
                                from_mid_turn_reminder: from_mid,
                            });
                        }
                    }
                }
            }
            _ => {}
        }

        if self.stack.is_empty() {
            self.complete = true;
        } else {
            self.mark_value_complete();
        }
    }
}

/// Classify a scanned model HTTP request as main `Chat` versus `Helper` / `Compaction` /
/// `Suggestion` / `Check` BEFORE delivery matching (reusing the same rules as the harness
/// exchange adapters so title, compaction, background, subagent, and probe calls never steal or
/// corrupt main-chat delivery matching).
pub fn classify_scanned_request(
    path: &str,
    headers: &[(String, String)],
    scanned: &ScannedRequestPrompts,
) -> RequestKind {
    let clean_path = path.split('?').next().unwrap_or(path).trim().to_ascii_lowercase();
    if clean_path.ends_with("/count_tokens")
        || clean_path.ends_with("/api/oauth/usage")
        || clean_path.ends_with("/models")
        || clean_path.ends_with("/health")
    {
        return RequestKind::Check;
    }

    if let Some(purpose) = header_value(headers, "x-nexus-purpose") {
        match purpose.to_ascii_lowercase().as_str() {
            "compaction" => return RequestKind::Compaction,
            "suggestion" => return RequestKind::Suggestion,
            "probe" | "check" => return RequestKind::Check,
            "title" | "summary" | "subagent" | "helper" | "internal" => {
                return RequestKind::Helper;
            }
            _ => {}
        }
    }

    if header_value(headers, "x-claude-code-subagent")
        .is_some_and(|v| v.eq_ignore_ascii_case("true") || v == "1")
    {
        return RequestKind::Helper;
    }

    if let Some(ref meta) = scanned.metadata {
        if meta.get("subagent").and_then(Value::as_bool) == Some(true)
            || meta.get("is_subagent").and_then(Value::as_bool) == Some(true)
            || meta.get("isSubagent").and_then(Value::as_bool) == Some(true)
        {
            return RequestKind::Helper;
        }
        if let Some(purpose) = meta.get("purpose").and_then(Value::as_str) {
            match purpose.trim().to_ascii_lowercase().as_str() {
                "compaction" => return RequestKind::Compaction,
                "suggestion" => return RequestKind::Suggestion,
                "probe" | "quota" | "check" => return RequestKind::Check,
                "title" | "summary" | "subagent" | "helper" | "internal" => {
                    return RequestKind::Helper;
                }
                _ => {}
            }
        }
        if let Some(qs) = meta
            .get("querySource")
            .or_else(|| meta.get("query_source"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let qsl = qs.to_ascii_lowercase();
            if qsl != "repl_main_thread" && qsl != "main" {
                return if qsl.contains("compact") {
                    RequestKind::Compaction
                } else if qsl.contains("suggest") {
                    RequestKind::Suggestion
                } else if qsl.contains("probe") || qsl.contains("check") {
                    RequestKind::Check
                } else {
                    RequestKind::Helper
                };
            }
        }
    }

    let sys_lower = strip_system_reminders(&scanned.system_prefix).to_ascii_lowercase();
    if sys_lower.contains("generate a title")
        || sys_lower.contains("short title")
        || sys_lower.contains("conversation title")
        || sys_lower.contains("title for this")
        || sys_lower.contains("write a brief title")
        || sys_lower.contains("write a concise title")
    {
        return RequestKind::Helper;
    }
    if sys_lower.contains("compact the conversation")
        || sys_lower.contains("conversation compaction")
        || sys_lower.contains("compaction summary")
        || sys_lower.contains("context compaction")
        || sys_lower.contains("summarize this conversation for compaction")
    {
        return RequestKind::Compaction;
    }
    if sys_lower.contains("summarize the conversation")
        || sys_lower.contains("summary of the conversation")
    {
        return RequestKind::Helper;
    }

    if let Some(first) = scanned.prompts.first() {
        let lower = first.text.trim_start().to_ascii_lowercase();
        if (lower.starts_with("generate a ")
            || lower.starts_with("write a ")
            || lower.starts_with("create a "))
            && (lower.contains("short title")
                || lower.contains("brief title")
                || lower.contains("concise title")
                || lower.contains("title for this"))
        {
            return RequestKind::Helper;
        }
    }

    if scanned.max_tokens.is_some_and(|n| n <= 16)
        && !scanned.has_tools
        && scanned.prompts.len() <= 1
    {
        return RequestKind::Check;
    }

    if !scanned.has_any_messages && scanned.prompts.is_empty() {
        return RequestKind::Unknown;
    }

    RequestKind::Chat
}

/// True when a decoded response body chunk carries visible assistant answer text (excluding
/// stream metadata, pings, thinking/reasoning deltas, and tool-call JSON fragments).
pub fn response_chunk_has_visible_text_delta(wire: WireFormat, chunk: &[u8]) -> bool {
    let Ok(text) = std::str::from_utf8(chunk) else {
        return false;
    };
    for line in text.lines() {
        let trimmed = line.trim();
        let json_str = trimmed
            .strip_prefix("data:")
            .map(str::trim)
            .unwrap_or(trimmed);
        if json_str.is_empty() || json_str == "[DONE]" || !json_str.starts_with('{') {
            continue;
        }
        let Ok(val) = serde_json::from_str::<Value>(json_str) else {
            continue;
        };
        let has_visible = match wire {
            WireFormat::Anthropic => {
                // Streaming text delta: `{"type":"content_block_delta","delta":{"type":"text_delta","text":"..."}}`
                val.get("type").and_then(Value::as_str) == Some("content_block_delta")
                    && val.pointer("/delta/type").and_then(Value::as_str) == Some("text_delta")
                    && val
                        .pointer("/delta/text")
                        .and_then(Value::as_str)
                        .is_some_and(|s| !s.is_empty())
                    || (val.get("type").and_then(Value::as_str) == Some("message")
                        && val
                            .get("content")
                            .and_then(Value::as_array)
                            .is_some_and(|arr| {
                                arr.iter().any(|b| {
                                    b.get("type").and_then(Value::as_str) == Some("text")
                                        && b.get("text")
                                            .and_then(Value::as_str)
                                            .is_some_and(|s| !s.is_empty())
                                })
                            }))
            }
            WireFormat::OpenAiResponses => {
                val.get("type").and_then(Value::as_str) == Some("response.output_text.delta")
                    && val
                        .get("delta")
                        .and_then(Value::as_str)
                        .is_some_and(|s| !s.is_empty())
            }
            WireFormat::OpenAiChat => val
                .get("choices")
                .and_then(Value::as_array)
                .is_some_and(|choices| {
                    choices.iter().any(|c| {
                        c.pointer("/delta/content")
                            .or_else(|| c.pointer("/message/content"))
                            .and_then(Value::as_str)
                            .is_some_and(|s| !s.is_empty())
                    })
                }),
            WireFormat::Google => val
                .get("candidates")
                .or_else(|| val.pointer("/response/candidates"))
                .and_then(Value::as_array)
                .is_some_and(|cands| {
                    cands.iter().any(|c| {
                        c.pointer("/content/parts")
                            .and_then(Value::as_array)
                            .is_some_and(|parts| {
                                parts.iter().any(|p| {
                                    p.get("thought").and_then(Value::as_bool) != Some(true)
                                        && p.get("text")
                                            .and_then(Value::as_str)
                                            .is_some_and(|s| !s.is_empty())
                                })
                            })
                    })
                }),
            WireFormat::Unknown => val
                .get("text")
                .or_else(|| val.pointer("/delta/text"))
                .and_then(Value::as_str)
                .is_some_and(|s| !s.is_empty()),
        };
        if has_visible {
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn streams_over_five_megabytes_and_extracts_mid_turn_tool_result_and_sibling_reminders() {
        let huge_system = "S".repeat(3 * 1024 * 1024);
        let huge_tool_stdout = format!("{}ok\n", "T".repeat(2 * 1024 * 1024));
        let mid_reminder_in_tool_result = format!(
            "{huge_tool_stdout}\n<system-reminder>\nThe user sent a new message while you were working:\nfirst queued mid-turn\n\nAddress this before completing your current task.\n</system-reminder>"
        );
        let body = serde_json::to_vec(&json!({
            "model": "claude-opus-4-6",
            "max_tokens": 8192,
            "system": [{ "type": "text", "text": huge_system }],
            "tools": [{ "name": "Bash", "description": "ok" }],
            "messages": [
                { "role": "user", "content": "initial task" },
                {
                    "role": "assistant",
                    "content": [{ "type": "tool_use", "id": "tu_1", "name": "Bash", "input": { "command": "echo ok" } }]
                },
                {
                    "role": "user",
                    "content": [
                        {
                            "type": "tool_result",
                            "tool_use_id": "tu_1",
                            "content": mid_reminder_in_tool_result
                        },
                        {
                            "type": "text",
                            "text": "<system-reminder>\nThe user sent a new message while you were working:\nsecond queued mid-turn\n\nAddress this before completing your current task.\n</system-reminder>"
                        },
                        {
                            "type": "text",
                            "text": "<system-reminder>\ncwd=/repo/example\n</system-reminder>"
                        },
                        {
                            "type": "text",
                            "text": "<system-reminder>\nThe user sent a new message while you were working:\nok\n</system-reminder>"
                        }
                    ]
                }
            ]
        }))
        .unwrap();
        assert!(body.len() > 5 * 1024 * 1024, "test payload must exceed 5 MiB");

        let mut scanner = RequestPromptScanner::new();
        for chunk in body.chunks(64 * 1024) {
            scanner.push_bytes(chunk);
        }
        assert!(scanner.is_complete());
        let summary = scanner.summary();
        assert_eq!(summary.model.as_deref(), Some("claude-opus-4-6"));
        assert!(summary.has_tools);
        assert_eq!(summary.message_count, 3);
        let texts: Vec<(&str, bool, usize)> = summary
            .prompts
            .iter()
            .map(|p| (p.text.as_str(), p.from_mid_turn_reminder, p.message_index))
            .collect();
        assert_eq!(
            texts,
            vec![
                ("initial task", false, 0),
                ("first queued mid-turn", true, 2),
                ("second queued mid-turn", true, 2),
                ("ok", true, 2),
            ]
        );
        assert_eq!(
            classify_scanned_request("/v1/messages", &[], &summary),
            RequestKind::Chat
        );
    }

    #[test]
    fn raw_tool_result_output_and_non_user_reminders_never_become_prompts() {
        let body = serde_json::to_vec(&json!({
            "model": "claude-opus-4-6",
            "messages": [
                { "role": "user", "content": "check status" },
                { "role": "assistant", "content": [{ "type": "tool_use", "id": "t1", "name": "Bash", "input": {} }] },
                {
                    "role": "user",
                    "content": [
                        { "type": "tool_result", "tool_use_id": "t1", "content": "ok\nyes\n1" },
                        { "type": "text", "text": "<system-reminder>\nYou changed a file: ok\n</system-reminder>" }
                    ]
                }
            ]
        }))
        .unwrap();
        let summary = RequestPromptScanner::scan_all(&body);
        assert!(summary.complete);
        assert_eq!(summary.prompts.len(), 1);
        assert_eq!(summary.prompts[0].text, "check status");
    }

    #[test]
    fn classifies_title_compaction_helper_and_count_tokens_as_non_chat() {
        let helper_body = serde_json::to_vec(&json!({
            "model": "claude-opus-4-6",
            "metadata": { "querySource": "subagent_explore" },
            "messages": [{ "role": "user", "content": "ok" }]
        }))
        .unwrap();
        let s = RequestPromptScanner::scan_all(&helper_body);
        assert_eq!(
            classify_scanned_request("/v1/messages", &[], &s),
            RequestKind::Helper
        );

        let title_body = serde_json::to_vec(&json!({
            "model": "claude-opus-4-6",
            "system": "Generate a concise title for this conversation.",
            "messages": [{ "role": "user", "content": "ok" }]
        }))
        .unwrap();
        let s2 = RequestPromptScanner::scan_all(&title_body);
        assert_eq!(
            classify_scanned_request("/v1/messages", &[], &s2),
            RequestKind::Helper
        );

        let compact_body = serde_json::to_vec(&json!({
            "model": "claude-opus-4-6",
            "system": "Summarize this conversation for compaction.",
            "messages": [{ "role": "user", "content": "ok" }]
        }))
        .unwrap();
        let s3 = RequestPromptScanner::scan_all(&compact_body);
        assert_eq!(
            classify_scanned_request("/v1/messages", &[], &s3),
            RequestKind::Compaction
        );

        let normal = RequestPromptScanner::scan_all(
            &serde_json::to_vec(&json!({
                "model": "claude-opus-4-6",
                "messages": [{ "role": "user", "content": "ok" }]
            }))
            .unwrap(),
        );
        assert_eq!(
            classify_scanned_request("/v1/messages/count_tokens", &[], &normal),
            RequestKind::Check
        );
    }
}
