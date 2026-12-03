//! Claude headed content mapping: ACP prompt blocks to one pasted TUI prompt, and a classifier
//! for the native `UserPromptSubmit` evidence of that paste.
//!
//! Headed Claude has no structured input channel; Nexus pastes text into its TUI. Observed in
//! Claude Code 2.1.29x-2.1.328 (behavior of those versions, not a documented contract): an absolute
//! image file path in pasted text is attached as an image, removed from the text, and reported as
//! one leading `[Image #N]` marker per attachment in the hook prompt, followed by the remaining
//! text in a `<pasted_content>` envelope. Images therefore have to exist as files. This module
//! never writes them: [`ClaudeContentPlan::render`] only names the paths, and writing each image's
//! bytes there (and keeping them until Claude has read them) is the caller's materialization step.
//!
//! Evidence rules:
//! - A text echo never acknowledges an image. Only Claude's own leading markers count, and only
//!   together with the remaining text matching the observed path-removed normalization.
//! - That normalization erases authored blank lines and trailing whitespace, so a marker match is
//!   never an exact or full-original-content receipt of the text.
//! - Marker count and order are ordinal correlation, not image identity: the hook prompt does not
//!   say which file or bytes Claude read.
//! - Only one marker layout was witnessed: [`ClaudeMarkerShape::PastedEnvelopeMultilineText`].
//!   Other counted layouts carry their own [`ClaudeMarkerShape`] so a caller that allows only
//!   witnessed behavior can check [`ClaudeMarkerShape::is_witnessed`]. The older no-envelope shape
//!   with text is [`ClaudeAdmissionEvidence::Unrecognized`].
//!
//! Pure and deterministic: no I/O, native session, process or capability advertisement.
use std::fmt;
use std::path::{Path, PathBuf};

use nexus_contracts::acp::{AcpContentKind, AcpPromptContent};
use serde_json::Value;
use sha2::{Digest, Sha256};

/// Image types whose path attachment was witnessed in headed Claude (`.png`, `.jpg`). Other image
/// types are refused until a native witness exists, not converted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaudeImageMime {
    Png,
    Jpeg,
}

impl ClaudeImageMime {
    fn from_acp(mime: &str) -> Option<Self> {
        if mime.eq_ignore_ascii_case("image/png") {
            Some(Self::Png)
        } else if mime.eq_ignore_ascii_case("image/jpeg") {
            Some(Self::Jpeg)
        } else {
            None
        }
    }

    pub fn mime_type(self) -> &'static str {
        match self {
            Self::Png => "image/png",
            Self::Jpeg => "image/jpeg",
        }
    }

    /// File extension of the materialized file; Claude selects attachments by path.
    pub fn extension(self) -> &'static str {
        match self {
            Self::Png => "png",
            Self::Jpeg => "jpg",
        }
    }

    fn signature_matches(self, bytes: &[u8]) -> bool {
        match self {
            Self::Png => bytes.starts_with(b"\x89PNG\r\n\x1a\n"),
            Self::Jpeg => bytes.starts_with(&[0xff, 0xd8, 0xff]),
        }
    }
}

/// Nexus admission policy, not limits reported by Claude. A prompt must also fit the transport
/// ceiling, which is enforced before content reaches this mapping.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClaudeContentLimits {
    pub max_images: usize,
    /// Decoded bytes per image.
    pub max_image_bytes: usize,
    /// Pasted text bytes, including the one-LF separator between text blocks; excludes paths.
    pub max_text_bytes: usize,
    /// Decoded bytes of all images together; the per-image cap is not a total cap.
    pub max_total_image_bytes: usize,
    /// The complete rendered paste: text, separators and every materialized path line.
    pub max_paste_bytes: usize,
    /// Bytes of the materialization root as given to [`ClaudeContentPlan::render`].
    pub max_root_bytes: usize,
}

impl ClaudeContentLimits {
    pub const DEFAULT: Self = Self {
        max_images: 20,
        max_image_bytes: 5 * 1024 * 1024,
        max_text_bytes: 1024 * 1024,
        max_total_image_bytes: 12 * 1024 * 1024,
        max_paste_bytes: 1024 * 1024 + 64 * 1024,
        max_root_bytes: 256,
    };
}

impl Default for ClaudeContentLimits {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// Whole-prompt refusal before any native effect. Sanitized: never carries prompt text, MIME
/// strings, URIs or payload bytes. `block` is the index in the ACP prompt array.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaudeContentError {
    /// No image and no non-whitespace text.
    Empty,
    EmptyText {
        block: usize,
    },
    /// Audio, resource links and embedded resources have no headed Claude input mechanism.
    UnsupportedKind {
        block: usize,
        kind: AcpContentKind,
    },
    UnsupportedImageMime {
        block: usize,
    },
    /// Not canonical standard base64, empty, or bytes without the declared type's signature.
    /// A signature check is not image decoding validation: accepted bytes may still not decode.
    InvalidImageData {
        block: usize,
    },
    /// Audience/priority hints have no native equivalent; dropping them could change meaning.
    UnsupportedAnnotations {
        block: usize,
    },
    /// Control characters other than LF/TAB could leave bracketed paste or act as keys.
    UnsupportedControlCharacter {
        block: usize,
    },
    /// Zero-native preflight refusal heuristic for text that looks like an image path, which
    /// Claude might attach. Not a native path parser: it misses some spellings and refuses some
    /// ordinary URLs and code tokens.
    TextResemblesImagePath {
        block: usize,
    },
    /// The witnessed native layout carries all text ahead of all images.
    TextAfterImage {
        block: usize,
    },
    TooManyImages {
        limit: usize,
    },
    ImageTooLarge {
        block: usize,
        limit: usize,
    },
    TextTooLarge {
        limit: usize,
    },
    TotalImageBytesTooLarge {
        limit: usize,
    },
    /// The rendered paste, including path lines, exceeds the limit.
    PasteTooLarge {
        limit: usize,
    },
    MaterializationRootTooLong {
        limit: usize,
    },
    /// The root must be absolute, normalized and spelled from `[A-Za-z0-9._/-]`.
    UnsafeMaterializationRoot,
}

impl fmt::Display for ClaudeContentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => f.write_str("Claude headed prompt has no content"),
            Self::EmptyText { block } => write!(f, "Claude headed text block {block} is empty"),
            Self::UnsupportedKind { block, kind } => {
                write!(f, "Claude headed input cannot carry {kind:?} block {block}")
            }
            Self::UnsupportedImageMime { block } => {
                write!(
                    f,
                    "Claude headed image block {block} has an unsupported type"
                )
            }
            Self::InvalidImageData { block } => {
                write!(f, "Claude headed image block {block} has invalid data")
            }
            Self::UnsupportedAnnotations { block } => {
                write!(
                    f,
                    "Claude headed block {block} carries unsupported annotations"
                )
            }
            Self::UnsupportedControlCharacter { block } => {
                write!(
                    f,
                    "Claude headed text block {block} has a control character"
                )
            }
            Self::TextResemblesImagePath { block } => {
                write!(
                    f,
                    "Claude headed text block {block} resembles an image path"
                )
            }
            Self::TextAfterImage { block } => {
                write!(f, "Claude headed text block {block} follows an image")
            }
            Self::TooManyImages { limit } => {
                write!(f, "Claude headed prompt exceeds {limit} images")
            }
            Self::ImageTooLarge { block, limit } => {
                write!(f, "Claude headed image block {block} exceeds {limit} bytes")
            }
            Self::TextTooLarge { limit } => {
                write!(f, "Claude headed prompt text exceeds {limit} bytes")
            }
            Self::TotalImageBytesTooLarge { limit } => {
                write!(
                    f,
                    "Claude headed prompt images exceed {limit} bytes in total"
                )
            }
            Self::PasteTooLarge { limit } => {
                write!(f, "Claude headed rendered paste exceeds {limit} bytes")
            }
            Self::MaterializationRootTooLong { limit } => {
                write!(
                    f,
                    "Claude headed image materialization root exceeds {limit} bytes"
                )
            }
            Self::UnsafeMaterializationRoot => {
                f.write_str("Claude headed image materialization root is not a plain absolute path")
            }
        }
    }
}

impl std::error::Error for ClaudeContentError {}

/// One decoded ACP image, owning the bytes the caller must materialize.
#[derive(Clone)]
pub struct ClaudeImageInput {
    block: usize,
    ordinal: usize,
    mime: ClaudeImageMime,
    sha256: [u8; 32],
    bytes: Vec<u8>,
}

impl fmt::Debug for ClaudeImageInput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClaudeImageInput")
            .field("block", &self.block)
            .field("ordinal", &self.ordinal)
            .field("mime", &self.mime)
            .field("len", &self.bytes.len())
            .field("sha256", &hex(&self.sha256))
            .finish()
    }
}

impl ClaudeImageInput {
    fn decode(
        block: usize,
        ordinal: usize,
        value: &Value,
        max_bytes: usize,
    ) -> Result<Self, ClaudeContentError> {
        let mime = value["mimeType"]
            .as_str()
            .and_then(ClaudeImageMime::from_acp)
            .ok_or(ClaudeContentError::UnsupportedImageMime { block })?;
        let data = value["data"]
            .as_str()
            .ok_or(ClaudeContentError::InvalidImageData { block })?;
        let too_large = ClaudeContentError::ImageTooLarge {
            block,
            limit: max_bytes,
        };
        // Decoded length is at least this; refuse without decoding an oversize payload.
        if (data.len() / 4 * 3).saturating_sub(2) > max_bytes {
            return Err(too_large);
        }
        let bytes = decode_base64(data).ok_or(ClaudeContentError::InvalidImageData { block })?;
        if bytes.len() > max_bytes {
            return Err(too_large);
        }
        if !mime.signature_matches(&bytes) {
            return Err(ClaudeContentError::InvalidImageData { block });
        }
        Ok(Self {
            block,
            ordinal,
            mime,
            sha256: Sha256::digest(&bytes).into(),
            bytes,
        })
    }

    pub fn block(&self) -> usize {
        self.block
    }

    /// Zero-based position among the prompt's images.
    pub fn ordinal(&self) -> usize {
        self.ordinal
    }

    pub fn mime(&self) -> ClaudeImageMime {
        self.mime
    }

    pub fn sha256(&self) -> &[u8; 32] {
        &self.sha256
    }

    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Deterministic name: ordinal keeps identical bytes as distinct attachments, the hash names
    /// the content the caller must write.
    pub fn file_name(&self) -> String {
        format!(
            "nexus-acp-{}-{}.{}",
            self.ordinal,
            hex(&self.sha256),
            self.mime.extension()
        )
    }
}

/// Validated ACP prompt in Claude's representable layout: text blocks, then images, each in ACP
/// order. Block `_meta` and image `uri` stay in the source message; the TUI cannot carry them.
#[derive(Clone)]
pub struct ClaudeContentPlan {
    texts: Vec<(usize, String)>,
    images: Vec<ClaudeImageInput>,
    /// Captured at planning so rendering enforces the same policy.
    limits: ClaudeContentLimits,
}

impl fmt::Debug for ClaudeContentPlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClaudeContentPlan")
            .field("texts", &self.texts.len())
            .field("images", &self.images)
            .finish()
    }
}

impl ClaudeContentPlan {
    /// Refuse the whole prompt on the first unsupported block, in block order.
    pub fn from_prompt(
        content: &AcpPromptContent,
        limits: &ClaudeContentLimits,
    ) -> Result<Self, ClaudeContentError> {
        let mut texts: Vec<(usize, String)> = Vec::new();
        let mut images: Vec<ClaudeImageInput> = Vec::new();
        let mut text_bytes = 0usize;
        let mut image_bytes = 0usize;
        for (block, content_block) in content.blocks().enumerate() {
            let kind = content_block.kind();
            let value = content_block.value();
            if !matches!(kind, AcpContentKind::Text | AcpContentKind::Image) {
                return Err(ClaudeContentError::UnsupportedKind { block, kind });
            }
            if value.get("annotations").is_some_and(|a| !a.is_null()) {
                return Err(ClaudeContentError::UnsupportedAnnotations { block });
            }
            if kind == AcpContentKind::Image {
                if images.len() >= limits.max_images {
                    return Err(ClaudeContentError::TooManyImages {
                        limit: limits.max_images,
                    });
                }
                let image =
                    ClaudeImageInput::decode(block, images.len(), value, limits.max_image_bytes)?;
                image_bytes = image_bytes.saturating_add(image.bytes.len());
                if image_bytes > limits.max_total_image_bytes {
                    return Err(ClaudeContentError::TotalImageBytesTooLarge {
                        limit: limits.max_total_image_bytes,
                    });
                }
                images.push(image);
                continue;
            }
            if !images.is_empty() {
                return Err(ClaudeContentError::TextAfterImage { block });
            }
            let text = value["text"].as_str().unwrap_or_default();
            validate_text(block, text)?;
            text_bytes = text_bytes
                .saturating_add(text.len())
                .saturating_add(usize::from(!texts.is_empty()));
            if text_bytes > limits.max_text_bytes {
                return Err(ClaudeContentError::TextTooLarge {
                    limit: limits.max_text_bytes,
                });
            }
            texts.push((block, text.to_owned()));
        }
        if images.is_empty() && texts.iter().all(|(_, text)| text.trim().is_empty()) {
            return Err(ClaudeContentError::Empty);
        }
        Ok(Self {
            texts,
            images,
            limits: *limits,
        })
    }

    pub fn texts(&self) -> impl ExactSizeIterator<Item = (usize, &str)> + '_ {
        self.texts
            .iter()
            .map(|(block, text)| (*block, text.as_str()))
    }

    pub fn images(&self) -> &[ClaudeImageInput] {
        &self.images
    }

    /// Name each image's file under `root` and build the exact paste: text blocks joined by one
    /// LF, then one path line per image. Pure; the caller must write `images()[i].bytes()` to
    /// `submission.images()[i].path()` before submitting. A text-only plan ignores `root`. The
    /// root check is lexical and POSIX-style only, not a filesystem or no-follow check. The root
    /// length and the complete paste are bounded by the limits captured at planning.
    pub fn render(&self, root: &Path) -> Result<ClaudeNativeSubmission, ClaudeContentError> {
        let images: Vec<ClaudeMaterializedImage> = if self.images.is_empty() {
            Vec::new()
        } else {
            if root.as_os_str().len() > self.limits.max_root_bytes {
                return Err(ClaudeContentError::MaterializationRootTooLong {
                    limit: self.limits.max_root_bytes,
                });
            }
            let root = plain_absolute_root(root)?;
            self.images
                .iter()
                .map(|image| ClaudeMaterializedImage {
                    block: image.block,
                    ordinal: image.ordinal,
                    mime: image.mime,
                    sha256: image.sha256,
                    path: PathBuf::from(format!("{root}/{}", image.file_name())),
                })
                .collect()
        };
        let mut lines: Vec<&str> = self.texts.iter().map(|(_, text)| text.as_str()).collect();
        let pasted_text = lines.join("\n");
        for image in &images {
            lines.push(image.path.to_str().expect("validated UTF-8 root"));
        }
        let text = lines.join("\n");
        if text.len() > self.limits.max_paste_bytes {
            return Err(ClaudeContentError::PasteTooLarge {
                limit: self.limits.max_paste_bytes,
            });
        }
        Ok(ClaudeNativeSubmission {
            text,
            extracted_text: path_removed_normalization(&pasted_text),
            images,
        })
    }
}

/// Native identity of one image after naming; no bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaudeMaterializedImage {
    block: usize,
    ordinal: usize,
    mime: ClaudeImageMime,
    sha256: [u8; 32],
    path: PathBuf,
}

impl ClaudeMaterializedImage {
    pub fn block(&self) -> usize {
        self.block
    }

    pub fn ordinal(&self) -> usize {
        self.ordinal
    }

    pub fn mime(&self) -> ClaudeImageMime {
        self.mime
    }

    pub fn sha256(&self) -> &[u8; 32] {
        &self.sha256
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// The exact text to hand to the existing headed submit path, and the images it references.
#[derive(Clone)]
pub struct ClaudeNativeSubmission {
    text: String,
    images: Vec<ClaudeMaterializedImage>,
    /// Normalized (not exact) remaining text after Claude's observed extraction of every path
    /// line: authored blank lines and trailing whitespace are gone.
    extracted_text: String,
}

impl fmt::Debug for ClaudeNativeSubmission {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClaudeNativeSubmission")
            .field("text_len", &self.text.len())
            .field("images", &self.images)
            .finish()
    }
}

impl ClaudeNativeSubmission {
    /// Paste text. Existing raw PTY/tmux input appends one LF on submit.
    pub fn text(&self) -> &str {
        &self.text
    }

    pub fn images(&self) -> &[ClaudeMaterializedImage] {
        &self.images
    }

    /// Classify one `UserPromptSubmit` prompt string against this submission. Correlating the
    /// hook record with this submission (runtime, native session, offset) is the caller's job.
    pub fn classify_hook_prompt(&self, observed: &str) -> ClaudeAdmissionEvidence {
        use ClaudeAdmissionEvidence as Evidence;
        use ClaudeEvidenceMismatch as Mismatch;
        // The unchanged paste first: user text may itself begin with marker-like text.
        if echoes(&self.text, observed) {
            return if self.images.is_empty() {
                Evidence::TextExact
            } else {
                Evidence::ImagesNotExtracted
            };
        }
        let (paste_ids, rest) = leading_markers(observed);
        if paste_ids.is_empty() {
            return Evidence::Unrecognized(Mismatch::TextMismatch);
        }
        if self.images.is_empty() {
            return Evidence::Unrecognized(Mismatch::UnexpectedImageMarkers);
        }
        if paste_ids.len() != self.images.len() {
            return Evidence::Unrecognized(Mismatch::ImageCountMismatch {
                expected: self.images.len(),
                observed: paste_ids.len(),
            });
        }
        if !paste_ids.windows(2).all(|pair| pair[0] < pair[1]) {
            return Evidence::Unrecognized(Mismatch::UnsupportedShape);
        }
        let shape = match rest.strip_prefix("\n\n").and_then(unwrap_envelope) {
            Some(body) if bare_matches(&self.extracted_text, body) => {
                if self.extracted_text.is_empty() {
                    ClaudeMarkerShape::PastedEnvelopeEmpty
                } else if self.extracted_text.contains('\n') {
                    ClaudeMarkerShape::PastedEnvelopeMultilineText
                } else {
                    ClaudeMarkerShape::PastedEnvelopeSingleLineText
                }
            }
            Some(_) => return Evidence::Unrecognized(Mismatch::TextMismatch),
            None if self.extracted_text.is_empty()
                && rest.bytes().all(|b| b == b' ' || b == b'\n') =>
            {
                ClaudeMarkerShape::MarkersOnly
            }
            None => return Evidence::Unrecognized(Mismatch::UnsupportedShape),
        };
        Evidence::ImageCountMatched { paste_ids, shape }
    }
}

/// Layout of the native markers that matched, named by whether it was ever witnessed. The
/// shape is chosen from the normalized remaining text, which can be shorter than what was typed.
/// Naming an unwitnessed layout here is not a claim that Claude emits it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaudeMarkerShape {
    /// Markers, blank line, envelope around multi-line normalized remaining text. The only
    /// WITNESSED layout (Claude Code 2.1.29x-2.1.328).
    PastedEnvelopeMultilineText,
    /// Markers, blank line, envelope around single-line normalized remaining text. NOT witnessed.
    PastedEnvelopeSingleLineText,
    /// Image-only plan: markers, blank line, envelope with an empty body. NOT witnessed.
    PastedEnvelopeEmpty,
    /// Image-only plan: markers and optional trailing spaces/LFs only. NOT witnessed, and
    /// indistinguishable from the older no-envelope shape with no text.
    MarkersOnly,
}

impl ClaudeMarkerShape {
    /// True only for [`Self::PastedEnvelopeMultilineText`], the one layout ever observed.
    pub fn is_witnessed(self) -> bool {
        matches!(self, Self::PastedEnvelopeMultilineText)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaudeEvidenceMismatch {
    /// Not this submission's text in any recognized form; includes a text echo without markers.
    TextMismatch,
    ImageCountMismatch {
        expected: usize,
        observed: usize,
    },
    /// Markers for a plan that carries no image.
    UnexpectedImageMarkers,
    /// Markers in an unwitnessed layout, e.g. the older no-envelope shape, or non-increasing ids.
    UnsupportedShape,
}

/// What one hook prompt proves about one submission. Never image identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaudeAdmissionEvidence {
    /// No image planned; the prompt is the exact text (optionally plus one LF), bare or in
    /// Claude's paste envelope.
    TextExact,
    /// Normalized remaining text matched and marker count matched: exactly one strictly
    /// increasing native marker per planned image, and the path-removed, right-trimmed,
    /// empty-line-dropped text equal (optionally plus one LF). Not exact text, not image identity,
    /// and not a receipt of the full original content. Check `shape.is_witnessed()`.
    ImageCountMatched {
        paste_ids: Vec<u64>,
        shape: ClaudeMarkerShape,
    },
    /// The unchanged paste came back with paths and without markers: Claude received the paths
    /// as text, so the image portion was not admitted.
    ImagesNotExtracted,
    Unrecognized(ClaudeEvidenceMismatch),
}

const IMAGE_PATH_EXTENSIONS: [&str; 5] = [".png", ".jpg", ".jpeg", ".gif", ".webp"];

fn validate_text(block: usize, text: &str) -> Result<(), ClaudeContentError> {
    if text.is_empty() {
        return Err(ClaudeContentError::EmptyText { block });
    }
    if text
        .chars()
        .any(|c| c.is_control() && c != '\n' && c != '\t')
    {
        return Err(ClaudeContentError::UnsupportedControlCharacter { block });
    }
    // Zero-native preflight refusal heuristic, not a native path parser: Claude's extraction rule
    // is unknown. It misses e.g. quoted paths with spaces and suffixed forms, keeps bare file
    // names as text on purpose, and refuses ordinary URLs and code tokens ending in an image
    // extension. A spelling it misses that Claude does extract is expected to surface as an
    // Unrecognized image-count, text or unexpected-marker mismatch, not as a guaranteed one kind.
    let resembles_path = text.split_whitespace().any(|token| {
        let token = token.trim_matches(|c: char| "\"'`()[]{}<>,;:.!?".contains(c));
        let lower = token.to_ascii_lowercase();
        (token.contains('/') || token.contains('\\'))
            && IMAGE_PATH_EXTENSIONS.iter().any(|ext| lower.ends_with(ext))
    });
    if resembles_path {
        return Err(ClaudeContentError::TextResemblesImagePath { block });
    }
    Ok(())
}

fn plain_absolute_root(root: &Path) -> Result<&str, ClaudeContentError> {
    let text = root
        .to_str()
        .ok_or(ClaudeContentError::UnsafeMaterializationRoot)?;
    let mut segments = text.split('/');
    let plain = segments.next() == Some("")
        && segments.all(|segment| {
            !segment.is_empty()
                && segment != "."
                && segment != ".."
                && segment
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        });
    if plain {
        Ok(text)
    } else {
        Err(ClaudeContentError::UnsafeMaterializationRoot)
    }
}

/// Observed extraction: path removed, every line right-trimmed, empty lines dropped.
fn path_removed_normalization(text: &str) -> String {
    text.split('\n')
        .map(str::trim_end)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join("\n")
}

// Envelope handling is owned here, in exactly one layer: `unwrap_envelope` runs at most once per
// observed prompt and every body is compared with `bare_matches`, which never unwraps. The shared
// receipt matcher is deliberately not used: it may unwrap an envelope itself, and composing it
// with this unwrap would accept nested wrapper markup as the submitted text.

/// Exact text, or exactly one appended LF (raw PTY and tmux append one). Never unwraps.
fn bare_matches(expected: &str, observed: &str) -> bool {
    observed == expected || observed.strip_suffix('\n') == Some(expected)
}

/// The unchanged paste: bare, or inside one envelope optionally preceded by exactly the blank
/// line Claude emits after its (here zero) leading markers.
fn echoes(expected: &str, observed: &str) -> bool {
    bare_matches(expected, observed)
        || unwrap_envelope(observed.strip_prefix("\n\n").unwrap_or(observed))
            .is_some_and(|body| bare_matches(expected, body))
}

/// Unwrap exactly one `<pasted_content id="ID">\n{body}\n</pasted_content id="ID">` with one
/// optional trailing LF and an ASCII alphanumeric ID. The body is returned verbatim, never
/// unwrapped again.
fn unwrap_envelope(observed: &str) -> Option<&str> {
    let observed = observed.strip_suffix('\n').unwrap_or(observed);
    let rest = observed.strip_prefix("<pasted_content id=\"")?;
    let (id, rest) = rest.split_once("\">\n")?;
    if id.is_empty() || !id.bytes().all(|b| b.is_ascii_alphanumeric()) {
        return None;
    }
    rest.strip_suffix(format!("\n</pasted_content id=\"{id}\">").as_str())
}

/// Leading `[Image #N]` markers separated by single spaces, and the text after the last one.
fn leading_markers(observed: &str) -> (Vec<u64>, &str) {
    let mut ids = Vec::new();
    let mut rest = observed;
    loop {
        let candidate = if ids.is_empty() {
            rest
        } else if let Some(next) = rest.strip_prefix(' ') {
            next
        } else {
            break;
        };
        let Some((id, after)) = marker(candidate) else {
            break;
        };
        ids.push(id);
        rest = after;
    }
    (ids, rest)
}

fn marker(text: &str) -> Option<(u64, &str)> {
    let text = text.strip_prefix("[Image #")?;
    let end = text.find(']')?;
    let digits = &text[..end];
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some((digits.parse().ok()?, &text[end + 1..]))
}

/// Canonical RFC 4648 standard alphabet with padding; nonzero pad bits are refused so one byte
/// string has one accepted encoding.
fn decode_base64(data: &str) -> Option<Vec<u8>> {
    fn sextet(byte: u8) -> Option<u32> {
        Some(match byte {
            b'A'..=b'Z' => byte - b'A',
            b'a'..=b'z' => byte - b'a' + 26,
            b'0'..=b'9' => byte - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        } as u32)
    }
    let input = data.as_bytes();
    if input.is_empty() || !input.len().is_multiple_of(4) {
        return None;
    }
    let quads = input.len() / 4;
    let mut out = Vec::with_capacity(quads * 3);
    for (index, quad) in input.chunks_exact(4).enumerate() {
        let pad = if index + 1 == quads {
            quad.iter().rev().take_while(|&&b| b == b'=').count()
        } else {
            0
        };
        if pad > 2 {
            return None;
        }
        let mut acc = 0u32;
        for (position, &byte) in quad.iter().enumerate() {
            let value = if position >= 4 - pad {
                0
            } else {
                sextet(byte)?
            };
            acc = (acc << 6) | value;
        }
        let dropped_mask = [0, 0xff, 0xffff][pad];
        if acc & dropped_mask != 0 {
            return None;
        }
        out.extend_from_slice(&acc.to_be_bytes()[1..4 - pad]);
    }
    Some(out)
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
