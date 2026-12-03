//! Pure Claude headed content mapping and hook-prompt evidence classification.
//! Synthetic fixtures only; no native session, file write, or provider process.
use std::path::Path;

use nexus_contracts::acp::{AcpContentKind, AcpMessage, AcpPromptContent};
use nexus_harness_claude::native::content::{
    ClaudeAdmissionEvidence, ClaudeContentError, ClaudeContentLimits, ClaudeContentPlan,
    ClaudeEvidenceMismatch, ClaudeImageMime, ClaudeMarkerShape,
};
use sha2::{Digest, Sha256};

const ROOT: &str = "/nexus-fixture/acp-images";

fn prompt(blocks: &[String]) -> AcpPromptContent {
    let wire = format!(
        r#"{{"jsonrpc":"2.0","id":7,"method":"session/prompt","params":{{"sessionId":"primary","prompt":[{}]}}}}"#,
        blocks.join(",")
    );
    AcpPromptContent::try_from(AcpMessage::parse(1, &wire).unwrap()).unwrap()
}
fn text(text: &str) -> String {
    format!(
        r#"{{"type":"text","text":{}}}"#,
        serde_json::to_string(text).unwrap()
    )
}
fn image(mime: &str, bytes: &[u8]) -> String {
    format!(
        r#"{{"type":"image","mimeType":"{mime}","data":"{}"}}"#,
        b64(bytes)
    )
}
fn plan(blocks: &[String]) -> Result<ClaudeContentPlan, ClaudeContentError> {
    ClaudeContentPlan::from_prompt(&prompt(blocks), &ClaudeContentLimits::DEFAULT)
}
fn envelope(id: &str, body: &str) -> String {
    format!("<pasted_content id=\"{id}\">\n{body}\n</pasted_content id=\"{id}\">\n")
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
fn sha256(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

fn b64(bytes: &[u8]) -> String {
    const A: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for c in bytes.chunks(3) {
        let n = (c[0] as u32) << 16
            | (*c.get(1).unwrap_or(&0) as u32) << 8
            | *c.get(2).unwrap_or(&0) as u32;
        for i in 0..4 {
            if i <= c.len() {
                out.push(A[(n >> (18 - 6 * i)) as usize & 63] as char);
            } else {
                out.push('=');
            }
        }
    }
    out
}
fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = 0xffff_ffffu32;
    for &b in bytes {
        crc ^= b as u32;
        for _ in 0..8 {
            crc = if crc & 1 != 0 {
                (crc >> 1) ^ 0xedb8_8320
            } else {
                crc >> 1
            };
        }
    }
    !crc
}
fn adler32(bytes: &[u8]) -> u32 {
    let (mut a, mut b) = (1u32, 0u32);
    for &x in bytes {
        a = (a + x as u32) % 65521;
        b = (b + a) % 65521;
    }
    (b << 16) | a
}
fn chunk(out: &mut Vec<u8>, kind: &[u8; 4], data: &[u8]) {
    out.extend((data.len() as u32).to_be_bytes());
    let mut typed = kind.to_vec();
    typed.extend(data);
    out.extend(&typed);
    out.extend(crc32(&typed).to_be_bytes());
}
/// A complete, valid 1x1 RGBA PNG (stored deflate block); distinct pixels give distinct bytes.
fn png(pixel: [u8; 4]) -> Vec<u8> {
    let mut out = b"\x89PNG\r\n\x1a\n".to_vec();
    let mut ihdr = Vec::new();
    ihdr.extend(1u32.to_be_bytes());
    ihdr.extend(1u32.to_be_bytes());
    ihdr.extend([8, 6, 0, 0, 0]);
    chunk(&mut out, b"IHDR", &ihdr);
    let raw = [0, pixel[0], pixel[1], pixel[2], pixel[3]];
    let mut zlib = vec![0x78, 0x01, 0x01];
    zlib.extend((raw.len() as u16).to_le_bytes());
    zlib.extend((!(raw.len() as u16)).to_le_bytes());
    zlib.extend(raw);
    zlib.extend(adler32(&raw).to_be_bytes());
    chunk(&mut out, b"IDAT", &zlib);
    chunk(&mut out, b"IEND", &[]);
    out
}
/// NOT a decodable JPEG: only the 4-byte JPEG signature. The mapper checks a declared type's
/// signature, not decodability, so no test here shows Claude could decode this image.
const JPEG_SIGNATURE_ONLY: [u8; 4] = [0xff, 0xd8, 0xff, 0xe0];

#[test]
fn png_fixture_is_a_real_png_and_base64_fixture_round_trips() {
    let bytes = png([1, 2, 3, 255]);
    assert!(bytes.starts_with(b"\x89PNG\r\n\x1a\n"));
    assert_eq!(&bytes[12..16], b"IHDR");
    assert_eq!(&bytes[bytes.len() - 8..bytes.len() - 4], b"IEND");
    assert_eq!(b64(&JPEG_SIGNATURE_ONLY), "/9j/4A==");
    let plan = plan(&[image("image/png", &bytes)]).unwrap();
    assert_eq!(plan.images()[0].bytes(), bytes.as_slice());
}

#[test]
fn text_only_submits_exact_text_and_classifies_only_exact_echoes() {
    let single = plan(&[text("hello claude")]).unwrap();
    assert!(single.images().is_empty());
    assert_eq!(single.texts().collect::<Vec<_>>(), [(0, "hello claude")]);
    // No image means no materialization root is consulted.
    let submission = single.render(Path::new("relative-is-unused")).unwrap();
    assert_eq!(submission.text(), "hello claude");
    assert!(submission.images().is_empty());
    for observed in ["hello claude", "hello claude\n"] {
        assert_eq!(
            submission.classify_hook_prompt(observed),
            ClaudeAdmissionEvidence::TextExact
        );
    }
    for observed in ["hello claude\n\n", "hello", "hello claude ", ""] {
        assert_eq!(
            submission.classify_hook_prompt(observed),
            ClaudeAdmissionEvidence::Unrecognized(ClaudeEvidenceMismatch::TextMismatch),
            "{observed:?}"
        );
    }
    assert_eq!(
        submission.classify_hook_prompt(
            "[Image #4]\n\n<pasted_content id=\"a1\">\nhello claude\n</pasted_content id=\"a1\">\n"
        ),
        ClaudeAdmissionEvidence::Unrecognized(ClaudeEvidenceMismatch::UnexpectedImageMarkers)
    );

    // Multi-block text joins with one LF; Claude wraps multi-line pastes in its envelope.
    let multi = plan(&[text("line one\n"), text("line two")])
        .unwrap()
        .render(Path::new(ROOT))
        .unwrap();
    assert_eq!(multi.text(), "line one\n\nline two");
    for observed in [
        envelope("b780", "line one\n\nline two"),
        envelope("b780", "line one\n\nline two\n"),
        "line one\n\nline two".to_string(),
    ] {
        assert_eq!(
            multi.classify_hook_prompt(&observed),
            ClaudeAdmissionEvidence::TextExact,
            "{observed:?}"
        );
    }
    for observed in [
        envelope("b780", "line one\nline two"),
        "<pasted_content id=\"b780\">\nline one\n\nline two\n</pasted_content id=\"other\">\n"
            .to_string(),
        "<pasted_content id=\"\">\nline one\n\nline two\n</pasted_content id=\"\">\n".to_string(),
        envelope("b7-80", "line one\n\nline two"),
    ] {
        assert_eq!(
            multi.classify_hook_prompt(&observed),
            ClaudeAdmissionEvidence::Unrecognized(ClaudeEvidenceMismatch::TextMismatch),
            "{observed:?}"
        );
    }
}

#[test]
fn text_then_image_maps_to_materialized_path_and_counts_native_marker() {
    let bytes = png([10, 20, 30, 255]);
    let plan = plan(&[text("describe this"), image("image/png", &bytes)]).unwrap();
    assert_eq!(plan.texts().collect::<Vec<_>>(), [(0, "describe this")]);
    let input = &plan.images()[0];
    assert_eq!((input.block(), input.ordinal()), (1, 0));
    assert_eq!(input.mime(), ClaudeImageMime::Png);
    assert_eq!(input.sha256(), &sha256(&bytes));
    assert_eq!(input.bytes(), bytes.as_slice());
    let name = format!("nexus-acp-0-{}.png", hex(&sha256(&bytes)));
    assert_eq!(input.file_name(), name);

    let submission = plan.render(Path::new(ROOT)).unwrap();
    let path = format!("{ROOT}/{name}");
    assert_eq!(submission.text(), format!("describe this\n{path}"));
    let materialized = &submission.images()[0];
    assert_eq!(materialized.path(), Path::new(&path));
    assert_eq!(materialized.sha256(), input.sha256());
    assert_eq!((materialized.block(), materialized.ordinal()), (1, 0));
    assert_eq!(materialized.mime(), ClaudeImageMime::Png);

    let observed = format!("[Image #67]\n\n{}", envelope("b780", "describe this"));
    assert_eq!(
        submission.classify_hook_prompt(&observed),
        ClaudeAdmissionEvidence::ImageCountMatched {
            paste_ids: vec![67],
            shape: ClaudeMarkerShape::PastedEnvelopeSingleLineText,
        }
    );
    assert!(!ClaudeMarkerShape::PastedEnvelopeSingleLineText.is_witnessed());
    // A text echo, with or without Claude's envelope, never acknowledges the image.
    for echo in [
        "describe this".to_string(),
        envelope("b780", "describe this"),
    ] {
        assert_eq!(
            submission.classify_hook_prompt(&echo),
            ClaudeAdmissionEvidence::Unrecognized(ClaudeEvidenceMismatch::TextMismatch),
            "{echo:?}"
        );
    }
    // Markers with different remaining text are not this submission.
    let other = format!("[Image #67]\n\n{}", envelope("b780", "describe that"));
    assert_eq!(
        submission.classify_hook_prompt(&other),
        ClaudeAdmissionEvidence::Unrecognized(ClaudeEvidenceMismatch::TextMismatch)
    );
}

#[test]
fn extracted_text_uses_observed_path_removed_normalization_only() {
    let submission = plan(&[
        text("describe this  \n\n  indented line\n"),
        image("image/jpeg", &JPEG_SIGNATURE_ONLY),
    ])
    .unwrap()
    .render(Path::new(ROOT))
    .unwrap();
    // Paths removed, lines right-trimmed, empty lines dropped; leading indentation kept.
    let normalized = format!(
        "[Image #5]\n\n{}",
        envelope("c1", "describe this\n  indented line")
    );
    assert_eq!(
        submission.classify_hook_prompt(&normalized),
        ClaudeAdmissionEvidence::ImageCountMatched {
            paste_ids: vec![5],
            shape: ClaudeMarkerShape::PastedEnvelopeMultilineText,
        }
    );
    let unnormalized = format!(
        "[Image #5]\n\n{}",
        envelope("c1", "describe this  \n\n  indented line\n")
    );
    assert_eq!(
        submission.classify_hook_prompt(&unnormalized),
        ClaudeAdmissionEvidence::Unrecognized(ClaudeEvidenceMismatch::TextMismatch)
    );
}

#[test]
fn image_only_maps_to_path_line_and_distinguishes_unwitnessed_marker_only_shape() {
    let bytes = png([0, 0, 0, 0]);
    let submission = plan(&[image("image/png", &bytes)])
        .unwrap()
        .render(Path::new(ROOT))
        .unwrap();
    let path = format!("{ROOT}/nexus-acp-0-{}.png", hex(&sha256(&bytes)));
    assert_eq!(submission.text(), path);
    for observed in ["[Image #3]", "[Image #3] ", "[Image #3]\n"] {
        assert_eq!(
            submission.classify_hook_prompt(observed),
            ClaudeAdmissionEvidence::ImageCountMatched {
                paste_ids: vec![3],
                shape: ClaudeMarkerShape::MarkersOnly,
            },
            "{observed:?}"
        );
    }
    assert_eq!(
        submission.classify_hook_prompt(&format!("[Image #3]\n\n{}", envelope("e", ""))),
        ClaudeAdmissionEvidence::ImageCountMatched {
            paste_ids: vec![3],
            shape: ClaudeMarkerShape::PastedEnvelopeEmpty,
        }
    );
    // Not extracted: the path text itself came back.
    for observed in [path.clone(), format!("{path}\n")] {
        assert_eq!(
            submission.classify_hook_prompt(&observed),
            ClaudeAdmissionEvidence::ImagesNotExtracted
        );
    }
    assert_eq!(
        submission.classify_hook_prompt("[Image #3] trailing text"),
        ClaudeAdmissionEvidence::Unrecognized(ClaudeEvidenceMismatch::UnsupportedShape)
    );
}

#[test]
fn ordered_multi_image_preserves_order_identity_and_requires_increasing_markers() {
    let (a, c) = (png([1, 1, 1, 255]), png([3, 3, 3, 255]));
    let plan = plan(&[
        text("compare"),
        image("image/png", &a),
        image("image/jpeg", &JPEG_SIGNATURE_ONLY),
        image("image/png", &c),
    ])
    .unwrap();
    let identity: Vec<_> = plan
        .images()
        .iter()
        .map(|i| (i.block(), i.ordinal(), i.mime(), *i.sha256()))
        .collect();
    assert_eq!(
        identity,
        [
            (1, 0, ClaudeImageMime::Png, sha256(&a)),
            (2, 1, ClaudeImageMime::Jpeg, sha256(&JPEG_SIGNATURE_ONLY)),
            (3, 2, ClaudeImageMime::Png, sha256(&c)),
        ]
    );
    let submission = plan.render(Path::new(ROOT)).unwrap();
    let paths: Vec<String> = submission
        .images()
        .iter()
        .map(|i| i.path().to_str().unwrap().to_string())
        .collect();
    assert_eq!(
        paths,
        [
            format!("{ROOT}/nexus-acp-0-{}.png", hex(&sha256(&a))),
            format!(
                "{ROOT}/nexus-acp-1-{}.jpg",
                hex(&sha256(&JPEG_SIGNATURE_ONLY))
            ),
            format!("{ROOT}/nexus-acp-2-{}.png", hex(&sha256(&c))),
        ]
    );
    assert_eq!(
        submission.text(),
        format!("compare\n{}\n{}\n{}", paths[0], paths[1], paths[2])
    );
    let body = envelope("d", "compare");
    assert_eq!(
        submission.classify_hook_prompt(&format!("[Image #10] [Image #11] [Image #12]\n\n{body}")),
        ClaudeAdmissionEvidence::ImageCountMatched {
            paste_ids: vec![10, 11, 12],
            shape: ClaudeMarkerShape::PastedEnvelopeSingleLineText,
        }
    );
    for observed in [
        format!("[Image #11] [Image #10] [Image #12]\n\n{body}"),
        format!("[Image #10] [Image #10] [Image #12]\n\n{body}"),
    ] {
        assert_eq!(
            submission.classify_hook_prompt(&observed),
            ClaudeAdmissionEvidence::Unrecognized(ClaudeEvidenceMismatch::UnsupportedShape),
            "{observed:?}"
        );
    }

    // Identical bytes keep separate ordinal identity and distinct native paths.
    let same = same_image_twice(&a);
    assert_eq!(same.images()[0].sha256(), same.images()[1].sha256());
    assert_ne!(same.images()[0].file_name(), same.images()[1].file_name());
}

fn same_image_twice(bytes: &[u8]) -> ClaudeContentPlan {
    plan(&[image("image/png", bytes), image("image/png", bytes)]).unwrap()
}

#[test]
fn wrong_native_image_count_is_a_mismatch_not_admission() {
    let submission = plan(&[
        text("two images"),
        image("image/png", &png([9, 9, 9, 255])),
        image("image/jpeg", &JPEG_SIGNATURE_ONLY),
    ])
    .unwrap()
    .render(Path::new(ROOT))
    .unwrap();
    let body = envelope("f", "two images");
    for (markers, observed) in [("[Image #1]", 1), ("[Image #1] [Image #2] [Image #3]", 3)] {
        assert_eq!(
            submission.classify_hook_prompt(&format!("{markers}\n\n{body}")),
            ClaudeAdmissionEvidence::Unrecognized(ClaudeEvidenceMismatch::ImageCountMismatch {
                expected: 2,
                observed,
            })
        );
    }
}

#[test]
fn unchanged_paths_without_markers_are_images_not_extracted() {
    let submission = plan(&[
        text("queued while busy"),
        image("image/png", &png([4, 4, 4, 255])),
    ])
    .unwrap()
    .render(Path::new(ROOT))
    .unwrap();
    let unchanged = submission.text().to_string();
    assert!(unchanged.contains(ROOT));
    for observed in [
        envelope("q1", &unchanged),
        envelope("q1", &format!("{unchanged}\n")),
        unchanged.clone(),
    ] {
        assert_eq!(
            submission.classify_hook_prompt(&observed),
            ClaudeAdmissionEvidence::ImagesNotExtracted,
            "{observed:?}"
        );
    }
}

#[test]
fn older_no_envelope_marker_shape_is_unsupported_not_admitted() {
    let submission = plan(&[
        text("describe this"),
        image("image/png", &png([5, 5, 5, 255])),
        image("image/jpeg", &JPEG_SIGNATURE_ONLY),
    ])
    .unwrap()
    .render(Path::new(ROOT))
    .unwrap();
    for observed in [
        "[Image #13] [Image #14]describe this",
        "[Image #13] [Image #14] describe this",
        "[Image #13] [Image #14]\n\ndescribe this",
        "[Image #13] [Image #14]\ndescribe this\n",
    ] {
        assert_eq!(
            submission.classify_hook_prompt(observed),
            ClaudeAdmissionEvidence::Unrecognized(ClaudeEvidenceMismatch::UnsupportedShape),
            "{observed:?}"
        );
    }
    // Malformed marker spellings are not markers at all.
    for observed in ["[Image #+13] [Image #14]", "[Image #] x", "[image #13]"] {
        assert_eq!(
            submission.classify_hook_prompt(observed),
            ClaudeAdmissionEvidence::Unrecognized(ClaudeEvidenceMismatch::TextMismatch),
            "{observed:?}"
        );
    }
}

#[test]
fn unsupported_content_yields_typed_error_and_no_submission() {
    let ok_png = png([7, 7, 7, 255]);
    let limits = ClaudeContentLimits::DEFAULT;
    let cases: Vec<(Vec<String>, ClaudeContentError)> = vec![
        (vec![], ClaudeContentError::Empty),
        (vec![text(" \n\t ")], ClaudeContentError::Empty),
        (
            vec![text("before"), text("")],
            ClaudeContentError::EmptyText { block: 1 },
        ),
        (
            vec![
                text("before"),
                r#"{"type":"audio","data":"AA==","mimeType":"audio/wav"}"#.into(),
            ],
            ClaudeContentError::UnsupportedKind {
                block: 1,
                kind: AcpContentKind::Audio,
            },
        ),
        (
            vec![r#"{"type":"resource_link","name":"unfetched","uri":"https://invalid.example/never-fetch"}"#.into()],
            ClaudeContentError::UnsupportedKind {
                block: 0,
                kind: AcpContentKind::ResourceLink,
            },
        ),
        (
            vec![
                text("before"),
                r#"{"type":"resource","resource":{"uri":"fixture:///embedded","text":"body"}}"#
                    .into(),
            ],
            ClaudeContentError::UnsupportedKind {
                block: 1,
                kind: AcpContentKind::Resource,
            },
        ),
        (
            vec![image("image/gif", b"GIF89a")],
            ClaudeContentError::UnsupportedImageMime { block: 0 },
        ),
        (
            vec![image("image/svg+xml", b"<svg/>")],
            ClaudeContentError::UnsupportedImageMime { block: 0 },
        ),
        (
            vec![image("image/png; q=1", &ok_png)],
            ClaudeContentError::UnsupportedImageMime { block: 0 },
        ),
        // PNG bytes declared as JPEG are not silently relabelled.
        (
            vec![image("image/jpeg", &ok_png)],
            ClaudeContentError::InvalidImageData { block: 0 },
        ),
        (
            vec![r#"{"type":"image","mimeType":"image/png","data":"not base64!"}"#.into()],
            ClaudeContentError::InvalidImageData { block: 0 },
        ),
        // Non-canonical padding bits: one byte string must have one encoding.
        (
            vec![r#"{"type":"image","mimeType":"image/jpeg","data":"/9j/4B=="}"#.into()],
            ClaudeContentError::InvalidImageData { block: 0 },
        ),
        (
            vec![r#"{"type":"image","mimeType":"image/jpeg","data":""}"#.into()],
            ClaudeContentError::InvalidImageData { block: 0 },
        ),
        (
            vec![r#"{"type":"text","text":"hi","annotations":{"audience":["user"]}}"#.into()],
            ClaudeContentError::UnsupportedAnnotations { block: 0 },
        ),
        (
            vec![format!(
                r#"{{"type":"image","mimeType":"image/png","data":"{}","annotations":{{"priority":0.5}}}}"#,
                b64(&ok_png)
            )],
            ClaudeContentError::UnsupportedAnnotations { block: 0 },
        ),
        // Terminal control bytes could leave bracketed paste and type keys.
        (
            vec![text("safe\u{1b}[201~\r")],
            ClaudeContentError::UnsupportedControlCharacter { block: 0 },
        ),
        (
            vec![text("carriage\rreturn")],
            ClaudeContentError::UnsupportedControlCharacter { block: 0 },
        ),
        (
            vec![text("c1\u{9b}control")],
            ClaudeContentError::UnsupportedControlCharacter { block: 0 },
        ),
        // Text Claude might itself turn into an image attachment is refused up front.
        (
            vec![text("see /tmp/fixture/shot.PNG, please")],
            ClaudeContentError::TextResemblesImagePath { block: 0 },
        ),
        (
            vec![text("ok"), text("(~/pics/a.jpeg)")],
            ClaudeContentError::TextResemblesImagePath { block: 1 },
        ),
        // Witnessed native layout carries all text ahead of all images.
        (
            vec![image("image/png", &ok_png), text("after")],
            ClaudeContentError::TextAfterImage { block: 1 },
        ),
        (
            vec![text("a"), image("image/png", &ok_png), text("b")],
            ClaudeContentError::TextAfterImage { block: 2 },
        ),
    ];
    for (blocks, expected) in cases {
        let result = ClaudeContentPlan::from_prompt(&prompt(&blocks), &limits);
        assert_eq!(result.err(), Some(expected.clone()), "{blocks:?}");
        // The error is sanitized: no prompt text, MIME text, URI or payload in its rendering.
        let rendered = format!("{expected} {expected:?}");
        for sentinel in [
            "before",
            "after",
            "safe",
            "unfetched",
            "fixture",
            "svg",
            "AA==",
        ] {
            assert!(!rendered.contains(sentinel), "{rendered}");
        }
    }
    // Bare image file names are not paths and stay ordinary text.
    assert!(plan(&[text("rename image.png to logo.jpg")]).is_ok());
}

#[test]
fn oversize_limits_reject_before_submission() {
    let bytes = png([8, 8, 8, 255]);
    let tight = |max_images, max_image_bytes, max_text_bytes| ClaudeContentLimits {
        max_images,
        max_image_bytes,
        max_text_bytes,
        ..ClaudeContentLimits::DEFAULT
    };
    let one = [text("x"), image("image/png", &bytes)];
    assert_eq!(
        ClaudeContentPlan::from_prompt(&prompt(&one), &tight(1, bytes.len() - 1, 64)).err(),
        Some(ClaudeContentError::ImageTooLarge {
            block: 1,
            limit: bytes.len() - 1,
        })
    );
    assert!(ClaudeContentPlan::from_prompt(&prompt(&one), &tight(1, bytes.len(), 64)).is_ok());
    let two = [
        image("image/png", &bytes),
        image("image/png", &png([1, 2, 3, 4])),
    ];
    assert_eq!(
        ClaudeContentPlan::from_prompt(&prompt(&two), &tight(1, 1024, 64)).err(),
        Some(ClaudeContentError::TooManyImages { limit: 1 })
    );
    // Text bytes include the one-LF separator between blocks.
    let texts = [text("abcd"), text("efg")];
    assert_eq!(
        ClaudeContentPlan::from_prompt(&prompt(&texts), &tight(0, 0, 7)).err(),
        Some(ClaudeContentError::TextTooLarge { limit: 7 })
    );
    assert!(ClaudeContentPlan::from_prompt(&prompt(&texts), &tight(0, 0, 8)).is_ok());
    // A huge payload is refused from its encoded length, before decoding.
    let huge = format!(
        r#"{{"type":"image","mimeType":"image/png","data":"{}"}}"#,
        "A".repeat(4 * 1024)
    );
    assert_eq!(
        ClaudeContentPlan::from_prompt(&prompt(&[huge]), &tight(1, 1024, 64)).err(),
        Some(ClaudeContentError::ImageTooLarge {
            block: 0,
            limit: 1024,
        })
    );
}

#[test]
fn materialization_root_must_be_a_plain_absolute_path() {
    let plan = plan(&[text("x"), image("image/png", &png([6, 6, 6, 255]))]).unwrap();
    for root in [
        "relative/acp",
        "/has space/acp",
        "/quote\"/acp",
        "/a/../acp",
        "/a/./acp",
        "/tab\t/acp",
        "/colon:/acp",
    ] {
        assert_eq!(
            plan.render(Path::new(root)).err(),
            Some(ClaudeContentError::UnsafeMaterializationRoot),
            "{root:?}"
        );
    }
    assert!(plan.render(Path::new("/ok_dir-1/acp.v2")).is_ok());
}

#[test]
fn debug_output_never_contains_prompt_text_or_image_payload() {
    let bytes = png([2, 4, 6, 255]);
    let plan = plan(&[text("secret words"), image("image/png", &bytes)]).unwrap();
    let submission = plan.render(Path::new(ROOT)).unwrap();
    for rendered in [format!("{plan:?}"), format!("{submission:?}")] {
        assert!(!rendered.contains("secret"), "{rendered}");
        assert!(!rendered.contains(&b64(&bytes)), "{rendered}");
    }
    assert!(format!("{plan:?}").contains(&hex(&sha256(&bytes))));
}

/// Test-local copy of the receipt hotfix matcher semantics (`a725f43`): exact, one appended LF, or
/// exactly `[\n\n]<pasted_content id="ID">\n{text|text+LF}\n</pasted_content id="ID">[\n]` with an
/// ASCII alphanumeric ID. The classifier must give the same one-layer answers without delegating
/// to it, because delegating after its own unwrap would unwrap twice.
fn hotfix_matches(expected: &str, observed: &str) -> bool {
    fn bare(expected: &str, observed: &str) -> bool {
        observed == expected || observed.strip_suffix('\n') == Some(expected)
    }
    fn unwrap(observed: &str) -> Option<&str> {
        let body = observed.strip_prefix("\n\n").unwrap_or(observed);
        let body = body.strip_suffix('\n').unwrap_or(body);
        let rest = body.strip_prefix("<pasted_content id=\"")?;
        let (id, rest) = rest.split_once("\">\n")?;
        if id.is_empty() || !id.bytes().all(|b| b.is_ascii_alphanumeric()) {
            return None;
        }
        rest.strip_suffix(&format!("\n</pasted_content id=\"{id}\">"))
    }
    bare(expected, observed) || unwrap(observed).is_some_and(|inner| bare(expected, inner))
}

fn text_submission(
    text_block: &str,
) -> nexus_harness_claude::native::content::ClaudeNativeSubmission {
    plan(&[text(text_block)])
        .unwrap()
        .render(Path::new(ROOT))
        .unwrap()
}

#[test]
fn classifier_never_delegates_to_the_receipt_matcher() {
    // One envelope layer is owned by content.rs; the shared receipt matcher may itself unwrap.
    let source = include_str!("../src/native/content.rs");
    assert!(!source.contains("matches_submitted_prompt"));
    assert!(!source.contains("receipt::"));
}

#[test]
fn nested_envelopes_are_not_one_native_layer() {
    let submission = text_submission("hello");
    let inner = envelope("inner", "hello");
    let nested = envelope("outer", &inner);
    // The trap: a matcher that unwraps one layer accepts the outer body, so delegating to it
    // after unwrapping would accept two layers of wrapper markup as the submitted text.
    assert!(hotfix_matches("hello", &inner));
    for observed in [nested.clone(), format!("\n\n{nested}")] {
        assert!(!hotfix_matches("hello", &observed), "{observed:?}");
        assert_eq!(
            submission.classify_hook_prompt(&observed),
            ClaudeAdmissionEvidence::Unrecognized(ClaudeEvidenceMismatch::TextMismatch),
            "{observed:?}"
        );
    }
    // The same single-layer rule holds after markers for image plans.
    let image = plan(&[text("describe"), image("image/jpeg", &JPEG_SIGNATURE_ONLY)])
        .unwrap()
        .render(Path::new(ROOT))
        .unwrap();
    let nested_after_markers = format!(
        "[Image #2]\n\n{}",
        envelope("outer", &envelope("inner", "describe"))
    );
    assert_eq!(
        image.classify_hook_prompt(&nested_after_markers),
        ClaudeAdmissionEvidence::Unrecognized(ClaudeEvidenceMismatch::TextMismatch)
    );
    let not_extracted_nested = envelope("outer", &envelope("inner", image.text()));
    assert_eq!(
        image.classify_hook_prompt(&not_extracted_nested),
        ClaudeAdmissionEvidence::Unrecognized(ClaudeEvidenceMismatch::TextMismatch)
    );
}

#[test]
fn literal_wrapper_markup_in_user_text_matches_only_as_that_literal_text() {
    let literal = "<pasted_content id=\"u1\">\nhi\n</pasted_content id=\"u1\">";
    let submission = text_submission(literal);
    for observed in [
        literal.to_string(),
        format!("{literal}\n"),
        envelope("o1", literal),
        envelope("o1", &format!("{literal}\n")),
        format!("\n\n{}", envelope("o1", literal)),
    ] {
        assert!(hotfix_matches(literal, &observed), "{observed:?}");
        assert_eq!(
            submission.classify_hook_prompt(&observed),
            ClaudeAdmissionEvidence::TextExact,
            "{observed:?}"
        );
    }
    // The user's markup is never itself treated as Claude's envelope.
    for observed in ["hi".to_string(), envelope("o1", "hi")] {
        assert!(!hotfix_matches(literal, &observed), "{observed:?}");
        assert_eq!(
            submission.classify_hook_prompt(&observed),
            ClaudeAdmissionEvidence::Unrecognized(ClaudeEvidenceMismatch::TextMismatch),
            "{observed:?}"
        );
    }
}

#[test]
fn only_zero_or_two_leading_lf_may_precede_the_envelope() {
    let typed = "line one\n\nline two";
    let submission = text_submission(typed);
    let wrapped = envelope("b780", typed);
    for (prefix, accepted) in [("", true), ("\n", false), ("\n\n", true), ("\n\n\n", false)] {
        let observed = format!("{prefix}{wrapped}");
        assert_eq!(hotfix_matches(typed, &observed), accepted, "{observed:?}");
        let expected = if accepted {
            ClaudeAdmissionEvidence::TextExact
        } else {
            ClaudeAdmissionEvidence::Unrecognized(ClaudeEvidenceMismatch::TextMismatch)
        };
        assert_eq!(
            submission.classify_hook_prompt(&observed),
            expected,
            "{observed:?}"
        );
    }
    // Leading LFs are part of the envelope form only, never of bare text.
    assert_eq!(
        submission.classify_hook_prompt(&format!("\n\n{typed}")),
        ClaudeAdmissionEvidence::Unrecognized(ClaudeEvidenceMismatch::TextMismatch)
    );
    // Images not extracted: the unchanged paste after the blank line is still recognized.
    let image = plan(&[text("queued"), image("image/png", &png([1, 9, 1, 255]))])
        .unwrap()
        .render(Path::new(ROOT))
        .unwrap();
    assert_eq!(
        image.classify_hook_prompt(&format!("\n\n{}", envelope("q", image.text()))),
        ClaudeAdmissionEvidence::ImagesNotExtracted
    );
}

#[test]
fn envelope_body_allows_one_appended_lf_after_an_original_trailing_lf() {
    let typed = "first\nsecond\n";
    let submission = text_submission(typed);
    for (body, accepted) in [
        (typed.to_string(), true),
        (format!("{typed}\n"), true),
        (format!("{typed}\n\n"), false),
    ] {
        let observed = envelope("t1", &body);
        assert_eq!(hotfix_matches(typed, &observed), accepted, "{observed:?}");
        let expected = if accepted {
            ClaudeAdmissionEvidence::TextExact
        } else {
            ClaudeAdmissionEvidence::Unrecognized(ClaudeEvidenceMismatch::TextMismatch)
        };
        assert_eq!(
            submission.classify_hook_prompt(&observed),
            expected,
            "{observed:?}"
        );
    }
}

#[test]
fn marker_shapes_name_their_witness_status() {
    // Only markers + blank line + envelope around MULTI-LINE normalised text was witnessed.
    assert!(ClaudeMarkerShape::PastedEnvelopeMultilineText.is_witnessed());
    for unwitnessed in [
        ClaudeMarkerShape::PastedEnvelopeSingleLineText,
        ClaudeMarkerShape::PastedEnvelopeEmpty,
        ClaudeMarkerShape::MarkersOnly,
    ] {
        assert!(!unwitnessed.is_witnessed(), "{unwitnessed:?}");
    }
    let submission = |typed: &str| {
        plan(&[text(typed), image("image/png", &png([3, 1, 4, 255]))])
            .unwrap()
            .render(Path::new(ROOT))
            .unwrap()
    };
    let shape_of = |typed: &str, body: &str| match submission(typed)
        .classify_hook_prompt(&format!("[Image #8]\n\n{}", envelope("s", body)))
    {
        ClaudeAdmissionEvidence::ImageCountMatched { shape, .. } => shape,
        other => panic!("{other:?}"),
    };
    assert_eq!(
        shape_of("first\nsecond", "first\nsecond"),
        ClaudeMarkerShape::PastedEnvelopeMultilineText
    );
    assert_eq!(
        shape_of("only line", "only line"),
        ClaudeMarkerShape::PastedEnvelopeSingleLineText
    );
    // Authored blank lines collapse, so multi-line authored text can normalise to one line.
    assert_eq!(
        shape_of("one\n\n  ", "one"),
        ClaudeMarkerShape::PastedEnvelopeSingleLineText
    );
}

#[test]
fn image_path_heuristic_pins_current_misses_and_over_refusals_not_a_guarantee() {
    // Pins today's zero-native preflight heuristic only. It says nothing about what Claude
    // actually extracts; a miss is expected to surface as some Unrecognized mismatch.
    for currently_not_refused in [
        "see \"/tmp/a b.png\" now",
        "rename a.png to b.jpg",
        "fetch /tmp/a.png?x=1",
    ] {
        assert!(
            plan(&[text(currently_not_refused)]).is_ok(),
            "{currently_not_refused:?}"
        );
    }
    for currently_refused in ["https://example.com/logo.png", "src/assets/icon.webp"] {
        assert_eq!(
            plan(&[text(currently_refused)]).err(),
            Some(ClaudeContentError::TextResemblesImagePath { block: 0 }),
            "{currently_refused:?}"
        );
    }
}

#[test]
fn total_decoded_image_bytes_are_bounded_across_images() {
    let (a, b) = (png([1, 0, 0, 255]), png([0, 1, 0, 255]));
    let blocks = [image("image/png", &a), image("image/png", &b)];
    let total = a.len() + b.len();
    let limits = |max_total_image_bytes| ClaudeContentLimits {
        max_total_image_bytes,
        ..ClaudeContentLimits::DEFAULT
    };
    assert!(ClaudeContentPlan::from_prompt(&prompt(&blocks), &limits(total)).is_ok());
    assert_eq!(
        ClaudeContentPlan::from_prompt(&prompt(&blocks), &limits(total - 1)).err(),
        Some(ClaudeContentError::TotalImageBytesTooLarge { limit: total - 1 })
    );
}

#[test]
fn rendered_paste_including_path_lines_is_bounded() {
    let bytes = png([2, 2, 2, 255]);
    let blocks = [text("x"), image("image/png", &bytes)];
    let unbounded = plan(&blocks).unwrap().render(Path::new(ROOT)).unwrap();
    let size = unbounded.text().len();
    // max_text_bytes alone would admit this: the path line is most of the paste.
    assert!(size > 64);
    let limits = |max_paste_bytes| ClaudeContentLimits {
        max_text_bytes: 1,
        max_paste_bytes,
        ..ClaudeContentLimits::DEFAULT
    };
    let at_limit = ClaudeContentPlan::from_prompt(&prompt(&blocks), &limits(size)).unwrap();
    assert_eq!(
        at_limit.render(Path::new(ROOT)).unwrap().text(),
        unbounded.text()
    );
    let over = ClaudeContentPlan::from_prompt(&prompt(&blocks), &limits(size - 1)).unwrap();
    assert_eq!(
        over.render(Path::new(ROOT)).err(),
        Some(ClaudeContentError::PasteTooLarge { limit: size - 1 })
    );
    // Text-only plans are bounded by the same rendered size.
    let text_limits = |max_paste_bytes| ClaudeContentLimits {
        max_paste_bytes,
        ..ClaudeContentLimits::DEFAULT
    };
    assert!(
        ClaudeContentPlan::from_prompt(&prompt(&[text("abc")]), &text_limits(3))
            .unwrap()
            .render(Path::new(ROOT))
            .is_ok()
    );
    assert_eq!(
        ClaudeContentPlan::from_prompt(&prompt(&[text("abc")]), &text_limits(2))
            .unwrap()
            .render(Path::new(ROOT))
            .err(),
        Some(ClaudeContentError::PasteTooLarge { limit: 2 })
    );
}

#[test]
fn materialization_root_length_is_bounded() {
    let blocks = [image("image/png", &png([5, 0, 5, 255]))];
    let limits = |max_root_bytes| ClaudeContentLimits {
        max_root_bytes,
        ..ClaudeContentLimits::DEFAULT
    };
    let at_limit = ClaudeContentPlan::from_prompt(&prompt(&blocks), &limits(ROOT.len())).unwrap();
    assert!(at_limit.render(Path::new(ROOT)).is_ok());
    let over = ClaudeContentPlan::from_prompt(&prompt(&blocks), &limits(ROOT.len() - 1)).unwrap();
    assert_eq!(
        over.render(Path::new(ROOT)).err(),
        Some(ClaudeContentError::MaterializationRootTooLong {
            limit: ROOT.len() - 1
        })
    );
}
