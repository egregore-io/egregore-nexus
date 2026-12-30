use nexus_harness_claude::native::receipt::matches_submitted_prompt;

#[test]
fn exact_or_one_added_lf_preserves_all_original_bytes() {
    for text in [
        "",
        "prompt",
        "prompt\n",
        "prompt\n\n",
        "prompt\t",
        "prompt\r",
        "é\n内容",
    ] {
        assert!(matches_submitted_prompt(text, text), "exact {text:?}");
        assert!(
            matches_submitted_prompt(text, &format!("{text}\n")),
            "added LF {text:?}"
        );
    }
}

#[test]
fn normalized_line_endings_preserve_all_other_bytes() {
    for (expected, observed) in [
        ("prompt", "prompt\r\n"),
        ("prompt\r\nnext", "prompt\nnext"),
        ("a\nb", "a\nb\r"),
        ("a\nb", "a\r\nb\r\n"),
    ] {
        assert!(
            matches_submitted_prompt(expected, observed),
            "normalized {expected:?} vs {observed:?}"
        );
    }
}

#[test]
fn differing_content_and_other_control_suffixes_are_not_receipts() {
    for (expected, observed) in [
        ("prompt", "other\n"),
        ("prompt", "prompt\n\n"),
        ("prompt", "prompt\n\u{1}"),
        ("prompt", "prompt\t"),
        ("prompt", "prompt\0"),
        ("prompt", "prompt\u{85}"),
        ("prompt", "prompt \n"),
        ("prompt\n", "prompt"),
        ("prompt\n\n", "prompt\n"),
        ("prompt\t", "prompt\n"),
    ] {
        assert!(
            !matches_submitted_prompt(expected, observed),
            "{expected:?} vs {observed:?}"
        );
    }
}

const MULTILINE: &str = "first line\n\nNotes:\n- item: /tmp/example/note.txt";
const WITH_IMAGES: &str = "describe this\n\nAttachments:\n- image.png: /tmp/example/a.png\n  thumbnail: /tmp/example/b.jpg";

fn envelope(id: &str, inner: &str) -> String {
    format!("<pasted_content id=\"{id}\">\n{inner}\n</pasted_content id=\"{id}\">")
}

#[test]
fn pasted_content_envelope_around_the_exact_prompt_is_a_receipt() {
    let wrapped = envelope("7be1", MULTILINE);
    for observed in [
        wrapped.clone(),
        format!("{wrapped}\n"),
        format!("\n\n{wrapped}"),
        format!("\n\n{wrapped}\n"),
    ] {
        assert!(
            matches_submitted_prompt(MULTILINE, &observed),
            "{observed:?}"
        );
    }
}

#[test]
fn envelope_preserves_all_original_bytes_with_at_most_one_added_lf() {
    for text in [
        "a\nb",
        "a\nb\n",
        "a\nb\n\n",
        "a\nb\t",
        "a\nb\r",
        "é\n内容",
        "a\n\nb ",
    ] {
        assert!(
            matches_submitted_prompt(text, &envelope("x1", text)),
            "exact {text:?}"
        );
        assert!(
            matches_submitted_prompt(text, &envelope("x1", &format!("{text}\n"))),
            "inner added LF {text:?}"
        );
        let two_added = if text.ends_with('\r') {
            format!("{text}\n\n\n")
        } else {
            format!("{text}\n\n")
        };
        assert!(
            !matches_submitted_prompt(text, &envelope("x1", &two_added)),
            "inner two added LF {text:?}"
        );
    }
    for (expected, inner) in [
        ("a\nb\n", "a\nb"),
        ("a\n\nb", "a\nb"),
        ("a\nb ", "a\nb"),
        ("a\nb", "a\nb\t"),
    ] {
        assert!(
            !matches_submitted_prompt(expected, &envelope("x1", inner)),
            "{expected:?} vs {inner:?}"
        );
    }
    assert!(matches_submitted_prompt("a\nb", &envelope("x1", "a\nb\r")));
    assert!(matches_submitted_prompt("a\r\nb", &envelope("x1", "a\nb")));
}

#[test]
fn malformed_or_foreign_envelopes_are_not_receipts() {
    let wrapped = envelope("7be1", MULTILINE);
    let images = "describe this\nAttachments:\n- image.png:\n  thumbnail:";
    for (expected, observed) in [
        // Different content inside a well-formed envelope.
        (MULTILINE, envelope("7be1", "other")),
        // Mismatched, missing, empty, punctuated or non-ASCII ids.
        (
            MULTILINE,
            format!("<pasted_content id=\"7be1\">\n{MULTILINE}\n</pasted_content id=\"0000\">"),
        ),
        (
            MULTILINE,
            format!("<pasted_content>\n{MULTILINE}\n</pasted_content>"),
        ),
        (MULTILINE, envelope("", MULTILINE)),
        (MULTILINE, envelope("7b-e1", MULTILINE)),
        (MULTILINE, envelope("7b e1", MULTILINE)),
        (MULTILINE, envelope("7bé1", MULTILINE)),
        // Missing framing newlines, extra leading or trailing bytes.
        (
            MULTILINE,
            format!("<pasted_content id=\"7be1\">{MULTILINE}</pasted_content id=\"7be1\">"),
        ),
        (MULTILINE, format!("{wrapped}\n\n")),
        (MULTILINE, format!("{wrapped} extra")),
        (MULTILINE, format!("\n{wrapped}")),
        (MULTILINE, format!("\n\n\n{wrapped}")),
        // Operator text typed before the paste is not the submitted prompt.
        (MULTILINE, format!("hello {wrapped}")),
        // Two envelopes are not one prompt.
        (MULTILINE, format!("{wrapped}\n{wrapped}")),
        // Extracted-image receipts rewrite the inner text and are not accepted here,
        // with or without their marker prefix.
        (
            WITH_IMAGES,
            format!("[Image #1] [Image #2]\n\n{}\n", envelope("b780", images)),
        ),
        (WITH_IMAGES, envelope("b780", images)),
        (WITH_IMAGES, format!("[Image #1] [Image #2]{images}")),
    ] {
        assert!(
            !matches_submitted_prompt(expected, &observed),
            "{expected:?} vs {observed:?}"
        );
    }
}

// ---- Text-only receipts for prompts whose image paths Claude extracted ----

use nexus_harness_claude::native::receipt::{classify_submitted_prompt, PromptReceipt};

/// `WITH_IMAGES` after Claude's rewrite: paths removed, lines right-trimmed, empty lines dropped.
const WITH_IMAGES_TEXT: &str = "describe this\nAttachments:\n- image.png:\n  thumbnail:";

/// Lens attachment layout with three images, authored blank lines and trailing whitespace.
const LENS_THREE: &str = "fix the header   \n\n\t\nkeep the footer\n\nAttachments:\n- a.png: /tmp/lens/attachments/a.png\n  thumbnail: /tmp/lens/attachments/a-thumb.JPEG\n- Screen Shot.webp: /tmp/lens/attachments/b.WebP";
const LENS_THREE_TEXT: &str =
    "fix the header\nkeep the footer\nAttachments:\n- a.png:\n  thumbnail:\n- Screen Shot.webp:";

/// Shape A: markers, one blank line, one paste envelope around the remaining text.
fn shape_a(markers: &str, id: &str, inner: &str) -> String {
    format!("{markers}\n\n{}", envelope(id, inner))
}

fn assert_receipt(expected: &str, observed: &str, receipt: PromptReceipt) {
    assert_eq!(
        classify_submitted_prompt(expected, observed),
        receipt,
        "{expected:?} vs {observed:?}"
    );
}

#[test]
fn classification_keeps_every_exact_receipt_exact() {
    let wrapped = envelope("7be1", MULTILINE);
    for (expected, observed) in [
        ("prompt", "prompt".to_string()),
        ("prompt", "prompt\n".to_string()),
        ("", "".to_string()),
        (MULTILINE, wrapped.clone()),
        (MULTILINE, format!("\n\n{wrapped}\n")),
        // Claude did not extract the paths: the unchanged text is still an exact receipt.
        (WITH_IMAGES, WITH_IMAGES.to_string()),
        (WITH_IMAGES, format!("{WITH_IMAGES}\n")),
        (
            WITH_IMAGES,
            format!("\n\n{}\n", envelope("b780", WITH_IMAGES)),
        ),
        // Authored marker-like text echoed unchanged is exact, never an image receipt.
        (
            "[Image #1] look /tmp/a.png",
            "[Image #1] look /tmp/a.png".to_string(),
        ),
    ] {
        assert!(matches_submitted_prompt(expected, &observed));
        assert_receipt(expected, &observed, PromptReceipt::Exact);
    }
}

#[test]
fn extracted_image_fixtures_are_text_delivered_only_with_their_markers() {
    // The three image shapes that `malformed_or_foreign_envelopes_are_not_receipts` keeps
    // asserting are not exact receipts.
    let images = WITH_IMAGES_TEXT;
    for (observed, receipt) in [
        (
            format!("[Image #1] [Image #2]\n\n{}\n", envelope("b780", images)),
            PromptReceipt::TextDelivered,
        ),
        (envelope("b780", images), PromptReceipt::NoMatch),
        (
            format!("[Image #1] [Image #2]{images}"),
            PromptReceipt::TextDelivered,
        ),
    ] {
        assert!(!matches_submitted_prompt(WITH_IMAGES, &observed));
        assert_receipt(WITH_IMAGES, &observed, receipt);
    }
}

#[test]
fn shape_a_markers_and_envelope_around_normalized_text_are_text_delivered() {
    let one = "look at this  \n\n\nshot: /tmp/lens/one.png  ";
    let one_text = "look at this\nshot:";
    for (expected, observed) in [
        (one, shape_a("[Image #3]", "a1", one_text)),
        (one, format!("{}\n", shape_a("[Image #3]", "a1", one_text))),
        (
            WITH_IMAGES,
            shape_a("[Image #1] [Image #2]", "b780", WITH_IMAGES_TEXT),
        ),
        // Claude's ids keep counting across a session; only strict increase is required.
        (
            WITH_IMAGES,
            shape_a("[Image #4] [Image #9]", "b780", WITH_IMAGES_TEXT),
        ),
        (
            LENS_THREE,
            shape_a("[Image #5] [Image #6] [Image #7]", "Z9q", LENS_THREE_TEXT),
        ),
        (
            LENS_THREE,
            format!(
                "{}\n",
                shape_a("[Image #5] [Image #6] [Image #7]", "Z9q", LENS_THREE_TEXT)
            ),
        ),
    ] {
        assert!(!matches_submitted_prompt(expected, &observed));
        assert_receipt(expected, &observed, PromptReceipt::TextDelivered);
    }
}

#[test]
fn shape_b_markers_before_bare_normalized_text_are_text_delivered() {
    for (expected, observed) in [
        (
            WITH_IMAGES,
            format!("[Image #1] [Image #2]{WITH_IMAGES_TEXT}"),
        ),
        (
            "what is in this screenshot? /tmp/shots/s1.gif",
            "[Image #12]what is in this screenshot?".to_string(),
        ),
        (
            "compare /tmp/a/left.png /tmp/a/right.jpg",
            "[Image #1] [Image #2]compare".to_string(),
        ),
        (
            "  indented note  \n\n/tmp/a/only.png",
            "[Image #1]  indented note".to_string(),
        ),
        (
            LENS_THREE,
            format!("[Image #1] [Image #2] [Image #3]{LENS_THREE_TEXT}"),
        ),
    ] {
        assert!(!matches_submitted_prompt(expected, &observed));
        assert_receipt(expected, &observed, PromptReceipt::TextDelivered);
    }
}

#[test]
fn same_words_with_different_images_are_text_delivered_never_exact() {
    // Text alone cannot tell these prompts apart. That is accepted, which is why the receipt is a
    // weaker kind than `Exact` and never says which images Claude admitted.
    let first = "compare these\n/tmp/run-1/before.png\n/tmp/run-1/after.png";
    let second = "compare these\n/tmp/run-2/x.jpg\n/tmp/run-2/y.jpg";
    for observed in [
        "[Image #3] [Image #4]compare these".to_string(),
        shape_a("[Image #3] [Image #4]", "c3", "compare these"),
    ] {
        for expected in [first, second] {
            assert!(!matches_submitted_prompt(expected, &observed));
            assert_receipt(expected, &observed, PromptReceipt::TextDelivered);
        }
    }
}

#[test]
fn text_delivered_requires_exactly_the_normalized_remaining_text() {
    let images = WITH_IMAGES_TEXT;
    let markers = "[Image #1] [Image #2]";
    for observed in [
        // A different message that merely contains the expected text.
        shape_a(markers, "b780", &format!("intro\n{images}")),
        shape_a(markers, "b780", &format!("{images}\nmore")),
        shape_a(markers, "b780", &format!("{images} and more")),
        format!("{markers}so {images}"),
        format!("{markers}{images} and more"),
        format!("{markers}{images}\nmore"),
        // Only part of the remaining text, or different text.
        shape_a(markers, "b780", "describe this\nAttachments:\n- image.png:"),
        format!("{markers}describe this"),
        shape_a(markers, "b780", "other"),
        format!("{markers}other"),
        // Claude's normalization not applied: an authored blank line, a trailing space, or the
        // paths still present beside markers that claim they were extracted.
        shape_a(
            markers,
            "b780",
            "describe this\n\nAttachments:\n- image.png:\n  thumbnail:",
        ),
        shape_a(
            markers,
            "b780",
            "describe this\nAttachments:\n- image.png: \n  thumbnail:",
        ),
        shape_a(markers, "b780", WITH_IMAGES),
        format!("{markers}{WITH_IMAGES}"),
        // The normalized text has no trailing LF, inside or outside an envelope; nor is the
        // no-envelope shape followed by one.
        shape_a(markers, "b780", &format!("{images}\n")),
        format!("{markers}{images}\n"),
        // Operator text typed before the markers.
        format!("hello {markers}{images}"),
        format!("hello {}", shape_a(markers, "b780", images)),
    ] {
        assert_receipt(WITH_IMAGES, &observed, PromptReceipt::NoMatch);
    }
}

#[test]
fn image_markers_without_expected_image_paths_are_no_match() {
    for (expected, observed) in [
        (
            MULTILINE,
            shape_a("[Image #1] [Image #2]", "7be1", MULTILINE),
        ),
        (MULTILINE, format!("[Image #1]{MULTILINE}")),
        ("prompt", "[Image #1]prompt".to_string()),
        ("prompt", shape_a("[Image #1]", "x1", "prompt")),
        // Not an absolute path with a known image extension, so not a candidate path.
        ("look at shot.png", "[Image #1]look at".to_string()),
        ("look at ./shots/a.png", "[Image #1]look at".to_string()),
        ("look at ~/shots/a.png", "[Image #1]look at".to_string()),
        ("look at shots/a.png", "[Image #1]look at".to_string()),
        ("look at /tmp/a.pdf", "[Image #1]look at".to_string()),
        ("look at /tmp/a.svg", "[Image #1]look at".to_string()),
        ("look at /tmp/a.png.txt", "[Image #1]look at".to_string()),
        ("look at /tmp/.png", "[Image #1]look at".to_string()),
        ("look at /tmp/shots/", "[Image #1]look at".to_string()),
        // Only a space delimits a path token.
        ("look at\t/tmp/a.png", "[Image #1]look at".to_string()),
        // A path followed by more text on its line is not treated as extracted.
        ("open /tmp/a.png now", "[Image #1]open now".to_string()),
        ("open /tmp/a.png now", "[Image #1]open  now".to_string()),
    ] {
        assert_receipt(expected, &observed, PromptReceipt::NoMatch);
    }
}

#[test]
fn malformed_marker_lists_are_no_match() {
    let body = envelope("b780", WITH_IMAGES_TEXT);
    for observed in [
        // One marker per extracted path, no more and no fewer.
        format!("[Image #1]\n\n{body}"),
        format!("[Image #1] [Image #2] [Image #3]\n\n{body}"),
        format!("[Image #1]{WITH_IMAGES_TEXT}"),
        format!("[Image #1] [Image #2] [Image #3]{WITH_IMAGES_TEXT}"),
        // Ids must strictly increase.
        format!("[Image #2] [Image #1]\n\n{body}"),
        format!("[Image #2] [Image #2]\n\n{body}"),
        // Exactly one ASCII space between markers.
        format!("[Image #1][Image #2]\n\n{body}"),
        format!("[Image #1]  [Image #2]\n\n{body}"),
        format!("[Image #1]\t[Image #2]\n\n{body}"),
        format!("[Image #1], [Image #2]\n\n{body}"),
        // Canonical positive ASCII decimal ids in Claude's exact spelling.
        format!("[Image #] [Image #2]\n\n{body}"),
        format!("[Image #0] [Image #2]\n\n{body}"),
        format!("[Image #01] [Image #2]\n\n{body}"),
        format!("[Image #1a] [Image #2]\n\n{body}"),
        format!("[Image #-1] [Image #2]\n\n{body}"),
        format!("[Image #+1] [Image #2]\n\n{body}"),
        format!("[Image # 1] [Image #2]\n\n{body}"),
        format!("[Image #1 [Image #2]\n\n{body}"),
        format!("[image #1] [image #2]\n\n{body}"),
        format!("[Image 1] [Image 2]\n\n{body}"),
        format!("[Image #\u{661}] [Image #\u{662}]\n\n{body}"),
        format!("[Image #1] [Image #99999999999999999999]\n\n{body}"),
        // Markers must lead the prompt.
        format!(" [Image #1] [Image #2]\n\n{body}"),
        format!("\n[Image #1] [Image #2]\n\n{body}"),
        format!("{body}\n\n[Image #1] [Image #2]"),
        // Shape A framing: exactly one blank line, one well-formed envelope, at most one LF.
        format!("[Image #1] [Image #2]\n{body}"),
        format!("[Image #1] [Image #2]\n\n\n{body}"),
        format!("[Image #1] [Image #2]\n\n\n\n{body}"),
        format!("[Image #1] [Image #2] \n\n{body}"),
        format!("[Image #1] [Image #2]\n\n{body}\n\n"),
        format!("[Image #1] [Image #2]\n\n{body}\r\n"),
        format!("[Image #1] [Image #2]\n\n{body} extra"),
        format!("[Image #1] [Image #2]\n\n{body}\n{body}"),
        format!(
            "[Image #1] [Image #2]\n\n<pasted_content id=\"b780\">\n{WITH_IMAGES_TEXT}\n</pasted_content id=\"0000\">"
        ),
        shape_a("[Image #1] [Image #2]", "b7-80", WITH_IMAGES_TEXT),
        shape_a("[Image #1] [Image #2]", "", WITH_IMAGES_TEXT),
        shape_a("[Image #1] [Image #2]", "b780", &body),
    ] {
        assert_receipt(WITH_IMAGES, &observed, PromptReceipt::NoMatch);
    }
}

#[test]
fn image_paths_without_remaining_text_are_no_match() {
    // Nothing but paths: there is no delivered text to confirm, and markers alone are no receipt.
    let expected = "/tmp/a/one.png\n/tmp/a/two.png";
    for observed in [
        "[Image #1] [Image #2]".to_string(),
        "[Image #1] [Image #2]\n".to_string(),
        "[Image #1] [Image #2]\n\n<pasted_content id=\"e1\">\n\n</pasted_content id=\"e1\">"
            .to_string(),
    ] {
        assert_receipt(expected, &observed, PromptReceipt::NoMatch);
    }
    assert_receipt(expected, expected, PromptReceipt::Exact);
}

// ---- Whitespace/line-ending normalized receipts for multi-line, quoted, tabbed pastes ----

const QUOTED_TABBED: &str = "Please check this quote:  \r\n> \"alpha\tbeta\"\t\r\n>\tline two\twith\ttabs   \r\n\r\nThanks!";

#[test]
fn multiline_quoted_tabbed_prompt_whitespace_normalized_matches_receipt() {
    let spaces_lf =
        "Please check this quote:\n> \"alpha    beta\"\n>    line two    with    tabs\n\nThanks!";
    let collapsed_blank =
        "Please check this quote:\n> \"alpha  beta\"\n>  line two  with  tabs\nThanks!";
    let cr_only = "Please check this quote:\r> \"alpha\tbeta\"\r>\tline two\twith\ttabs\r\rThanks!";
    for (expected, observed) in [
        (QUOTED_TABBED, spaces_lf.to_string()),
        (QUOTED_TABBED, format!("{spaces_lf}\n")),
        (QUOTED_TABBED, collapsed_blank.to_string()),
        (QUOTED_TABBED, envelope("3fbc", spaces_lf)),
        (
            QUOTED_TABBED,
            format!("\n\n{}\n", envelope("3fbc", spaces_lf)),
        ),
        (
            QUOTED_TABBED,
            format!("\n{}\n", envelope("3fbc", collapsed_blank)),
        ),
        (cr_only, spaces_lf.to_string()),
        (
            "\"quoted\"\tvalue\u{00A0}end",
            "\"quoted\"    value end\n".to_string(),
        ),
    ] {
        assert_receipt(expected, &observed, PromptReceipt::Normalized);
    }
}

#[test]
fn multiline_quoted_tabbed_distinct_words_never_falsely_match() {
    for (expected, observed) in [
        // Different word in the quoted block.
        (
            QUOTED_TABBED,
            "Please check this quote:\n> \"alpha    gamma\"\n>    line two    with    tabs\n\nThanks!"
                .to_string(),
        ),
        // Truncated paste missing the final line.
        (
            QUOTED_TABBED,
            "Please check this quote:\n> \"alpha    beta\"\n>    line two    with    tabs"
                .to_string(),
        ),
        // Extra operator text typed before or after the paste.
        (
            QUOTED_TABBED,
            format!("hey {}", envelope("3fbc", "Please check this quote:\n> \"alpha    beta\"\n>    line two    with    tabs\n\nThanks!")),
        ),
        (
            QUOTED_TABBED,
            format!("{} extra", envelope("3fbc", "Please check this quote:\n> \"alpha    beta\"\n>    line two    with    tabs\n\nThanks!")),
        ),
        // Control characters are not whitespace.
        ("hello\tworld", "hello world\0".to_string()),
        ("hello\tworld", "hello world\u{1}".to_string()),
        ("hello\tworld", "hello world\u{85}".to_string()),
        // Whitespace-only prompts never match via normalization.
        ("   \t\r\n", " ".to_string()),
        ("", "   ".to_string()),
    ] {
        assert_receipt(expected, &observed, PromptReceipt::NoMatch);
    }
}

#[test]
fn non_allowed_unicode_whitespace_is_rejected_on_both_bare_and_wrapped_paths() {
    let body = "line one\nline two";
    let wrapped = envelope("4a9b", body);

    // Allowed 5-separator whitespace around a wrapped multi-line prompt still normalizes.
    for observed in [
        format!(" \t\r\n{wrapped}\u{00A0}\n"),
        format!("\u{00A0}{wrapped}\r\n"),
    ] {
        assert_receipt(
            "line   one\r\n\tline\ttwo",
            &observed,
            PromptReceipt::Normalized,
        );
    }

    // Non-allowed Unicode whitespace (EM SPACE, IDEOGRAPHIC SPACE, NEL) must be rejected
    // identically on BOTH bare and <pasted_content> wrapped paths.
    for extra in ["\u{2003}", "\u{3000}", "\u{0085}"] {
        assert_receipt(body, &format!("{extra}{body}"), PromptReceipt::NoMatch);
        assert_receipt(body, &format!("{body}{extra}"), PromptReceipt::NoMatch);
        assert_receipt(body, &format!("{extra}{wrapped}"), PromptReceipt::NoMatch);
        assert_receipt(body, &format!("{wrapped}{extra}"), PromptReceipt::NoMatch);
    }
}

#[test]
fn flattened_nonblank_lines_are_no_match_bare_and_wrapped() {
    let expected = "Row A\nRow B";
    let flattened = "Row A Row B";
    for observed in [
        flattened.to_string(),
        format!("{flattened}\n"),
        envelope("flat1", flattened),
        format!("\n\n{}\n", envelope("flat1", flattened)),
    ] {
        assert_receipt(expected, &observed, PromptReceipt::NoMatch);
    }

    // Conversely, preserving the logical line break while normalizing CRLF/blank lines/tabs still
    // matches as Normalized.
    assert_receipt(
        "Row\tA\r\n\r\nRow   B",
        &envelope("line1", "Row A\nRow B"),
        PromptReceipt::Normalized,
    );
}

#[test]
fn wrapped_and_edited_input_is_confirmed_by_envelope_id_only_on_bus_origin() {
    use nexus_common::input_receipt::{matches_input_with_kind, InputReceiptKind};
    let expected = "<nexus id=\"m_ours\">original</nexus>";
    let observed = "<pasted_content id=\"e3ec\">
<nexus id=\"m_ours\">edited</nexus>
</pasted_content id=\"e3ec\"> and a human note";
    let bus_kind = InputReceiptKind::bus_from_envelope(expected);
    assert!(matches_input_with_kind(&bus_kind, expected, observed));
    assert!(!matches_input_with_kind(
        &bus_kind,
        expected,
        &observed.replace("m_ours", "m_foreign")
    ));
    assert!(!matches_input_with_kind(&bus_kind, expected, "original"));

    // R2/P1: ExactPrompt quoting `<nexus id="m_ours">original</nexus>` must reject edited/changed
    // body and only accept the exact normalized prompt.
    let exact = InputReceiptKind::exact_prompt();
    assert!(!matches_input_with_kind(&exact, expected, observed));
    assert!(matches_input_with_kind(&exact, expected, expected));
    assert!(!matches_submitted_prompt(
        expected,
        "<nexus id=\"m_ours\">changed</nexus>"
    ));
    assert!(matches_submitted_prompt(
        expected,
        &envelope("e3ec", expected)
    ));
}

#[test]
fn matches_submitted_prompt_preserves_authored_leading_and_trailing_whitespace_and_blank_lines() {
    assert!(!matches_submitted_prompt("  keep  ", "keep"));
    assert!(!matches_submitted_prompt("  keep  ", "keep\n"));
    assert!(!matches_submitted_prompt("keep  ", "keep"));
    assert!(!matches_submitted_prompt("keep\n", "keep"));
    assert!(!matches_submitted_prompt("keep\n", "keep\n\n\n"));
    assert!(!matches_submitted_prompt("\nkeep", "keep"));
    assert!(matches_submitted_prompt("  keep  ", "  keep  "));
    assert!(matches_submitted_prompt("  keep  ", "  keep  \n"));
    assert!(matches_submitted_prompt("  keep\n\r", "  keep\n\n\n"));
    assert!(matches_submitted_prompt(
        "  keep\r\n  line2 ",
        &envelope("w1", "  keep\n  line2 ")
    ));
}

#[test]
fn classify_post_driver_admission_promotes_active_turn_native_queue() {
    use nexus_contracts::OperatorPromptAdmission as Admission;
    use nexus_harness_claude::native::receipt::{
        classify_post_driver_admission, PostDriverAdmissionDecision as Decision,
    };

    assert_eq!(
        classify_post_driver_admission(Admission::Written, false, false),
        Decision::Written
    );
    assert_eq!(
        classify_post_driver_admission(Admission::NativeQueued, false, false),
        Decision::NativeQueued
    );
    assert_eq!(
        classify_post_driver_admission(Admission::NativeQueued, true, false),
        Decision::Accepted
    );
    assert_eq!(
        classify_post_driver_admission(Admission::Submitted, true, true),
        Decision::Accepted
    );
    assert_eq!(
        classify_post_driver_admission(Admission::Submitted, false, true),
        Decision::NativeQueued
    );
    assert_eq!(
        classify_post_driver_admission(Admission::Submitted, false, false),
        Decision::WaitForReceipt
    );
}
