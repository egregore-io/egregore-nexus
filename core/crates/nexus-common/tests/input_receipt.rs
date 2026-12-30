use nexus_common::input_receipt::{
    exact_normalized_match, exact_normalized_with_optional_trailing_lf, matches_input_with_kind,
    normalize_line_endings, parse_rfc3339_timestamp, queue_carries_expected_ids,
    queue_preview_prefix, record_ids, refresh_transcript_fence_at_enter, row_is_fresh_for_pending,
    unique_queue_prefix, InputId, InputReceiptKind, RowIdentityFence, RowTimestamp,
};

#[test]
fn line_ending_normalization_folds_crlf_and_cr_to_lf() {
    assert_eq!(normalize_line_endings("a\r\nb\rc\n"), "a\nb\nc\n");
    assert!(exact_normalized_match("a\r\nb", "a\nb"));
    assert!(exact_normalized_match("a\rb", "a\nb"));
    assert!(!exact_normalized_match("a\nb", "a\nb\n"));
    assert!(!exact_normalized_match("  keep  ", "keep"));
    assert!(!exact_normalized_match("keep\n", "keep"));
    assert!(exact_normalized_with_optional_trailing_lf(
        "  keep  ",
        "  keep  \n"
    ));
    assert!(!exact_normalized_with_optional_trailing_lf(
        "  keep  ", "keep\n"
    ));
    assert!(!exact_normalized_with_optional_trailing_lf(
        "keep", "keep\n\n"
    ));
    assert!(!exact_normalized_with_optional_trailing_lf(
        "keep\n", "keep"
    ));
}

#[test]
fn untagged_lens_prompts_require_exact_normalized_text_even_when_quoting_nexus_envelopes() {
    let prompt = "Check [nexus:cmd_fake] literally\r\nSecond line";
    let exact = InputReceiptKind::exact_prompt();
    assert!(record_ids(prompt).is_empty());
    assert!(matches_input_with_kind(
        &exact,
        prompt,
        "Check [nexus:cmd_fake] literally\nSecond line"
    ));
    assert!(!matches_input_with_kind(
        &exact,
        prompt,
        "Check [nexus:cmd_fake] literally\nSecond line\n"
    ));
    assert!(!matches_input_with_kind(
        &exact,
        prompt,
        "<nexus id=\"m_one\">Check [nexus:cmd_fake] literally\nSecond line</nexus>"
    ));

    // R2/P1: ExactPrompt quoting `<nexus id="m_example">ORIGINAL</nexus>` must NEVER match
    // CHANGED body, and MUST match exact normalized quoted body.
    let quoted = "<nexus id=\"m_example\">ORIGINAL</nexus>";
    assert!(matches_input_with_kind(&exact, quoted, quoted));
    assert!(matches_input_with_kind(
        &exact,
        "<nexus id=\"m_example\">ORIGINAL\r\nline2</nexus>",
        "<nexus id=\"m_example\">ORIGINAL\nline2</nexus>"
    ));
    assert!(!matches_input_with_kind(
        &exact,
        quoted,
        "<nexus id=\"m_example\">CHANGED</nexus>"
    ));
}

#[test]
fn bus_native_input_carries_each_complete_id_once() {
    let expected = "<nexus id=\"m_one\">body</nexus>";
    let kind = InputReceiptKind::bus_from_envelope(expected);
    let record = "<nexus id=\"m_one\">edited</nexus> words [nexus:cm_two]";
    let ids = record_ids(record);
    assert_eq!(ids.len(), 1);
    assert!(ids.contains(&InputId::Bus("m_one")));
    assert!(matches_input_with_kind(&kind, expected, record));
    assert!(!matches_input_with_kind(
        &InputReceiptKind::bus_from_envelope("<nexus id=\"m_on\">edited</nexus>"),
        "<nexus id=\"m_on\">edited</nexus>",
        record
    ));
    assert!(!matches_input_with_kind(&kind, expected, "original"));
}

#[test]
fn clipped_and_wrapped_queue_rows_require_the_complete_id() {
    let expected_ids = vec!["m_message".to_string()];
    assert!(queue_carries_expected_ids(
        &expected_ids,
        "<nexus id=\"m_mes\n  sage\"..."
    ));
    assert!(!queue_carries_expected_ids(
        &expected_ids,
        "<nexus id=\"m_mess..."
    ));
    assert!(!queue_carries_expected_ids(
        &expected_ids,
        "[Pasted text #1 +8 lines]"
    ));
}

#[test]
fn queue_prefix_matches_one_registration_after_removing_whitespace() {
    let first = "Inspect the\tqueue behavior.\nFirst case.";
    let second = "Inspect the queue behavior.\nSecond case.";
    assert_eq!(queue_preview_prefix(first, "Inspect the"), None);
    let prefix = queue_preview_prefix(first, "Inspect the\n  queue behavior…").unwrap();
    assert!(unique_queue_prefix(first, &prefix, [first].into_iter()));
    assert!(unique_queue_prefix(
        &format!("{first}\n"),
        &prefix,
        [first].into_iter()
    ));
    assert!(!unique_queue_prefix(
        first,
        &prefix,
        [first, second].into_iter()
    ));
    assert!(!unique_queue_prefix(first, &prefix, [second].into_iter()));
    assert_eq!(
        queue_preview_prefix(first, "Inspect the queue behavior. <nexus id=\"m_other\">"),
        None
    );

    let spaced = "  Inspect the queue behavior.  ";
    let spaced_prefix = queue_preview_prefix(spaced, "Inspectthequeuebehavior.").unwrap();
    assert!(!unique_queue_prefix(
        "Inspect the queue behavior.",
        &spaced_prefix,
        [spaced].into_iter()
    ));
    assert!(unique_queue_prefix(
        spaced,
        &spaced_prefix,
        [spaced].into_iter()
    ));
}

#[test]
fn queue_bus_batch_uses_the_first_visible_id_or_an_unambiguous_prefix() {
    let first = "<nexus-batch><nexus id=\"m_one\">body</nexus><nexus id=\"m_two\">body</nexus></nexus-batch>";
    let second = "<nexus-batch><nexus id=\"m_three\">body</nexus></nexus-batch>";
    let kind_first = InputReceiptKind::bus_from_envelope(first);
    let short = "<nexus-batch>…";
    let prefix = queue_preview_prefix(first, short).unwrap();
    assert!(unique_queue_prefix(first, &prefix, [first].into_iter()));
    assert!(!unique_queue_prefix(
        first,
        &prefix,
        [first, second].into_iter()
    ));
    let visible_id = "<nexus-batch>  <nexus id=\"m_one\"…";
    let kind_second = InputReceiptKind::bus_from_envelope(second);
    assert!(queue_carries_expected_ids(
        kind_first.expected_ids(),
        visible_id
    ));
    assert!(!queue_carries_expected_ids(
        kind_second.expected_ids(),
        visible_id
    ));
    assert_eq!(queue_preview_prefix(first, visible_id), None);
    assert!(!matches_input_with_kind(&kind_first, first, visible_id));
}

#[test]
fn rfc3339_freshness_rejects_same_second_coarse_rows_and_tracks_subsecond_order() {
    let base = parse_rfc3339_timestamp("2026-11-29T12:00:00.500Z").unwrap();
    let base_ns = base.unix_ns;
    assert_eq!(
        nexus_common::time::format_rfc3339_ns(base_ns),
        "2026-11-29T12:00:00.500000000Z"
    );

    let prev_sec_coarse = parse_rfc3339_timestamp("2026-11-29T11:59:59Z").unwrap();
    assert!(!prev_sec_coarse.has_subsecond);
    assert!(!prev_sec_coarse.is_strictly_after(base_ns));
    assert!(!prev_sec_coarse.is_not_before_for_same_file_append(base_ns));

    let same_sec_coarse = parse_rfc3339_timestamp("2026-11-29T12:00:00Z").unwrap();
    assert!(!same_sec_coarse.has_subsecond);
    assert!(!same_sec_coarse.is_strictly_after(base_ns));
    assert!(same_sec_coarse.is_not_before_for_same_file_append(base_ns));

    let same_sec_earlier_ms = parse_rfc3339_timestamp("2026-11-29T12:00:00.250Z").unwrap();
    assert!(!same_sec_earlier_ms.is_strictly_after(base_ns));
    assert!(!same_sec_earlier_ms.is_not_before_for_same_file_append(base_ns));

    let same_sec_later_ms = parse_rfc3339_timestamp("2026-11-29T12:00:00.750Z").unwrap();
    assert!(same_sec_later_ms.is_strictly_after(base_ns));
    assert!(same_sec_later_ms.is_not_before_for_same_file_append(base_ns));

    let next_sec_coarse = parse_rfc3339_timestamp("2026-11-29T12:00:01Z").unwrap();
    assert!(next_sec_coarse.is_strictly_after(base_ns));
    assert!(next_sec_coarse.is_not_before_for_same_file_append(base_ns));

    // Rotated file, missing baseline file_id, and offset-0 rows are rejected regardless of
    // timestamp (earlier, equal, or later): callers require embedded IDs or independent
    // structural continuity rather than trusting clocks.
    assert!(!row_is_fresh_for_pending(
        Some("fid-1"),
        100,
        base_ns,
        Some("fid-2"),
        200,
        None
    ));
    assert!(!row_is_fresh_for_pending(
        Some("fid-1"),
        100,
        base_ns,
        Some("fid-2"),
        200,
        Some(same_sec_coarse)
    ));
    assert!(!row_is_fresh_for_pending(
        None,
        0,
        base_ns,
        Some("fid-1"),
        200,
        Some(same_sec_coarse)
    ));
    assert!(!row_is_fresh_for_pending(
        Some("fid-1"),
        100,
        base_ns,
        Some("fid-1"),
        0,
        Some(same_sec_coarse)
    ));
    assert!(!row_is_fresh_for_pending(
        Some("fid-1"),
        100,
        base_ns,
        Some("fid-2"),
        200,
        Some(same_sec_later_ms)
    ));
    assert!(!row_is_fresh_for_pending(
        Some("fid-1"),
        100,
        base_ns,
        Some("fid-2"),
        200,
        Some(next_sec_coarse)
    ));
    // Unchanged same file relies strictly on monotonic byte offset strictly beyond the Enter
    // fence (`row_end_offset > after_offset`) and is 100% invariant to earlier, equal, later, or
    // missing timestamps.
    assert!(row_is_fresh_for_pending(
        Some("fid-1"),
        100,
        base_ns,
        Some("fid-1"),
        150,
        Some(RowTimestamp::from_unix_ns(base_ns - 5_000_000_000, false))
    ));
    assert!(row_is_fresh_for_pending(
        Some("fid-1"),
        100,
        base_ns,
        Some("fid-1"),
        150,
        Some(prev_sec_coarse)
    ));
    assert!(row_is_fresh_for_pending(
        Some("fid-1"),
        100,
        base_ns,
        Some("fid-1"),
        150,
        Some(same_sec_earlier_ms)
    ));
    assert!(row_is_fresh_for_pending(
        Some("fid-1"),
        100,
        base_ns,
        Some("fid-1"),
        150,
        Some(same_sec_coarse)
    ));
    assert!(row_is_fresh_for_pending(
        None,
        100,
        base_ns,
        None,
        150,
        Some(same_sec_coarse)
    ));
    assert!(!row_is_fresh_for_pending(
        Some("fid-1"),
        100,
        base_ns,
        Some("fid-1"),
        100,
        Some(same_sec_coarse)
    ));
    assert!(row_is_fresh_for_pending(
        Some("fid-1"),
        100,
        base_ns,
        Some("fid-1"),
        150,
        Some(same_sec_later_ms)
    ));
    assert!(row_is_fresh_for_pending(
        Some("fid-1"),
        100,
        base_ns,
        Some("fid-1"),
        150,
        None
    ));
    assert!(!row_is_fresh_for_pending(
        Some("fid-1"),
        100,
        base_ns,
        Some("fid-1"),
        100,
        Some(same_sec_later_ms)
    ));

    let mut fence = RowIdentityFence::default();
    let exact = InputReceiptKind::exact_prompt();
    assert!(!fence.is_consumed(&exact, "row-1"));
    fence.record(&exact, "row-1".into());
    assert!(fence.is_consumed(&exact, "row-1"));
    let bus = InputReceiptKind::bus_from_ids(["m_1"]);
    assert!(!fence.is_consumed(&bus, "row-1"));
    fence.record(&bus, "row-1".into());
    assert!(fence.is_consumed(&bus, "row-1"));
}

#[test]
fn millisecond_rfc3339_timestamp_truncation_admits_same_ms_same_file_append() {
    // Baseline captured at nanosecond resolution while a harness writes a 3-digit millisecond
    // RFC 3339 timestamp (`Date.prototype.toISOString()`) in the same millisecond.
    let base_ns = parse_rfc3339_timestamp("2026-11-29T12:00:00.717450000Z")
        .unwrap()
        .unix_ns;

    let same_ms = parse_rfc3339_timestamp("2026-11-29T12:00:00.717Z").unwrap();
    assert!(same_ms.has_subsecond);
    assert_eq!(same_ms.precision_ns, 1_000_000);
    // Same-file monotonic append past EOF admits the same truncated millisecond bucket.
    assert!(same_ms.is_not_before_for_same_file_append(base_ns));
    assert!(row_is_fresh_for_pending(
        Some("fid-1"),
        100,
        base_ns,
        Some("fid-1"),
        200,
        Some(same_ms),
    ));
    // Across file rotation or without a byte-offset fence, same-ms stays strictly rejected.
    assert!(!same_ms.is_strictly_after(base_ns));
    assert!(!row_is_fresh_for_pending(
        Some("fid-1"),
        100,
        base_ns,
        Some("fid-2"),
        200,
        Some(same_ms),
    ));
    assert!(!row_is_fresh_for_pending(
        Some("fid-1"),
        100,
        base_ns,
        Some("fid-1"),
        0,
        Some(same_ms),
    ));
    // `RowTimestamp::from_millis` carries the same 1ms quantum.
    let same_ms_from_millis = RowTimestamp::from_millis((base_ns / 1_000_000) as u64);
    assert_eq!(same_ms_from_millis.precision_ns, 1_000_000);
    assert!(same_ms_from_millis.is_not_before_for_same_file_append(base_ns));
    assert!(!same_ms_from_millis.is_strictly_after(base_ns));

    // Earlier millisecond on a same-file append strictly past the byte fence is STILL admitted
    // by `row_is_fresh_for_pending` (no clock rejection), while `is_not_before_for_same_file_append`
    // still reflects raw timestamp ordering.
    let earlier_ms = parse_rfc3339_timestamp("2026-11-29T12:00:00.716Z").unwrap();
    assert!(!earlier_ms.is_not_before_for_same_file_append(base_ns));
    assert!(row_is_fresh_for_pending(
        Some("fid-1"),
        100,
        base_ns,
        Some("fid-1"),
        200,
        Some(earlier_ms),
    ));

    // Next millisecond on a rotated file is still rejected by `row_is_fresh_for_pending` without
    // independent continuity or embedded IDs.
    let next_ms = parse_rfc3339_timestamp("2026-11-29T12:00:00.718Z").unwrap();
    assert!(next_ms.is_not_before_for_same_file_append(base_ns));
    assert!(next_ms.is_strictly_after(base_ns));
    assert!(!row_is_fresh_for_pending(
        Some("fid-1"),
        100,
        base_ns,
        Some("fid-2"),
        200,
        Some(next_ms),
    ));

    // Microsecond (6 digits) and nanosecond (9 digits) quanta behave symmetrically.
    let same_us = parse_rfc3339_timestamp("2026-11-29T12:00:00.717450Z").unwrap();
    assert_eq!(same_us.precision_ns, 1_000);
    assert!(same_us.is_not_before_for_same_file_append(base_ns + 500));
    assert!(!same_us.is_strictly_after(base_ns + 500));

    let same_ns = parse_rfc3339_timestamp("2026-11-29T12:00:00.717450000Z").unwrap();
    assert_eq!(same_ns.precision_ns, 1);
    assert!(!same_ns.is_not_before_for_same_file_append(base_ns));
    assert!(same_ns.is_not_before_for_same_file_append(base_ns - 1));
}

#[test]
fn enter_fence_refresh_blocks_pre_enter_same_ms_append_and_preserves_rotation() {
    let base_ns = parse_rfc3339_timestamp("2026-11-29T12:00:00.717450000Z")
        .unwrap()
        .unix_ns;
    let same_ms = parse_rfc3339_timestamp("2026-11-29T12:00:00.717Z").unwrap();

    // Registration saw fid-1 at offset 100; a matching row appended during paste moved EOF to 220
    // before Enter. Refreshing at Enter advances the monotonic offset to 220 so the pre-Enter
    // same-ms row at offset 220 is rejected while a post-Enter same-ms row at 340 is accepted.
    let mut file_id = Some("fid-1".to_string());
    let mut after_offset = 100u64;
    refresh_transcript_fence_at_enter(&mut file_id, &mut after_offset, Some("fid-1"), 220);
    assert_eq!(file_id.as_deref(), Some("fid-1"));
    assert_eq!(after_offset, 220);
    assert!(!row_is_fresh_for_pending(
        file_id.as_deref(),
        after_offset,
        base_ns,
        Some("fid-1"),
        220,
        Some(same_ms),
    ));
    assert!(row_is_fresh_for_pending(
        file_id.as_deref(),
        after_offset,
        base_ns,
        Some("fid-1"),
        340,
        Some(same_ms),
    ));

    // Same-file truncation must never move the fence backwards.
    refresh_transcript_fence_at_enter(&mut file_id, &mut after_offset, Some("fid-1"), 150);
    assert_eq!(after_offset, 220);

    // Rotation before Enter pins the new file identity and its pre-Enter EOF, while a subsequent
    // post-Enter rotation to fid-3 still requires strict `>` timestamp freshness.
    refresh_transcript_fence_at_enter(&mut file_id, &mut after_offset, Some("fid-2"), 90);
    assert_eq!(file_id.as_deref(), Some("fid-2"));
    assert_eq!(after_offset, 90);
    assert!(!row_is_fresh_for_pending(
        file_id.as_deref(),
        after_offset,
        base_ns,
        Some("fid-2"),
        90,
        Some(same_ms),
    ));
    assert!(!row_is_fresh_for_pending(
        file_id.as_deref(),
        after_offset,
        base_ns,
        Some("fid-3"),
        120,
        Some(same_ms),
    ));

    // Missing file at Enter clears stale identity/offset so any newly created post-Enter file
    // enforces strict `>` timestamp freshness.
    refresh_transcript_fence_at_enter(&mut file_id, &mut after_offset, None, 0);
    assert_eq!(file_id, None);
    assert_eq!(after_offset, 0);
    assert!(!row_is_fresh_for_pending(
        file_id.as_deref(),
        after_offset,
        base_ns,
        Some("fid-4"),
        50,
        Some(same_ms),
    ));
}
