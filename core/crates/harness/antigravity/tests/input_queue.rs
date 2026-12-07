use nexus_harness_antigravity::native::input_queue::{
    native_queue_entries, native_queue_screen_state, queue_entry_shows, queued_entries_showing,
    send_now_available,
};

const BORDER: &str = "────────────────────────────────────────";

fn screen(rows: &[&str]) -> String {
    rows.join("\n")
}

#[test]
fn reads_queue_rows_directly_above_the_composer() {
    let s = screen(&[
        "● Ran 3 commands",
        " Running command...",
        "▸ peeta please use subagents for now",
        "▸ <nexus-batch dms=\"1\" thread=\"0\">... (alt+m to send immediately)",
        BORDER,
        "> ",
        BORDER,
    ]);
    let entries = native_queue_entries(&s);
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].preview, "peeta please use subagents for now");
    assert!(!entries[0].truncated && !entries[0].send_now);
    assert_eq!(entries[1].preview, "<nexus-batch dms=\"1\" thread=\"0\">");
    assert!(entries[1].truncated && entries[1].send_now);
    assert!(send_now_available(&s));
    assert!(queue_entry_shows(
        &entries[1],
        "<nexus-batch dms=\"1\" thread=\"0\">\nhello\n</nexus-batch>"
    ));
    assert!(queue_entry_shows(
        &entries[0],
        "peeta please use subagents for now"
    ));
    assert!(!queue_entry_shows(&entries[0], "peeta please"));
}

#[test]
fn transcript_rows_with_the_same_shape_are_not_queue_entries() {
    let s = screen(&[
        "▸ quoted in the transcript (alt+m to send immediately)",
        "● Thought for 2s",
        BORDER,
        "> ",
        BORDER,
    ]);
    assert!(native_queue_entries(&s).is_empty());
    assert!(!send_now_available(&s));
}

#[test]
fn soft_wrapped_entry_is_joined() {
    let s = screen(&[
        "▸ a long queued message that wraps",
        "  onto the next row (alt+m to send immediately)",
        "",
        BORDER,
        "> draft",
        BORDER,
    ]);
    let entries = native_queue_entries(&s);
    assert_eq!(entries.len(), 1);
    assert!(entries[0].send_now);
    assert!(queue_entry_shows(
        &entries[0],
        "a long queued message that wraps onto the next row"
    ));
    assert_eq!(
        queued_entries_showing(&s, "a long queued message that wraps onto the next row"),
        1
    );
}

#[test]
fn detects_sending_to_agent_footer_without_corrupting_last_entry_preview() {
    let s = screen(&[
        "○ Running (sleep 18)",
        "▸ TRAY_ITEM_1: reply ACK_1",
        "▸ TRAY_ITEM_2: reply ACK_2",
        "▸ TRAY_ITEM_3: reply ACK_3",
        "  ⎿  Sending to agent...",
        BORDER,
        "> ",
        BORDER,
    ]);
    let state = native_queue_screen_state(&s);
    assert!(state.sending);
    assert_eq!(state.entries.len(), 3);
    assert_eq!(state.entries[0].preview, "TRAY_ITEM_1: reply ACK_1");
    assert_eq!(state.entries[1].preview, "TRAY_ITEM_2: reply ACK_2");
    assert_eq!(state.entries[2].preview, "TRAY_ITEM_3: reply ACK_3");
    assert!(!send_now_available(&s));
}
