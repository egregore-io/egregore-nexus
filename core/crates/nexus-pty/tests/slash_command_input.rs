use nexus_pty::SlashCommandStep;

#[test]
fn only_writes_to_the_exact_visible_composer_and_submits_once() {
    let screen = "history\n────────────────\n❯\n────────────────\n? for shortcuts";
    let draft = screen.replace('❯', "❯ /model opus");
    let dialog = format!("{screen}\nSwitch model?\n❯ Yes, switch");
    let mut writes = Vec::new();
    for (step, content, expected) in [
        (SlashCommandStep::Stage, screen, true),
        (SlashCommandStep::Submit, screen, false),
        (SlashCommandStep::Submit, draft.as_str(), true),
        (SlashCommandStep::Submit, dialog.as_str(), false),
        (SlashCommandStep::Stage, dialog.as_str(), false),
    ] {
        assert_eq!(
            step.write_if_matching(content, "/model opus", |bytes| {
                writes.push(bytes.to_vec());
                Ok(())
            })
            .unwrap(),
            expected
        );
    }
    assert_eq!(writes, [b"/model opus".to_vec(), b"\r".to_vec()]);
}
