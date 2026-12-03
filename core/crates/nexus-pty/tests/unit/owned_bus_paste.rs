    #[test]
    fn agy_hidden_hardware_cursor_on_timer_row_preserves_composer_focus() {
        let border = "─".repeat(80);
        let frame = format!(
            "\x1b[?25l\x1b[2J\x1b[H● transcript line\r\n{border}\r\n> \x1b[7m \x1b[27m\r\n{border}\r\n? for shortcuts · subagent 5m22s"
        );
        let mut screen = nexus_mux::MuxScreen::new(80, 24, 0);
        let _ = screen.feed(frame.as_bytes());
        assert!(!screen.cursor_visible());
        assert_eq!(screen.cursor_position().0, 4);
        assert!(TuiSubmitStrategy::Antigravity.composer_has_focus(&screen));

        let with_footer_badge = format!(
            "\x1b[?25l\x1b[2J\x1b[H● transcript line\r\n{border}\r\n> \x1b[7mA\x1b[27muto mode\r\n{border}\r\n\x1b[7mAUTO\x1b[27m · 6m16s"
        );
        let mut badge_screen = nexus_mux::MuxScreen::new(80, 24, 0);
        let _ = badge_screen.feed(with_footer_badge.as_bytes());
        assert!(TuiSubmitStrategy::Antigravity.composer_has_focus(&badge_screen));
    }

    #[test]
    fn agy_focus_rejects_visible_cursor_outside_composer_blocking_dialog_and_picker() {
        let border = "─".repeat(80);
        let visible_outside = format!(
            "\x1b[?25h\x1b[2J\x1b[H● transcript line\r\n{border}\r\n> \r\n{border}\r\n? for shortcuts\x1b[5;1H"
        );
        let mut visible_screen = nexus_mux::MuxScreen::new(80, 24, 0);
        let _ = visible_screen.feed(visible_outside.as_bytes());
        assert!(visible_screen.cursor_visible());
        assert!(!TuiSubmitStrategy::Antigravity.composer_has_focus(&visible_screen));

        let visible_inside = format!(
            "\x1b[?25h\x1b[2J\x1b[H● transcript line\r\n{border}\r\n> \r\n{border}\r\n? for shortcuts\x1b[3;3H"
        );
        let mut inside_screen = nexus_mux::MuxScreen::new(80, 24, 0);
        let _ = inside_screen.feed(visible_inside.as_bytes());
        assert!(TuiSubmitStrategy::Antigravity.composer_has_focus(&inside_screen));

        let dialog_open = format!(
            "\x1b[?25l\x1b[2J\x1b[H{border}\r\n> \x1b[7m \x1b[27m\r\n{border}\r\nAllow this command?\r\n  1. Allow\r\n  2. Deny"
        );
        let mut dialog_screen = nexus_mux::MuxScreen::new(80, 24, 0);
        let _ = dialog_screen.feed(dialog_open.as_bytes());
        assert!(!TuiSubmitStrategy::Antigravity.composer_has_focus(&dialog_screen));

        let picker_below = format!(
            "\x1b[?25l\x1b[2J\x1b[H{border}\r\n> /model\r\n{border}\r\n\x1b[7m  gemini-2.5-pro\x1b[27m\r\n  gemini-2.5-flash"
        );
        let mut picker_screen = nexus_mux::MuxScreen::new(80, 24, 0);
        let _ = picker_screen.feed(picker_below.as_bytes());
        assert!(!TuiSubmitStrategy::Antigravity.composer_has_focus(&picker_screen));

        let picker_above = format!(
            "\x1b[?25l\x1b[2J\x1b[H\x1b[7m  Select model: gemini-2.5-pro\x1b[27m\r\n  gemini-2.5-flash\r\n{border}\r\n> \r\n{border}\r\n? for shortcuts"
        );
        let mut above_screen = nexus_mux::MuxScreen::new(80, 24, 0);
        let _ = above_screen.feed(picker_above.as_bytes());
        assert!(!TuiSubmitStrategy::Antigravity.composer_has_focus(&above_screen));

        let no_cursor_evidence = format!(
            "\x1b[?25l\x1b[2J\x1b[H{border}\r\n> \r\n{border}\r\n? for shortcuts"
        );
        let mut bare_screen = nexus_mux::MuxScreen::new(80, 24, 0);
        let _ = bare_screen.feed(no_cursor_evidence.as_bytes());
        assert!(!TuiSubmitStrategy::Antigravity.composer_has_focus(&bare_screen));

        let mut buried_setup = format!("\x1b[?25l\x1b[2J\x1b[H{border}\r\n> \x1b[7m \x1b[27m\r\n{border}\r\n");
        for i in 1..=14 {
            buried_setup.push_str(&format!("setup line {i}\r\n"));
        }
        buried_setup.push_str("Sign in to continue\r\nOpen browser to authenticate");
        let mut setup_screen = nexus_mux::MuxScreen::new(80, 24, 0);
        let _ = setup_screen.feed(buried_setup.as_bytes());
        assert!(!TuiSubmitStrategy::Antigravity.prompt_rendered(&setup_screen.full_text()));
        assert!(!TuiSubmitStrategy::Antigravity.composer_has_focus(&setup_screen));
    }

    #[test]
    fn caret_prompt_accepts_nbsp_and_grants_focus_with_hidden_cursor() {
        assert!(is_caret_prompt_line(">"));
        assert!(is_caret_prompt_line("> hello"));
        assert!(is_caret_prompt_line(">\u{a0}"));
        assert!(is_caret_prompt_line(">\u{a0}hello"));
        assert!(!is_caret_prompt_line(">hello"));

        let border = "─".repeat(80);
        let frame = format!(
            "\x1b[?25l\x1b[2J\x1b[H{border}\r\n>\u{a0}\x1b[7m \x1b[27m\r\n{border}\r\nsubagent 5m22s"
        );
        let mut screen = nexus_mux::MuxScreen::new(80, 24, 0);
        let _ = screen.feed(frame.as_bytes());
        assert!(TuiSubmitStrategy::Antigravity.composer_has_focus(&screen));

        let nbsp_hint_frame = format!(
            "\x1b[2J\x1b[H{border}\r\n>\u{a0}\x1b[90mAuto mode: edits & safe commands auto-approved (shift+tab to cycle)\x1b[0m\r\n{border}\r\n\x1b[90m? for shortcuts\x1b[0m"
        );
        let mut hint_screen = nexus_mux::MuxScreen::new(80, 24, 0);
        let _ = hint_screen.feed(nbsp_hint_frame.as_bytes());
        assert_eq!(agy_mode_hint_row(&hint_screen), Some(1));
    }
