use nexus::daemon::app::inspect_headed_setup_screen_text;
use nexus::daemon::auth_sign_in::{
    default_sign_in_command, detect_sign_in_required, sign_in_dedupe_key,
};
use nexus::daemon::pty_supervisor::{setup_screen_kind_for_headed, SetupScreenKind};
use nexus_contracts::SessionId;
use nexus_harness_core::HeadedRuntimeKind;
use nexus_pty::TuiSubmitStrategy;

#[test]
fn setup_screen_kind_maps_all_six_headed_harnesses() {
    assert_eq!(
        setup_screen_kind_for_headed(HeadedRuntimeKind::ClaudeNative, Some("claude")),
        SetupScreenKind::Tui(TuiSubmitStrategy::Claude)
    );
    assert_eq!(
        setup_screen_kind_for_headed(HeadedRuntimeKind::AntigravityNative, Some("agy")),
        SetupScreenKind::Tui(TuiSubmitStrategy::Antigravity)
    );
    assert_eq!(
        setup_screen_kind_for_headed(HeadedRuntimeKind::CodexAppServer, Some("codex")),
        SetupScreenKind::AppServerTerminal
    );
    assert_eq!(
        setup_screen_kind_for_headed(HeadedRuntimeKind::OpenCodePlugin, Some("opencode")),
        SetupScreenKind::OpenCode
    );
    assert_eq!(
        setup_screen_kind_for_headed(HeadedRuntimeKind::HermesGateway, Some("hermes")),
        SetupScreenKind::Hermes
    );
    assert_eq!(
        setup_screen_kind_for_headed(HeadedRuntimeKind::Screen, Some("pi")),
        SetupScreenKind::Pi
    );
    assert_eq!(
        setup_screen_kind_for_headed(HeadedRuntimeKind::Screen, Some("other")),
        SetupScreenKind::None
    );
}

#[test]
fn opencode_hermes_and_pi_setup_screens_detect_and_clear_cleanly() {
    // OpenCode: setup screen -> (true, false); ready screen -> (false, true); false-positive guard.
    let oc_setup = "OpenCode\nConnect a provider to continue.\nVisit https://opencode.ai/device and enter code ABCD-1234";
    assert_eq!(
        inspect_headed_setup_screen_text(SetupScreenKind::OpenCode, oc_setup),
        (true, false)
    );
    let oc_req = detect_sign_in_required(
        "opencode",
        &SessionId("s_oc".into()),
        None,
        Some("acc_oc"),
        Some(oc_setup),
        None,
        None,
    )
    .expect("opencode setup screen should trigger sign-in requirement");
    assert_eq!(oc_req.command, "opencode auth login");
    assert_eq!(
        oc_req.sign_in_url.as_deref(),
        Some("https://opencode.ai/device")
    );
    assert_eq!(oc_req.device_code.as_deref(), Some("ABCD-1234"));

    let oc_ready = "OpenCode v0.2\nAsk anything...\nctrl+p commands  tab agents";
    assert_eq!(
        inspect_headed_setup_screen_text(SetupScreenKind::OpenCode, oc_ready),
        (false, true)
    );
    let oc_coding_mention =
        "Discussing token expired handling in auth.rs\nAsk anything...\nctrl+p commands";
    assert_eq!(
        inspect_headed_setup_screen_text(SetupScreenKind::OpenCode, oc_coding_mention),
        (false, true)
    );

    // Hermes: setup screen -> (true, false); transient signing-in -> (false, false); ready -> (false, true).
    let hermes_setup =
        "Hermes CLI\nNot logged in. Run `hermes login` or visit https://hermes.example.com/auth\nEnter code WXYZ-5678";
    assert_eq!(
        inspect_headed_setup_screen_text(SetupScreenKind::Hermes, hermes_setup),
        (true, false)
    );
    let hermes_req = detect_sign_in_required(
        "hermes",
        &SessionId("s_hermes".into()),
        None,
        None,
        Some(hermes_setup),
        None,
        None,
    )
    .expect("hermes setup screen should trigger sign-in requirement");
    assert_eq!(hermes_req.command, "hermes login");
    assert_eq!(hermes_req.device_code.as_deref(), Some("WXYZ-5678"));

    assert_eq!(
        inspect_headed_setup_screen_text(SetupScreenKind::Hermes, "Signing in... please wait"),
        (false, false)
    );
    assert_eq!(
        inspect_headed_setup_screen_text(SetupScreenKind::Hermes, "Hermes ready\n❯ "),
        (false, true)
    );

    // pi: setup screen -> (true, false); ready -> (false, true); command is `pi login`.
    let pi_setup =
        "pi\nAuthentication required. Please run /login or visit https://auth.pi.example.com/device\nDevice code: QWER-8765";
    assert_eq!(
        inspect_headed_setup_screen_text(SetupScreenKind::Pi, pi_setup),
        (true, false)
    );
    let pi_req = detect_sign_in_required(
        "pi",
        &SessionId("s_pi".into()),
        None,
        None,
        Some(pi_setup),
        None,
        None,
    )
    .expect("pi setup screen should trigger sign-in requirement");
    assert_eq!(pi_req.command, "pi login");
    assert_eq!(default_sign_in_command("pi"), "pi login");
    assert_eq!(
        pi_req.sign_in_url.as_deref(),
        Some("https://auth.pi.example.com/device")
    );
    assert_eq!(pi_req.device_code.as_deref(), Some("QWER-8765"));

    assert_eq!(
        inspect_headed_setup_screen_text(SetupScreenKind::Pi, "pi session\n> "),
        (false, true)
    );
    assert_eq!(
        inspect_headed_setup_screen_text(
            SetupScreenKind::Pi,
            "Fixed login required test case\n> "
        ),
        (false, true)
    );
}

#[test]
fn tui_menu_cursors_and_exit_footers_do_not_mask_setup_screens() {
    // Regression for r1: highlighted TUI menu options (`❯ Anthropic`, `> Anthropic`) and
    // `Press Ctrl+C to exit` wizard footers must still classify as setup screens `(true, false)`.
    let oc_picker = "OpenCode\nConnect a provider\n❯ Anthropic\n  OpenAI\n  Google";
    assert_eq!(
        inspect_headed_setup_screen_text(SetupScreenKind::OpenCode, oc_picker),
        (true, false)
    );

    let hermes_picker = "Hermes Setup\nSelect a provider\n> Anthropic\n  OpenAI\nPress Ctrl+C to exit";
    assert_eq!(
        inspect_headed_setup_screen_text(SetupScreenKind::Hermes, hermes_picker),
        (true, false)
    );

    let pi_picker =
        "pi\nAuthentication required. Select a provider\n❯ Anthropic\n  OpenAI\nPress Ctrl+C to exit";
    assert_eq!(
        inspect_headed_setup_screen_text(SetupScreenKind::Pi, pi_picker),
        (true, false)
    );
}

#[test]
fn dedupe_key_canonicalizes_antigravity_and_claude_code() {
    let sid = SessionId("s_1".into());
    assert_eq!(
        sign_in_dedupe_key("antigravity", Some("acc_123"), &sid),
        "sign-in:agy:acc_123"
    );
    assert_eq!(
        sign_in_dedupe_key("agy", Some("acc_123"), &sid),
        "sign-in:agy:acc_123"
    );
    assert_eq!(
        sign_in_dedupe_key("claude-code", Some("acc_456"), &sid),
        "sign-in:claude:acc_456"
    );
}
