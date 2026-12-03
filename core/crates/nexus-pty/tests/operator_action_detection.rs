use nexus_pty::{
    codex_prompt_rendered, detect_codex_setup_screen, headed_operator_action_deferred_error,
    parse_headed_operator_action_deferred, parse_headed_pre_entry_deferred, TuiSubmitStrategy,
    WAITING_FOR_SETUP,
};

#[test]
fn detects_antigravity_and_claude_sign_in_screens_when_prompt_not_rendered() {
    let agy_screens = [
        "Antigravity CLI\n\nPlease sign in to continue.\nOpen https://accounts.google.com/o/oauth2/auth\n",
        "Sign in with Google\nEnter authorization code:\n",
        "Authentication required\nLogin required to access workspace\n",
        "  Sign in  \nPress Enter to open browser\n",
    ];
    for screen in agy_screens {
        assert_eq!(
            TuiSubmitStrategy::Antigravity.detect_operator_action(screen),
            Some(WAITING_FOR_SETUP),
            "Antigravity sign-in screen must trigger operator action: {screen:?}"
        );
    }

    let claude_screens = [
        "Welcome to Claude Code\n\nSelect login method:\n❯ 1. Claude account with subscription\n  2. Anthropic Console account\n",
        "Opening https://claude.ai/oauth/authorize ...\nPaste code here if prompted >\n",
        "Not logged in.\nPlease run /login to authenticate your account.\n",
        "Login required\nVisit console.anthropic.com\n",
    ];
    for screen in claude_screens {
        assert!(
            !TuiSubmitStrategy::Claude.prompt_rendered(screen),
            "Claude sign-in screen must NOT false-positive as prompt_rendered: {screen:?}"
        );
        assert_eq!(
            TuiSubmitStrategy::Claude.detect_operator_action(screen),
            Some(WAITING_FOR_SETUP),
            "Claude sign-in screen must trigger operator action: {screen:?}"
        );
    }
}

#[test]
fn detects_claude_theme_picker_folder_trust_and_not_logged_in_footer_before_blocking_dialog() {
    // Exact screenshot text from claude-onboarding-after-resume-20261129.jpg
    let theme_picker = "\
Welcome to Claude Code v2.1.328

Let's get started.

Choose the text style that looks best with your terminal
To change this later, run /theme

  Auto (match terminal)
❯ ✔ Dark mode
  Light mode
  Dark mode (colorblind-friendly)
  Light mode (colorblind-friendly)
  Dark mode (ANSI colors only)
  Light mode (ANSI colors only)

──────────────────────────────────────────
1  function greet() {
2 -  console.log(\"Hello, World!\");
2 +  console.log(\"Hello, Claude!\");
3  }
──────────────────────────────────────────
Syntax theme: Monokai Extended (ctrl+t to disable)
";
    assert!(
        !TuiSubmitStrategy::Claude.prompt_rendered(theme_picker),
        "Claude theme picker must NOT false-positive as prompt_rendered"
    );
    assert_eq!(
        TuiSubmitStrategy::Claude.detect_operator_action(theme_picker),
        Some(WAITING_FOR_SETUP),
        "Claude theme picker must detect WAITING_FOR_SETUP"
    );

    // Cursor moved off the checked item (no `✔` glyph)
    let theme_picker_unchecked = theme_picker
        .replace("❯ ✔ Dark mode", "  ✔ Dark mode")
        .replace("  Light mode\n", "❯ Light mode\n");
    assert!(
        !TuiSubmitStrategy::Claude.prompt_rendered(&theme_picker_unchecked),
        "Claude theme picker with moved cursor must NOT false-positive as prompt_rendered"
    );
    assert_eq!(
        TuiSubmitStrategy::Claude.detect_operator_action(&theme_picker_unchecked),
        Some(WAITING_FOR_SETUP)
    );

    // Claude folder trust screen (has numbered option list `❯ 1.` / `2.`)
    let folder_trust = "\
Quick safety check: Is this a project you created or one you trust?

Do you trust the files in this folder?
/home/user/workspace

❯ 1. Yes, I trust this folder
  2. No, exit
";
    assert!(
        !TuiSubmitStrategy::Claude.prompt_rendered(folder_trust),
        "Claude folder trust screen must NOT false-positive as prompt_rendered"
    );
    assert_eq!(
        TuiSubmitStrategy::Claude.detect_operator_action(folder_trust),
        Some(WAITING_FOR_SETUP),
        "Claude folder trust screen must detect WAITING_FOR_SETUP before blocking_dialog"
    );
    assert_eq!(
        TuiSubmitStrategy::Antigravity.detect_operator_action(folder_trust),
        Some(WAITING_FOR_SETUP),
        "Antigravity must also detect folder trust as WAITING_FOR_SETUP"
    );

    // Claude composer box with "Not logged in · Please run /login" in the footer
    let not_logged_in_footer = concat!(
        "──────────────────────────────────────────\n",
        "❯ \n",
        "──────────────────────────────────────────\n",
        "Not logged in · Please run /login\n",
    );
    assert!(
        !TuiSubmitStrategy::Claude.prompt_rendered(not_logged_in_footer),
        "Claude composer with 'Not logged in · Please run /login' footer must NOT be prompt_rendered"
    );
    assert_eq!(
        TuiSubmitStrategy::Claude.detect_operator_action(not_logged_in_footer),
        Some(WAITING_FOR_SETUP),
        "Claude 'Not logged in · Please run /login' footer must detect WAITING_FOR_SETUP"
    );
}

#[test]
fn detects_codex_setup_and_trust_screens_without_false_positives() {
    let codex_screens = [
        "Welcome to Codex\nSign in with ChatGPT\nProvide your own API key\n",
        "Select a sign-in method:\n› 1. Sign in with ChatGPT\n  2. Provide your own API key\n",
        "Select a sign-in method:\n1. Sign in with OpenAI\n2. Provide your own API key\n",
        "Open https://auth.openai.com/oauth/authorize in your browser\n",
        "Do you trust the contents of this directory?\n› 1. Yes, continue\n  2. No, quit\n",
    ];
    for screen in codex_screens {
        assert!(
            !codex_prompt_rendered(screen),
            "Codex setup/menu screen must NOT false-positive as codex_prompt_rendered: {screen:?}"
        );
        assert_eq!(
            detect_codex_setup_screen(screen),
            Some(WAITING_FOR_SETUP),
            "Codex setup screen must detect WAITING_FOR_SETUP: {screen:?}"
        );
    }

    let codex_normal = "OpenAI Codex (v0.1.0)\n\n› \n? for shortcuts   100% context left\n";
    assert!(codex_prompt_rendered(codex_normal));
    assert_eq!(detect_codex_setup_screen(codex_normal), None);

    // Scrollback mentioning Codex sign-in / trust words above a rendered Codex composer must NOT
    // false-positive as a setup screen.
    let codex_scrollback_ready = concat!(
        "Assistant: Earlier we discussed Sign in with ChatGPT, auth.openai.com, and\n",
        "Do you trust the contents of this directory? onboarding screens.\n",
        "› \n",
        "? for shortcuts   98% context left\n",
    );
    assert!(
        codex_prompt_rendered(codex_scrollback_ready),
        "rendered Codex composer with sign-in scrollback must be codex_prompt_rendered"
    );
    assert_eq!(
        detect_codex_setup_screen(codex_scrollback_ready),
        None,
        "rendered Codex composer must NEVER false-positive on sign-in words in scrollback"
    );
}

#[test]
fn rendered_prompt_with_sign_in_scrollback_never_false_positives() {
    let agy_ready = "\
Assistant: Earlier you asked why accounts.google.com showed Please sign in.
User: Got it, Login required and Enter authorization code are handled now.
──────────────────────────────
> 
──────────────────────────────
";
    assert!(TuiSubmitStrategy::Antigravity.prompt_rendered(agy_ready));
    assert_eq!(
        TuiSubmitStrategy::Antigravity.detect_operator_action(agy_ready),
        None,
        "rendered Antigravity prompt must NEVER false-positive on sign-in words in scrollback"
    );

    let claude_ready = "\
Assistant: Tell the operator to run /login or Select login method at claude.ai/oauth.
User: Thanks, sign in works now.
❯ 
";
    assert!(TuiSubmitStrategy::Claude.prompt_rendered(claude_ready));
    assert_eq!(
        TuiSubmitStrategy::Claude.detect_operator_action(claude_ready),
        None,
        "rendered Claude prompt must NEVER false-positive on sign-in words in scrollback"
    );

    let claude_bordered_ready = concat!(
        "Assistant: Earlier you saw Not logged in · Please run /login in the onboarding screenshot.\n",
        "──────────────────────────────────────────\n",
        "❯ \n",
        "──────────────────────────────────────────\n",
        "⏵⏵ bypass permissions on (shift+tab to cycle)\n",
    );
    assert!(TuiSubmitStrategy::Claude.prompt_rendered(claude_bordered_ready));
    assert_eq!(
        TuiSubmitStrategy::Claude.detect_operator_action(claude_bordered_ready),
        None,
        "rendered bordered Claude prompt must NEVER false-positive on scrollback mentioning Not logged in"
    );
}

#[test]
fn ordinary_startup_screens_do_not_trigger_operator_action() {
    let startup_screens = [
        "Antigravity v1.0\nLoading workspace...\nInitializing plugins...\n",
        "Claude Code v2.1\nLoading workspace...\nConnecting to MCP servers...\n",
    ];
    for screen in startup_screens {
        assert_eq!(
            TuiSubmitStrategy::Antigravity.detect_operator_action(screen),
            None,
            "normal startup screen must not trigger agy operator action: {screen:?}"
        );
        assert_eq!(
            TuiSubmitStrategy::Claude.detect_operator_action(screen),
            None,
            "normal startup screen must not trigger claude operator action: {screen:?}"
        );
    }
}

#[test]
fn operator_action_deferred_prefix_round_trips_distinct_from_pre_entry_deferred() {
    let encoded = headed_operator_action_deferred_error(WAITING_FOR_SETUP);
    assert_eq!(
        parse_headed_operator_action_deferred(&encoded),
        Some("operator action required: waiting for setup")
    );
    assert_eq!(
        parse_headed_pre_entry_deferred(&encoded),
        None,
        "operator-action deferred error must be distinct from generic pre-entry deferred"
    );
}
