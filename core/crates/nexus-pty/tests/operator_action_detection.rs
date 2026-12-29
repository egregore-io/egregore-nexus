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

#[test]
fn detects_agy_claude_and_codex_quota_screens_with_reset_time() {
    use nexus_pty::{detect_codex_quota_screen, extract_quota_reset_hint};

    // (1) Antigravity (agy) bare quota-limit prompt with reset duration.
    let agy_quota_bare = concat!(
        "You have exhausted your capacity on this model.\n",
        "Your quota will reset after 4h 32m 10s.\n",
        "\n",
        "  1. Keep waiting\n",
        "  2. Switch model\n",
        "  3. Cancel\n",
    );
    let hit = TuiSubmitStrategy::Antigravity
        .detect_quota_exhausted(agy_quota_bare)
        .expect("must detect agy bare quota screen");
    assert_eq!(hit.reason, "quota_exhausted");
    assert_eq!(hit.reset_at.as_deref(), Some("in 4h 32m 10s"));
    assert!(
        !TuiSubmitStrategy::Antigravity.prompt_or_busy_queue_ready(agy_quota_bare),
        "agy quota screen must never report prompt_or_busy_queue_ready"
    );

    // (2) Antigravity (agy) boxed quota picker dialog where `> 1. Switch model` sits between rules.
    let agy_quota_boxed = concat!(
        "──────────────────────────────────────────\n",
        "You have reached your model quota limit.\n",
        "Your quota will reset in 3h 45m.\n",
        "> 1. Switch model\n",
        "  2. Wait for quota reset\n",
        "──────────────────────────────────────────\n",
        "Enter to select · Esc to cancel\n",
    );
    let boxed_hit = TuiSubmitStrategy::Antigravity
        .detect_quota_exhausted(agy_quota_boxed)
        .expect("must detect agy boxed quota picker");
    assert_eq!(boxed_hit.reason, "quota_exhausted");
    assert_eq!(boxed_hit.reset_at.as_deref(), Some("in 3h 45m"));
    assert!(
        !TuiSubmitStrategy::Antigravity.prompt_or_busy_queue_ready(agy_quota_boxed),
        "agy boxed quota picker must never report prompt_or_busy_queue_ready"
    );

    // (3) Antigravity quota screen without an explicit reset time.
    let agy_quota_no_reset = "Model quota limit reached.\nSwitch model or try again later.\n";
    let no_reset_hit = TuiSubmitStrategy::Antigravity
        .detect_quota_exhausted(agy_quota_no_reset)
        .expect("must detect agy quota screen even without reset time");
    assert_eq!(no_reset_hit.reason, "quota_exhausted");
    assert_eq!(no_reset_hit.reset_at, None);

    // (4) Claude Code usage-limit prompt with timezone reset time.
    let claude_quota = concat!(
        "You've hit your limit · resets 5pm (Asia/Manila)\n",
        "\n",
        "❯ 1. Stop and wait for limit to reset\n",
        "  2. Switch to Extra Usage\n",
        "Enter to confirm · Esc to cancel\n",
    );
    let claude_hit = TuiSubmitStrategy::Claude
        .detect_quota_exhausted(claude_quota)
        .expect("must detect Claude usage-limit prompt");
    assert_eq!(claude_hit.reason, "quota_exhausted");
    assert_eq!(claude_hit.reset_at.as_deref(), Some("5pm (Asia/Manila)"));

    // (5) Codex usage-limit prompt with clock reset time.
    let codex_quota = concat!(
        "You've hit your usage limit. Try again at 4:30 PM.\n",
        "Upgrade to Pro to continue.\n",
    );
    let codex_hit =
        detect_codex_quota_screen(codex_quota).expect("must detect Codex usage-limit prompt");
    assert_eq!(codex_hit.reason, "quota_exhausted");
    assert_eq!(codex_hit.reset_at.as_deref(), Some("at 4:30 PM"));

    // Reset hint sanitization ignores ordinary prose like "resets the cache".
    assert_eq!(
        extract_quota_reset_hint("This command resets the cache."),
        None
    );
}

#[test]
fn rendered_prompt_with_quota_scrollback_never_false_positives() {
    use nexus_pty::detect_codex_quota_screen;

    let agy_ready = concat!(
        "Assistant: Earlier rover hit RESOURCE_EXHAUSTED and Quota limit reached (resets in 4h).\n",
        "User: Good, let's fix the detector now.\n",
        "──────────────────────────────────────────\n",
        "> Auto mode: Ask for review as needed (shift+tab to cycle)\n",
        "──────────────────────────────────────────\n",
        "? for shortcuts\n",
    );
    assert!(TuiSubmitStrategy::Antigravity.prompt_rendered(agy_ready));
    assert_eq!(
        TuiSubmitStrategy::Antigravity.detect_quota_exhausted(agy_ready),
        None,
        "normal agy prompt with quota scrollback must never false-positive"
    );

    let claude_ready = concat!(
        "Assistant: Claude shows You've hit your limit · resets 5pm (Asia/Manila) when exhausted.\n",
        "──────────────────────────────────────────\n",
        "❯ \n",
        "──────────────────────────────────────────\n",
        "⏵⏵ bypass permissions on (shift+tab to cycle)\n",
    );
    assert!(TuiSubmitStrategy::Claude.prompt_rendered(claude_ready));
    assert_eq!(
        TuiSubmitStrategy::Claude.detect_quota_exhausted(claude_ready),
        None,
        "normal Claude prompt with quota scrollback must never false-positive"
    );

    let codex_ready = concat!(
        "Assistant: Codex shows You've hit your usage limit. Try again at 4:30 PM.\n",
        "› \n",
        "  gpt-5.4 · 90% context left · ? for shortcuts\n",
    );
    assert_eq!(
        detect_codex_quota_screen(codex_ready),
        None,
        "normal Codex prompt with quota scrollback must never false-positive"
    );

    let opencode_quota = concat!(
        "Provider error: Daily limit reached for this account.\n",
        "Quota resets at 5:09 AM.\n",
    );
    let oc_hit = nexus_pty::detect_opencode_quota_screen(opencode_quota)
        .expect("OpenCode quota limit screen must be detected");
    assert_eq!(oc_hit.reason, "quota_exhausted");
    assert_eq!(oc_hit.reset_at.as_deref(), Some("at 5:09 AM"));

    let opencode_ready = concat!(
        "Assistant: Earlier we saw Daily limit reached and Quota resets at 5:09 AM.\n",
        "User: Great, continue.\n",
        "──────────────────────────────────────────\n",
        "Ask anything...\n",
        "tab agents · ctrl+p commands\n",
    );
    assert_eq!(
        nexus_pty::detect_opencode_quota_screen(opencode_ready),
        None,
        "live OpenCode prompt with quota scrollback must never false-positive"
    );

    // Real Antigravity usage-limit screen with non-standard footer (where prompt_rendered
    // returns false with agy_unknown_footer) and wall-clock reset time "resets 5:09 AM".
    let agy_real_limit = concat!(
        "You have reached your quota limit for gemini-4-neon-medium.\n",
        "Quota resets 5:09 AM.\n",
        "──────────────────────────────────────────\n",
        "Switch model or wait for quota reset\n",
    );
    assert!(!TuiSubmitStrategy::Antigravity.prompt_rendered(agy_real_limit));
    let agy_real_hit = TuiSubmitStrategy::Antigravity
        .detect_quota_exhausted(agy_real_limit)
        .expect("Antigravity limit screen with wall-clock reset time must be detected");
    assert_eq!(agy_real_hit.reason, "quota_exhausted");
    assert_eq!(agy_real_hit.reset_at.as_deref(), Some("5:09 AM"));
}

#[test]
fn detects_claude_added_directory_trust_bypass_warning_and_startup_confirmations() {
    let add_dir_prompt = "\
────────────────────────────────────────────────────────────
Adding a new directory:

/home/operator/.nexus/runtime/shared/claude-bus

This session hasn't worked here before. Is this a directory you created or one you trust?
Claude Code'll be able to read, edit, and execute files here.

❯ No, start without it
  Yes, add it

enter to confirm · esc to exit
";
    assert!(
        !TuiSubmitStrategy::Claude.prompt_rendered(add_dir_prompt),
        "Claude added-directory prompt must NOT false-positive as prompt_rendered"
    );
    assert_eq!(
        TuiSubmitStrategy::Claude.detect_operator_action(add_dir_prompt),
        Some(WAITING_FOR_SETUP),
        "Claude added-directory prompt must detect WAITING_FOR_SETUP"
    );
    assert!(
        TuiSubmitStrategy::Claude
            .blocking_dialog(add_dir_prompt)
            .is_some(),
        "Claude added-directory prompt must also register as blocking_dialog"
    );

    let bypass_warning = "\
────────────────────────────────────────────────────────────
WARNING: Claude Code running in Bypass Permissions mode

In Bypass Permissions mode, Claude Code will not ask for your approval before running potentially dangerous commands.

By proceeding, you accept all responsibility for actions taken while running in Bypass Permissions mode.

https://code.claude.com/docs/en/security

❯ No, exit
  Yes, I accept

enter to confirm · esc to cancel
";
    assert!(
        !TuiSubmitStrategy::Claude.prompt_rendered(bypass_warning),
        "Claude bypass permissions warning must NOT false-positive as prompt_rendered"
    );
    assert_eq!(
        TuiSubmitStrategy::Claude.detect_operator_action(bypass_warning),
        Some(WAITING_FOR_SETUP),
        "Claude bypass permissions warning must detect WAITING_FOR_SETUP"
    );
    assert!(
        TuiSubmitStrategy::Claude
            .blocking_dialog(bypass_warning)
            .is_some(),
        "Claude bypass permissions warning must also register as blocking_dialog"
    );

    let custom_api_key = "\
────────────────────────────────────────────────────────────
Detected a custom API key in your environment

ANTHROPIC_API_KEY: sk-ant-...example

Do you want to use this API key?

  Yes
❯ No (recommended)

enter to confirm · esc to cancel
";
    assert!(!TuiSubmitStrategy::Claude.prompt_rendered(custom_api_key));
    assert_eq!(
        TuiSubmitStrategy::Claude.detect_operator_action(custom_api_key),
        Some(WAITING_FOR_SETUP)
    );

    let generic_exit_dialog = "\
────────────────────────────────────────────────────────────
Review updated startup settings before starting this session.

❯ No, decline
  Yes, continue

enter to confirm · esc to exit
";
    assert!(!TuiSubmitStrategy::Claude.prompt_rendered(generic_exit_dialog));
    assert_eq!(
        TuiSubmitStrategy::Claude.detect_operator_action(generic_exit_dialog),
        Some(WAITING_FOR_SETUP)
    );

    // Ready composer with scrollback quoting those dialogs must NEVER false-positive.
    let ready_with_scrollback = "\
Assistant: Earlier we fixed Adding a new directory: and WARNING: Claude Code running in Bypass Permissions mode.
────────────────────────────────────────────────────────────
❯ 
────────────────────────────────────────────────────────────
⏵⏵ bypass permissions on (shift+tab to cycle)
";
    assert!(TuiSubmitStrategy::Claude.prompt_rendered(ready_with_scrollback));
    assert_eq!(
        TuiSubmitStrategy::Claude.detect_operator_action(ready_with_scrollback),
        None,
        "ready Claude composer must NEVER false-positive on scrollback quoting startup dialogs"
    );
}
