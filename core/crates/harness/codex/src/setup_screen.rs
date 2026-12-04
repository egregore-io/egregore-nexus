//! Codex terminal setup/onboarding screen and ready-composer detection.

fn is_menu_option_rest(rest: &str) -> bool {
    let rest = rest.trim_start_matches([' ', '\u{a0}']);
    if rest.starts_with(['✔', '✓', '●', '○', '◉', '☐', '☑']) {
        return true;
    }
    let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
    (1..=2).contains(&digits) && rest[digits..].starts_with(". ")
}

fn has_shared_setup_screen(lower: &str) -> bool {
    let has_shared_needle = [
        "please sign in",
        "sign in with",
        "sign in to",
        "sign in required",
        "login required",
        "please log in",
        "log in to",
        "not logged in",
        "not authenticated",
        "authentication required",
        "authenticate with",
        "enter authorization code",
        "enter verification code",
        "paste code here",
        "do you trust the files in this folder?",
        "do you trust the contents of this directory?",
        "yes, i trust this folder",
        "quick safety check",
    ]
    .iter()
    .any(|needle| lower.contains(needle));
    if has_shared_needle {
        return true;
    }

    lower.lines().any(|line| {
        let trimmed = line
            .trim()
            .trim_matches(|c: char| !c.is_ascii_alphanumeric() && c != ' ' && c != '/');
        matches!(
            trimmed,
            "sign in" | "log in" | "authenticate" | "login" | "/login"
        )
    })
}

fn has_codex_setup_chrome(lower: &str) -> bool {
    has_shared_setup_screen(lower)
        || lower.contains("sign in with chatgpt")
        || lower.contains("sign in with openai")
        || lower.contains("provide your own api key")
        || lower.contains("select a sign-in method")
        || lower.contains("auth.openai.com")
        || (lower.contains("welcome to codex")
            && (lower.contains("sign in")
                || lower.contains("log in")
                || lower.contains("api key")
                || lower.contains("trust")
                || lower.contains("authenticate")
                || lower.contains("chatgpt")
                || lower.contains("openai")))
}

/// Whether a Codex terminal screen shows an interactive ready composer prompt (not a setup/auth
/// menu, numbered selection cursor, or transient loading/signing-in screen).
pub fn prompt_rendered(screen: &str) -> bool {
    let trimmed = screen.trim();
    if trimmed.is_empty() {
        return false;
    }
    let non_empty: Vec<&str> = trimmed
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect();
    if non_empty.is_empty() {
        return false;
    }
    let tail_start = non_empty.len().saturating_sub(8);
    let tail_lower = non_empty[tail_start..].join("\n").to_ascii_lowercase();
    let has_codex_footer = tail_lower.contains("? for shortcuts")
        || tail_lower.contains("context left")
        || tail_lower.contains("tab to queue");

    let has_ready_prompt_line = non_empty[tail_start..].iter().any(|line| {
        if let Some(rest) = line.strip_prefix('›') {
            !is_menu_option_rest(rest)
        } else if *line == ">" {
            true
        } else if let Some(rest) = line.strip_prefix("> ") {
            !is_menu_option_rest(rest)
        } else {
            false
        }
    });

    if has_codex_footer {
        return has_ready_prompt_line || !tail_lower.contains("select a sign-in method");
    }

    if !has_ready_prompt_line {
        return false;
    }

    let lower = trimmed.to_ascii_lowercase();
    if lower.contains("signing in")
        || lower.contains("authenticating")
        || lower.contains("waiting for browser")
        || lower == "loading..."
        || lower == "loading"
        || has_codex_setup_chrome(&lower)
    {
        return false;
    }
    true
}

/// Whether a Codex terminal screen displays an interactive setup, onboarding, folder-trust,
/// or sign-in screen (and not an interactive ready composer prompt).
pub fn is_setup_screen(screen: &str) -> bool {
    if prompt_rendered(screen) {
        return false;
    }
    let lower = screen.to_ascii_lowercase();
    has_codex_setup_chrome(&lower)
}
