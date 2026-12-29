//! Isolated Antigravity (`agy`) screen-driven `/rewind` adapter (T-529 §8.3).
//!
//! Because `agy` does not yet expose a protocol RPC for rewind or fork, this driver interacts
//! with the headed `agy` TUI via a minimal `TerminalRewindDriver` abstraction (backed in
//! production by `nexus-pty`'s `capture_pane` / `write_terminal_bytes` / `prompt_rendered`).
//! When `agy` ships a native protocol method, only this module is replaced.

use std::time::Duration;

/// Minimal terminal surface needed by [`ScreenRewindDriver`].
pub trait TerminalRewindDriver: Send + Sync {
    /// Returns true if the headed TUI is currently at an idle prompt ready for input.
    fn is_prompt_idle(&self) -> Result<bool, String>;
    /// Returns true if the human operator has unsent draft text in the TUI composer.
    fn has_human_draft(&self) -> Result<bool, String>;
    /// Captures the visible terminal pane as UTF-8 text.
    fn capture_pane(&self) -> Result<String, String>;
    /// Writes raw bytes to the terminal PTY.
    fn write_bytes(&self, bytes: &[u8]) -> Result<(), String>;
}

/// Request to rewind a headed `agy` session to a target user message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgyRewindRequest {
    /// Expected text snippet of the target user message (verified against the highlighted row).
    pub target_prompt_snippet: String,
    /// Number of arrow-down steps from the newest user message in the `/rewind` picker (0 = newest).
    pub steps_from_newest: usize,
    /// Maximum polling attempts waiting for the picker or confirmation to appear.
    pub max_polls: usize,
    /// Sleep between polls (0 in unit tests).
    pub poll_interval: Duration,
}

/// Result of a successful `ScreenRewindDriver` rewind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgyRewindOutcome {
    pub steps_moved: usize,
    pub captured_picker: String,
    pub conversation_only: bool,
}

/// Structured errors returned by [`ScreenRewindDriver`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgyRewindError {
    NotIdle(String),
    HumanDraftPresent,
    NoUserMessages,
    PickerTimeout {
        captured_screen: String,
    },
    TargetMismatch {
        expected: String,
        captured_screen: String,
    },
    Transport(String),
}

impl std::fmt::Display for AgyRewindError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotIdle(reason) => write!(f, "Stop the running turn first ({reason})"),
            Self::HumanDraftPresent => {
                write!(f, "Clear the terminal draft before rewinding Antigravity")
            }
            Self::NoUserMessages => write!(f, "No user messages to rewind to"),
            Self::PickerTimeout { .. } => {
                write!(
                    f,
                    "Couldn't drive Antigravity's rewind screen (picker did not appear; nothing changed)"
                )
            }
            Self::TargetMismatch { expected, .. } => {
                write!(
                    f,
                    "Couldn't drive Antigravity's rewind screen (highlighted row did not match '{expected}'; nothing changed)"
                )
            }
            Self::Transport(msg) => {
                write!(f, "Couldn't drive Antigravity's rewind screen: {msg}")
            }
        }
    }
}

impl std::error::Error for AgyRewindError {}

/// Isolated driver for headed `agy` `/rewind`.
pub struct ScreenRewindDriver;

impl ScreenRewindDriver {
    /// Drive `/rewind` on a headed `agy` TUI, aborting with `Esc` on any mismatch or timeout.
    pub fn execute<D: TerminalRewindDriver>(
        driver: &D,
        req: &AgyRewindRequest,
    ) -> Result<AgyRewindOutcome, AgyRewindError> {
        // 1. Preconditions: idle prompt, no human draft.
        let idle = driver.is_prompt_idle().map_err(AgyRewindError::Transport)?;
        if !idle {
            return Err(AgyRewindError::NotIdle(
                "Antigravity prompt is not idle".to_string(),
            ));
        }
        let has_draft = driver
            .has_human_draft()
            .map_err(AgyRewindError::Transport)?;
        if has_draft {
            return Err(AgyRewindError::HumanDraftPresent);
        }

        // 2. Send `/rewind` + Enter.
        driver
            .write_bytes(b"/rewind\r")
            .map_err(AgyRewindError::Transport)?;

        // 3. Wait for picker or "No user messages to rewind to".
        let mut last_screen = String::new();
        let mut picker_ready = false;
        let polls = req.max_polls.max(1);
        for _ in 0..polls {
            last_screen = driver.capture_pane().map_err(AgyRewindError::Transport)?;
            let lower = last_screen.to_ascii_lowercase();
            if lower.contains("no user messages to rewind to") {
                return Err(AgyRewindError::NoUserMessages);
            }
            if lower.contains("rewind")
                && (lower.contains("checkpoint")
                    || lower.contains("select")
                    || lower.contains("❯")
                    || lower.contains(">"))
            {
                picker_ready = true;
                break;
            }
            if !req.poll_interval.is_zero() {
                std::thread::sleep(req.poll_interval);
            }
        }
        if !picker_ready {
            let _ = driver.write_bytes(b"\x1b");
            return Err(AgyRewindError::PickerTimeout {
                captured_screen: last_screen,
            });
        }

        // 4. Move down `steps_from_newest` rows.
        for _ in 0..req.steps_from_newest {
            driver
                .write_bytes(b"\x1b[B")
                .map_err(AgyRewindError::Transport)?;
            if !req.poll_interval.is_zero() {
                std::thread::sleep(req.poll_interval);
            }
        }

        // 5. Verify highlighted row matches target prompt snippet before confirming.
        let expected_trimmed = req.target_prompt_snippet.trim();
        let mut screen_after_nav = String::new();
        let mut matched_target = expected_trimmed.is_empty();
        for attempt in 0..polls {
            screen_after_nav = driver.capture_pane().map_err(AgyRewindError::Transport)?;
            if expected_trimmed.is_empty() {
                matched_target = true;
                break;
            }
            let highlighted_matches = screen_after_nav.lines().any(|line| {
                let t = line.trim_start();
                (t.starts_with('❯') || t.starts_with('>')) && line.contains(expected_trimmed)
            });
            let any_marker = screen_after_nav.lines().any(|line| {
                let t = line.trim_start();
                t.starts_with('❯') || t.starts_with('>')
            });
            if highlighted_matches || (!any_marker && screen_after_nav.contains(expected_trimmed)) {
                matched_target = true;
                break;
            }
            if attempt + 1 < polls && !req.poll_interval.is_zero() {
                std::thread::sleep(req.poll_interval);
            }
        }
        if !matched_target {
            let _ = driver.write_bytes(b"\x1b");
            return Err(AgyRewindError::TargetMismatch {
                expected: expected_trimmed.to_string(),
                captured_screen: screen_after_nav,
            });
        }

        // 6. Confirm selection.
        driver
            .write_bytes(b"\r")
            .map_err(AgyRewindError::Transport)?;
        if !req.poll_interval.is_zero() {
            std::thread::sleep(req.poll_interval);
        }

        // 7. If a code-restore choice is presented, select conversation-only (v1 is warn-only).
        let post_confirm = driver.capture_pane().map_err(AgyRewindError::Transport)?;
        let post_lower = post_confirm.to_ascii_lowercase();
        let conversation_only = if post_lower.contains("conversation only") {
            driver
                .write_bytes(b"\r")
                .map_err(AgyRewindError::Transport)?;
            true
        } else {
            true
        };

        Ok(AgyRewindOutcome {
            steps_moved: req.steps_from_newest,
            captured_picker: screen_after_nav,
            conversation_only,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use std::sync::Mutex;

    struct FakeTerminal {
        idle: bool,
        draft: bool,
        screens: Mutex<VecDeque<String>>,
        writes: Mutex<Vec<Vec<u8>>>,
    }

    impl FakeTerminal {
        fn new(idle: bool, draft: bool, screens: Vec<&str>) -> Self {
            Self {
                idle,
                draft,
                screens: Mutex::new(screens.into_iter().map(String::from).collect()),
                writes: Mutex::new(Vec::new()),
            }
        }

        fn writes(&self) -> Vec<Vec<u8>> {
            self.writes.lock().unwrap().clone()
        }
    }

    impl TerminalRewindDriver for FakeTerminal {
        fn is_prompt_idle(&self) -> Result<bool, String> {
            Ok(self.idle)
        }
        fn has_human_draft(&self) -> Result<bool, String> {
            Ok(self.draft)
        }
        fn capture_pane(&self) -> Result<String, String> {
            let mut q = self.screens.lock().unwrap();
            if q.len() > 1 {
                Ok(q.pop_front().unwrap())
            } else {
                Ok(q.front().cloned().unwrap_or_default())
            }
        }
        fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
            self.writes.lock().unwrap().push(bytes.to_vec());
            Ok(())
        }
    }

    #[test]
    fn executes_rewind_when_picker_matches_target_prompt() {
        let term = FakeTerminal::new(
            true,
            false,
            vec![
                "Rewind to checkpoint\n❯ fix auth bug\n  hello world",
                "Rewind to checkpoint\n  fix auth bug\n❯ hello world",
                "Conversation only\nRestore code and conversation",
            ],
        );
        let outcome = ScreenRewindDriver::execute(
            &term,
            &AgyRewindRequest {
                target_prompt_snippet: "hello world".into(),
                steps_from_newest: 1,
                max_polls: 3,
                poll_interval: Duration::ZERO,
            },
        )
        .unwrap();
        assert_eq!(outcome.steps_moved, 1);
        assert!(outcome.conversation_only);
        assert_eq!(
            term.writes(),
            vec![
                b"/rewind\r".to_vec(),
                b"\x1b[B".to_vec(),
                b"\r".to_vec(),
                b"\r".to_vec()
            ]
        );
    }

    #[test]
    fn aborts_with_esc_on_target_mismatch_leaving_nothing_changed() {
        let term = FakeTerminal::new(
            true,
            false,
            vec![
                "Rewind to checkpoint\n❯ different prompt",
                "Rewind to checkpoint\n❯ different prompt",
            ],
        );
        let err = ScreenRewindDriver::execute(
            &term,
            &AgyRewindRequest {
                target_prompt_snippet: "expected prompt".into(),
                steps_from_newest: 0,
                max_polls: 2,
                poll_interval: Duration::ZERO,
            },
        )
        .unwrap_err();
        assert!(matches!(err, AgyRewindError::TargetMismatch { .. }));
        assert_eq!(term.writes().last(), Some(&b"\x1b".to_vec()));
    }

    #[test]
    fn refuses_when_no_user_messages_or_not_idle() {
        let busy = FakeTerminal::new(false, false, vec![]);
        let err = ScreenRewindDriver::execute(
            &busy,
            &AgyRewindRequest {
                target_prompt_snippet: "hi".into(),
                steps_from_newest: 0,
                max_polls: 1,
                poll_interval: Duration::ZERO,
            },
        )
        .unwrap_err();
        assert!(matches!(err, AgyRewindError::NotIdle(_)));

        let empty = FakeTerminal::new(true, false, vec!["No user messages to rewind to"]);
        let err = ScreenRewindDriver::execute(
            &empty,
            &AgyRewindRequest {
                target_prompt_snippet: "hi".into(),
                steps_from_newest: 0,
                max_polls: 1,
                poll_interval: Duration::ZERO,
            },
        )
        .unwrap_err();
        assert_eq!(err, AgyRewindError::NoUserMessages);
    }
}
