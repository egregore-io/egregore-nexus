use std::time::{Duration, Instant};

use std::borrow::Cow;

use nexus_pty::{bracketed_paste, bracketed_paste_text, HarnessInput as _, PtySession};
use portable_pty::{CommandBuilder, PtySize};

const PASTE_START: &[u8] = b"\x1b[200~";
const PASTE_END: &[u8] = b"\x1b[201~";

/// Prompt text that tries to end the paste early (`ESC[201~`, and the 8-bit C1 CSI form
/// U+009B), then send Ctrl-C/Ctrl-D/Ctrl-Z, DEL and a CR-terminated command as live keys.
const BREAKOUT: &str = "safe\x1b[201~\x03\x04\x1a\u{9b}201~\x7finjected\rkeystrokes";
/// What the paste may carry for [`BREAKOUT`]: every control except the CR line break dropped.
const BREAKOUT_PASTED: &[u8] = b"safe[201~201~injected\rkeystrokes";

/// Split terminal input the way a bracketed-paste-aware application reads it: bytes between
/// `ESC[200~` and the first following `ESC[201~` are pasted data; every other byte is a live
/// keystroke.
fn split_bracketed_paste(bytes: &[u8]) -> (Vec<u8>, Vec<u8>) {
    let (mut pasted, mut live, mut inside, mut i) = (Vec::new(), Vec::new(), false, 0);
    while i < bytes.len() {
        let rest = &bytes[i..];
        if !inside && rest.starts_with(PASTE_START) {
            inside = true;
            i += PASTE_START.len();
        } else if inside && rest.starts_with(PASTE_END) {
            inside = false;
            i += PASTE_END.len();
        } else {
            if inside {
                pasted.push(bytes[i]);
            } else {
                live.push(bytes[i]);
            }
            i += 1;
        }
    }
    (pasted, live)
}

#[test]
fn bracketed_paste_text_cannot_end_the_paste_early() {
    let (pasted, live) = split_bracketed_paste(&bracketed_paste(BREAKOUT));
    assert!(
        live.is_empty(),
        "prompt text escaped the paste as live keystrokes: {:?}",
        String::from_utf8_lossy(&live)
    );
    assert_eq!(
        String::from_utf8_lossy(&pasted),
        String::from_utf8_lossy(BREAKOUT_PASTED)
    );
}

#[test]
fn bracketed_paste_drops_c0_del_and_c1_controls_but_keeps_line_breaks_and_tab() {
    let controls = (0u32..0x20)
        .chain([0x7f])
        .chain(0x80..0xa0)
        .filter_map(char::from_u32)
        .filter(|ch| !matches!(ch, '\t' | '\n' | '\r'));
    for control in controls {
        assert_eq!(
            String::from_utf8_lossy(&bracketed_paste(&format!("a{control}b"))),
            "\x1b[200~ab\x1b[201~",
            "control U+{:04X} must not reach the terminal inside a paste",
            control as u32
        );
    }
}

#[test]
fn bracketed_paste_keeps_line_breaks_tabs_and_utf8_byte_identical() {
    // Boundary neighbours of the filtered ranges (`~` U+007E, NBSP U+00A0, `ÿ`), multi-line
    // CRLF/CR/LF text, a ZWJ emoji sequence, CJK, Hangul, combining marks and astral planes.
    let text = "line one\n\tindented\r\nwindows\rcarriage\n\n~\u{a0}ÿ é ñ — \
                😀 👩\u{200d}💻 内容 中文 日本語 한국어 e\u{301} 𝄞 \u{10ffff}";
    assert_eq!(
        bracketed_paste(text),
        [PASTE_START, text.as_bytes(), PASTE_END].concat()
    );
}

#[test]
fn bracketed_paste_text_is_exactly_what_the_paste_carries() {
    for text in [
        BREAKOUT,
        "plain",
        "a\nb\r\n\tc 😀 内容",
        "\x1b",
        "\u{85}\u{9f}\x7f",
        "",
    ] {
        let (pasted, live) = split_bracketed_paste(&bracketed_paste(text));
        assert!(live.is_empty(), "{text:?}");
        assert_eq!(pasted, bracketed_paste_text(text).as_bytes(), "{text:?}");
    }
    assert!(matches!(bracketed_paste_text("a\nb\t😀"), Cow::Borrowed(_)));
    assert_eq!(bracketed_paste_text(BREAKOUT).as_bytes(), BREAKOUT_PASTED);
}

/// The exact bytes a child application reads on its terminal input after [`PtySession`]
/// delivers `text`: the child puts the slave into raw mode (no echo, no signals, no line
/// editing, no output translation), signals readiness, then copies its input to its output.
/// Also returns the text the session reports having submitted.
#[cfg(unix)]
async fn raw_child_input_for_turn(text: &str) -> (Vec<u8>, String) {
    let mut cmd = CommandBuilder::new("sh");
    cmd.args([
        "-c",
        "stty raw -echo -iexten && IFS= read -r _ && printf READY && exec cat",
    ]);
    let session = PtySession::spawn(
        cmd,
        PtySize {
            rows: 24,
            cols: 80,
            pixel_width: 0,
            pixel_height: 0,
        },
    )
    .expect("spawn raw-mode PTY fixture");
    let mut output = session.subscribe();
    // The fixture blocks on this line before signalling, so READY cannot be broadcast before
    // this test subscribed.
    session.write(b"\n").expect("release fixture");
    let mut seen = Vec::new();
    let after_ready = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            seen.extend(output.recv().await.expect("fixture output"));
            if let Some(at) = seen.windows(5).position(|window| window == b"READY") {
                return at + 5;
            }
        }
    })
    .await
    .expect("raw-mode fixture never signalled readiness");
    let mut input = seen.split_off(after_ready);

    session.send_turn(text).await.expect("submit turn");

    let submit_tail = [PASTE_END, b"\r"].concat();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !input.ends_with(&submit_tail) {
            input.extend(output.recv().await.expect("fixture output"));
        }
    })
    .await
    .expect("submitted turn never reached the child");
    let submitted = session.submitted_text(text).into_owned();
    let _ = session.kill();
    (input, submitted)
}

#[cfg(unix)]
#[tokio::test]
async fn raw_pty_turn_text_cannot_break_out_of_the_paste_in_the_child() {
    let (input, submitted) = raw_child_input_for_turn(BREAKOUT).await;
    let (pasted, live) = split_bracketed_paste(&input);
    assert_eq!(
        String::from_utf8_lossy(&live),
        "\r",
        "the child may see only the submit Enter as a live keystroke"
    );
    assert_eq!(
        String::from_utf8_lossy(&pasted),
        String::from_utf8_lossy(BREAKOUT_PASTED)
    );
    assert_eq!(
        submitted.as_bytes(),
        pasted,
        "the reported submitted text must be exactly what the child read"
    );
}

#[cfg(unix)]
fn passive_terminal_command() -> CommandBuilder {
    CommandBuilder::new("cat")
}

#[cfg(windows)]
fn passive_terminal_command() -> CommandBuilder {
    CommandBuilder::new("cmd.exe")
}

#[tokio::test]
async fn raw_pty_waits_for_a_large_paste_to_commit_before_submitting() {
    let session = PtySession::spawn(
        passive_terminal_command(),
        PtySize {
            rows: 24,
            cols: 80,
            pixel_width: 0,
            pixel_height: 0,
        },
    )
    .expect("spawn deterministic raw PTY fixture");
    let payload = "one complete Nexus turn\n".repeat(128);

    let started = Instant::now();
    session.send_turn(&payload).await.expect("submit turn");

    assert!(
        started.elapsed() >= Duration::from_millis(75),
        "send_turn returned before the TUI had a paste-settlement window"
    );
}
