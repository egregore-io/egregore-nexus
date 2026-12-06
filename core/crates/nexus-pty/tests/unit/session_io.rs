use super::*;
use portable_pty::{CommandBuilder, PtySize};

#[tokio::test]
async fn echoes_written_input_to_the_output_stream() {
    // `cat` echoes stdin to stdout — a deterministic stand-in for a harness.
    let size = PtySize {
        rows: 24,
        cols: 80,
        pixel_width: 0,
        pixel_height: 0,
    };
    let session = PtySession::spawn(CommandBuilder::new("cat"), size).unwrap();
    let mut out = session.subscribe();

    session.write(b"hello\n").unwrap();

    // Collect output until we see "hello" or time out.
    let got = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        let mut buf = Vec::new();
        while let Ok(chunk) = out.recv().await {
            buf.extend_from_slice(&chunk);
            if String::from_utf8_lossy(&buf).contains("hello") {
                return true;
            }
        }
        false
    })
    .await
    .unwrap_or(false);

    assert!(
        got,
        "PTY output stream must carry what was written to its input"
    );
}

#[tokio::test]
async fn terminal_backend_exposes_raw_pty_bytes_both_directions() {
    use crate::TerminalBackend as _;

    let size = PtySize {
        rows: 24,
        cols: 80,
        pixel_width: 0,
        pixel_height: 0,
    };
    let session = PtySession::spawn(CommandBuilder::new("cat"), size).unwrap();
    let mut attached = session.attach();

    attached.writer.write_bytes(b"web-terminal-raw\n").unwrap();

    let got = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        let mut buf = Vec::new();
        while let Ok(chunk) = attached.reader.recv().await {
            buf.extend_from_slice(&chunk);
            if String::from_utf8_lossy(&buf).contains("web-terminal-raw") {
                return true;
            }
        }
        false
    })
    .await
    .unwrap_or(false);

    assert!(got, "terminal attach must read raw PTY output");
    crate::TerminalBackend::resize(&session, 100, 30).unwrap();
}

#[tokio::test]
async fn raw_pty_session_closes_output_broadcast_when_child_exits() {
    let size = PtySize {
        rows: 24,
        cols: 80,
        pixel_width: 0,
        pixel_height: 0,
    };
    let mut cmd = CommandBuilder::new("/bin/sh");
    cmd.args(["-c", "exit 0"]);
    let session = PtySession::spawn(cmd, size).unwrap();
    let mut rx = session.subscribe();

    let closed = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            match rx.recv().await {
                Ok(_) => continue,
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                Err(tokio::sync::broadcast::error::RecvError::Closed) => return true,
            }
        }
    })
    .await
    .unwrap_or(false);

    assert!(
        closed,
        "PtySession broadcast receiver must close when child exits even while PtySession is held"
    );
    assert!(
        matches!(
            session.subscribe().try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Closed)
        ),
        "subsequent subscribe() after exit must also return an already-closed receiver"
    );
    drop(session);
}
