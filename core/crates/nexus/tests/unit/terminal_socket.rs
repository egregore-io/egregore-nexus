use super::*;
use nexus_pty::{PtySession, ScreenModelBackend};
use portable_pty::{CommandBuilder, PtySize};
use std::time::Duration;
use tokio::net::UnixStream;

async fn connect_and_drain_initial(
    endpoint: &TerminalSocketEndpoint,
    session: &SessionId,
) -> UnixStream {
    let mut stream = UnixStream::connect(&endpoint.path).await.unwrap();
    write_terminal_frame(&mut stream, TerminalFrame::Auth(endpoint.token.clone()))
        .await
        .unwrap();
    let hello = tokio::time::timeout(Duration::from_secs(3), read_terminal_frame(&mut stream))
        .await
        .expect("timed out waiting for Hello")
        .unwrap();
    assert_eq!(
        hello,
        TerminalFrame::Hello {
            session_id: session.0.clone()
        }
    );
    // Drain initial snapshot Resize + Output.
    let first = tokio::time::timeout(Duration::from_secs(3), read_terminal_frame(&mut stream))
        .await
        .expect("timed out waiting for initial Resize")
        .unwrap();
    assert!(matches!(first, TerminalFrame::Resize { cols: 80, rows: 24 }));
    let second = tokio::time::timeout(Duration::from_secs(3), read_terminal_frame(&mut stream))
        .await
        .expect("timed out waiting for initial Output")
        .unwrap();
    assert!(matches!(second, TerminalFrame::Output(_)));
    stream
}

async fn expect_resize_frame(stream: &mut UnixStream, expected_cols: u16, expected_rows: u16) {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match read_terminal_frame(stream).await.unwrap() {
                TerminalFrame::Resize { cols, rows }
                    if cols == expected_cols && rows == expected_rows =>
                {
                    return;
                }
                TerminalFrame::Output(_) => continue,
                other => panic!(
                    "expected Resize({expected_cols}, {expected_rows}), got {other:?}"
                ),
            }
        }
    })
    .await
    .expect("timed out waiting for Resize frame");
}

#[tokio::test]
async fn multi_client_resize_broadcasts_and_same_size_reclaim_echoes() {
    let dir = std::env::temp_dir().join(format!(
        "nexus-t548-socket-test-{}",
        std::process::id()
    ));
    let dir_str = dir.to_string_lossy().to_string();
    let _env = crate::cli::ambient::TestEnvGuard::new(&[(
        "NEXUS_TERMINAL_MANIFEST_DIR",
        Some(dir_str.as_str()),
    )]);

    let pty = PtySession::spawn(
        CommandBuilder::new("cat"),
        PtySize {
            rows: 24,
            cols: 80,
            pixel_width: 0,
            pixel_height: 0,
        },
    )
    .unwrap();
    let backend = ScreenModelBackend::wrap(Arc::new(pty.clone()));
    let registry = TerminalSocketRegistry::default();
    let session = SessionId("s_t548_multi_resize".to_string());
    let endpoint = registry.bind(session.clone(), backend.clone()).unwrap();

    let mut client_a = connect_and_drain_initial(&endpoint, &session).await;
    let mut client_b = connect_and_drain_initial(&endpoint, &session).await;

    // Client A resizes to 120x40 -> both A and B receive Resize(120, 40).
    write_terminal_frame(
        &mut client_a,
        TerminalFrame::Resize {
            cols: 120,
            rows: 40,
        },
    )
    .await
    .unwrap();
    expect_resize_frame(&mut client_a, 120, 40).await;
    expect_resize_frame(&mut client_b, 120, 40).await;
    assert_eq!(backend.current_size(), Some((120, 40)));

    // Client B resizes to 118x39 -> backend updates and A receives Resize(118, 39).
    write_terminal_frame(
        &mut client_b,
        TerminalFrame::Resize {
            cols: 118,
            rows: 39,
        },
    )
    .await
    .unwrap();
    expect_resize_frame(&mut client_b, 118, 39).await;
    expect_resize_frame(&mut client_a, 118, 39).await;
    assert_eq!(backend.current_size(), Some((118, 39)));

    // Same-size reclaim: Client B sends Resize(118, 39) again -> echo still broadcasts!
    write_terminal_frame(
        &mut client_b,
        TerminalFrame::Resize {
            cols: 118,
            rows: 39,
        },
    )
    .await
    .unwrap();
    expect_resize_frame(&mut client_b, 118, 39).await;
    expect_resize_frame(&mut client_a, 118, 39).await;
    assert_eq!(backend.current_size(), Some((118, 39)));

    registry.unbind(&session);
    let _ = pty.kill();
    let _ = std::fs::remove_dir_all(&dir);
}
