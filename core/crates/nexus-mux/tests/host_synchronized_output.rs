#![cfg(unix)]

use std::time::{Duration, Instant};

use nexus_mux::{
    mux_socket_path, read_manifest, run_mux_host, ClientRole, MuxClient, MuxError, MuxHostConfig,
    MuxStreamEvent,
};
use tokio::sync::mpsc;

struct Fixture {
    _home: tempfile::TempDir,
    socket: String,
    token: String,
    daemon: MuxClient,
    events: mpsc::Receiver<MuxStreamEvent>,
    seed: Vec<u8>,
    host: tokio::task::JoinHandle<Result<(), MuxError>>,
}

impl Fixture {
    async fn start(script: &str, tag: &str) -> Self {
        let home = tempfile::Builder::new().prefix("m944-").tempdir().unwrap();
        let sid = format!("s_{tag}_{}", std::process::id());
        let socket = mux_socket_path(home.path(), &sid);
        let token = "private-t944-fixture".to_owned();
        let mut config = MuxHostConfig::new(&sid, home.path(), &socket, &token, "/bin/sh");
        config.args = vec!["-c".into(), script.into()];
        config.cols = 40;
        config.rows = 6;
        config.cwd = Some(home.path().to_owned());
        let host = tokio::spawn(run_mux_host(config));
        let deadline = Instant::now() + Duration::from_secs(5);
        let manifest = loop {
            if let Ok(Some(manifest)) = read_manifest(home.path(), &sid) {
                break manifest;
            }
            assert!(Instant::now() < deadline, "private host did not start");
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        let (daemon, _, seed, events) =
            MuxClient::connect(&manifest.socket_path, &token, ClientRole::Daemon)
                .await
                .unwrap();
        Self {
            _home: home,
            socket: manifest.socket_path,
            token,
            daemon,
            events,
            seed: seed.bytes,
            host,
        }
    }

    async fn ready(&mut self) -> bool {
        contains(&self.seed, b"BASE_READY") || output_until(&mut self.events, b"BASE_READY").await
    }

    async fn finish(self) {
        let _ = self.daemon.kill().await;
        let result = tokio::time::timeout(Duration::from_secs(5), self.host).await;
        assert!(
            matches!(result, Ok(Ok(Ok(())))),
            "private host cleanup failed"
        );
    }
}

fn contains(bytes: &[u8], needle: &[u8]) -> bool {
    bytes.windows(needle.len()).any(|window| window == needle)
}

async fn output_until(events: &mut mpsc::Receiver<MuxStreamEvent>, needle: &[u8]) -> bool {
    tokio::time::timeout(Duration::from_secs(3), async {
        let mut bytes = Vec::new();
        while let Some(event) = events.recv().await {
            if let MuxStreamEvent::Output { bytes: chunk, .. } = event {
                bytes.extend(chunk);
                if contains(&bytes, needle) {
                    return true;
                }
                if bytes.len() > 65_536 {
                    return false;
                }
            }
        }
        false
    })
    .await
    .unwrap_or(false)
}

#[tokio::test]
async fn quiet_native_sync_timeout_publishes_end_and_reconnects_to_the_committed_screen() {
    let mut fixture = Fixture::start(
        r"stty -echo; printf BASE_READY; IFS= read -r line; printf '\033[?2026h\033[HQUIET_SYNC_COMMITTED'; while IFS= read -r line; do :; done",
        "t944_sync",
    ).await;
    let outcome = async {
        if !fixture.ready().await {
            return false;
        }
        if fixture
            .daemon
            .send_input(b"begin\n".to_vec())
            .await
            .is_err()
        {
            return false;
        }
        // No further child output arrives: the host must service VTE's own bounded timeout.
        if !output_until(&mut fixture.events, b"\x1b[?2026l").await {
            return false;
        }
        let state = match fixture.daemon.query_screen().await {
            Ok(state) => state,
            Err(_) => return false,
        };
        if !state.full.contains("QUIET_SYNC_COMMITTED") {
            return false;
        }
        let Ok((_observer, _, seed, _events)) =
            MuxClient::connect(&fixture.socket, &fixture.token, ClientRole::Observer).await
        else {
            return false;
        };
        contains(&seed.bytes, b"QUIET_SYNC_COMMITTED")
    }
    .await;
    fixture.finish().await;
    assert!(
        outcome,
        "quiet synchronized output must commit, publish ESU and survive a fresh seed"
    );
}

#[tokio::test]
async fn native_attach_refuses_an_unfinished_vt_prefix_then_accepts_its_completed_frame() {
    let mut fixture = Fixture::start(
        r"stty -echo; printf BASE_READY; IFS= read -r line; printf '\033['; IFS= read -r line; printf '2J\033[HTOKEN_DONE'; while IFS= read -r line; do :; done",
        "t944_token",
    ).await;
    let outcome = async {
        if !fixture.ready().await {
            return false;
        }
        if fixture
            .daemon
            .send_input(b"begin\n".to_vec())
            .await
            .is_err()
        {
            return false;
        }
        if !output_until(&mut fixture.events, b"\x1b[").await {
            return false;
        }
        let refused = matches!(
            MuxClient::connect(&fixture.socket, &fixture.token, ClientRole::Observer).await,
            Err(MuxError::Protocol(message)) if message.contains("repaint pending")
        );
        if fixture
            .daemon
            .send_input(b"finish\n".to_vec())
            .await
            .is_err()
        {
            return false;
        }
        if !output_until(&mut fixture.events, b"TOKEN_DONE").await {
            return false;
        }
        let accepted =
            match MuxClient::connect(&fixture.socket, &fixture.token, ClientRole::Observer).await {
                Ok((_observer, _, seed, _events)) => contains(&seed.bytes, b"TOKEN_DONE"),
                Err(_) => false,
            };
        refused && accepted
    }
    .await;
    fixture.finish().await;
    assert!(
        outcome,
        "a new native attachment must never splice a live continuation into its repaint seed"
    );
}
