use super::*;
use crate::daemon::windows_desktop_peer::{PinnedImage, WindowsDesktopPeer};

pub(in crate::daemon::accounts_bridge) struct Prepared(PinnedImage);

impl Prepared {
    pub(in crate::daemon::accounts_bridge) fn pin(
        binary: &Path,
        record: &PluginRecord,
    ) -> Result<Self, AccountsBridgeError> {
        let expected = record
            .manifest
            .files
            .get(record.manifest.binary.trim())
            .ok_or_else(denied)?;
        if !binary.is_absolute()
            || !binary
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("exe"))
        {
            return Err(denied());
        }
        let mut image =
            PinnedImage::lock_provider(binary, MAX_PLUGIN_BINARY_BYTES).ok_or_else(denied)?;
        if !image
            .digest()
            .ok_or_else(denied)?
            .eq_ignore_ascii_case(expected)
        {
            return Err(denied());
        }
        Ok(Self(image))
    }

    pub(in crate::daemon::accounts_bridge) fn register(
        self,
        child: &mut tokio::process::Child,
        payload: &[u8],
    ) -> Result<Lease, AccountsBridgeError> {
        let pid = child.id().ok_or_else(denied)?;
        let peer = WindowsDesktopPeer::capture(pid).map_err(|_| denied())?;
        let provider = Provider {
            peer,
            image: self.0,
        };
        // The original spawn handle must still be live after capture. This
        // ties the held peer to this child even if it exited during setup.
        if !provider.matches(pid) || child.try_wait().map_err(|_| denied())?.is_some() {
            return Err(denied());
        }
        insert(pid, provider, payload)
    }
}

pub(super) struct Provider {
    peer: WindowsDesktopPeer,
    image: PinnedImage,
}

impl Provider {
    pub(super) fn matches(&self, pid: u32) -> bool {
        self.peer.pid() == pid
            && self.peer.parent_pid() == std::process::id()
            && PinnedImage::open(self.peer.image()).is_some_and(|current| current.id == self.image.id)
            // Re-read creation time, user/session, image and liveness on
            // the same process handle before spending any part of the grant.
            && self.peer.recheck().is_ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::daemon::{daemon_ipc, win_pipe_security};
    use crate::operator_provenance::{OsProcessProvenanceProbe, PeerProvenance};

    // The child runs this test alone. It can only connect to the disposable
    // local pipe created by its parent, then waits for the parent to close stdin.
    #[test]
    fn windows_provider_pipe_client() {
        let Ok(nonce) = std::env::var("NEXUS_TEST_PROVIDER_PIPE_NONCE") else {
            return;
        };
        let nonce = uuid::Uuid::parse_str(&nonce).unwrap();
        let _pipe = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(format!(r"\\.\pipe\nexus-test-provider-{nonce}"))
            .unwrap();
        std::io::copy(&mut std::io::stdin(), &mut std::io::sink()).unwrap();
    }

    #[tokio::test]
    async fn windows_provider_pipe_grant_is_exact_live_and_single_use() {
        let bin = std::env::current_exe().unwrap();
        let digest = sha256_file_hex(&bin).unwrap();
        let record: PluginRecord = serde_json::from_value(json!({
            "id":"accounts","state":"enabled","stateDir":"accounts","installDir":"accounts",
            "installedAt":1,"updatedAt":1,"manifest":{"schemaVersion":2,"id":"accounts",
            "package":"accounts","version":"1.0.0","binary":"provider.exe",
            "files":{"provider.exe":digest}}
        }))
        .unwrap();
        let nonce = uuid::Uuid::new_v4();
        let name = format!(r"\\.\pipe\nexus-test-provider-{nonce}");
        let pipe = win_pipe_security::create_owner_only_pipe(&name, true).unwrap();
        let pin = Prepared::pin(&bin, &record).unwrap();
        let mut child = Command::new(&bin)
            .arg("windows_provider_pipe_client")
            .arg("--nocapture")
            .env("NEXUS_TEST_PROVIDER_PIPE_NONCE", nonce.to_string())
            .stdin(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(15), pipe.connect())
            .await
            .unwrap()
            .unwrap();
        let peer = daemon_ipc::pipe_peer(&pipe);
        let pid = child.id().unwrap();
        assert!(matches!(&peer, PeerProvenance::WindowsNamedPipe { pid: Some(id) } if *id == pid));
        let request = json!({"method":"accounts.pause","params":{"id":"sample"}});
        let payload = serde_json::to_vec(&request).unwrap();
        let claim = "local.accounts.consumeWrite";
        let status = "account_binding.set_account_status";
        let update = json!({"accountId":"sample","status":"disabled"});
        let allowed = |source: &PeerProvenance, method: &str, value: &Value| {
            daemon_ipc::provider_request_permitted(source, &OsProcessProvenanceProbe, method, value)
        };
        assert!(!allowed(&peer, claim, &request));
        let dir = tempfile::tempdir().unwrap();
        let other = dir.path().join("other.exe");
        fs::write(&other, b"synthetic image").unwrap();
        let mut different = record.clone();
        different
            .manifest
            .files
            .insert("provider.exe".into(), sha256_file_hex(&other).unwrap());
        let foreign = Prepared::pin(&other, &different).unwrap();
        assert!(foreign.register(&mut child, &payload).is_err());
        let script = dir.path().join("other.cmd");
        fs::copy(&other, &script).unwrap();
        assert!(Prepared::pin(&script, &different).is_err());
        let lease = pin.register(&mut child, &payload).unwrap();
        assert!(!allowed(&PeerProvenance::Missing, claim, &request));
        assert!(!allowed(
            &PeerProvenance::WindowsNamedPipe {
                pid: Some(std::process::id())
            },
            claim,
            &request
        ));
        assert!(!allowed(
            &PeerProvenance::UnixSocket {
                pid: Some(pid),
                uid: Some(0)
            },
            claim,
            &request
        ));
        assert!(!allowed(&peer, status, &update));
        let mut changed = request.clone();
        changed["params"]["id"] = json!("other");
        assert!(!allowed(&peer, claim, &changed));
        assert!(allowed(&peer, claim, &request));
        assert!(lease.consumed());
        assert!(!allowed(&peer, claim, &request));
        assert!(!allowed(
            &peer,
            status,
            &json!({"accountId":"sample","status":"active"})
        ));
        assert!(allowed(&peer, status, &update));
        assert!(!allowed(&peer, status, &update));
        drop(lease);
        assert!(!grants().lock().unwrap().contains_key(&pid));
        let lease = Prepared::pin(&bin, &record)
            .unwrap()
            .register(&mut child, &payload)
            .unwrap();
        drop(child.stdin.take());
        let status = tokio::time::timeout(Duration::from_secs(15), child.wait())
            .await
            .unwrap()
            .unwrap();
        assert!(status.success());
        assert!(!allowed(&peer, claim, &request));
        drop(lease);

        let mut wrong = record;
        wrong
            .manifest
            .files
            .insert("provider.exe".into(), "0".repeat(64));
        assert!(Prepared::pin(&bin, &wrong).is_err());
    }
}
