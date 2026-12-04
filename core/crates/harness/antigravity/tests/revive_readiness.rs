#![cfg(unix)]
//! T-459 metadata-only probe controls; never connects to the desktop secret service.
use nexus_harness_antigravity::revive_readiness::{
    check_login_keyring_with, LOGIN_KEYRING_NOT_READY,
};
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
struct Probe {
    root: PathBuf,
}
impl Probe {
    fn new(body: &str) -> Self {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root =
            std::env::temp_dir().join(format!("nexus-keyring-{}-{nonce}", std::process::id()));
        std::fs::create_dir(&root).unwrap();
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
        let file = root.join("busctl");
        std::fs::write(&file, format!("#!/bin/sh\n{body}\n")).unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o700)).unwrap();
        Self { root }
    }
    fn program(&self) -> PathBuf {
        self.root.join("busctl")
    }
}
impl Drop for Probe {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}
#[tokio::test]
async fn only_an_explicit_unlocked_login_collection_allows_revive() {
    let probe = Probe::new(
        r#"
[ "$#" = 11 ] || exit 1
[ "$1" = --user ] || exit 1
[ "$2" = --auto-start=no ] || exit 1
[ "$3" = --timeout=2s ] || exit 1
[ "$4" = call ] || exit 1
[ "$5" = org.freedesktop.secrets ] || exit 1
[ "$6" = /org/freedesktop/secrets/collection/login ] || exit 1
[ "$7" = org.freedesktop.DBus.Properties ] || exit 1
[ "$8" = Get ] || exit 1
[ "$9" = ss ] || exit 1
[ "${10}" = org.freedesktop.Secret.Collection ] || exit 1
[ "${11}" = Locked ] || exit 1
printf 'v b false\n'
"#,
    );
    assert_eq!(check_login_keyring_with(&probe.program()).await, Ok(()));
}
#[tokio::test]
async fn locked_missing_bus_missing_collection_failed_and_malformed_probes_hold() {
    for body in [
        "printf 'b true\\n'",
        "exit 1",
        "printf 'v b false\\n'; exit 1",
        "printf 'false\\n'",
        "printf 'v b false b true\\n'",
        "exit 0",
    ] {
        let probe = Probe::new(body);
        assert_eq!(
            check_login_keyring_with(&probe.program()).await,
            Err(LOGIN_KEYRING_NOT_READY)
        );
    }
    assert_eq!(
        check_login_keyring_with(std::path::Path::new("/nonexistent-nexus-test-probe")).await,
        Err(LOGIN_KEYRING_NOT_READY)
    );
}
#[tokio::test]
async fn hanging_probe_is_bounded_and_cancelled_without_launching_a_vendor() {
    let probe = Probe::new("exec /bin/sleep 20");
    let start = std::time::Instant::now();
    assert_eq!(
        check_login_keyring_with(&probe.program()).await,
        Err(LOGIN_KEYRING_NOT_READY)
    );
    assert!(start.elapsed() < std::time::Duration::from_secs(5));
}
