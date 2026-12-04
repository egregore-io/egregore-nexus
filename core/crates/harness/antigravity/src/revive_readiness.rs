//! Linux AGY resurrection depends on the desktop login collection, not just its D-Bus service.
//! Never search for secrets, open a session, unlock a collection, or invoke an authentication UI.

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use tokio::io::AsyncReadExt;
use tokio::process::Command;

pub const LOGIN_KEYRING_NOT_READY: &str = "login_keyring_not_ready";

/// Inspect only the `Locked` boolean of AGY's Linux login collection. The fixed absolute
/// executable avoids invoking a vendor CLI or a PATH shim during daemon startup.
pub async fn check_login_keyring() -> Result<(), &'static str> {
    #[cfg(target_os = "linux")]
    {
        check_login_keyring_with(Path::new("/usr/bin/busctl")).await
    }
    #[cfg(not(target_os = "linux"))]
    {
        Ok(())
    }
}

/// Injectable executable boundary for hermetic probe tests. Production uses only
/// `/usr/bin/busctl`; arguments are fixed and never include credentials or agent content.
#[doc(hidden)]
pub async fn check_login_keyring_with(program: &Path) -> Result<(), &'static str> {
    let mut child = Command::new(program)
        .args([
            "--user",
            "--auto-start=no",
            "--timeout=2s",
            "call",
            "org.freedesktop.secrets",
            "/org/freedesktop/secrets/collection/login",
            "org.freedesktop.DBus.Properties",
            "Get",
            "ss",
            "org.freedesktop.Secret.Collection",
            "Locked",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .map_err(|_| LOGIN_KEYRING_NOT_READY)?;
    let stdout = child.stdout.take().ok_or(LOGIN_KEYRING_NOT_READY)?;
    // The expected variant reply is ten bytes. Bound malformed output and the entire child lifetime,
    // including a broken/missing bus. Cancellation drops the child and kills the owned probe.
    let result = tokio::time::timeout(Duration::from_secs(3), async {
        let mut bytes = Vec::new();
        stdout.take(65).read_to_end(&mut bytes).await.ok()?;
        let status = child.wait().await.ok()?;
        Some(status.success() && bytes == b"v b false\n")
    })
    .await;
    if matches!(result, Ok(Some(true))) {
        Ok(())
    } else {
        // Reap on timeout or malformed output; never retain/log stdout or stderr.
        let _ = child.kill().await;
        Err(LOGIN_KEYRING_NOT_READY)
    }
}
