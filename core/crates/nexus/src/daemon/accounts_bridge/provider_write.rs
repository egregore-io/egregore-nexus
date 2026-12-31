//! A verified provider inherits only its single stdin request. The socket's
//! kernel peer and the still-running image must match on every callback.
use super::*;
use std::sync::Mutex;

struct Grant {
    #[cfg(not(windows))]
    identity: (u64, (u64, u64)),
    #[cfg(windows)]
    identity: windows::Provider,
    request: Value,
    consumed: bool,
    callbacks: HashSet<String>,
}

fn grants() -> &'static Mutex<HashMap<u32, Grant>> {
    static TABLE: OnceLock<Mutex<HashMap<u32, Grant>>> = OnceLock::new();
    TABLE.get_or_init(Default::default)
}

#[cfg(target_os = "linux")]
fn live(pid: u32) -> Option<(u64, (u64, u64))> {
    use std::os::unix::fs::MetadataExt;
    let p = nexus_common::process_ids::process_identity_for_pid(pid)?;
    if !p.is_live || p.ids.os_pgid != pid {
        return None;
    }
    let m = fs::metadata(format!("/proc/{pid}/exe")).ok()?;
    Some((p.start_time_ticks?, (m.dev(), m.ino())))
}
#[cfg(not(any(target_os = "linux", windows)))]
fn live(_: u32) -> Option<(u64, (u64, u64))> {
    None
}

pub(super) struct Lease(u32);
impl Lease {
    pub(super) fn consumed(&self) -> bool {
        grants()
            .lock()
            .is_ok_and(|table| table.get(&self.0).is_some_and(|g| g.consumed))
    }
}
impl Drop for Lease {
    fn drop(&mut self) {
        if let Ok(mut table) = grants().lock() {
            table.remove(&self.0);
        }
    }
}

#[cfg(windows)]
mod windows;
#[cfg(windows)]
pub(super) use windows::Prepared;

fn denied() -> AccountsBridgeError {
    AccountsBridgeError::unavailable("cannot bind account write to verified provider")
}

#[cfg(not(windows))]
pub(super) fn register(
    pid: Option<u32>,
    record: &PluginRecord,
    payload: &[u8],
) -> Result<Lease, AccountsBridgeError> {
    let pid = pid.ok_or_else(denied)?;
    let (start, image) = live(pid).ok_or_else(denied)?;
    let pinned = record
        .manifest
        .files
        .get(record.manifest.binary.trim())
        .ok_or_else(denied)?;
    if !sha256_file_hex(Path::new(&format!("/proc/{pid}/exe")))?.eq_ignore_ascii_case(pinned)
        || live(pid) != Some((start, image))
    {
        return Err(denied());
    }
    insert(pid, (start, image), payload)
}

fn insert(
    pid: u32,
    #[cfg(not(windows))] identity: (u64, (u64, u64)),
    #[cfg(windows)] identity: windows::Provider,
    payload: &[u8],
) -> Result<Lease, AccountsBridgeError> {
    let request = serde_json::from_slice(payload).map_err(|_| denied())?;
    let mut table = grants().lock().map_err(|_| denied())?;
    if table.contains_key(&pid) {
        return Err(denied());
    }
    table.insert(
        pid,
        Grant {
            identity,
            request,
            consumed: false,
            callbacks: HashSet::new(),
        },
    );
    Ok(Lease(pid))
}

pub(in crate::daemon) fn authorize(pid: u32, method: &str, params: &Value) -> bool {
    let Ok(mut table) = grants().lock() else {
        return false;
    };
    let Some(g) = table.get_mut(&pid) else {
        return false;
    };
    #[cfg(not(windows))]
    let live_provider = live(pid) == Some(g.identity);
    #[cfg(windows)]
    let live_provider = g.identity.matches(pid);
    if !live_provider {
        return false;
    }
    if method == "local.accounts.consumeWrite" {
        if g.consumed || params != &g.request {
            return false;
        }
        g.consumed = true;
        return true;
    }
    if !g.consumed {
        return false;
    }
    let p = &g.request["params"];
    let Some(id) = p["id"].as_str().or_else(|| p["accountId"].as_str()) else {
        return false;
    };
    if params["accountId"].as_str() != Some(id) {
        return false;
    }
    let operation = g.request["method"].as_str().unwrap_or_default();
    let allowed = match method {
        "account_binding.set_account_status" => match operation {
            "accounts.pause" => params["status"] == "disabled",
            "accounts.resume" | "accounts.completeLogin" => params["status"] == "active",
            "accounts.remove" => params["status"] == "archived",
            "accounts.refreshUsage" => {
                matches!(params["status"].as_str(), Some("active" | "pending_signin"))
            }
            _ => false,
        },
        "account_binding.set_account_proxy" => match operation {
            "accounts.setProxy" | "accounts.prepareLogin" => {
                p.get("proxyUrl").is_some() && p["proxyUrl"] == params["proxyUrl"]
            }
            _ => g.callbacks.contains("account_binding.set_account_status"),
        },
        "account_binding.report_auth_probe" => operation == "accounts.refreshUsage",
        _ => false,
    };
    allowed && g.callbacks.insert(method.to_owned())
}
