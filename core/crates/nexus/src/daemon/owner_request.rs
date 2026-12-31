//! Only a wake-up crosses HTTP. The verified Gateway collects the signed
//! request and returns its result over daemon IPC, once per live dispatch.
use base64::{engine::general_purpose::STANDARD, Engine};
use http_body_util::Empty;
use hyper::{body::Bytes, client::conn::http1, Request};
use hyper_util::rt::TokioIo;
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    net::SocketAddr,
    path::Path,
    sync::{LazyLock, Mutex},
    time::{Duration, Instant},
};

const MAX_BODY: usize = 512 * 1024;
const BUDGET: Duration = Duration::from_secs(15);

struct Pending {
    boot: String,
    pid: u32,
    origin: String,
    deadline: Instant,
    request: Option<Value>,
    result: Option<Value>,
}

static ACTIVE: LazyLock<Mutex<HashMap<String, Pending>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

struct Dispatch(String);

impl Drop for Dispatch {
    fn drop(&mut self) {
        if let Ok(mut active) = ACTIVE.lock() {
            active.remove(&self.0);
        }
    }
}

fn owner_route(method: &str, target: &str) -> bool {
    if target.len() > 4096 || !target.bytes().all(|b| b.is_ascii_graphic())
        || target.contains(['#', '\\'])
    {
        return false;
    }
    let path = target.split('?').next().unwrap_or_default();
    let Some(rest) = path.strip_prefix("/api/v1/") else { return false };
    let parts: Vec<_> = rest.split('/').collect();
    if parts.iter().any(|s| s.is_empty() || matches!(*s, "." | "..")
        || !s.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_.:~".contains(&b)))
    {
        return false;
    }
    matches!((method, parts.as_slice()),
        ("GET", ["devices"])
        | ("POST", ["devices", "owner", "challenge" | "register" | "revoke"])
        | ("POST", ["devices", "enrollments"])
        | ("POST", ["devices", "enrollments", _, "approve" | "refuse"])
        | ("POST", ["devices", _, "revoke"])
        | ("PUT", ["devices", _, "grants"])
        | ("GET" | "PUT", ["admin", "settings", "remote-access"])
        | ("GET" | "POST", ["links"])
        | ("GET" | "DELETE", ["links", _])
        | ("POST", ["links", "invites" | "accept"])
        | ("PUT", ["links", "relay"])
        | ("DELETE", ["links", "invites", _])
        | ("POST", ["links", "accept", "preview"])
        | ("POST", ["links", _, "approve" | "refuse" | "rename" | "mode" | "visibility"])
        | ("GET" | "POST", ["links", _, "threads"])
        | ("DELETE", ["links", _, "threads", _])
    )
}

fn destination(home: &Path, origin: &str) -> Option<(SocketAddr, u32)> {
    let path = crate::cli::plugin_registry::gateway_discovery_path(home);
    let file: Value = serde_json::from_slice(&std::fs::read(path).ok()?).ok()?;
    let pid = u32::try_from(file["pid"].as_u64()?).ok()?;
    let discovered = file["url"].as_str()?.trim_end_matches('/');
    let authority = discovered.strip_prefix("http://")?;
    let addr: SocketAddr = match authority.strip_prefix("localhost:") {
        Some(port) => SocketAddr::from(([127, 0, 0, 1], port.parse().ok()?)),
        None => authority.parse().ok()?,
    };
    if !addr.ip().is_loopback() || addr.port() == 0 || pid == 0
        || (origin != format!("http://{addr}") && origin != discovered)
    {
        return None;
    }
    Some((addr, pid))
}

pub(super) async fn forward(home: &Path, boot: &str, params: &Value) -> Option<Value> {
    let origin = params["origin"].as_str()?;
    let method = params["method"].as_str()?;
    let target = params["pathAndQuery"].as_str()?;
    let body = params["bodyBase64"].as_str()?;
    if boot.is_empty() || params.as_object()?.len() != 4 || !owner_route(method, target)
        || body.len() > MAX_BODY * 2 || (method == "GET" && !body.is_empty())
    {
        return None;
    }
    let bytes = STANDARD.decode(body).ok()?;
    if bytes.len() > MAX_BODY || (!bytes.is_empty() && !serde_json::from_slice::<Value>(&bytes).ok()?.is_object()) {
        return None;
    }
    let (addr, pid) = destination(home, origin)?;
    let id = uuid::Uuid::new_v4().simple().to_string();
    {
        let mut active = ACTIVE.lock().ok()?;
        if active.len() >= 32 || active.contains_key(&id) {
            return None;
        }
        active.insert(id.clone(), Pending {
            boot: boot.to_owned(), pid, origin: origin.to_owned(), deadline: Instant::now() + BUDGET,
            request: Some(params.clone()), result: None,
        });
    }
    let dispatch = Dispatch(id);
    tokio::time::timeout(BUDGET, async {
        let socket = tokio::net::TcpStream::connect(addr).await.ok()?;
        let (mut sender, conn) = http1::handshake(TokioIo::new(socket)).await.ok()?;
        let wake = Request::post("/api/v1/admin/desktop-owner")
            .header("host", origin.strip_prefix("http://")?)
            .header("x-nexus-owner-request", dispatch.0.as_str())
            .header("connection", "close")
            .body(Empty::<Bytes>::new()).ok()?;
        let reply = async move {
            sender.ready().await?;
            sender.send_request(wake).await
        };
        tokio::pin!(reply);
        let response = tokio::select! {
            result = &mut reply => result.ok()?,
            _ = conn => reply.await.ok()?,
        };
        if response.status() != 204 {
            return None;
        }
        ACTIVE.lock().ok()?.remove(&dispatch.0)?.result
    }).await.ok()?
}

// Both calls require kernel verification of the installed Gateway in daemon_ipc.
pub(super) fn exchange(boot: &str, pid: u32, params: &Value, finish: bool) -> Option<Value> {
    let mut active = ACTIVE.lock().ok()?;
    let entry = active.get_mut(params["id"].as_str()?)?;
    if entry.boot != boot || entry.pid != pid || entry.origin != params["origin"].as_str()?
        || Instant::now() >= entry.deadline || entry.result.is_some()
    {
        return None;
    }
    if !finish {
        return entry.request.take();
    }
    let status = params["status"].as_u64()?;
    let body = params["bodyBase64"].as_str()?;
    if entry.request.is_some() || !(200..600).contains(&status) || body.len() > MAX_BODY * 2
        || STANDARD.decode(body).ok()?.len() > MAX_BODY
    {
        return None;
    }
    entry.result = Some(json!({"status":status,"bodyBase64":body}));
    Some(json!({"accepted":true}))
}
