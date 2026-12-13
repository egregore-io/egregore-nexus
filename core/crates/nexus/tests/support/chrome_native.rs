//! Explicit real-binary/real-native qualification, using only fixture-owned state.

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::{Method, Request, StatusCode};
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::TokioExecutor;
use serde_json::{json, Value};

struct HubChild(Child);
impl HubChild {
    fn stop(&mut self) -> std::process::ExitStatus {
        if let Some(status) = self.0.try_wait().unwrap() {
            return status;
        }
        // Only our owned fixture Hub; graceful shutdown reaps its upstream groups.
        unsafe { libc::kill(self.0.id() as i32, libc::SIGTERM) };
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            if let Some(status) = self.0.try_wait().unwrap() {
                return status;
            }
            if Instant::now() >= deadline {
                let _ = self.0.kill();
                return self.0.wait().unwrap();
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}
impl Drop for HubChild {
    fn drop(&mut self) {
        self.stop();
    }
}

fn executable(name: &str) -> PathBuf {
    std::env::split_paths(&std::env::var_os("PATH").unwrap())
        .map(|directory| directory.join(name))
        .find(|path| path.is_file())
        .unwrap_or_else(|| panic!("native fixture requires {name}"))
}

fn fixture_chrome() -> PathBuf {
    if let Some(path) = std::env::var_os("NEXUS_TEST_CHROME_EXECUTABLE") {
        let path = PathBuf::from(path);
        assert!(path.is_absolute() && path.is_file());
        return path;
    }
    let cache = PathBuf::from(std::env::var_os("HOME").unwrap()).join(".cache/ms-playwright");
    let mut candidates = Vec::new();
    if let Ok(entries) = std::fs::read_dir(cache) {
        for entry in entries.flatten() {
            if entry.file_name().to_string_lossy().starts_with("chromium-") {
                for suffix in ["chrome-linux64/chrome", "chrome-linux/chrome"] {
                    let path = entry.path().join(suffix);
                    if path.is_file() {
                        candidates.push(path);
                    }
                }
            }
        }
    }
    candidates.sort();
    candidates
        .pop()
        .or_else(|| {
            [
                "/opt/google/chrome/chrome",
                "/usr/bin/google-chrome",
                "/usr/bin/chromium",
            ]
            .iter()
            .map(PathBuf::from)
            .find(|path| path.is_file())
        })
        .expect("set NEXUS_TEST_CHROME_EXECUTABLE or provision disposable Chrome")
}

async fn http(
    base: &str,
    method: Method,
    path: &str,
    token: &str,
    sid: Option<&str>,
    body: Value,
) -> (StatusCode, Option<String>, Value) {
    let client: Client<HttpConnector, Full<Bytes>> =
        Client::builder(TokioExecutor::new()).build_http();
    let mut request = Request::builder()
        .method(method)
        .uri(format!("{base}{path}"))
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .header("MCP-Protocol-Version", "2025-03-26")
        .header("authorization", format!("Bearer {token}"));
    if let Some(sid) = sid {
        request = request.header("mcp-session-id", sid);
    }
    tokio::time::timeout(Duration::from_secs(90), async {
        let response = client
            .request(
                request
                    .body(Full::new(Bytes::from(body.to_string())))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let sid = response
            .headers()
            .get("mcp-session-id")
            .map(|value| value.to_str().unwrap().to_string());
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let value = if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes).unwrap()
        };
        (status, sid, value)
    })
    .await
    .expect("fixture HTTP operation timed out")
}

async fn rpc(base: &str, token: &str, sid: Option<&str>, method: &str, params: Value) -> Value {
    let (status, _, response) = http(
        base,
        Method::POST,
        "/mcp",
        token,
        sid,
        json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    response
}

async fn initialize(base: &str, token: &str) -> String {
    let (status, sid, response) = http(base, Method::POST, "/mcp", token, None, json!({
        "jsonrpc":"2.0","id":1,"method":"initialize","params":{
            "protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"t913-fixture","version":"1"}}
    })).await;
    assert_eq!(status, StatusCode::OK);
    assert!(response.get("error").is_none());
    let sid = sid.expect("initialize must issue a transport session");
    let (status, _, _) = http(
        base,
        Method::POST,
        "/mcp",
        token,
        Some(&sid),
        json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    sid
}

async fn grant(base: &str, admin: &str, agent: &str, effect: &str) {
    let (status, _, _) = http(
        base,
        Method::POST,
        "/grants/set",
        admin,
        None,
        json!({
            "agentId":agent,"target":"chrome_devtools","effect":effect,"actor":"fixture-owner"
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
}

async fn tool(base: &str, token: &str, sid: &str, name: &str, args: Value) -> Value {
    rpc(
        base,
        token,
        Some(sid),
        "tools/call",
        json!({
            "name":format!("chrome_devtools__{name}"),"arguments":args
        }),
    )
    .await
}

fn result(response: &Value) -> &Value {
    assert!(response.get("error").is_none(), "tool refused: {response}");
    assert_eq!(
        response["result"]["isError"], false,
        "tool failed: {response}"
    );
    &response["result"]["structuredContent"]
}

fn record_browser(path: &Path) {
    use sha2::{Digest, Sha256};
    use std::io::Read;
    let mut binary = std::fs::File::open(path).unwrap();
    let mut hash = Sha256::new();
    let mut buffer = [0u8; 65536];
    loop {
        let count = binary.read(&mut buffer).unwrap();
        if count == 0 {
            break;
        }
        hash.update(&buffer[..count]);
    }
    let version = Command::new(path).arg("--version").output().unwrap();
    assert!(version.status.success() && version.stdout.len() < 512);
    println!(
        "fixture Chrome={} sha256={} version={}",
        path.display(),
        format!("{:x}", hash.finalize()),
        String::from_utf8_lossy(&version.stdout).trim()
    );
}

#[tokio::test]
#[ignore = "explicit real-binary/native Chrome qualification through bq; needs pinned npm package and disposable Chrome"]
async fn binary_http_two_callers_share_native_chrome_with_grants_and_teardown() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let chrome = fixture_chrome();
    record_browser(&chrome);
    let npx = executable("npx");
    let bin = root.path().join("bin");
    std::fs::create_dir(&bin).unwrap();
    // The test-only PATH shim selects disposable Chromium and counts real upstream
    // starts. It execs actual npx + the production-pinned package; no fake MCP.
    let shim = bin.join("npx");
    std::fs::write(&shim, r#"#!/usr/bin/env python3
import os, sys
assert sys.argv[1:3] == ['-y', 'chrome-devtools-mcp@1.2.0']
assert '--isolated' in sys.argv and '--experimentalPageIdRouting' in sys.argv
with open(os.environ['NEXUS_TEST_NPX_STARTS'], 'a') as stream:
    stream.write(str(os.getpid()) + '\n')
real = os.environ['NEXUS_TEST_REAL_NPX']
os.execv(real, [real, *sys.argv[1:], '--executablePath', os.environ['NEXUS_TEST_CHROME_EXECUTABLE']])
"#).unwrap();
    std::fs::set_permissions(&shim, std::fs::Permissions::from_mode(0o700)).unwrap();
    for name in ["home", "tmp", "config", "cache", "data"] {
        std::fs::create_dir(root.path().join(name)).unwrap();
    }
    let starts = root.path().join("upstream-starts");
    let admin = uuid::Uuid::new_v4().to_string();
    let state = root.path().join("hub-state");
    let mut paths = vec![bin];
    paths.extend(std::env::split_paths(&std::env::var_os("PATH").unwrap()));
    let log = std::fs::File::create(root.path().join("hub.stderr")).unwrap();
    let mut hub = HubChild(
        Command::new(env!("CARGO_BIN_EXE_nexus"))
            .args([
                "mcp-hub",
                "run",
                "--chrome-devtools",
                "--no-playwright",
                "--allow-stub-broker",
                "--bind",
                "127.0.0.1:0",
            ])
            .arg("--nexus-home")
            .arg(root.path().join("nexus"))
            .arg("--state-dir")
            .arg(&state)
            .env_clear()
            .env("PATH", std::env::join_paths(paths).unwrap())
            .env("HOME", root.path().join("home"))
            .env("TMPDIR", root.path().join("tmp"))
            .env("XDG_CONFIG_HOME", root.path().join("config"))
            .env("XDG_CACHE_HOME", root.path().join("cache"))
            .env("XDG_DATA_HOME", root.path().join("data"))
            .env("NEXUS_HOME", root.path().join("nexus"))
            .env("NEXUS_MCP_HUB_ADMIN_TOKEN", &admin)
            .env("NEXUS_TEST_REAL_NPX", npx)
            .env("NEXUS_TEST_CHROME_EXECUTABLE", chrome)
            .env("NEXUS_TEST_NPX_STARTS", &starts)
            .env(
                "npm_config_cache",
                std::env::var_os("npm_config_cache").unwrap_or_else(|| "/work/npm-cache".into()),
            )
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(log)
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    let discovery = state.join("hub.json");
    while !discovery.exists() {
        assert!(
            hub.0.try_wait().unwrap().is_none(),
            "fixture Hub exited: {}",
            std::fs::read_to_string(root.path().join("hub.stderr")).unwrap()
        );
        assert!(
            Instant::now() < deadline,
            "fixture Hub did not publish readiness"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let discovered: Value = serde_json::from_slice(&std::fs::read(&discovery).unwrap()).unwrap();
    let base = format!("http://{}", discovered["bindAddr"].as_str().unwrap());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            axum::Router::new().route(
                "/",
                axum::routing::get(|| async {
                    axum::response::Html(
                        "<!doctype html><title>T913 owned fixture</title><p>fixture</p>",
                    )
                }),
            ),
        )
        .await
        .unwrap();
    });
    let check = async {
        let mut callers = Vec::new();
        for agent in ["fixture-a", "fixture-b"] {
            let (status, _, issued) = http(&base, Method::POST, "/tokens/issue", &admin, None,
                json!({"agentId":agent,"sessionId":format!("{agent}-session"),"incarnationId":"fixture-1","name":agent,"project":"fixture"})).await;
            assert_eq!(status, StatusCode::OK);
            assert!(issued["suppressedServers"]
                .as_array()
                .unwrap()
                .iter()
                .any(|name| name == "chrome-devtools-mcp"));
            let token = issued["token"].as_str().unwrap().to_string();
            grant(&base, &admin, agent, "allow").await;
            let sid = initialize(&base, &token).await;
            callers.push((token, sid));
        }
        let (a, sa) = &callers[0];
        let (b, sb) = &callers[1];
        let listed = rpc(&base, a, Some(sa), "tools/list", json!({})).await;
        let tools = listed["result"]["tools"]
            .as_array()
            .expect("authenticated tools/list");
        assert!(tools
            .iter()
            .any(|t| t["name"] == "chrome_devtools__new_page"));
        assert!(!tools.iter().any(|t| t["name"] == "chrome_devtools__click"));
        let pa = tool(
            &base,
            a,
            sa,
            "new_page",
            json!({"url":format!("http://{address}/?caller=A")}),
        )
        .await;
        let pb = tool(
            &base,
            b,
            sb,
            "new_page",
            json!({"url":format!("http://{address}/?caller=B")}),
        )
        .await;
        let aid = result(&pa)["pages"][0]["id"].as_u64().unwrap();
        let bid = result(&pb)["pages"][0]["id"].as_u64().unwrap();
        assert_ne!(aid, bid);
        let set = tool(&base, a, sa, "evaluate_script", json!({"function":"() => { document.cookie='caller=A'; localStorage.setItem('caller','A'); return location.href; }"})).await;
        assert!(result(&set)["message"]
            .as_str()
            .unwrap()
            .contains("caller=A"));
        let clean = tool(&base, b, sb, "evaluate_script", json!({"function":"() => ({ cookie: document.cookie, local: localStorage.getItem('caller') })"})).await;
        let clean = result(&clean)["message"].as_str().unwrap();
        assert!(!clean.contains("caller=A") && clean.contains("null"));
        result(&tool(&base, a, sa, "select_page", json!({"pageId":aid})).await);
        result(&tool(&base, b, sb, "select_page", json!({"pageId":bid})).await);
        let (ra, rb) = tokio::join!(
            tool(
                &base,
                a,
                sa,
                "evaluate_script",
                json!({"function":"() => location.href"})
            ),
            tool(
                &base,
                b,
                sb,
                "evaluate_script",
                json!({"function":"() => location.href"})
            )
        );
        assert!(result(&ra)["message"]
            .as_str()
            .unwrap()
            .contains("caller=A"));
        assert!(!ra.to_string().contains("caller=B"));
        assert!(result(&rb)["message"]
            .as_str()
            .unwrap()
            .contains("caller=B"));
        assert!(!rb.to_string().contains("caller=A"));
        let denied = tool(
            &base,
            a,
            sa,
            "evaluate_script",
            json!({"pageId":bid,"function":"() => location.href"}),
        )
        .await;
        assert_eq!(denied["error"]["code"], -32003);
        grant(&base, &admin, "fixture-a", "deny").await;
        let denied = tool(&base, a, sa, "list_pages", json!({})).await;
        assert_eq!(denied["error"]["code"], -32003);
        result(&tool(&base, b, sb, "list_pages", json!({})).await);
        grant(&base, &admin, "fixture-a", "allow").await;
        let (status, _, _) = http(&base, Method::DELETE, "/mcp", a, Some(sa), Value::Null).await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let fresh = initialize(&base, a).await;
        let empty = tool(&base, a, &fresh, "list_pages", json!({})).await;
        assert!(result(&empty)["pages"].as_array().unwrap().is_empty());
        assert!(!empty.to_string().contains("caller=B"));
        assert_eq!(
            result(&tool(&base, b, sb, "list_pages", json!({})).await)["pages"][0]["id"],
            bid
        );
        let starts = std::fs::read_to_string(&starts).unwrap();
        assert_eq!(
            starts.lines().count(),
            1,
            "both authenticated callers must share one real native upstream"
        );
        println!("real Hub binary: two authenticated callers, one native upstream, storage/page fences, grants and DELETE/reinitialize passed");
    };
    let outcome = tokio::time::timeout(Duration::from_secs(180), check).await;
    let status = hub.stop();
    server.abort();
    assert!(status.success(), "fixture Hub graceful shutdown failed");
    assert!(
        !discovery.exists(),
        "fixture Hub must retire its discovery record"
    );
    outcome.expect("native binary qualification timed out");
}
