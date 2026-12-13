//! Native OpenCode HTTP session fork (`POST /session/{id}/fork`, T-529).
//!
//! OpenCode's server API forks a session non-destructively at an optional `messageID`, returning
//! a new session object while leaving the original session untouched and resumable.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

use serde_json::{json, Value};

/// Outcome of an OpenCode `/session/{id}/fork` call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenCodeForkOutcome {
    pub original_session_id: String,
    pub forked_session_id: String,
}

/// Errors from calling OpenCode's fork endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OpenCodeForkError {
    InvalidBaseUrl(String),
    Transport(String),
    HttpStatus(u16, String),
    Decode(String),
}

impl std::fmt::Display for OpenCodeForkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidBaseUrl(url) => write!(f, "invalid OpenCode base URL: {url}"),
            Self::Transport(msg) => write!(f, "OpenCode fork transport error: {msg}"),
            Self::HttpStatus(code, body) => write!(f, "OpenCode fork HTTP {code}: {body}"),
            Self::Decode(msg) => write!(f, "OpenCode fork decode error: {msg}"),
        }
    }
}

impl std::error::Error for OpenCodeForkError {}

/// Parse `http://host:port` into `(host_port, base_path)`.
fn parse_http_base(base_url: &str) -> Result<(String, String), OpenCodeForkError> {
    let trimmed = base_url.trim().trim_end_matches('/');
    let rest = trimmed
        .strip_prefix("http://")
        .ok_or_else(|| OpenCodeForkError::InvalidBaseUrl(base_url.to_string()))?;
    let (host_port, path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, ""),
    };
    if host_port.is_empty() {
        return Err(OpenCodeForkError::InvalidBaseUrl(base_url.to_string()));
    }
    Ok((host_port.to_string(), path.to_string()))
}

/// Call `POST <base_url>/session/<session_id>/fork` with optional `{ "messageID": ... }`.
pub fn fork_opencode_session(
    base_url: &str,
    session_id: &str,
    message_id: Option<&str>,
    timeout: Duration,
) -> Result<OpenCodeForkOutcome, OpenCodeForkError> {
    let (host_port, base_path) = parse_http_base(base_url)?;
    let path = format!("{base_path}/session/{session_id}/fork");
    let body_json = match message_id {
        Some(id) if !id.trim().is_empty() => json!({ "messageID": id }),
        _ => json!({}),
    };
    let body_bytes = body_json.to_string();

    let mut stream = TcpStream::connect(&host_port)
        .map_err(|e| OpenCodeForkError::Transport(format!("connect {host_port}: {e}")))?;
    let _ = stream.set_read_timeout(Some(timeout));
    let _ = stream.set_write_timeout(Some(timeout));

    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: {host_port}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body_bytes.len(),
        body_bytes
    );
    stream
        .write_all(req.as_bytes())
        .map_err(|e| OpenCodeForkError::Transport(format!("write request: {e}")))?;

    let mut raw_resp = String::new();
    stream
        .read_to_string(&mut raw_resp)
        .map_err(|e| OpenCodeForkError::Transport(format!("read response: {e}")))?;

    let (head, body) = raw_resp
        .split_once("\r\n\r\n")
        .ok_or_else(|| OpenCodeForkError::Decode("malformed HTTP response".to_string()))?;
    let status_line = head.lines().next().unwrap_or_default();
    let status_code: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| OpenCodeForkError::Decode(format!("invalid status line: {status_line}")))?;

    if !(200..300).contains(&status_code) {
        return Err(OpenCodeForkError::HttpStatus(
            status_code,
            body.trim().to_string(),
        ));
    }

    let parsed: Value = serde_json::from_str(body.trim())
        .map_err(|e| OpenCodeForkError::Decode(format!("invalid JSON body: {e}")))?;
    let forked_id = parsed
        .get("id")
        .and_then(Value::as_str)
        .or_else(|| parsed.get("sessionId").and_then(Value::as_str))
        .or_else(|| {
            parsed
                .get("session")
                .and_then(|s| s.get("id"))
                .and_then(Value::as_str)
        })
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            OpenCodeForkError::Decode(format!("fork response missing session id: {parsed}"))
        })?;

    Ok(OpenCodeForkOutcome {
        original_session_id: session_id.to_string(),
        forked_session_id: forked_id.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::thread;

    #[test]
    fn posts_to_opencode_session_fork_and_returns_new_session_id() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let mut buf = [0u8; 4096];
            let n = sock.read(&mut buf).unwrap();
            let req = String::from_utf8_lossy(&buf[..n]).to_string();
            assert!(req.starts_with("POST /session/ses_orig/fork HTTP/1.1"));
            assert!(req.contains(r#""messageID":"msg_2""#));
            let body = r#"{"id":"ses_fork_1","title":"Test (fork #1)"}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            sock.write_all(resp.as_bytes()).unwrap();
        });

        let out = fork_opencode_session(
            &format!("http://{addr}"),
            "ses_orig",
            Some("msg_2"),
            Duration::from_secs(5),
        )
        .unwrap();
        assert_eq!(out.original_session_id, "ses_orig");
        assert_eq!(out.forked_session_id, "ses_fork_1");
        server.join().unwrap();
    }
}
