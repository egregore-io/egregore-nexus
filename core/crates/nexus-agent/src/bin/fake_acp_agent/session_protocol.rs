//! Disposable raw ACP v1 peer, independent of the SDK and the engine's internal API.
//!
//! All flags are scoped to `FAKE_ACP_SESSION_PROTOCOL=1`:
//! - `FAKE_ACP_PROTOCOL_STOP_REASON`: one of the five v1 stop reasons (default `end_turn`).
//! - `FAKE_ACP_PROTOCOL_ERROR`: `absent`, `null`, or `structured` error data on prompt.
//! - `FAKE_ACP_PROTOCOL_UPDATES` / `FAKE_ACP_PROTOCOL_UNSOLICITED`: arrays of exact
//!   session/update params, emitted before the prompt result / after session/new.
//! - `FAKE_ACP_PROTOCOL_PERMISSION=1`: hold the prompt for an exact permission answer.
//! - `FAKE_ACP_PROTOCOL_HOLD_PROMPT=1`: hold the prompt until session/cancel.
//! - `FAKE_ACP_PROTOCOL_RAW_UPDATE`: intentionally unvalidated session/update params.
//! - `FAKE_ACP_PROTOCOL_FLOOD_UPDATES`: repeat a small update this many times (max 65536).
//! - `FAKE_ACP_PROTOCOL_EOF=prompt|result`: close stdio before/after the prompt result.
//! - `FAKE_ACP_PROTOCOL_PREFIX_UPDATES` / `FAKE_ACP_PROTOCOL_AFTER_RESULT_UPDATES`:
//!   exact updates before a held write flush / after the correlated prompt result.
//! - `FAKE_ACP_PROTOCOL_PREFIX_CONTROL_UPDATES`: emit exact updates on `U` at the
//!   prefix control socket, acknowledge `U`, and remain held until the release byte.
//!
//! Input is admitted only through AcpMessage. Safe structured values are serialized
//! directly; fixture update token streams are retained as RawValue, never reparsed
//! through serde's special Value map visitor. Only explicitly configured disposable
//! fixture witness files capture raw traffic; this is never provider credential discovery.

use std::io;

use nexus_contracts::acp::{AcpMessage, AcpMessageKind, ACP_PROTOCOL_VERSION};
use serde_json::{value::RawValue, Map, Value};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};

use super::FAKE_SESSION_ID;

const INITIALIZE_RESULT: &str = r#"{"protocolVersion":1,"agentCapabilities":{"loadSession":true,"promptCapabilities":{"image":true,"audio":true,"embeddedContext":true}},"_meta":{"raw_init_probe":true,"exact":9007199254740993,"$serde_json::private::Number":"ordinary-number-key","$serde_json::private::RawValue":"ordinary-raw-key"},"fixtureRoot":{"exact":9007199254740993}}"#;
const PERMISSION_ID: &str = "9007199254740993";

struct PendingPrompt {
    request: AcpMessage,
    permission: Option<AcpMessage>,
}

fn invalid_fixture() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid raw ACP fixture")
}

fn enabled(variable: &str) -> bool {
    std::env::var(variable).as_deref() == Ok("1")
}

/// Only serialize the already-admitted safe Value tree, never AcpMessage/RawValue
/// into a generic Value serializer.
fn json(value: &Value) -> io::Result<String> {
    serde_json::to_string(value).map_err(|_| invalid_fixture())
}

async fn emit(writer: &mut (impl AsyncWrite + Unpin), wire: &str) -> io::Result<()> {
    if enabled("FAKE_ACP_PROTOCOL_SPLIT_WRITES") {
        for part in wire.as_bytes().chunks(113) {
            writer.write_all(part).await?;
            writer.flush().await?;
        }
    } else {
        writer.write_all(wire.as_bytes()).await?;
    }
    writer.write_all(b"\n").await?;
    writer.flush().await
}

async fn reply(
    writer: &mut (impl AsyncWrite + Unpin),
    request: &AcpMessage,
    field: &str,
    body: &str,
) -> io::Result<()> {
    let id = json(request.id().ok_or_else(invalid_fixture)?)?;
    emit(
        writer,
        &format!(r#"{{"jsonrpc":"2.0","id":{id},"{field}":{body}}}"#),
    )
    .await
}

async fn updates(writer: &mut (impl AsyncWrite + Unpin), variable: &str) -> io::Result<()> {
    let Ok(raw) = std::env::var(variable) else {
        return Ok(());
    };
    // Parsing RawValue containers does not interpret private serde token keys.
    let params: Vec<Box<RawValue>> = serde_json::from_str(&raw).map_err(|_| invalid_fixture())?;
    for param in params {
        let wire = format!(
            r#"{{"jsonrpc":"2.0","method":"session/update","params":{}}}"#,
            param.get()
        );
        AcpMessage::parse(ACP_PROTOCOL_VERSION, &wire).map_err(|_| invalid_fixture())?;
        emit(writer, &wire).await?;
    }
    Ok(())
}

fn prompt_meta(request: &AcpMessage, permission_response: Option<&AcpMessage>) -> Value {
    let params = &request.value()["params"];
    let mut meta = Map::new();
    meta.insert("prompt".into(), params["prompt"].clone());
    meta.insert("params".into(), params.clone());
    meta.insert("request".into(), request.value().clone());
    meta.insert(
        "raw_request".into(),
        Value::String(request.raw_json().into()),
    );
    if let Some(value) = params.get("_meta") {
        meta.insert("_meta".into(), value.clone());
    }
    if let Some(response) = permission_response {
        meta.insert("permission_response".into(), response.value().clone());
    }
    Value::Object(meta)
}

async fn finish_prompt(
    writer: &mut (impl AsyncWrite + Unpin),
    request: &AcpMessage,
    cancelled: bool,
    permission_response: Option<&AcpMessage>,
) -> io::Result<()> {
    if !cancelled {
        if let Ok(mode) = std::env::var("FAKE_ACP_PROTOCOL_ERROR") {
            let data = match mode.as_str() {
                "absent" => "",
                "null" => r#", "data":null"#,
                "structured" => {
                    r#", "data":{"fixture":true,"exact":9007199254740993,"$serde_json::private::Number":"ordinary-number-key","$serde_json::private::RawValue":"ordinary-raw-key"}"#
                }
                _ => return Err(invalid_fixture()),
            };
            return reply(
                writer,
                request,
                "error",
                &format!(r#"{{"code":-32042,"message":"fixture prompt error"{data}}}"#),
            )
            .await;
        }
    }
    let reason = if cancelled {
        "cancelled".to_owned()
    } else {
        std::env::var("FAKE_ACP_PROTOCOL_STOP_REASON").unwrap_or_else(|_| "end_turn".into())
    };
    if !matches!(
        reason.as_str(),
        "end_turn" | "max_tokens" | "max_turn_requests" | "refusal" | "cancelled"
    ) {
        return Err(invalid_fixture());
    }
    let meta = json(&prompt_meta(request, permission_response))?;
    let extra = if enabled("FAKE_ACP_PROTOCOL_EXTENSION_CONFIG") {
        let root = serde_json::to_string(&request.value()["params"]["sessionId"])
            .map_err(|_| invalid_fixture())?;
        emit(writer, &format!(r#"{{"jsonrpc":"2.0","method":"_fixture/config_update","params":{{"sessionId":{root},"configOptions":[{{"type":"boolean","currentValue":true,"_meta":{{"exact":1e0}}}}]}}}}"#)).await?;
        ",\"configOptions\":[{\"type\":\"boolean\",\"currentValue\":true,\"_meta\":{\"exact\":1e0}}]"
    } else {
        ""
    };
    reply(
        writer,
        request,
        "result",
        &format!(r#"{{"stopReason":"{reason}","_meta":{meta}{extra}}}"#),
    )
    .await?;
    updates(writer, "FAKE_ACP_PROTOCOL_AFTER_RESULT_UPDATES").await
}

async fn finish_setter(
    writer: &mut (impl AsyncWrite + Unpin),
    request: &AcpMessage,
) -> io::Result<()> {
    if let Ok(error) = std::env::var("FAKE_ACP_PROTOCOL_SETTER_ERROR") {
        return reply(writer, request, "error", &error).await;
    }
    let variable = if request.method() == Some("session/set_config_option") {
        "FAKE_ACP_PROTOCOL_CONFIG_REPLY"
    } else {
        "FAKE_ACP_PROTOCOL_MODE_REPLY"
    };
    let mut body = std::env::var(variable).unwrap_or_else(|_| "{}".into());
    if request.method() == Some("session/set_config_option") {
        if let Ok(raw) = std::env::var("FAKE_ACP_PROTOCOL_CONFIG_REPLY_BY_VALUE") {
            let replies: Value = serde_json::from_str(&raw).map_err(|_| invalid_fixture())?;
            if let Some(value) = request.value()["params"]["value"].as_str() {
                if let Some(reply) = replies.get(value) {
                    body = reply.to_string();
                }
            }
        }
    }
    if enabled("FAKE_ACP_PROTOCOL_BOOLEAN_ECHO") {
        let value = request.value()["params"]["value"]
            .as_bool()
            .ok_or_else(invalid_fixture)?;
        body = body.replace(
            "\"__BOOLEAN_VALUE__\"",
            if value { "true" } else { "false" },
        );
    }
    reply(writer, request, "result", &body).await?;
    if let Ok(path) = std::env::var("FAKE_ACP_PROTOCOL_SETTER_REPLY_WITNESS") {
        std::fs::write(
            path,
            json(&serde_json::json!({
                "requestId":request.id(), "method":request.method(), "resultFlushed":true
            }))?,
        )?;
    }
    updates(writer, "FAKE_ACP_PROTOCOL_SETTER_UPDATES").await
}

pub(super) async fn run() -> io::Result<()> {
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let mut writer = tokio::io::stdout();
    let mut pending: Option<PendingPrompt> = None;
    let mut cancels = 0usize;
    let mut prompts = 0usize;
    let mut creations = 0usize;
    let mut notifications = Vec::new();
    let mut setters = Vec::new();
    let mut pending_setter = None;
    let mut boolean_config = false;
    let mut prefix_barrier = false;

    loop {
        let mut prefix = String::new();
        if prefix_barrier {
            prefix_barrier = false;
            // Disposable Unix control socket only. Consume a real native byte, then
            // stop reading the large prompt without polling a file or sleeping.
            #[cfg(unix)]
            {
                let mut byte = [0];
                lines.get_mut().read_exact(&mut byte).await?;
                if byte[0] != b'{' {
                    return Err(invalid_fixture());
                }
                prefix.push('{');
                let path = std::env::var("FAKE_ACP_PROTOCOL_PREFIX_BARRIER")
                    .map_err(|_| invalid_fixture())?;
                let mut control = tokio::net::UnixStream::connect(path).await?;
                control.write_all(b"P").await?;
                emit(&mut writer,r#"{"jsonrpc":"2.0","method":"_fixture/native_write_held","params":{"sessionId":"fake-session-1","prefixBytes":1}}"#).await?;
                updates(&mut writer, "FAKE_ACP_PROTOCOL_PREFIX_UPDATES").await?;
                if enabled("FAKE_ACP_PROTOCOL_PREFIX_PERMISSION") {
                    emit(&mut writer,&format!(r#"{{"jsonrpc":"2.0","id":{PERMISSION_ID},"method":"session/request_permission","params":{{"sessionId":"fake-session-1","toolCall":{{"toolCallId":"prefix-proof"}},"options":[{{"optionId":"allow-once","name":"Allow once","kind":"allow_once"}}]}}}}"#)).await?;
                }
                loop {
                    control.read_exact(&mut byte).await?;
                    if byte[0] != b'U'
                        || std::env::var_os("FAKE_ACP_PROTOCOL_PREFIX_CONTROL_UPDATES").is_none()
                    {
                        break;
                    }
                    updates(&mut writer, "FAKE_ACP_PROTOCOL_PREFIX_CONTROL_UPDATES").await?;
                    control.write_all(b"U").await?;
                }
                if byte[0] == b'X' {
                    return Ok(());
                }
            }
            #[cfg(not(unix))]
            return Err(invalid_fixture());
        }
        let Some(line) = lines.next_line().await? else {
            break;
        };
        let line = if prefix.is_empty() {
            line
        } else {
            prefix + &line
        };
        if line.trim().is_empty() {
            continue;
        }
        let message =
            AcpMessage::parse(ACP_PROTOCOL_VERSION, &line).map_err(|_| invalid_fixture())?;
        if let Ok(path) = std::env::var("FAKE_ACP_PROTOCOL_WIRE_WITNESS") {
            use std::io::Write;
            let mut file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)?;
            writeln!(file, "{}", message.raw_json())?;
        }
        match message.kind() {
            AcpMessageKind::Response => {
                // An unrelated, rounded or stringified ID must not release the prompt.
                let matches_permission = pending
                    .as_ref()
                    .and_then(|prompt| prompt.permission.as_ref())
                    .is_some_and(|request| message.validate_response_to(request).is_ok());
                if matches_permission {
                    if let Ok(path) = std::env::var("FAKE_ACP_PROTOCOL_PERMISSION_RESPONSE_WITNESS")
                    {
                        std::fs::write(path, b"answered")?;
                    }
                    let prompt = pending.take().expect("matching pending permission");
                    let cancelled = message.value()["result"]["outcome"]["outcome"] == "cancelled";
                    finish_prompt(&mut writer, &prompt.request, cancelled, Some(&message)).await?;
                }
            }
            AcpMessageKind::Notification => {
                notifications.push(message.method().unwrap().to_owned());
                if let Ok(path) = std::env::var("FAKE_ACP_PROTOCOL_NOTIFICATION_WITNESS") {
                    std::fs::write(
                        path,
                        serde_json::to_string(&notifications).map_err(|_| invalid_fixture())?,
                    )?;
                }
                if message.method() == Some("session/cancel") {
                    cancels += 1;
                    if let Ok(path) = std::env::var("FAKE_ACP_PROTOCOL_CANCEL_WITNESS") {
                        std::fs::write(path, cancels.to_string())?;
                    }
                    let matches_session = pending.as_ref().is_some_and(|prompt| {
                        prompt.request.value()["params"]["sessionId"]
                            == message.value()["params"]["sessionId"]
                    });
                    if matches_session {
                        let prompt = pending.take().expect("matching pending session");
                        finish_prompt(&mut writer, &prompt.request, true, None).await?;
                    }
                }
                // Notifications, including extension methods, never receive replies.
            }
            AcpMessageKind::Request => {
                if let Ok(path) = std::env::var("FAKE_ACP_PROTOCOL_BOOTSTRAP_WITNESS") {
                    use std::io::Write;
                    let mut file = std::fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(path)?;
                    writeln!(file, "{}", message.raw_json())?;
                }
                match message.method() {
                    Some("initialize") => {
                        boolean_config = message.value()["params"]["clientCapabilities"]["session"]
                            ["configOptions"]["boolean"]
                            .is_object();
                        if let Ok(path) = std::env::var("FAKE_ACP_PROTOCOL_INITIALIZE_WITNESS") {
                            std::fs::write(path, message.raw_json())?;
                        }
                        if let Ok(path) = std::env::var("FAKE_ACP_PROTOCOL_INITIALIZE_GATE") {
                            std::fs::write(&path, b"entered")?;
                            let release = std::path::Path::new(&path).with_extension("release");
                            while !release.exists() {
                                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                            }
                        }
                        let mut result =
                            if let Ok(raw) = std::env::var("FAKE_ACP_PROTOCOL_INITIALIZE_RESULT") {
                                raw
                            } else if enabled("FAKE_ACP_PROTOCOL_NO_IMAGE") {
                                INITIALIZE_RESULT.replace("\"image\":true", "\"image\":false")
                            } else {
                                INITIALIZE_RESULT.into()
                            };
                        if enabled("FAKE_ACP_PROTOCOL_VERSION_TWO") {
                            result =
                                result.replace("\"protocolVersion\":1", "\"protocolVersion\":2");
                        }
                        if enabled("FAKE_ACP_PROTOCOL_EXTENSION_CONFIG") {
                            result = format!("{{\"configOptions\":[{{\"type\":\"boolean\",\"currentValue\":true}}],{}", &result[1..]);
                        }
                        reply(&mut writer, &message, "result", &result).await?;
                        updates(&mut writer, "FAKE_ACP_PROTOCOL_POST_INITIALIZE_UPDATES").await?;
                    }
                    Some("authenticate" | "logout") => {
                        let auth = message.method() == Some("authenticate");
                        if auth {
                            if let Ok(path) = std::env::var("FAKE_ACP_PROTOCOL_AUTH_GATE") {
                                std::fs::write(&path, b"entered")?;
                                let release = std::path::Path::new(&path).with_extension("release");
                                while !release.exists() {
                                    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                                }
                            }
                        }
                        let error_key = if auth {
                            "FAKE_ACP_PROTOCOL_AUTH_ERROR"
                        } else {
                            "FAKE_ACP_PROTOCOL_LOGOUT_ERROR"
                        };
                        if let Ok(raw) = std::env::var(error_key) {
                            reply(&mut writer, &message, "error", &raw).await?;
                        } else {
                            let result_key = if auth {
                                "FAKE_ACP_PROTOCOL_AUTH_RESULT"
                            } else {
                                "FAKE_ACP_PROTOCOL_LOGOUT_RESULT"
                            };
                            let raw = std::env::var(result_key).unwrap_or_else(|_| r#"{"_meta":{"native":true,"exact":9007199254740993,"exp":1e0,"$serde_json::private::Number":"ordinary"}}"#.into());
                            reply(&mut writer, &message, "result", &raw).await?;
                        }
                    }
                    Some("session/new") => {
                        creations += 1;
                        let root = std::env::var("FAKE_ACP_PROTOCOL_ROOT")
                            .unwrap_or_else(|_| FAKE_SESSION_ID.into());
                        let root = if creations == 1 {
                            root
                        } else {
                            format!("{root}-secondary-{creations}")
                        };
                        if let Ok(path) = std::env::var("FAKE_ACP_PROTOCOL_CREATION_WITNESS") {
                            std::fs::write(
                                path,
                                json(
                                    &serde_json::json!({"count":creations,"request":message.value()}),
                                )?,
                            )?;
                        }
                        if creations == 1 {
                            if let Ok(path) = std::env::var("FAKE_ACP_PROTOCOL_INITIAL_NEW_GATE") {
                                std::fs::write(&path, b"entered")?;
                                let release = std::path::Path::new(&path).with_extension("release");
                                while !release.exists() {
                                    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                                }
                            }
                            if std::env::var("FAKE_ACP_PROTOCOL_EOF").as_deref() == Ok("new") {
                                return Ok(());
                            }
                            if let Ok(raw) = std::env::var("FAKE_ACP_PROTOCOL_INITIAL_NEW_ERROR") {
                                if enabled("FAKE_ACP_PROTOCOL_INITIAL_NEW_FOREIGN_ID") {
                                    emit(
                                        &mut writer,
                                        &format!(
                                            r#"{{"jsonrpc":"2.0","id":"foreign","error":{raw}}}"#
                                        ),
                                    )
                                    .await?;
                                } else {
                                    reply(&mut writer, &message, "error", &raw).await?;
                                }
                                if let Ok(path) =
                                    std::env::var("FAKE_ACP_PROTOCOL_INITIAL_NEW_REPLIED")
                                {
                                    std::fs::write(path, b"replied")?;
                                }
                                continue;
                            }
                        }
                        if creations > 1 {
                            if enabled("FAKE_ACP_PROTOCOL_CREATION_PERMISSION") {
                                let session =
                                    serde_json::to_string(&root).map_err(|_| invalid_fixture())?;
                                emit(&mut writer, &format!(r#"{{"jsonrpc":"2.0","id":"bootstrap","method":"session/request_permission","params":{{"sessionId":{session},"toolCall":{{"toolCallId":"bootstrap"}},"options":[{{"optionId":"allow","name":"Allow","kind":"allow_once"}}]}}}}"#)).await?;
                                let answer =
                                    lines.next_line().await?.ok_or_else(invalid_fixture)?;
                                if let Ok(path) =
                                    std::env::var("FAKE_ACP_PROTOCOL_CREATION_PERMISSION_WITNESS")
                                {
                                    std::fs::write(path, answer)?;
                                }
                            }
                            if let Ok(path) = std::env::var("FAKE_ACP_PROTOCOL_CREATION_GATE") {
                                std::fs::write(&path, b"entered")?;
                                let release = std::path::Path::new(&path).with_extension("release");
                                while !release.exists() {
                                    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                                }
                            }
                            if enabled("FAKE_ACP_PROTOCOL_CREATION_ERROR") {
                                reply(&mut writer, &message, "error", r#"{"code":-32000,"message":"fixture creation refused","data":null}"#).await?;
                                continue;
                            }
                            if enabled("FAKE_ACP_PROTOCOL_CREATION_EOF") {
                                return Ok(());
                            }
                            if let Ok(raw) = std::env::var("FAKE_ACP_PROTOCOL_CREATION_RESULT") {
                                reply(&mut writer, &message, "result", &raw).await?;
                                updates(&mut writer, "FAKE_ACP_PROTOCOL_CREATION_UPDATES").await?;
                                if let Ok(path) =
                                    std::env::var("FAKE_ACP_PROTOCOL_CREATION_AFTER_REPLY_WITNESS")
                                {
                                    emit(&mut writer,r#"{"jsonrpc":"2.0","id":"after-promotion","method":"_fixture/probe","params":{}}"#).await?;
                                    let answer =
                                        lines.next_line().await?.ok_or_else(invalid_fixture)?;
                                    std::fs::write(path, answer)?;
                                }
                                continue;
                            }
                        }
                        let body = if creations == 1
                            && (!enabled("FAKE_ACP_PROTOCOL_BOOLEAN_CONFIG") || boolean_config)
                        {
                            std::env::var("FAKE_ACP_PROTOCOL_PRIMARY_RESULT")
                                .unwrap_or(json(&serde_json::json!({"sessionId":root}))?)
                        } else {
                            json(&serde_json::json!({"sessionId":root}))?
                        };
                        reply(&mut writer, &message, "result", &body).await?;
                        if let Ok(trigger) = std::env::var("FAKE_ACP_PROTOCOL_UNSOLICITED_TRIGGER")
                        {
                            while !std::path::Path::new(&trigger).exists() {
                                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                            }
                        }
                        updates(&mut writer, "FAKE_ACP_PROTOCOL_UNSOLICITED").await?;
                        if let (Ok(raw), Ok(trigger)) = (
                            std::env::var("FAKE_ACP_PROTOCOL_GATED_CALLBACKS"),
                            std::env::var("FAKE_ACP_PROTOCOL_CALLBACK_TRIGGER"),
                        ) {
                            // Independent stdout makes callbacks possible while this
                            // disposable peer deliberately stops reading stdin.
                            tokio::spawn(async move {
                                while !std::path::Path::new(&trigger).exists() {
                                    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                                }
                                let frames: Vec<Box<RawValue>> =
                                    serde_json::from_str(&raw).map_err(|_| invalid_fixture())?;
                                let mut output = tokio::io::stdout();
                                for (index, frame) in frames.into_iter().enumerate() {
                                    let request = AcpMessage::parse(1, frame.get())
                                        .map_err(|_| invalid_fixture())?;
                                    if request.kind() != AcpMessageKind::Request {
                                        return Err(invalid_fixture());
                                    }
                                    emit(&mut output, frame.get()).await?;
                                    if let Ok(gate) =
                                        std::env::var("FAKE_ACP_PROTOCOL_CALLBACK_DRAIN_GATE")
                                    {
                                        let marker = std::path::PathBuf::from(gate)
                                            .with_extension(index.to_string());
                                        while !marker.exists() {
                                            tokio::time::sleep(std::time::Duration::from_millis(2))
                                                .await;
                                        }
                                    }
                                }
                                Ok::<(), io::Error>(())
                            });
                        }
                        if let Ok(gate) = std::env::var("FAKE_ACP_PROTOCOL_READ_GATE") {
                            let gate = std::path::PathBuf::from(gate);
                            std::fs::write(gate.with_extension("entered"), b"entered")?;
                            while !gate.with_extension("release").exists() {
                                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                            }
                        }
                        if std::env::var_os("FAKE_ACP_PROTOCOL_PREFIX_BARRIER").is_some() {
                            prefix_barrier = true;
                        }
                    }
                    Some("session/load" | "session/resume") => {
                        if message.method() == Some("session/load") {
                            if let Ok(raw) = std::env::var("FAKE_ACP_PROTOCOL_LOAD_ERROR") {
                                reply(&mut writer, &message, "error", &raw).await?;
                                continue;
                            }
                        }
                        reply(&mut writer, &message, "result", "{}").await?;
                    }
                    Some("session/set_config_option" | "session/set_mode") => {
                        setters.push(message.raw_json().to_owned());
                        if let Ok(path) = std::env::var("FAKE_ACP_PROTOCOL_SETTER_WITNESS") {
                            std::fs::write(
                                path,
                                serde_json::to_string(&setters).map_err(|_| invalid_fixture())?,
                            )?;
                        }
                        if let Ok(trigger) = std::env::var("FAKE_ACP_PROTOCOL_SETTER_REPLY_TRIGGER")
                        {
                            while !std::path::Path::new(&trigger).exists() {
                                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                            }
                        }
                        if enabled("FAKE_ACP_PROTOCOL_REVERSE_SETTERS") {
                            if let Some(first) = pending_setter.take() {
                                finish_setter(&mut writer, &message).await?;
                                finish_setter(&mut writer, &first).await?;
                            } else {
                                pending_setter = Some(message);
                            }
                        } else {
                            finish_setter(&mut writer, &message).await?;
                        }
                    }
                    Some("session/prompt") => {
                        prompts += 1;
                        if let Ok(path) = std::env::var("FAKE_ACP_PROTOCOL_PROMPT_WITNESS") {
                            std::fs::write(path, b"prompt")?;
                        }
                        if pending.is_some() {
                            reply(
                                &mut writer,
                                &message,
                                "error",
                                r#"{"code":-32000,"message":"fixture prompt pending"}"#,
                            )
                            .await?;
                            continue;
                        }
                        updates(&mut writer, "FAKE_ACP_PROTOCOL_UPDATES").await?;
                        if let Ok(raw) = std::env::var("FAKE_ACP_PROTOCOL_NOTIFICATIONS") {
                            let notifications: Vec<Box<RawValue>> =
                                serde_json::from_str(&raw).map_err(|_| invalid_fixture())?;
                            for wire in notifications {
                                if AcpMessage::parse(1, wire.get())
                                    .map_err(|_| invalid_fixture())?
                                    .kind()
                                    != AcpMessageKind::Notification
                                {
                                    return Err(invalid_fixture());
                                }
                                emit(&mut writer, wire.get()).await?;
                            }
                        }
                        if let Ok(size) = std::env::var("FAKE_ACP_PROTOCOL_LARGE_UPDATE_BYTES") {
                            let size: usize = size.parse().map_err(|_| invalid_fixture())?;
                            if size > 70 * 1024 * 1024 {
                                return Err(invalid_fixture());
                            }
                            let text = "x".repeat(size);
                            let session = json(&message.value()["params"]["sessionId"])?;
                            emit(&mut writer, &format!(r#"{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":{session},"update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"{text}"}}}}}}}}"#)).await?;
                        }
                        if enabled("FAKE_ACP_PROTOCOL_PARTIAL_EOF") {
                            writer.write_all(b"{\"jsonrpc\":\"2.0\",\"method\":\"session/update\",\"params\":").await?;
                            writer.flush().await?;
                            return Ok(());
                        }
                        if let Ok(raw) = std::env::var("FAKE_ACP_PROTOCOL_RAW_UPDATE") {
                            emit(
                            &mut writer,
                            &format!(
                                r#"{{"jsonrpc":"2.0","method":"session/update","params":{raw}}}"#
                            ),
                        )
                        .await?;
                        }
                        if let Ok(count) = std::env::var("FAKE_ACP_PROTOCOL_FLOOD_UPDATES") {
                            let count: usize = count.parse().map_err(|_| invalid_fixture())?;
                            if count > 65536 {
                                return Err(invalid_fixture());
                            }
                            let session = json(&message.value()["params"]["sessionId"])?;
                            let wire = format!(
                                r#"{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":{session},"update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"flood"}}}}}}}}"#
                            );
                            for _ in 0..count {
                                emit(&mut writer, &wire).await?;
                            }
                        }
                        if std::env::var("FAKE_ACP_PROTOCOL_EOF").as_deref() == Ok("prompt") {
                            return Ok(());
                        }
                        let permission = if enabled("FAKE_ACP_PROTOCOL_PERMISSION") {
                            if let Ok(delay) =
                                std::env::var("FAKE_ACP_PROTOCOL_PERMISSION_DELAY_MS")
                            {
                                tokio::time::sleep(std::time::Duration::from_millis(
                                    delay.parse().map_err(|_| invalid_fixture())?,
                                ))
                                .await;
                            }
                            let session = json(&message.value()["params"]["sessionId"])?;
                            let wire = format!(
                                r#"{{"jsonrpc":"2.0","id":{PERMISSION_ID},"method":"session/request_permission","params":{{"sessionId":{session},"toolCall":{{"toolCallId":"fixture-permission"}},"options":[{{"optionId":"allow-once","name":"Allow once","kind":"allow_once"}}]}}}}"#
                            );
                            let request = AcpMessage::parse(ACP_PROTOCOL_VERSION, &wire)
                                .map_err(|_| invalid_fixture())?;
                            emit(&mut writer, request.raw_json()).await?;
                            Some(request)
                        } else {
                            None
                        };
                        if permission.is_some()
                            || enabled("FAKE_ACP_PROTOCOL_HOLD_PROMPT")
                            || (prompts > 1 && enabled("FAKE_ACP_PROTOCOL_HOLD_AFTER_FIRST"))
                        {
                            pending = Some(PendingPrompt {
                                request: message,
                                permission,
                            });
                        } else {
                            finish_prompt(&mut writer, &message, false, None).await?;
                            if std::env::var("FAKE_ACP_PROTOCOL_EOF").as_deref() == Ok("result") {
                                return Ok(());
                            }
                        }
                        // Deterministic emission-race fixture: stdout can finish the first
                        // held prompt while stdin is gated behind a partial control write.
                        if prompts == 1 {
                            if let (Ok(trigger), Ok(gate)) = (
                                std::env::var("FAKE_ACP_PROTOCOL_FINISH_TRIGGER"),
                                std::env::var("FAKE_ACP_PROTOCOL_FINISH_READ_GATE"),
                            ) {
                                let prompt = pending.take().ok_or_else(invalid_fixture)?;
                                tokio::spawn(async move {
                                    while !std::path::Path::new(&trigger).exists() {
                                        tokio::time::sleep(std::time::Duration::from_millis(2))
                                            .await;
                                    }
                                    finish_prompt(
                                        &mut tokio::io::stdout(),
                                        &prompt.request,
                                        false,
                                        None,
                                    )
                                    .await
                                });
                                std::fs::write(&gate, b"paused")?;
                                let release = std::path::Path::new(&gate).with_extension("release");
                                while !release.exists() {
                                    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                                }
                            }
                        }
                    }
                    _ => {
                        reply(
                            &mut writer,
                            &message,
                            "error",
                            r#"{"code":-32601,"message":"Method not found"}"#,
                        )
                        .await?;
                    }
                }
            }
        }
    }
    Ok(())
}
