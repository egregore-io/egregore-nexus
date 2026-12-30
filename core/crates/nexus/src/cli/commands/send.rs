//! Send commands: `dm`, `post`, `reply` (context-aware), `publish`, and the underlying `send --to`
//! All build one [`SendRequest`] and enqueue a store-backed `message.post.send`
//! command intent for the daemon worker. Every send command supports `--stdin` for exact body
//! capture when shell quoting would otherwise mangle backticks, `$()` or `$vars`.

use std::io::Read;
use std::process::ExitCode;

use clap::Args;
use nexus_contracts::{codes, validate_send_body, Ack, ContractError, SendRequest, SendTarget};

use crate::cli::render::finish_with;
use crate::cli::store_client::StoreClient;

/// Body source: `-m <text>`, explicit `--stdin`, or legacy stdin fallback when `-m` is absent.
pub fn read_body_from_reader(
    message: Option<String>,
    stdin: bool,
    mut reader: impl Read,
) -> Result<String, ContractError> {
    if let Some(message) = message {
        validate_send_body(&message)?;
        return Ok(message);
    }

    if stdin {
        let mut body = String::new();
        reader
            .read_to_string(&mut body)
            .map_err(|e| ContractError {
                code: codes::INVALID_PARAMS,
                message: format!("reading stdin body failed: {e}"),
            })?;
        validate_send_body(&body)?;
        return Ok(body);
    }

    // Preserve the historical fallback: omitting `-m` reads stdin. This keeps scripts that already
    // pipe bodies into `nexus msg dm/post/reply` working while `--stdin` gives humans an explicit mode.
    let mut body = String::new();
    reader
        .read_to_string(&mut body)
        .map_err(|e| ContractError {
            code: codes::INVALID_PARAMS,
            message: format!("reading stdin body failed: {e}"),
        })?;
    validate_send_body(&body)?;
    Ok(body)
}

/// Validate an optional CLI `--idempotency-key`, rejecting empty or whitespace-only values
/// while preserving non-empty keys verbatim.
pub fn normalize_idempotency_key(
    raw: Option<String>,
) -> Result<Option<String>, ContractError> {
    match raw {
        None => Ok(None),
        Some(value) => {
            if value.trim().is_empty() {
                return Err(ContractError {
                    code: codes::INVALID_PARAMS,
                    message: "idempotency key must not be empty".into(),
                });
            }
            Ok(Some(value))
        }
    }
}

/// Issue one send and render its durable message id. Recipient expansion is daemon-owned and is
/// deliberately not part of the public acknowledgement envelope.
fn format_recipient_availability_notice(
    info: &nexus_contracts::RecipientAvailability,
) -> Option<String> {
    if info.from_script || info.suppressed {
        return None;
    }
    let state = info.state.trim().to_ascii_lowercase();
    if state.is_empty() || state == "available" || state == "online" {
        return None;
    }
    let name = info
        .name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("Agent");
    match info.until.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(until) => Some(format!(
            "{name} is unavailable until {until}. Your message is stored."
        )),
        None => Some(format!("{name} is unavailable right now. Your message is stored.")),
    }
}

fn format_local_only_shared_thread_notice(target: &str, peers: &[String]) -> Option<String> {
    if peers.is_empty() {
        return None;
    }
    Some(format!(
        "only on this computer, not sent to {} (use 'nexus msg post {target}' to send to linked computers)",
        peers.join(", ")
    ))
}

fn local_dm_target_name(req: &SendRequest, ack: &Ack, json: bool) -> Option<String> {
    if json || ack.recipient_availability.is_some() {
        return None;
    }
    match &req.to {
        SendTarget::Dm {
            name: Some(name),
            agent_id: None,
        } if !nexus_contracts::is_remote_qualified_name(name) => Some(name.clone()),
        _ => None,
    }
}

fn format_ack_line(ack: &Ack, local_dm_name: Option<&str>, shared_peers: &[String]) -> String {
    if let Some(note) =
        local_dm_name.and_then(|target| format_local_only_shared_thread_notice(target, shared_peers))
    {
        format!("{}\n{note}", ack.message_id.0)
    } else if let Some(note) = ack
        .recipient_availability
        .as_ref()
        .and_then(format_recipient_availability_notice)
    {
        format!("{}\n{note}", ack.message_id.0)
    } else {
        ack.message_id.0.clone()
    }
}

async fn do_send(client: &StoreClient, req: SendRequest, json: bool) -> ExitCode {
    let res: Result<Ack, ContractError> = client.message_post_send(&req).await;
    let (local_dm_name, shared_peers) = match &res {
        Ok(ack) => match local_dm_target_name(&req, ack, json) {
            Some(target) => {
                let peers = client.shared_thread_peers_if_local_only(&target).await;
                (Some(target), peers)
            }
            None => (None, Vec::new()),
        },
        Err(_) => (None, Vec::new()),
    };
    finish_with(res, json, |a| {
        format_ack_line(a, local_dm_name.as_deref(), &shared_peers)
    })
}

/// `nexus msg dm <name> (-m <msg> | --stdin)`.
#[derive(Args, Debug)]
pub struct DmArgs {
    pub name: String,
    #[arg(short = 'm', long = "message", conflicts_with = "stdin")]
    pub message: Option<String>,
    /// Read the message body from stdin verbatim.
    #[arg(long)]
    pub stdin: bool,
    #[arg(long)]
    pub summary: Option<String>,
    /// Stable retry key scoped to the invoking identity.
    #[arg(long = "idempotency-key")]
    pub idempotency_key: Option<String>,
}
/// Private 2-party DM.
pub async fn dm(client: &StoreClient, a: DmArgs, json: bool) -> ExitCode {
    dm_with_reader(client, a, json, std::io::stdin()).await
}

/// Private 2-party DM with an injectable reader for external CLI-body tests.
pub async fn dm_with_reader(
    client: &StoreClient,
    a: DmArgs,
    json: bool,
    reader: impl Read,
) -> ExitCode {
    let idempotency_key = match normalize_idempotency_key(a.idempotency_key) {
        Ok(key) => key,
        Err(e) => return finish_with::<Ack>(Err(e), json, |_| String::new()),
    };
    let body = match read_body_from_reader(a.message, a.stdin, reader) {
        Ok(body) => body,
        Err(e) => return finish_with::<Ack>(Err(e), json, |_| String::new()),
    };
    do_send(
        client,
        SendRequest {
            to: SendTarget::dm_name(a.name),
            summary: a.summary,
            body,
            mention: vec![],
            metadata: None,
            idempotency_key,
            auto_reply: false,
        },
        json,
    )
    .await
}

/// `nexus msg post <thread> (-m <msg> | --stdin)`.
#[derive(Args, Debug)]
pub struct PostArgs {
    pub thread: String,
    #[arg(short = 'm', long = "message", conflicts_with = "stdin")]
    pub message: Option<String>,
    /// Read the message body from stdin verbatim.
    #[arg(long)]
    pub stdin: bool,
    #[arg(long)]
    pub mention: Vec<String>,
    #[arg(long)]
    pub summary: Option<String>,
    /// Stable retry key scoped to the invoking identity.
    #[arg(long = "idempotency-key")]
    pub idempotency_key: Option<String>,
}
/// Post to a named thread (fan-out to members).
pub async fn post(client: &StoreClient, a: PostArgs, json: bool) -> ExitCode {
    post_with_reader(client, a, json, std::io::stdin()).await
}

/// Post to a named thread with an injectable reader for external CLI-body tests.
pub async fn post_with_reader(
    client: &StoreClient,
    a: PostArgs,
    json: bool,
    reader: impl Read,
) -> ExitCode {
    let idempotency_key = match normalize_idempotency_key(a.idempotency_key) {
        Ok(key) => key,
        Err(e) => return finish_with::<Ack>(Err(e), json, |_| String::new()),
    };
    let body = match read_body_from_reader(a.message, a.stdin, reader) {
        Ok(body) => body,
        Err(e) => return finish_with::<Ack>(Err(e), json, |_| String::new()),
    };
    do_send(
        client,
        SendRequest {
            to: SendTarget::Post { thread: a.thread },
            summary: a.summary,
            body,
            mention: a.mention,
            metadata: None,
            idempotency_key,
            auto_reply: false,
        },
        json,
    )
    .await
}

/// `nexus msg reply (-m <msg> | --stdin)` — context-aware (no target).
#[derive(Args, Debug)]
pub struct ReplyArgs {
    #[arg(short = 'm', long = "message", conflicts_with = "stdin")]
    pub message: Option<String>,
    /// Read the message body from stdin verbatim.
    #[arg(long)]
    pub stdin: bool,
    #[arg(long)]
    pub mention: Vec<String>,
    #[arg(long)]
    pub summary: Option<String>,
    /// Stable retry key scoped to the invoking identity.
    #[arg(long = "idempotency-key")]
    pub idempotency_key: Option<String>,
}
/// Build the context-aware reply request (no target — the daemon resolves the caller's last inbound
/// scope, the `<nexus>` the turn arrived with).
pub fn build_reply_request(
    body: String,
    mention: Vec<String>,
    summary: Option<String>,
) -> SendRequest {
    SendRequest {
        to: SendTarget::Reply,
        summary,
        body,
        mention,
        metadata: None,
        idempotency_key: None,
        auto_reply: false,
    }
}
/// Reply into the current conversation.
pub async fn reply(client: &StoreClient, a: ReplyArgs, json: bool) -> ExitCode {
    reply_with_reader(client, a, json, std::io::stdin()).await
}

/// Reply into the current conversation with an injectable reader for external CLI-body tests.
pub async fn reply_with_reader(
    client: &StoreClient,
    a: ReplyArgs,
    json: bool,
    reader: impl Read,
) -> ExitCode {
    let idempotency_key = match normalize_idempotency_key(a.idempotency_key) {
        Ok(key) => key,
        Err(e) => return finish_with::<Ack>(Err(e), json, |_| String::new()),
    };
    let body = match read_body_from_reader(a.message, a.stdin, reader) {
        Ok(body) => body,
        Err(e) => return finish_with::<Ack>(Err(e), json, |_| String::new()),
    };
    let mut req = build_reply_request(body, a.mention, a.summary);
    req.idempotency_key = idempotency_key;
    do_send(client, req, json).await
}

/// `nexus msg publish <topic> (-m <msg> | --stdin)`.
#[derive(Args, Debug)]
pub struct PublishArgs {
    pub topic: String,
    #[arg(short = 'm', long = "message", conflicts_with = "stdin")]
    pub message: Option<String>,
    /// Read the message body from stdin verbatim.
    #[arg(long)]
    pub stdin: bool,
    #[arg(long)]
    pub summary: Option<String>,
    /// Stable retry key scoped to the invoking identity.
    #[arg(long = "idempotency-key")]
    pub idempotency_key: Option<String>,
}
/// Publish to a topic (pub/sub fan-out).
pub async fn publish(client: &StoreClient, a: PublishArgs, json: bool) -> ExitCode {
    publish_with_reader(client, a, json, std::io::stdin()).await
}

/// Publish to a topic with an injectable reader for external CLI-body tests.
pub async fn publish_with_reader(
    client: &StoreClient,
    a: PublishArgs,
    json: bool,
    reader: impl Read,
) -> ExitCode {
    let idempotency_key = match normalize_idempotency_key(a.idempotency_key) {
        Ok(key) => key,
        Err(e) => return finish_with::<Ack>(Err(e), json, |_| String::new()),
    };
    let body = match read_body_from_reader(a.message, a.stdin, reader) {
        Ok(body) => body,
        Err(e) => return finish_with::<Ack>(Err(e), json, |_| String::new()),
    };
    do_send(
        client,
        SendRequest {
            to: SendTarget::Publish { topic: a.topic },
            summary: a.summary,
            body,
            mention: vec![],
            metadata: None,
            idempotency_key,
            auto_reply: false,
        },
        json,
    )
    .await
}

/// `nexus msg send --to <name-or-thread> (-m <msg> | --stdin)` — the single underlying contract. The
/// CLI emits a `Dm` target; the daemon's resolver (`Router::resolve`) treats a `to` that matches a
/// thread name as a thread send regardless of the verb, so DM-vs-thread disambiguation is
/// server-side.
#[derive(Args, Debug)]
pub struct SendArgs {
    #[arg(long)]
    pub to: String,
    #[arg(short = 'm', long = "message", conflicts_with = "stdin")]
    pub message: Option<String>,
    /// Read the message body from stdin verbatim.
    #[arg(long)]
    pub stdin: bool,
    #[arg(long)]
    pub summary: Option<String>,
    #[arg(long)]
    pub mention: Vec<String>,
    /// Stable retry key scoped to the invoking identity.
    #[arg(long = "idempotency-key")]
    pub idempotency_key: Option<String>,
}
/// Generic send (`--to` resolved DM-vs-thread by the daemon).
pub async fn send(client: &StoreClient, a: SendArgs, json: bool) -> ExitCode {
    send_with_reader(client, a, json, std::io::stdin()).await
}

/// Generic send with an injectable reader for external CLI-body tests.
pub async fn send_with_reader(
    client: &StoreClient,
    a: SendArgs,
    json: bool,
    reader: impl Read,
) -> ExitCode {
    let idempotency_key = match normalize_idempotency_key(a.idempotency_key) {
        Ok(key) => key,
        Err(e) => return finish_with::<Ack>(Err(e), json, |_| String::new()),
    };
    let body = match read_body_from_reader(a.message, a.stdin, reader) {
        Ok(body) => body,
        Err(e) => return finish_with::<Ack>(Err(e), json, |_| String::new()),
    };
    do_send(
        client,
        SendRequest {
            to: SendTarget::dm_name(a.to),
            summary: a.summary,
            body,
            mention: a.mention,
            metadata: None,
            idempotency_key,
            auto_reply: false,
        },
        json,
    )
    .await
}

/// `nexus msg send-to --kind agent --id a_123 [--node <computer id>]` with the body on stdin: send to
/// an exact ID. Programs build this command, so every argument needs no shell quoting; an ID with
/// other characters travels as `--id-hex`.
#[derive(Args, Debug)]
pub struct SendToArgs {
    #[arg(long, value_enum)]
    pub kind: super::resolve::KindArg,
    #[arg(long, required_unless_present = "id_hex", conflicts_with = "id_hex")]
    pub id: Option<String>,
    /// The ID as hexadecimal UTF-8.
    #[arg(long = "id-hex")]
    pub id_hex: Option<String>,
    /// The ID (not the name) of the computer it lives on. Omit for this computer.
    #[arg(long)]
    pub node: Option<String>,
    /// Stable retry key scoped to the invoking identity.
    #[arg(long = "idempotency-key")]
    pub idempotency_key: Option<String>,
}

impl SendToArgs {
    fn exact_id(&self) -> Result<String, ContractError> {
        if let Some(id) = &self.id {
            return Ok(id.clone());
        }
        let hex = self.id_hex.as_deref().unwrap_or_default();
        hex::decode(hex)
            .ok()
            .and_then(|bytes| String::from_utf8(bytes).ok())
            .filter(|id| !id.is_empty())
            .ok_or_else(|| ContractError {
                code: codes::INVALID_PARAMS,
                message: "--id-hex must be hexadecimal UTF-8".into(),
            })
    }
}

/// Send to an exact ID as the invoking identity. No name is looked up.
pub async fn send_to(client: &StoreClient, a: SendToArgs, json: bool) -> ExitCode {
    let sent = async {
        let id = a.exact_id()?;
        let idempotency_key = normalize_idempotency_key(a.idempotency_key.clone())?;
        let body = read_body_from_reader(None, true, std::io::stdin())?;
        client
            .send_to_id(a.kind.into(), &id, a.node.as_deref(), &body, idempotency_key)
            .await
    }
    .await;
    finish_with(sent, json, |ack: &Ack| ack.message_id.0.clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::{Cli, Command, MsgCmd};
    use clap::Parser;

    #[test]
    fn normalize_idempotency_key_preserves_verbatim_and_rejects_blank() {
        assert_eq!(normalize_idempotency_key(None).unwrap(), None);
        assert_eq!(
            normalize_idempotency_key(Some("req-123".into())).unwrap(),
            Some("req-123".into())
        );
        assert_eq!(
            normalize_idempotency_key(Some("  exact-key  ".into())).unwrap(),
            Some("  exact-key  ".into())
        );
        for blank in ["", "   ", "\t\n"] {
            let err = normalize_idempotency_key(Some(blank.into())).unwrap_err();
            assert_eq!(err.code, codes::INVALID_PARAMS);
            assert!(err.message.contains("idempotency key"));
        }
    }

    #[test]
    fn cli_parses_idempotency_key_across_send_subcommands() {
        let cli = Cli::try_parse_from([
            "nexus",
            "dm",
            "owner@desk",
            "-m",
            "hello",
            "--idempotency-key",
            "dm-key-1",
        ])
        .unwrap();
        match cli.command {
            Command::Dm(args) => assert_eq!(args.idempotency_key.as_deref(), Some("dm-key-1")),
            other => panic!("unexpected command: {other:?}"),
        }

        let cli_omitted = Cli::try_parse_from(["nexus", "dm", "owner@desk", "-m", "hello"]).unwrap();
        match cli_omitted.command {
            Command::Dm(args) => assert_eq!(args.idempotency_key, None),
            other => panic!("unexpected command: {other:?}"),
        }

        let msg_reply = Cli::try_parse_from([
            "nexus",
            "msg",
            "reply",
            "-m",
            "ack",
            "--idempotency-key",
            "reply-key-1",
        ])
        .unwrap();
        match msg_reply.command {
            Command::Msg(MsgCmd::Reply(args)) => {
                assert_eq!(args.idempotency_key.as_deref(), Some("reply-key-1"));
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let msg_post = Cli::try_parse_from([
            "nexus",
            "msg",
            "post",
            "ops",
            "-m",
            "status",
            "--idempotency-key",
            "post-key-1",
        ])
        .unwrap();
        match msg_post.command {
            Command::Msg(MsgCmd::Post(args)) => {
                assert_eq!(args.idempotency_key.as_deref(), Some("post-key-1"));
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let msg_publish = Cli::try_parse_from([
            "nexus",
            "msg",
            "publish",
            "alerts",
            "-m",
            "done",
            "--idempotency-key",
            "pub-key-1",
        ])
        .unwrap();
        match msg_publish.command {
            Command::Msg(MsgCmd::Publish(args)) => {
                assert_eq!(args.idempotency_key.as_deref(), Some("pub-key-1"));
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let msg_send = Cli::try_parse_from([
            "nexus",
            "msg",
            "send",
            "--to",
            "owner@desk",
            "-m",
            "hi",
            "--idempotency-key",
            "send-key-1",
        ])
        .unwrap();
        match msg_send.command {
            Command::Msg(MsgCmd::Send(args)) => {
                assert_eq!(args.idempotency_key.as_deref(), Some("send-key-1"));
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn local_shared_thread_notice_formats_and_bypasses_json_and_availability() {
        let local_req = SendRequest {
            to: SendTarget::dm_name("shared-room"),
            summary: None,
            body: "hello".into(),
            mention: vec![],
            metadata: None,
            idempotency_key: None,
            auto_reply: false,
        };
        let ack = Ack {
            message_id: nexus_contracts::MessageId("m_123".into()),
            fanout: None,
            recipient_availability: None,
        };
        assert_eq!(
            local_dm_target_name(&local_req, &ack, false).as_deref(),
            Some("shared-room")
        );
        assert!(
            local_dm_target_name(&local_req, &ack, true).is_none(),
            "JSON output must bypass Gateway shared-thread lookup"
        );
        let avail_ack = Ack {
            message_id: nexus_contracts::MessageId("m_124".into()),
            fanout: None,
            recipient_availability: Some(nexus_contracts::RecipientAvailability {
                name: Some("worker".into()),
                state: "stopped".into(),
                until: None,
                from_script: false,
                suppressed: false,
            }),
        };
        assert!(
            local_dm_target_name(&local_req, &avail_ack, false).is_none(),
            "availability-bearing DM ack must skip Gateway shared-thread lookup"
        );
        let rendered = format_ack_line(&ack, Some("shared-room"), &["desk".into()]);
        assert_eq!(
            rendered,
            "m_123\nonly on this computer, not sent to desk (use 'nexus msg post shared-room' to send to linked computers)"
        );
    }
}
