//! Raw-token-preserving edits at the private native transport boundary.
use agent_client_protocol::{schema::v1::RequestId, RawJsonRpcMessage};
use nexus_contracts::acp::{AcpMessage, AcpMessageKind};
use serde_json::{value::RawValue, Value};
use std::collections::BTreeMap;

/// The pinned typed SDK predates this stable capability container. Amend only the
/// real bootstrap wire sidecar, before its final encoded bytes are reserved. No
/// public cached initialize, second handshake or unrelated capability is enabled.
pub(super) fn initialize_boolean_config(raw: &str) -> Result<String, ()> {
    fn enable(raw: Option<&RawValue>, path: &[&str]) -> Result<Box<RawValue>, ()> {
        // Missing objects are additive. Present null/scalar/array containers are
        // malformed here; never erase foreign data to claim an execution profile.
        let mut fields: BTreeMap<String, Box<RawValue>> = match raw {
            Some(raw) => serde_json::from_str(raw.get()).map_err(|_| ())?,
            None => BTreeMap::new(),
        };
        if let Some((key, rest)) = path.split_first() {
            let value = enable(fields.get(*key).map(Box::as_ref), rest)?;
            fields.insert((*key).into(), value);
        }
        RawValue::from_string(serde_json::to_string(&fields).map_err(|_| ())?).map_err(|_| ())
    }
    let raw = RawValue::from_string(raw.into()).map_err(|_| ())?;
    Ok(enable(
        Some(&raw),
        &[
            "params",
            "clientCapabilities",
            "session",
            "configOptions",
            "boolean",
        ],
    )?
    .get()
    .into())
}

/// Definitive transport disposition, invoked before the SDK role fallback.
pub(super) fn notification_disposition(
    notification: agent_client_protocol::UntypedMessage,
) -> agent_client_protocol::Handled<agent_client_protocol::Dispatch> {
    if notification.method != "session/update"
        || serde_json::from_value::<agent_client_protocol::schema::v1::SessionNotification>(
            notification.params.clone(),
        )
        .is_err()
    {
        agent_client_protocol::Handled::Yes
    } else {
        agent_client_protocol::Handled::No {
            message: agent_client_protocol::Dispatch::Notification(notification),
            retry: false,
        }
    }
}

pub(super) fn safe_value(raw: &str) -> Result<Value, ()> {
    // The extension envelope invokes A1's duplicate-safe recursive decoder without
    // asking its method validator to accept legacy native payload shapes.
    let wrapper = format!(r#"{{"jsonrpc":"2.0","method":"_nexus_raw_decode","params":{raw}}}"#);
    AcpMessage::parse(1, &wrapper)
        .map(|v| v.value()["params"].clone())
        .map_err(|_| ())
}
pub(super) fn legacy_notification(raw: &str) -> Result<Value, ()> {
    let value = safe_value(raw)?;
    if value.get("id").is_some() || !value["method"].is_string() {
        return Err(());
    }
    let mut fields: BTreeMap<String, Box<RawValue>> = serde_json::from_str(raw).map_err(|_| ())?;
    fields.insert(
        "method".into(),
        RawValue::from_string("\"_nexus_legacy_native_payload\"".into()).map_err(|_| ())?,
    );
    // Only bypass a legacy METHOD shape, never envelope classification/duplicates.
    AcpMessage::parse(1, &serde_json::to_string(&fields).map_err(|_| ())?).map_err(|_| ())?;
    Ok(value)
}

pub(super) fn edit(raw: &str, id: Option<&Value>, session: Option<&str>) -> Result<String, ()> {
    let mut fields: BTreeMap<String, Box<RawValue>> = serde_json::from_str(raw).map_err(|_| ())?;
    if let Some(id) = id {
        fields.insert(
            "id".into(),
            RawValue::from_string(id.to_string()).map_err(|_| ())?,
        );
    }
    if let Some(session) = session {
        let params = fields.get("params").ok_or(())?;
        let mut params: BTreeMap<String, Box<RawValue>> =
            serde_json::from_str(params.get()).map_err(|_| ())?;
        params.insert(
            "sessionId".into(),
            RawValue::from_string(serde_json::to_string(session).map_err(|_| ())?)
                .map_err(|_| ())?,
        );
        fields.insert(
            "params".into(),
            RawValue::from_string(serde_json::to_string(&params).map_err(|_| ())?)
                .map_err(|_| ())?,
        );
    }
    serde_json::to_string(&fields).map_err(|_| ())
}

pub(super) fn original_id(raw: &str, original: &str) -> Result<String, ()> {
    let mut fields: BTreeMap<String, Box<RawValue>> = serde_json::from_str(raw).map_err(|_| ())?;
    let mut original: BTreeMap<String, Box<RawValue>> =
        serde_json::from_str(original).map_err(|_| ())?;
    fields.insert("id".into(), original.remove("id").ok_or(())?);
    serde_json::to_string(&fields).map_err(|_| ())
}

/// A created context's private native ID never becomes its public address. Preserve every
/// unrelated result token (including null/absence and extension numbers) without Value encoding.
pub(super) fn created_session(raw: &str, original: &str, alias: &str) -> Result<String, ()> {
    let mut fields: BTreeMap<String, Box<RawValue>> = serde_json::from_str(raw).map_err(|_| ())?;
    let mut result: BTreeMap<String, Box<RawValue>> =
        serde_json::from_str(fields.get("result").ok_or(())?.get()).map_err(|_| ())?;
    result.insert(
        "sessionId".into(),
        RawValue::from_string(serde_json::to_string(alias).map_err(|_| ())?).map_err(|_| ())?,
    );
    fields.insert(
        "result".into(),
        RawValue::from_string(serde_json::to_string(&result).map_err(|_| ())?).map_err(|_| ())?,
    );
    original_id(&serde_json::to_string(&fields).map_err(|_| ())?, original)
}
/// Cached negotiation is a projection of the retained native snapshot, not a new
/// native handshake. Ready attachments cannot execute auth; rootless bootstrap
/// keeps its separately policy-admitted native auth workflow unchanged.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum CachedInitializeProfile {
    Ready,
    Bootstrap,
}

pub(super) fn cached_initialize(
    raw: &str,
    request: &str,
    profile: CachedInitializeProfile,
) -> Result<String, ()> {
    let mut root: BTreeMap<String, Box<RawValue>> = serde_json::from_str(raw).map_err(|_| ())?;
    let mut result: BTreeMap<String, Box<RawValue>> =
        serde_json::from_str(root.get("result").ok_or(())?.get()).map_err(|_| ())?;
    if profile == CachedInitializeProfile::Ready {
        // The pinned schema defaults omitted authMethods to an empty list.
        result.remove("authMethods");
    }
    if let Some(capabilities) = result.get("agentCapabilities") {
        let mut capabilities: BTreeMap<String, Box<RawValue>> =
            serde_json::from_str(capabilities.get()).map_err(|_| ())?;
        capabilities.insert(
            "loadSession".into(),
            RawValue::from_string("false".into()).map_err(|_| ())?,
        );
        capabilities.remove("sessionCapabilities");
        capabilities.remove("mcpCapabilities");
        if profile == CachedInitializeProfile::Ready {
            if let Some(auth) = capabilities.get("auth") {
                // Preserve null/nonobject containers and unknown auth extensions.
                // Logout support is an optional object, never a boolean flag.
                if let Ok(mut auth) =
                    serde_json::from_str::<BTreeMap<String, Box<RawValue>>>(auth.get())
                {
                    if auth.remove("logout").is_some() {
                        capabilities.insert(
                            "auth".into(),
                            RawValue::from_string(serde_json::to_string(&auth).map_err(|_| ())?)
                                .map_err(|_| ())?,
                        );
                    }
                }
            }
        }
        result.insert(
            "agentCapabilities".into(),
            RawValue::from_string(serde_json::to_string(&capabilities).map_err(|_| ())?)
                .map_err(|_| ())?,
        );
    }
    root.insert(
        "result".into(),
        RawValue::from_string(serde_json::to_string(&result).map_err(|_| ())?).map_err(|_| ())?,
    );
    original_id(&serde_json::to_string(&root).map_err(|_| ())?, request)
}

pub(super) fn exact_integer(value: &Value) -> Result<i64, ()> {
    let Value::Number(n) = value else {
        return Err(());
    };
    // A1 already established an int64 mathematical integer. Canonicalize
    // only the SDK's private correlation copy, never the forwarded ID.
    let text = n.to_string();
    let (mantissa, exponent) = text.split_once(['e', 'E']).unwrap_or((&text, "0"));
    let negative = mantissa.starts_with('-');
    let unsigned = mantissa.trim_start_matches('-');
    let decimals = unsigned.split_once('.').map_or(0, |(_, f)| f.len() as i32);
    let mut digits = unsigned.replace('.', "");
    if digits.chars().all(|c| c == '0') {
        return Ok(0);
    }
    let exponent: i32 = exponent.parse().map_err(|_| ())?;
    let shift = exponent.checked_sub(decimals).ok_or(())?;
    if shift >= 0 {
        if digits.chars().all(|c| c == '0') {
            digits = "0".into();
        } else if shift > 19 {
            return Err(());
        } else {
            digits.extend(std::iter::repeat_n('0', shift as usize));
        }
    } else {
        let remove = (-i64::from(shift)) as usize;
        if remove >= digits.len() {
            if digits.chars().any(|c| c != '0') {
                return Err(());
            }
            digits = "0".into();
        } else {
            if digits[digits.len() - remove..].chars().any(|c| c != '0') {
                return Err(());
            }
            digits.truncate(digits.len() - remove);
        }
    }
    let normalized = format!(
        "{}{}",
        if negative { "-" } else { "" },
        digits.trim_start_matches('0')
    );
    let normalized = if normalized == "" || normalized == "-" {
        "0"
    } else {
        &normalized
    };
    normalized.parse().map_err(|_| ())
}
fn request_id(value: &Value) -> Result<RequestId, ()> {
    match value {
        Value::Null => Ok(RequestId::Null),
        Value::String(v) => Ok(RequestId::Str(v.clone())),
        Value::Number(_) => exact_integer(value).map(RequestId::Number),
        _ => Err(()),
    }
}
pub(super) fn sdk_error(error: &Value) -> Result<agent_client_protocol::Error, ()> {
    let code = i32::try_from(exact_integer(&error["code"])?).map_err(|_| ())?;
    let mut result = agent_client_protocol::Error::new(code, error["message"].as_str().ok_or(())?);
    if let Some(data) = error.get("data") {
        result.data = Some(data.clone());
    }
    Ok(result)
}

pub(super) fn sdk_message(message: &AcpMessage) -> Result<RawJsonRpcMessage, ()> {
    let value = message.value();
    let params = value
        .get("params")
        .filter(|v| v.is_object() || v.is_array())
        .cloned()
        .unwrap_or(Value::Null);
    match message.kind() {
        AcpMessageKind::Request => RawJsonRpcMessage::request(
            message.method().unwrap().into(),
            params,
            request_id(message.id().unwrap())?,
        )
        .map_err(|_| ()),
        AcpMessageKind::Notification => {
            RawJsonRpcMessage::notification(message.method().unwrap().into(), params)
                .map_err(|_| ())
        }
        AcpMessageKind::Response => {
            let result = if let Some(error) = value.get("error") {
                Err(sdk_error(error)?)
            } else {
                Ok(value["result"].clone())
            };
            Ok(RawJsonRpcMessage::response(
                request_id(message.id().unwrap())?,
                result,
            ))
        }
    }
}
