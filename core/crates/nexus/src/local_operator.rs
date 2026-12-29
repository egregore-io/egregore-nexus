//! Shared local-operator identity markers for zero-login local control paths.
//!
//! `LOCAL_OPERATOR_SESSION_ID` is the durable marker used for authorization and
//! routing. The display name is human-facing only and may come from trusted
//! local operator config or the operating-system account.

use std::path::PathBuf;

pub(crate) const LOCAL_OPERATOR_SESSION_ID: &str = "local-operator";
const LEGACY_LOCAL_OPERATOR_NAME: &str = "operator";

pub(crate) fn display_name() -> String {
    operator_config_name()
        .or_else(os_account_name)
        .unwrap_or_else(|| LEGACY_LOCAL_OPERATOR_NAME.to_string())
}

/// Construct the canonical local-operator [`nexus_contracts::DaemonIpcCaller`] envelope.
pub(crate) fn local_operator_ipc_caller(project: &str) -> nexus_contracts::DaemonIpcCaller {
    nexus_contracts::DaemonIpcCaller {
        name: Some(display_name()),
        project: project.to_string(),
        session_id: Some(LOCAL_OPERATOR_SESSION_ID.into()),
        agent_id: None,
        runtime_id: Some(LOCAL_OPERATOR_SESSION_ID.into()),
        client_key: None,
        kind: nexus_contracts::Kind::Human,
        locality: Default::default(),
        access: None,
        principal_id: None,
        tier: nexus_contracts::Tier::Admin,
        device_authority: None,
    }
}

fn operator_config_name() -> Option<String> {
    let raw = std::fs::read_to_string(nexus_home()?.join("operator.json")).ok()?;
    let parsed: serde_json::Value = serde_json::from_str(&raw).ok()?;
    clean_name(parsed.get("name")?.as_str())
}

/// Atomically persist the local operator's human-facing display label in `<nexus_home>/operator.json`,
/// preserving any existing keys in the file.
pub(crate) fn write_display_name(new_name: &str) -> Result<String, nexus_common::NexusError> {
    let trimmed = new_name.trim();
    if trimmed.is_empty() {
        return Err(nexus_common::NexusError::Invalid(
            "owner name must not be empty".into(),
        ));
    }
    let home = nexus_home().ok_or_else(|| {
        nexus_common::NexusError::Internal("NEXUS_HOME could not be resolved".into())
    })?;
    std::fs::create_dir_all(&home)
        .map_err(|e| nexus_common::NexusError::Internal(format!("create nexus home: {e}")))?;
    let target = home.join("operator.json");
    let mut obj = match std::fs::read_to_string(&target) {
        Ok(raw) => serde_json::from_str::<serde_json::Value>(&raw)
            .ok()
            .and_then(|v| v.as_object().cloned())
            .unwrap_or_default(),
        Err(_) => serde_json::Map::new(),
    };
    obj.insert(
        "name".to_string(),
        serde_json::Value::String(trimmed.to_string()),
    );
    let encoded = serde_json::to_vec_pretty(&serde_json::Value::Object(obj))
        .map_err(|e| nexus_common::NexusError::Internal(format!("encode operator.json: {e}")))?;
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let tmp = home.join(format!(".operator.json.tmp-{}-{stamp}", std::process::id()));
    std::fs::write(&tmp, encoded).map_err(|e| {
        nexus_common::NexusError::Internal(format!("write operator.json temp: {e}"))
    })?;
    if let Ok(file) = std::fs::OpenOptions::new().read(true).open(&tmp) {
        let _ = file.sync_all();
    }
    if let Err(e) = std::fs::rename(&tmp, &target) {
        let _ = std::fs::remove_file(&tmp);
        return Err(nexus_common::NexusError::Internal(format!(
            "rename operator.json: {e}"
        )));
    }
    Ok(trimmed.to_string())
}

pub(crate) fn nexus_home() -> Option<PathBuf> {
    std::env::var("NEXUS_HOME")
        .ok()
        .and_then(|value| clean_name(Some(&value)))
        .map(PathBuf::from)
        .or_else(|| home_dir().map(|home| home.join(".nexus")))
}

fn home_dir() -> Option<PathBuf> {
    #[cfg(windows)]
    {
        std::env::var("USERPROFILE")
            .ok()
            .and_then(|value| clean_name(Some(&value)))
            .map(PathBuf::from)
    }

    #[cfg(not(windows))]
    {
        std::env::var("HOME")
            .ok()
            .and_then(|value| clean_name(Some(&value)))
            .map(PathBuf::from)
    }
}

fn os_account_name() -> Option<String> {
    #[cfg(windows)]
    {
        let username = std::env::var("USERNAME")
            .ok()
            .and_then(|value| clean_name(Some(&value)));
        let domain = std::env::var("USERDOMAIN")
            .ok()
            .and_then(|value| clean_name(Some(&value)));
        let computer = std::env::var("COMPUTERNAME")
            .ok()
            .and_then(|value| clean_name(Some(&value)));

        if let (Some(domain), Some(username)) = (domain, username.clone()) {
            if computer.as_deref() != Some(domain.as_str()) && !username.contains('\\') {
                return Some(format!("{domain}\\{username}"));
            }
        }
        username
    }

    #[cfg(not(windows))]
    {
        std::env::var("USER")
            .ok()
            .and_then(|value| clean_name(Some(&value)))
            .or_else(|| {
                std::env::var("LOGNAME")
                    .ok()
                    .and_then(|value| clean_name(Some(&value)))
            })
    }
}

fn clean_name(value: Option<&str>) -> Option<String> {
    let trimmed = value?.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}
