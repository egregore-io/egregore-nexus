//! First operator registration caller. Filesystem publication is not atomic with SQLite:
//! commit the existing command effect arm first; retain unknown receipts after possible effects.
use crate::daemon::AppState;
use nexus_common::{
    new_proxy_opaque_id, now, proxy_owned_path_metadata, strip_windows_verbatim_path, NexusError,
};
use nexus_contracts::{codes, Caller, ContractError, PluginRegistration, RegisterPlugin};
use nexus_store::repos::proxy_state::ProxyState;
use nexus_store::repos::{CommandIntentRow, CommandIntents};
use std::path::Path;

// Set only by the existing command worker, never by a producer's request fields.
tokio::task_local! { pub(crate) static COMMAND_CLAIM: CommandIntentRow; }

fn invalid() -> ContractError {
    ContractError {
        code: codes::INVALID_PARAMS,
        message: "invalid registration request".into(),
    }
}
fn paths_overlap(a: &Path, b: &Path) -> bool {
    a.starts_with(b) || b.starts_with(a)
}
fn uncertain() -> ContractError {
    ContractError {
        code: codes::DELIVERY_UNCERTAIN,
        message:
            "Registration outcome is unknown; private files may exist. Do not automatically retry."
                .into(),
    }
}
fn stale() -> NexusError {
    NexusError::Conflict("registration claim is no longer current".into())
}

pub async fn register(
    state: &AppState,
    caller: &Caller,
    req: RegisterPlugin,
) -> Result<PluginRegistration, ContractError> {
    crate::daemon::app::mcp_grants::require_local_human_operator(caller)?;
    req.validate()?;
    let claim = COMMAND_CLAIM
        .try_with(Clone::clone)
        .map_err(|_| ContractError {
            code: codes::FORBIDDEN,
            message: "registration requires a durable command claim".into(),
        })?;
    if claim.kind != "plugin.register"
        || claim.caller_device_authority_json.is_some()
        || claim.caller_agent_id.is_some()
        || claim.caller_session_id.as_deref() != Some(caller.session.0.as_str())
        || claim.caller_name != caller.name
        || claim.project != caller.project
        || serde_json::from_str::<RegisterPlugin>(&claim.request_json)
            .ok()
            .as_ref()
            != Some(&req)
    {
        return Err(ContractError {
            code: codes::FORBIDDEN,
            message: "registration caller or request changed".into(),
        });
    }
    let prepared = req.clone();
    let mut grant =
        tokio::task::spawn_blocking(move || super::discovery::prepare_registration(&prepared))
            .await
            .map_err(|_| invalid())?
            .map_err(|_| invalid())?;
    let plugin_root = state
        .nexus_home_path()
        .join("plugins")
        .join("egregore.proxy");
    let canonical_plugin_root = std::fs::canonicalize(state.nexus_home_path())
        .map(|h| {
            strip_windows_verbatim_path(&h)
                .join("plugins")
                .join("egregore.proxy")
        })
        .unwrap_or_else(|_| plugin_root.clone());
    let installation = grant.installation.as_ref().ok_or_else(invalid)?;
    let pkg_root = Path::new(&installation.package_root);
    let manifest_path = Path::new(&installation.manifest_path);
    if paths_overlap(pkg_root, &plugin_root)
        || paths_overlap(pkg_root, &canonical_plugin_root)
        || paths_overlap(pkg_root, manifest_path)
    {
        return Err(invalid());
    }
    let repo = ProxyState::new(&state.store);
    let commands = CommandIntents::new(&state.store);
    let tx = state
        .store
        .begin_identity_write_txn("proxy_registration_arm")
        .await
        .map_err(ContractError::from)?;
    let arm_result = async {
        repo.check_registration_in_txn(&tx, req.expected_registry_revision)
            .await?;
        commands
            .arm_registration_in_txn(&tx, &claim, now())
            .await?
            .ok_or_else(stale)
    }
    .await;
    let armed = match arm_result {
        Ok(armed) => {
            tx.commit().await.map_err(ContractError::from)?;
            armed
        }
        Err(error) => {
            tx.rollback(&error).await.map_err(ContractError::from)?;
            return Err(error.into());
        }
    };
    // The arm is now durable. A crashed worker must never reclaim this command.
    let tx = state
        .store
        .begin_identity_write_txn("proxy_registration_publish")
        .await
        .map_err(ContractError::from)?;
    let mut possible_effect = false;
    let outcome: Result<PluginRegistration, NexusError> = async {
        crate::daemon::app::mcp_grants::require_local_human_operator(caller)
            .map_err(NexusError::from)?;
        if !commands
            .registration_claim_is_current_in_txn(&tx, &armed, now())
            .await?
        {
            return Err(stale());
        }
        repo.check_registration_in_txn(&tx, req.expected_registry_revision)
            .await?;
        // No randomness or private file provisioning precedes authorization and both CAS checks.
        grant.grant_id = new_proxy_opaque_id();
        let path = state
            .nexus_home_path()
            .join("plugins")
            .join("egregore.proxy")
            .join("grants")
            .join(&grant.grant_id)
            .join("control.key");
        let mut key = [0u8; 32];
        crate::daemon::daemon_ipc::fill_csprng_bytes(&mut key);
        let provisioned = provision_key(
            state.nexus_home_path(),
            &path,
            &key,
            armed.lease_until.unwrap_or(0),
            &mut possible_effect,
        );
        key.fill(0);
        provisioned?;
        grant.control_secret_path = path.to_str().ok_or_else(stale)?.into();
        grant.created_at_ms = now();
        grant.updated_at_ms = grant.created_at_ms;
        super::discovery::verify_installation(&grant).map_err(|_| {
            NexusError::Invalid("registration files changed or could not be verified".into())
        })?;
        let revision = repo
            .register_in_txn(&tx, req.expected_registry_revision, grant.clone())
            .await?;
        let installation = grant.installation.as_ref().ok_or_else(stale)?;
        let receipt = PluginRegistration {
            schema_version: 1,
            kind: "plugin.registration".into(),
            plugin_id: "egregore.proxy".into(),
            grant_id: grant.grant_id.clone(),
            manifest_sha256: grant.manifest_digest.clone(),
            package_root: installation.package_root.clone(),
            manifest_path: installation.manifest_path.clone(),
            package_version: installation.package_version.clone(),
            interface_version: 1,
            registry_revision: revision,
        };
        let result = serde_json::to_string(&receipt).map_err(|_| stale())?;
        if !commands
            .settle_registration_in_txn(&tx, &armed, Some(&result), None, now())
            .await?
        {
            return Err(stale());
        }
        Ok(receipt)
    }
    .await;
    let error = match outcome {
        Ok(receipt) => match tx.commit().await {
            Ok(()) => {
                state.store.events().command_intent_completed().signal();
                return Ok(receipt);
            }
            Err(_) => uncertain(),
        },
        Err(error) => {
            let rolled_back = tx.rollback(&error).await;
            if possible_effect || rolled_back.is_err() {
                uncertain()
            } else {
                error.into()
            }
        }
    };
    // Best-effort exact settlement never overwrites a newer or expired claim. If it cannot
    // persist, the existing expired-armed command recovery retains the uncertain obligation.
    if let Ok(tx) = state
        .store
        .begin_identity_write_txn("proxy_registration_failure")
        .await
    {
        let encoded = serde_json::to_string(&error).map_err(|_| uncertain())?;
        let recorded = commands
            .settle_registration_in_txn(&tx, &armed, None, Some(&encoded), now())
            .await;
        match recorded {
            Ok(_) => {
                if tx.commit().await.is_ok() {
                    state.store.events().command_intent_completed().signal();
                }
            }
            Err(error) => {
                if let Err(rb_err) = tx.rollback(&error).await {
                    tracing::warn!(
                        target: "nexus::proxy",
                        event = "proxy.registration.rollback_failed",
                        error = %rb_err,
                        "failed to roll back proxy registration transaction"
                    );
                }
            }
        }
    }
    Err(error)
}

fn provision_key(
    home: &Path,
    path: &Path,
    key: &[u8; 32],
    lease: i64,
    possible_effect: &mut bool,
) -> Result<(), NexusError> {
    #[cfg(not(any(unix, windows)))]
    {
        // SAFE-IGNORE: unused parameters on unsupported platforms before returning explicit error.
        let _ = (home, path, key, lease, possible_effect);
        return Err(NexusError::Invalid(
            "proxy private provisioning is not supported on this platform".into(),
        ));
    }
    #[cfg(windows)]
    {
        let refused = || NexusError::Invalid("proxy private provisioning refused".into());
        let home_meta = proxy_owned_path_metadata(home, true)?;
        if !home_meta.is_dir() {
            return Err(refused());
        }
        let parent = path.parent().ok_or_else(refused)?;
        let relative = parent.strip_prefix(home).map_err(|_| refused())?;
        let mut current = home.to_path_buf();
        for part in relative.components() {
            if !matches!(part, std::path::Component::Normal(_)) {
                return Err(refused());
            }
            current.push(part);
            if now() >= lease {
                return Err(stale());
            }
            let possible_before_create = *possible_effect;
            *possible_effect = true;
            match std::fs::DirBuilder::new().create(&current) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                    *possible_effect = possible_before_create;
                }
                Err(_) => return Err(refused()),
            }
            if !proxy_owned_path_metadata(&current, true)?.is_dir() {
                return Err(refused());
            }
        }
        if now() >= lease {
            return Err(stale());
        }
        *possible_effect = true;
        nexus_common::write_private_file_atomic_with_replace(
            path,
            key,
            |temporary, destination| {
                // Atomic create-if-absent, never rename-overwrite an existing control key.
                std::fs::hard_link(temporary, destination)?;
                std::fs::remove_file(temporary)?;
                Ok(())
            },
        )
        .map_err(|_| refused())?;
        Ok(())
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        let refused = || NexusError::Invalid("proxy private provisioning refused".into());
        let home_meta = proxy_owned_path_metadata(home, true)?;
        if !home_meta.is_dir() {
            return Err(refused());
        }
        let parent = path.parent().ok_or_else(refused)?;
        let relative = parent.strip_prefix(home).map_err(|_| refused())?;
        let mut current = home.to_path_buf();
        for part in relative.components() {
            if !matches!(part, std::path::Component::Normal(_)) {
                return Err(refused());
            }
            current.push(part);
            if now() >= lease {
                return Err(stale());
            }
            // Mark a conservative possible effect BEFORE the OS call, including ambiguous errors.
            let possible_before_create = *possible_effect;
            *possible_effect = true;
            match std::fs::DirBuilder::new().mode(0o700).create(&current) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                    // EEXIST created nothing here; preserve any earlier publication.
                    *possible_effect = possible_before_create;
                }
                Err(_) => return Err(refused()),
            }
            if !proxy_owned_path_metadata(&current, true)?.is_dir() {
                return Err(refused());
            }
        }
        if now() >= lease {
            return Err(stale());
        }
        // Even when every parent already existed, temporary/key publication can begin here.
        *possible_effect = true;
        nexus_common::write_private_file_atomic_with_replace(
            path,
            key,
            |temporary, destination| {
                // Atomic create-if-absent, never rename-overwrite an existing control key.
                std::fs::hard_link(temporary, destination)?;
                std::fs::remove_file(temporary)?;
                std::fs::File::open(
                    destination
                        .parent()
                        .ok_or_else(|| std::io::Error::other("missing parent"))?,
                )?
                .sync_all()
            },
        )
        .map_err(|_| refused())?;
        Ok(())
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/proxy_registration.rs"]
mod tests;
