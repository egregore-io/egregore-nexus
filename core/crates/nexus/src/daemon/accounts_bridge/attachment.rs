//! Keep the signed carrier, both Core projections and the host-login marker
//! together. Prepare compensating signatures before the first mutation.
use super::*;
use crate::cli::plugin_registry::operator_public_key_dir;
use nexus_store::repos::{
    load_pinned_operator_public_key_in_dir, verify_signed_account_attachments,
    AccountBindingStatus, ResolvedHarnessAccountInput as Projection,
    SignedAccountAttachmentsPayload as Signed,
};

type Error = AccountsBridgeError;
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Plan {
    identity_id: String,
    before: Signed,
    entries: BTreeMap<String, Change>,
}
#[derive(Deserialize)]
struct Change {
    next: Signed,
    restore: Signed,
}

async fn identities(home: &Path, method: &str, params: Value) -> Result<Value, Error> {
    let record = find_enabled_plugin_record(home, IDENTITIES_CARRIER_CAPABILITY)
        .ok_or_else(|| Error::unavailable("identities plugin unavailable"))?;
    let binary = verify_plugin_binary(home, &record)?;
    let payload =
        serde_json::to_vec(&json!({"method":method,"params":params})).map_err(|_| invalid())?;
    exec_bounded_json_rpc(
        Some(&record),
        &binary,
        &["account-binding".into()],
        Some(&payload),
        home,
        None,
        DEFAULT_RPC_TIMEOUT,
    )
    .await
}

fn invalid() -> Error {
    Error::unavailable("invalid or outdated signed account binding plan")
}

impl Plan {
    fn validate(
        &self,
        key: &[u8; 32],
        agent: &str,
        h: &str,
        account: Option<&str>,
        replace: bool,
    ) -> Result<&Change, Error> {
        let primary = self.entries.get(&self.identity_id).ok_or_else(invalid)?;
        if self.entries.len() > 2 || !self.entries.contains_key(agent) {
            return Err(invalid());
        }
        verify_signed_account_attachments(&self.identity_id, &self.before, key)
            .map_err(|_| invalid())?;
        let mut expected = self.before.by_harness.clone();
        if let Some(id) = account {
            if !replace && expected.get(h).is_some_and(|old| old != id) {
                return Err(invalid());
            }
            expected.insert(h.to_owned(), id.to_owned());
        } else {
            expected.remove(h);
        }
        for (target, change) in &self.entries {
            verify_signed_account_attachments(target, &change.next, key).map_err(|_| invalid())?;
            verify_signed_account_attachments(target, &change.restore, key)
                .map_err(|_| invalid())?;
            if change.next.by_harness != expected
                || change.restore.by_harness != self.before.by_harness
                || Some(change.next.version) != self.before.version.checked_add(1)
                || Some(change.restore.version) != self.before.version.checked_add(2)
            {
                return Err(invalid());
            }
        }
        Ok(primary)
    }
}

async fn install(
    home: &Path,
    agent: &str,
    expected: &Signed,
    signed: &Signed,
) -> Result<(), Error> {
    let reply = identities(
        home,
        "identities.installBinding",
        json!({"agentId":agent,"expected":expected,"signed":signed}),
    )
    .await?;
    if reply["saved"] != true {
        return Err(invalid());
    }
    Ok(())
}

async fn marker(
    home: &Path,
    token: &str,
    agent: &str,
    h: &str,
    update: Option<(bool, bool)>,
) -> Result<bool, Error> {
    let mut params = json!({"agentId":agent,"harness":h});
    let method = if let Some((expected, own)) = update {
        params["expected"] = json!(expected);
        params["own"] = json!(own);
        "accounts.setOwnLogin"
    } else {
        "accounts.inspectOwnLogin"
    };
    let result =
        call_accounts_rpc_raw(home, Some(token), method, params, DEFAULT_RPC_TIMEOUT).await?;
    let value = result["own"].as_bool().ok_or_else(invalid)?;
    if result["agentId"] != agent
        || result["harness"] != h
        || update.is_some_and(|(_, desired)| value != desired)
    {
        return Err(invalid());
    }
    Ok(value)
}

pub(super) async fn change(
    state: &AppState,
    agent: &str,
    h: Option<&str>,
    account: Option<&str>,
    replace: bool,
    allow_empty: bool,
) -> Result<Value, Error> {
    let state = state.clone();
    let agent = agent.to_owned();
    let h = h.map(str::to_owned);
    let account = account.map(str::to_owned);
    // The IPC reader may disconnect between writes. Finish recovery even then.
    tokio::spawn(async move {
        static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
        let _guard = SERIAL.lock().await;
        apply(&state, &agent, h, account.as_deref(), replace, allow_empty).await
    })
    .await
    .map_err(|_| Error::unavailable("attachment task interrupted"))?
}

async fn apply(
    state: &AppState,
    agent: &str,
    h: Option<String>,
    account: Option<&str>,
    replace: bool,
    allow_empty: bool,
) -> Result<Value, Error> {
    let home = Path::new(state.nexus_home());
    let token = state
        .plugin_manager
        .db_token_for_capability(ACCOUNTS_PROVIDER_CAPABILITY)
        .ok_or_else(invalid)?;
    let provider = find_enabled_plugin_record(home, ACCOUNTS_PROVIDER_CAPABILITY)
        .ok_or_else(invalid)?
        .id;
    let (h, projection) = if let Some(id) = account {
        let value = call_accounts_rpc_raw(
            home,
            Some(&token),
            "accounts.resolveForLaunch",
            json!({"id":id}),
            DEFAULT_RPC_TIMEOUT,
        )
        .await?;
        let projection: Projection =
            serde_json::from_value(value["projection"].clone()).map_err(|_| invalid())?;
        if value["id"] != id || projection.status != AccountBindingStatus::Active {
            return Err(Error::invalid_params(
                "attachment requires an active account",
            ));
        }
        (
            normalize_account_harness(value["harness"].as_str().ok_or_else(invalid)?)?,
            Some(projection),
        )
    } else {
        (h.ok_or_else(invalid)?, None)
    };
    let params = json!({"agentId":agent,"harness":h,"accountId":account,"replace":replace,"allowEmpty":allow_empty});
    let plan: Plan =
        serde_json::from_value(identities(home, "identities.planBinding", params).await?)
            .map_err(|_| invalid())?;
    let key = load_pinned_operator_public_key_in_dir(&operator_public_key_dir(home))
        .map_err(|_| invalid())?;
    let primary = plan.validate(&key, agent, &h, account, replace)?;
    let bindings = AccountBindings::new(&state.store);
    let mut snapshots = BTreeMap::new();
    for target in plan.entries.keys() {
        let rows = bindings.get(target, None).await.map_err(|_| invalid())?;
        let mut old = BTreeMap::new();
        for row in rows {
            if plan.before.by_harness.get(&row.harness) != Some(&row.account_id)
                || row.provider_id != provider
                || row.attachments_version > plan.before.version as i64
            {
                return Err(invalid());
            }
            old.insert(
                row.harness,
                Projection {
                    profile_mode: row.profile_mode,
                    env_overrides: row.env_overrides,
                    env_unset: row.env_unset,
                    expected_handle: row.expected_handle,
                    proxy_url: row.proxy_url,
                    status: row.status,
                },
            );
        }
        snapshots.insert(target.clone(), old);
    }
    let previous = marker(home, &token, agent, &h, None).await?;
    let own = account.is_none();
    // A child may have atomically saved the carrier before losing its reply.
    // Repeating the identical compare-and-set cannot advance it twice.
    if install(home, agent, &plan.before, &primary.next)
        .await
        .is_err()
    {
        install(home, agent, &plan.before, &primary.next).await?;
    }
    let mut attempted_marker = false;
    let result = async {
        for (target, change) in &plan.entries {
            let mut next = snapshots[target].clone();
            if let Some(p) = &projection {
                next.insert(h.clone(), p.clone());
            } else {
                next.remove(&h);
            }
            bindings
                .sync_returning_changes(target, &provider, &change.next, &next, &key, home, now())
                .await
                .map_err(|_| Error::unavailable("account binding sync failed"))?;
        }
        if previous != own {
            attempted_marker = true;
            marker(home, &token, agent, &h, Some((previous, own))).await?;
        }
        Ok::<_, Error>(())
    }
    .await;
    if let Err(error) = result {
        // A lost reply may mean the marker was written. Restore it idempotently.
        let mut recovered = !attempted_marker
            || marker(home, &token, agent, &h, Some((own, previous)))
                .await
                .is_ok();
        recovered &= install(home, agent, &primary.next, &primary.restore)
            .await
            .is_ok();
        for (target, change) in &plan.entries {
            recovered &= bindings
                .sync_returning_changes(
                    target,
                    &provider,
                    &change.restore,
                    &snapshots[target],
                    &key,
                    home,
                    now(),
                )
                .await
                .is_ok();
        }
        if !recovered {
            return Err(Error::unavailable(
                "account attachment failed and recovery is incomplete",
            ));
        }
        return Err(error);
    }
    for target in plan.entries.keys() {
        crate::daemon::quota_exhausted::clear_for_agent_harness(
            state,
            target,
            &h,
            "account_binding_changed",
        )
        .await;
    }
    Ok(
        json!({"agentId":plan.identity_id,"byHarness":primary.next.by_harness,"version":primary.next.version}),
    )
}
