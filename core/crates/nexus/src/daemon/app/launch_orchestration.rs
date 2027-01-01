//! Fresh headless and headed harness launch orchestration.

use super::*;
use crate::daemon::harness_launch::harness_launch_spec;

fn is_passive_test_program(program: &str) -> bool {
    program == "cat" || cfg!(windows) && program.eq_ignore_ascii_case("cmd.exe")
}

fn model_refused_error(reason: impl Into<String>) -> nexus_contracts::ContractError {
    nexus_contracts::ContractError {
        code: nexus_contracts::codes::INVALID_PARAMS,
        message: format!("model_refused: {}", reason.into()),
    }
}

fn effort_unsupported_error(reason: impl Into<String>) -> nexus_contracts::ContractError {
    nexus_contracts::ContractError {
        code: nexus_contracts::codes::INVALID_PARAMS,
        message: format!("effort_unsupported: {}", reason.into()),
    }
}

/// Validate and normalize optional launch `model` and `effort` fields before allocating identity
/// or spawning any process. Returns `(model, effort)` with trimmed values.
pub(crate) fn validate_launch_model_and_effort(
    kind: &str,
    headless: bool,
    raw_model: Option<&str>,
    raw_effort: Option<&str>,
) -> Result<(Option<String>, Option<String>), nexus_contracts::ContractError> {
    let model = match raw_model {
        Some(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty()
                || trimmed.len() > 256
                || trimmed.chars().any(char::is_control)
            {
                return Err(model_refused_error(
                    "model must be a non-empty identifier without control characters",
                ));
            }
            Some(trimmed.to_string())
        }
        None => None,
    };
    let effort = match raw_effort {
        Some(raw) => {
            let trimmed = raw.trim().to_ascii_lowercase();
            if trimmed.is_empty()
                || trimmed.len() > 64
                || trimmed
                    .chars()
                    .any(|c| c.is_control() || c.is_whitespace())
            {
                return Err(effort_unsupported_error(
                    "effort must be a non-empty identifier without whitespace or control characters",
                ));
            }
            Some(trimmed)
        }
        None => None,
    };
    if model.is_none() && effort.is_none() {
        return Ok((None, None));
    }
    if !headless {
        match kind {
            "opencode" => {
                if effort.is_some() {
                    return Err(effort_unsupported_error(
                        "headed opencode launch does not support selecting an effort level",
                    ));
                }
            }
            "agy" => {
                if effort.is_some() && model.is_none() {
                    return Err(effort_unsupported_error(
                        "antigravity requires selecting a model when specifying an effort level at launch",
                    ));
                }
            }
            "claude" | "codex" => {}
            other => {
                if effort.is_some() {
                    return Err(effort_unsupported_error(format!(
                        "headed {other} launch does not support selecting an effort level"
                    )));
                }
                if model.is_some() {
                    return Err(model_refused_error(format!(
                        "headed {other} launch does not support selecting a model at launch"
                    )));
                }
            }
        }
    }
    Ok((model, effort))
}

/// Resolve an Antigravity `(model, effort)` pair back to the CLI's native `<model>-<effort>` slug,
/// checking cached catalog options when available.
pub(crate) fn resolve_agy_launch_model_slug(
    nexus_home: &std::path::Path,
    model: &str,
    effort: Option<&str>,
) -> Result<String, nexus_contracts::ContractError> {
    if let Some(cached) = super::harness_models::cached_models_for_harness(nexus_home, "agy") {
        if let Some(entry) = cached.iter().find(|m| m.id == model) {
            if let Some(eff) = effort {
                if !entry.efforts.is_empty() && !entry.efforts.iter().any(|e| e == eff) {
                    return Err(effort_unsupported_error(format!(
                        "effort '{eff}' is not supported by model '{model}' (supported: {})",
                        entry.efforts.join(", ")
                    )));
                }
                return Ok(format!("{model}-{eff}"));
            }
            return Ok(model.to_string());
        }
        // Also accept an already-combined `<base>-<effort>` slug if present in the cached catalog.
        if let Some((base, suffix)) = model.rsplit_once('-') {
            if let Some(entry) = cached.iter().find(|m| m.id == base) {
                if entry.efforts.iter().any(|e| e == suffix) {
                    if let Some(eff) = effort {
                        if eff != suffix {
                            if !entry.efforts.iter().any(|e| e == eff) {
                                return Err(effort_unsupported_error(format!(
                                    "effort '{eff}' is not supported by model '{base}' (supported: {})",
                                    entry.efforts.join(", ")
                                )));
                            }
                            return Ok(format!("{base}-{eff}"));
                        }
                    }
                    return Ok(model.to_string());
                }
            }
        }
    }
    match effort {
        Some(eff) => {
            if model.ends_with(&format!("-{eff}")) {
                Ok(model.to_string())
            } else {
                Ok(format!("{model}-{eff}"))
            }
        }
        None => Ok(model.to_string()),
    }
}

fn find_acp_config_option<'a>(
    state: &'a serde_json::Value,
    categories: &[&str],
    ids: &[&str],
) -> Option<&'a serde_json::Value> {
    let opts = state
        .get("session")
        .and_then(|s| s.get("configOptions"))
        .and_then(serde_json::Value::as_array)?;
    opts.iter().find(|opt| {
        let cat = opt
            .get("category")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("")
            .to_ascii_lowercase();
        let id = opt
            .get("id")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("")
            .to_ascii_lowercase();
        categories.iter().any(|c| *c == cat) || ids.iter().any(|i| *i == id)
    })
}

fn acp_config_option_values(opt: &serde_json::Value) -> Vec<String> {
    let mut out = Vec::new();
    let Some(options) = opt.get("options").and_then(serde_json::Value::as_array) else {
        return out;
    };
    for entry in options {
        if let Some(val) = entry
            .get("value")
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
        {
            out.push(val.to_string());
        } else if let Some(group_opts) = entry.get("options").and_then(serde_json::Value::as_array)
        {
            for sub in group_opts {
                if let Some(val) = sub
                    .get("value")
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|v| !v.is_empty())
                {
                    out.push(val.to_string());
                }
            }
        }
    }
    out
}

/// Resolve the exact `agy` model config value against the ACP-advertised model slugs.
///
/// Returns `(target_value, effort_consumed_by_model)`. When `effort` is requested and
/// `candidate_slug` is not advertised, but ACP advertises `<requested_model>-<effort>` variants,
/// returns `effort_unsupported:` rather than misclassifying the error as `model_refused:`.
pub(crate) fn resolve_agy_advertised_model_value(
    requested_model: &str,
    effort: Option<&str>,
    candidate_slug: &str,
    advertised: &[String],
) -> Result<(String, bool), nexus_contracts::ContractError> {
    if let Some(req_effort) = effort {
        if advertised.is_empty() {
            return Ok((candidate_slug.to_string(), true));
        }
        if let Some(exact) = advertised
            .iter()
            .find(|v| v.eq_ignore_ascii_case(candidate_slug))
        {
            return Ok((exact.clone(), true));
        }
        let prefix = format!("{requested_model}-");
        let matching_efforts: Vec<String> = advertised
            .iter()
            .filter_map(|v| {
                if v.len() > prefix.len()
                    && v[..prefix.len()].eq_ignore_ascii_case(&prefix)
                {
                    Some(v[prefix.len()..].to_string())
                } else {
                    None
                }
            })
            .collect();
        if !matching_efforts.is_empty() {
            return Err(effort_unsupported_error(format!(
                "effort '{req_effort}' is not supported for agy model '{requested_model}' (supported: {})",
                matching_efforts.join(", ")
            )));
        }
    }
    Ok((requested_model.to_string(), false))
}

impl AppState {
    async fn apply_optional_launch_config_for_row(
        &self,
        row: &nexus_store::types::SessionRow,
        launch_config: Option<&nexus_contracts::LaunchConfig>,
    ) -> Result<
        Option<crate::daemon::launch_config::LaunchConfigSnapshotGuard>,
        nexus_contracts::ContractError,
    > {
        let Some(cfg) = launch_config else {
            return Ok(None);
        };
        let agent_id = row
            .agent_id
            .as_deref()
            .unwrap_or(row.session_id.0.as_str());
        let guard = crate::daemon::launch_config::apply_launch_config_before_spawn(
            std::path::Path::new(&self.nexus_home),
            &row.session_id,
            agent_id,
            cfg,
        )
        .await?;
        Ok(Some(guard))
    }

    /// Apply optional launch-time `model` and `effort` overrides on a newly opened ACP session
    /// before delivering any initial prompt. Refuses with `model_refused:` or
    /// `effort_unsupported:` (`INVALID_PARAMS`) if the harness does not support or rejects either.
    pub(super) async fn apply_acp_launch_model_and_effort(
        &self,
        session: &SessionId,
        kind: &str,
        model: Option<&str>,
        effort: Option<&str>,
    ) -> Result<(), nexus_contracts::ContractError> {
        let mut effort_consumed_by_model = false;
        let state = self
            .agent
            .acp_state(session)
            .await
            .unwrap_or_else(|_| serde_json::json!({}));

        if let Some(requested_model) = model {
            let model_opt = find_acp_config_option(&state, &["model"], &["model"]);
            let target_value = if kind == "agy" {
                let candidate_slug = resolve_agy_launch_model_slug(
                    std::path::Path::new(&self.nexus_home),
                    requested_model,
                    effort,
                )?;
                let advertised = model_opt.map(acp_config_option_values).unwrap_or_default();
                let (resolved, consumed_effort) = resolve_agy_advertised_model_value(
                    requested_model,
                    effort,
                    &candidate_slug,
                    &advertised,
                )?;
                effort_consumed_by_model = consumed_effort;
                resolved
            } else {
                requested_model.to_string()
            };

            if let Some(opt) = model_opt {
                let config_id = opt
                    .get("id")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("model");
                let advertised = acp_config_option_values(opt);
                if !advertised.is_empty() && !advertised.iter().any(|v| v == &target_value) {
                    return Err(model_refused_error(format!(
                        "model '{requested_model}' is not available on {kind}"
                    )));
                }
                self.agent
                    .acp_call(
                        session,
                        "session/set_config_option",
                        serde_json::json!({
                            "sessionId": session.0,
                            "configId": config_id,
                            "value": target_value,
                        }),
                    )
                    .await
                    .map_err(|err| {
                        model_refused_error(format!(
                            "{kind} rejected model '{requested_model}': {}",
                            err.message
                        ))
                    })?;
            } else {
                return Err(model_refused_error(format!(
                    "{kind} ACP session does not support selecting a model at launch"
                )));
            }
            if kind == "codex" {
                let _ = nexus_harness_codex::storage::CodexRuntimeStateRepo::new(&self.store)
                    .set_explicit_model(session, Some(&target_value))
                    .await;
            }
        }

        if let Some(requested_effort) = effort {
            if !effort_consumed_by_model {
                let refreshed_state = self
                    .agent
                    .acp_state(session)
                    .await
                    .unwrap_or_else(|_| serde_json::json!({}));
                let Some(effort_opt) = find_acp_config_option(
                    &refreshed_state,
                    &["thought_level", "reasoning_effort", "effort"],
                    &["reasoning_effort", "thought_level", "effort", "variant"],
                ) else {
                    return Err(effort_unsupported_error(format!(
                        "{kind} does not support selecting an effort level for this model"
                    )));
                };
                let config_id = effort_opt
                    .get("id")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("reasoning_effort");
                let advertised = acp_config_option_values(effort_opt);
                if !advertised.is_empty()
                    && !advertised
                        .iter()
                        .any(|v| v.eq_ignore_ascii_case(requested_effort))
                {
                    return Err(effort_unsupported_error(format!(
                        "effort '{requested_effort}' is not supported for this model (supported: {})",
                        advertised.join(", ")
                    )));
                }
                let exact_value = advertised
                    .iter()
                    .find(|v| v.eq_ignore_ascii_case(requested_effort))
                    .map(String::as_str)
                    .unwrap_or(requested_effort);
                self.agent
                    .acp_call(
                        session,
                        "session/set_config_option",
                        serde_json::json!({
                            "sessionId": session.0,
                            "configId": config_id,
                            "value": exact_value,
                        }),
                    )
                    .await
                    .map_err(|err| {
                        effort_unsupported_error(format!(
                            "{kind} rejected effort '{requested_effort}': {}",
                            err.message
                        ))
                    })?;
            }
        }
        Ok(())
    }

    /// Purge a newly-minted launch reservation (`a_<session_id>`) when ACP launch-time model or
    /// effort selection is refused, leaving no empty offline agent behind.
    async fn purge_failed_fresh_launch_reservation(&self, registered: &RegisteredRuntime) {
        if registered.agent_id != format!("a_{}", registered.session.0) {
            return;
        }
        let _lease = self
            .runtime_revive_gate
            .acquire_for_runtime(Some(&registered.agent_id), &registered.session)
            .await;
        let transition = Arc::new(self.store.lock_presence_transition().await);
        let Ok(Some(mut row)) = Sessions::new(&self.store)
            .find_by_session_id(&registered.session)
            .await
        else {
            return;
        };
        if row.agent_id.as_deref() != Some(registered.agent_id.as_str()) {
            return;
        }
        let other_sessions: i64 = match self
            .store
            .conn
            .query(
                "SELECT COUNT(*) FROM sessions WHERE agent_id = ?1 AND session_id != ?2",
                (registered.agent_id.as_str(), registered.session.0.as_str()),
            )
            .await
        {
            Ok(mut rows) => match rows.next().await {
                Ok(Some(r)) => r.get::<i64>(0).unwrap_or(1),
                _ => 1,
            },
            Err(_) => 1,
        };
        if other_sessions != 0 {
            return;
        }
        let other_runtimes: i64 = match self
            .store
            .identity_conn()
            .query(
                "SELECT COUNT(*) FROM agent_runtimes WHERE agent_id = ?1 AND runtime_id != ?2",
                (registered.agent_id.as_str(), registered.session.0.as_str()),
            )
            .await
        {
            Ok(mut rows) => match rows.next().await {
                Ok(Some(r)) => r.get::<i64>(0).unwrap_or(1),
                _ => 1,
            },
            Err(_) => 1,
        };
        if other_runtimes != 0 {
            return;
        }
        let _ = self
            .release_native_session_bindings(&registered.session)
            .await;
        let _ = NativeThreadBindings::new(&self.store)
            .delete_for_agent(&registered.agent_id)
            .await;
        row.harness_session_id = None;
        let _ = self
            .presence
            .purge_selected(row, Some(registered.agent_id.clone()), transition)
            .await;
        let _ = nexus_common::remove_launch_config_snapshot(
            std::path::Path::new(&self.nexus_home),
            &registered.session,
        );
    }

    /// Prepare a `nexus-proxy` route and append the harness-specific proxy env overrides for a
    /// headless ACP session according to the unified routing policy (`D-114a` / `T-1602`).
    pub(super) async fn prepare_headless_proxy_env(
        &self,
        kind: &HarnessId,
        agent_id: &str,
        session: &SessionId,
        env: &mut Vec<(String, String)>,
    ) -> Result<bool, nexus_contracts::ContractError> {
        self.prepare_headless_proxy_env_with_resume_key(kind, agent_id, session, env, None)
            .await
    }

    /// Resume-aware variant of [`Self::prepare_headless_proxy_env`] (`T-1709`).
    ///
    /// When reviving an existing headless Codex thread whose rollout was recorded under a legacy
    /// `model_provider` (e.g. `"openai"`), preserves that `MODEL_PROVIDER` so Codex does not
    /// refuse `thread/resume` with a provider-change error while still routing new and
    /// `nexus_proxy` threads through `MODEL_PROVIDER=nexus_proxy`.
    /// Read whether proxy routing is enabled for `agent_id` on its OWN selected proxy slot
    /// (`Legacy` by default or `Generic`), combining that slot's global lifecycle with the
    /// durable per-agent `proxyEnabled` switch.
    pub(crate) async fn agent_proxy_enabled(&self, agent_id: &str) -> bool {
        crate::daemon::account_launch::resolve_agent_proxy_slot_enabled(
            &self.store,
            agent_id,
            &self.proxy_lifecycle,
            &self.generic_proxy_lifecycle,
        )
        .await
        .1
    }

    /// If `agent_id`'s selected proxy slot is currently in its bounded recovery window
    /// (`0, 0.5, 1, 2, 4, 8s`), wait event-driven until it settles to `On`, `Degraded`, or `Off`
    /// so launches during transient recovery wait instead of immediately failing or falling back.
    pub(crate) async fn wait_for_agent_proxy_settled(
        &self,
        agent_id: &str,
    ) -> (
        crate::daemon::proxy_control::lifecycle::ProxySlot,
        crate::daemon::proxy_control::lifecycle::ProxyMode,
    ) {
        let slot =
            crate::daemon::account_launch::agent_proxy_choice_in_store(&self.store, agent_id).await;
        let lifecycle = self.proxy_lifecycle_for(slot);
        // Covers an agent created with its proxy choice already present in metadata.
        lifecycle.request_start();
        let mut mode = if lifecycle.is_supervised()
            && lifecycle.mode() == crate::daemon::proxy_control::lifecycle::ProxyMode::Recovering
        {
            lifecycle
                .wait_until_settled(std::time::Duration::from_secs(16))
                .await
        } else {
            lifecycle.mode()
        };
        if lifecycle.is_supervised()
            && mode == crate::daemon::proxy_control::lifecycle::ProxyMode::On
            && !self.plugin_runtime.is_proxy_routing_ready_for(slot)
        {
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
            while !self.plugin_runtime.is_proxy_routing_ready_for(slot)
                && tokio::time::Instant::now() < deadline
            {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                mode = lifecycle.mode();
                if mode != crate::daemon::proxy_control::lifecycle::ProxyMode::On {
                    break;
                }
            }
        }
        let last_reason = lifecycle.last_reason();
        if should_warn_generic_unavailable(
            slot,
            lifecycle.is_supervised(),
            self.plugin_runtime.is_proxy_routing_ready_for(slot),
            lifecycle.is_global_enabled(),
            last_reason.as_deref(),
        ) {
            tracing::warn!(
                target: "nexus::proxy",
                event = "proxy.launch.generic_unavailable",
                agent_id = %agent_id,
                mode = ?mode,
                reason = %last_reason.unwrap_or_else(|| "not ready after waiting".to_string()),
                "default Rust proxy slot 'generic' is unavailable or not ready after waiting; never falling back silently to legacy — restart with NEXUS_PROXY_IMPL=js or set proxyChoice to legacy to proceed"
            );
        }
        (slot, mode)
    }

    /// Resolve whether proxy routing should be attempted for `(agent_id, harness)` on its own
    /// slot, waiting while that slot recovers, and fail closed when proxy off/unavailable
    /// conflicts with an attached account that requires the proxy.
    pub(crate) async fn resolve_and_validate_agent_proxy_enabled(
        &self,
        agent_id: &str,
        harness: &str,
    ) -> Result<bool, nexus_contracts::ContractError> {
        let (slot, _mode) = self.wait_for_agent_proxy_settled(agent_id).await;
        let slot_lifecycle = self.proxy_lifecycle_for(slot);
        let enabled = if !slot_lifecycle.is_global_enabled() {
            false
        } else {
            crate::daemon::account_launch::agent_proxy_enabled_in_store(&self.store, agent_id).await
        };
        if !enabled {
            crate::daemon::account_launch::validate_agent_proxy_disable_allowed(
                &self.store,
                agent_id,
                Some(harness),
            )
            .await
            .map_err(|e| e.to_contract_error())?;
        }
        Ok(enabled)
    }

    pub(super) async fn prepare_headless_proxy_env_with_resume_key(
        &self,
        kind: &HarnessId,
        agent_id: &str,
        session: &SessionId,
        env: &mut Vec<(String, String)>,
        resume_key: Option<&str>,
    ) -> Result<bool, nexus_contracts::ContractError> {
        let agent_proxy_enabled = self
            .resolve_and_validate_agent_proxy_enabled(agent_id, kind.as_str())
            .await?;
        let Some(supervisor) = self.pty.as_ref() else {
            return Ok(false);
        };
        match kind.as_str() {
            "agy" => {
                let Some(route) = crate::daemon::proxy_control::policy::try_prepare_route_for_agent(
                    "agy",
                    agent_id,
                    &session.0,
                    agent_proxy_enabled,
                    || {
                        crate::daemon::proxy_control::agy_route::prepare_agy_proxy_route(
                            self, agent_id, &session.0, &session.0,
                        )
                    },
                )
                .await?
                else {
                    return Ok(false);
                };
                let base_url = route.base_url.clone();
                supervisor.attach_agy_proxy_route(session.clone(), route);
                env.retain(|(k, _)| k != "CLOUD_CODE_URL");
                env.push(("CLOUD_CODE_URL".into(), base_url));
                Ok(true)
            }
            "claude" => {
                let Some(route) = crate::daemon::proxy_control::policy::try_prepare_route_for_agent(
                    "claude",
                    agent_id,
                    &session.0,
                    agent_proxy_enabled,
                    || {
                        crate::daemon::proxy_control::claude_route::prepare_claude_proxy_route(
                            self, agent_id, &session.0, &session.0,
                        )
                    },
                )
                .await?
                else {
                    return Ok(false);
                };
                let base_url = route.base_url.clone();
                supervisor.attach_claude_proxy_route(session.clone(), route);
                env.retain(|(k, _)| k != "ANTHROPIC_BASE_URL");
                env.push(("ANTHROPIC_BASE_URL".into(), base_url));
                Ok(true)
            }
            "codex" => {
                let Some(route) = crate::daemon::proxy_control::policy::try_prepare_route_for_agent(
                    "codex",
                    agent_id,
                    &session.0,
                    agent_proxy_enabled,
                    || {
                        crate::daemon::proxy_control::codex_route::prepare_codex_proxy_route(
                            self, agent_id, &session.0, &session.0,
                        )
                    },
                )
                .await?
                else {
                    return Ok(false);
                };
                let base_url = route.base_url.clone();
                let stored_codex_home =
                    nexus_harness_codex::storage::CodexRuntimeStateRepo::new(&self.store)
                        .find_by_runtime_id(session)
                        .await
                        .ok()
                        .flatten()
                        .and_then(|s| s.codex_home);
                let source_codex_home =
                    crate::daemon::proxy_control::codex_route::resolve_codex_store_home_for_thread(
                        env,
                        stored_codex_home.as_deref(),
                        resume_key,
                    );
                // T-1864: Record the session's native Codex store location explicitly on its
                // native binding (never inferred from cwd/folder) and migrate legacy
                // `model_provider` threads to `nexus_proxy` with a backup first — or fail
                // explicitly, never silently stay direct.
                if let Some(store_home) = source_codex_home.as_deref() {
                    if let Err(err) =
                        nexus_harness_codex::storage::CodexRuntimeStateRepo::new(&self.store)
                            .upsert_native_store_binding(session, resume_key, store_home)
                            .await
                    {
                        tracing::warn!(
                            target: "nexus::proxy",
                            event = "proxy.codex.native_store_binding_persist_failed",
                            agent_id = %agent_id,
                            session_id = %session.0,
                            codex_home = %store_home.display(),
                            error = %err,
                            "failed to persist Codex native store binding"
                        );
                    }
                    if let Some(tid) = resume_key.map(str::trim).filter(|t| !t.is_empty()) {
                        match nexus_harness_codex::rollout_trim::migrate_codex_thread_to_nexus_proxy(
                            store_home,
                            tid,
                        )
                        .await
                        {
                            Ok(
                                nexus_harness_codex::rollout_trim::CodexProviderMigrationOutcome::Migrated {
                                    from_provider,
                                    rollout_path,
                                    rollout_backup_path,
                                    updated_sqlite_dbs,
                                    ..
                                },
                            ) => {
                                tracing::info!(
                                    target: "nexus::proxy",
                                    event = "proxy.codex.legacy_provider_migrated",
                                    harness = "codex",
                                    agent_id = %agent_id,
                                    session_id = %session.0,
                                    thread_id = %tid,
                                    from_provider = %from_provider,
                                    to_provider = "nexus_proxy",
                                    rollout_path = %rollout_path.display(),
                                    backup_path = %rollout_backup_path
                                        .as_ref()
                                        .map(|p| p.display().to_string())
                                        .unwrap_or_default(),
                                    updated_sqlite_count = updated_sqlite_dbs.len(),
                                    "migrated legacy Codex thread to nexus_proxy with backup before resume"
                                );
                            }
                            Ok(_) => {}
                            Err(err) => {
                                let _ = route.retire().await;
                                tracing::error!(
                                    target: "nexus::proxy",
                                    event = "proxy.codex.legacy_provider_migration_failed",
                                    harness = "codex",
                                    agent_id = %agent_id,
                                    session_id = %session.0,
                                    thread_id = %tid,
                                    codex_home = %store_home.display(),
                                    error = %err,
                                    "failed to migrate legacy Codex thread to nexus_proxy; refusing silent direct fallback"
                                );
                                self.clear_session_proxy_slot(session);
                                self.delivery_confirmation
                                    .set_session_proxy_routed(&session.0, false);
                                return Err(nexus_contracts::ContractError {
                                    code: -32004,
                                    message: format!(
                                        "codex legacy model_provider migration to nexus_proxy failed (refusing silent direct fallback): {err}"
                                    ),
                                });
                            }
                        }
                    }
                    // Provision a single proxied session home: placeholder auth when bound to an
                    // account or explicit key; otherwise link host auth so pass-through works.
                    let server_dir = std::path::Path::new(self.nexus_home())
                        .join("codex-sessions")
                        .join(&session.0);
                    let account_ref =
                        match crate::daemon::account_launch::lookup_account_ref_checked(
                            &self.store,
                            agent_id,
                            kind.as_str(),
                        )
                        .await
                        {
                            Ok(binding) => binding,
                            Err(err) => {
                                let _ = route.retire().await;
                                self.clear_session_proxy_slot(session);
                                self.delivery_confirmation
                                    .set_session_proxy_routed(&session.0, false);
                                return Err(nexus_contracts::ContractError {
                                    code: -32004,
                                    message: format!(
                                        "failed to confirm account binding state (refusing host auth fallback): {err}"
                                    ),
                                });
                            }
                        };
                    let has_env_api_key = env
                        .iter()
                        .rev()
                        .find(|(k, _)| k == "OPENAI_API_KEY")
                        .is_some_and(|(_, v)| !v.trim().is_empty());
                    let placeholder_key = (account_ref
                        .as_deref()
                        .is_some_and(|r| !r.trim().is_empty())
                        || has_env_api_key)
                        .then(|| format!("nx_proxy_placeholder_{agent_id}"));
                    let prep_res = match placeholder_key.as_deref() {
                        Some(key) => {
                            crate::daemon::proxy_control::codex_route::prepare_proxied_codex_home_for_session(
                                &server_dir,
                                key,
                                Some(store_home),
                                resume_key,
                            )
                            .await
                        }
                        None => {
                            crate::daemon::proxy_control::codex_route::prepare_unattached_codex_home_for_session(
                                &server_dir,
                                Some(store_home),
                                resume_key,
                            )
                            .await
                        }
                    };
                    match prep_res {
                        Ok(proxied_home) => {
                            env.retain(|(k, _)| k != "CODEX_HOME");
                            env.push((
                                "CODEX_HOME".into(),
                                proxied_home.to_string_lossy().into_owned(),
                            ));
                        }
                        Err(err) => {
                            let _ = route.retire().await;
                            self.clear_session_proxy_slot(session);
                            self.delivery_confirmation
                                .set_session_proxy_routed(&session.0, false);
                            return Err(nexus_contracts::ContractError {
                                code: -32004,
                                message: format!(
                                    "failed to prepare proxy-isolated CODEX_HOME for headless Codex: {err}"
                                ),
                            });
                        }
                    }
                }
                if let Err(err) =
                    crate::daemon::proxy_control::codex_route::merge_codex_proxy_config_env(
                        env, &base_url,
                    )
                {
                    let _ = route.retire().await;
                    self.clear_session_proxy_slot(session);
                    if crate::daemon::proxy_control::policy::is_strict_proxy_route_for_agent(
                        "codex",
                        agent_proxy_enabled,
                    ) {
                        return Err(nexus_contracts::ContractError {
                            code: -32004,
                            message: format!("proxy_unavailable: {err}"),
                        });
                    }
                    crate::daemon::proxy_control::policy::emit_fallback_direct_warning(
                        "codex", agent_id, &session.0, &err,
                    );
                    self.delivery_confirmation
                        .set_session_proxy_routed(&session.0, false);
                    return Ok(false);
                }
                self.delivery_confirmation
                    .set_session_proxy_routed(&session.0, true);
                supervisor.attach_codex_proxy_route(session.clone(), route);
                Ok(true)
            }
            "opencode" => {
                let Some(route) = crate::daemon::proxy_control::policy::try_prepare_route_for_agent(
                    "opencode",
                    agent_id,
                    &session.0,
                    agent_proxy_enabled,
                    || {
                        crate::daemon::proxy_control::opencode_route::prepare_opencode_proxy_route(
                            self, agent_id, &session.0, &session.0,
                        )
                    },
                )
                .await?
                else {
                    return Ok(false);
                };
                let base_url = route.base_url.clone();
                supervisor.attach_opencode_proxy_route(session.clone(), route);
                env.retain(|(k, _)| k != "NEXUS_PROXY_OPENCODE_BASE_URL");
                env.push(("NEXUS_PROXY_OPENCODE_BASE_URL".into(), base_url));
                Ok(true)
            }
            "hermes" => {
                let Some(route) = crate::daemon::proxy_control::policy::try_prepare_route_for_agent(
                    "hermes",
                    agent_id,
                    &session.0,
                    agent_proxy_enabled,
                    || {
                        crate::daemon::proxy_control::hermes_route::prepare_hermes_proxy_route(
                            self, agent_id, &session.0, &session.0,
                        )
                    },
                )
                .await?
                else {
                    return Ok(false);
                };
                let overrides =
                    crate::daemon::proxy_control::hermes_route::build_hermes_proxy_env_overrides(
                        &route.base_url,
                    );
                supervisor.attach_hermes_proxy_route(session.clone(), route);
                for (k, v) in overrides {
                    env.retain(|(existing, _)| existing != &k);
                    env.push((k, v));
                }
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    /// Detach and retire any `nexus-proxy` route attached for a headless ACP session.
    pub(super) async fn detach_headless_proxy_route(&self, kind: &str, session: &SessionId) {
        let Some(supervisor) = self.pty.as_ref() else {
            return;
        };
        match kind {
            "agy" => {
                if let Some(route) = supervisor.detach_agy_proxy_route(session) {
                    let _ = route.retire().await;
                }
            }
            "claude" => {
                if let Some(route) = supervisor.detach_claude_proxy_route(session) {
                    let _ = route.retire().await;
                }
            }
            "codex" => {
                if let Some(route) = supervisor.detach_codex_proxy_route(session) {
                    let _ = route.retire().await;
                }
            }
            "opencode" => {
                if let Some(route) = supervisor.detach_opencode_proxy_route(session) {
                    let _ = route.retire().await;
                }
            }
            "hermes" => {
                if let Some(route) = supervisor.detach_hermes_proxy_route(session) {
                    let _ = route.retire().await;
                }
            }
            _ => {}
        }
    }

    /// Enforce [`nexus_contracts::SpawnIdentityPolicy::FreshName`]: the requested name must not belong to any
    /// existing agent (matched case-insensitively, in any project, online or not) or session.
    /// Other policies pass through untouched. Performs reads only.
    async fn refuse_existing_name_for_fresh_launch(
        &self,
        req: &SpawnRequest,
        requests_native_resume: bool,
    ) -> Result<(), nexus_contracts::ContractError> {
        if spawn_identity_policy(req) != nexus_contracts::SpawnIdentityPolicy::FreshName {
            return Ok(());
        }
        let invalid = |message: &str| nexus_contracts::ContractError {
            code: nexus_contracts::codes::INVALID_PARAMS,
            message: message.into(),
        };
        let name = match req.name.as_deref().map(AgentRef::parse) {
            Some(AgentRef::Name(name)) if !name.is_empty() => name,
            Some(AgentRef::Id(_)) => {
                return Err(invalid(
                    "a fresh-only launch needs a new name, not an existing agent id",
                ))
            }
            _ => return Err(invalid("a fresh-only launch requires a name")),
        };
        if requests_native_resume || req.resume.as_deref().is_some_and(|key| !key.is_empty()) {
            return Err(invalid(
                "a fresh-only launch cannot resume a native session",
            ));
        }
        let existing_agent = Agents::new(&self.store)
            .find_all_by_name_case_insensitive(&name)
            .await
            .map_err(|e| e.to_contract_error())?
            .into_iter()
            .next()
            .map(|agent| agent.agent_id);
        let existing = match existing_agent {
            Some(agent_id) => Some(agent_id),
            None => Sessions::new(&self.store)
                .find_by_name_any_project(&name)
                .await
                .map_err(|e| e.to_contract_error())?
                .map(|row| row.session_id.0),
        };
        match existing {
            Some(owner) => Err(nexus_contracts::ContractError {
                code: nexus_contracts::codes::DUPLICATE_NAME,
                message: format!(
                    "{name} already exists ({owner}); a fresh-only launch never reuses an existing name"
                ),
            }),
            None => Ok(()),
        }
    }

    pub(super) async fn launch_agent_inner(
        &self,
        mut req: SpawnRequest,
        caller_project: &str,
        owner: Option<&Caller>,
    ) -> Result<SpawnResponse, nexus_contracts::ContractError> {
        self.plugin_manager
            .ensure_boot_migrations_ready(std::time::Duration::from_secs(30))
            .await?;
        if req.headless && !req.harness_args.is_empty() {
            return Err(nexus_contracts::ContractError {
                code: nexus_contracts::codes::INVALID_PARAMS,
                message: "harness launch arguments require a headed launch".into(),
            });
        }
        let (validated_model, validated_effort) = validate_launch_model_and_effort(
            req.kind.as_str(),
            req.headless,
            req.model.as_deref(),
            req.effort.as_deref(),
        )?;
        req.model = validated_model;
        req.effort = validated_effort;
        let requested_native_key = harness_registry_by_id(&req.kind)
            .requested_native_resume_key(&req.harness_args)
            .map_err(|error| NexusError::Invalid(error.to_string()).to_contract_error())?;
        if req.initial_prompt.is_some() && req.resume.is_some() {
            return Err(Self::initial_prompt_not_fresh_error());
        }
        // Fresh-only launches are refused here, before any reuse, reclaim, resume or spawn path
        // can run for an existing name.
        self.refuse_existing_name_for_fresh_launch(&req, requested_native_key.is_some())
            .await?;
        let mut project = req
            .project
            .clone()
            .unwrap_or_else(|| caller_project.to_string());
        let route = launch_route(req.headless, self.pty.is_some(), &req.kind);
        if req.kind.as_str() == "codex" {
            if let Some(thread_id) = req.resume.as_deref() {
                if let Some(resume) = self
                    .resolve_codex_resume_identity(thread_id, &req, &project)
                    .await?
                {
                    if !req.headless {
                        if let Some(row) = self.codex_resume_session_row(&resume).await? {
                            if req.initial_prompt.is_some() {
                                return Err(Self::initial_prompt_not_fresh_error());
                            }
                            let mut launch_cfg_guard = self
                                .apply_optional_launch_config_for_row(
                                    &row,
                                    req.launch_config.as_ref(),
                                )
                                .await?;
                            let session = self.explicit_resume_codex_row(row, thread_id).await?;
                            if let Some(ref mut guard) = launch_cfg_guard {
                                guard.commit();
                            }
                            return Ok(SpawnResponse {
                                session_id: session,
                                agent_id: None,
                                state: None,
                            });
                        }
                    }
                } else if let Some(owner) = self
                    .codex_resume_owner(thread_id)
                    .await
                    .map_err(|e| e.to_contract_error())?
                {
                    if req.initial_prompt.is_some() {
                        return Err(Self::initial_prompt_not_fresh_error());
                    }
                    if !codex_resume_session_owner_matches(&req, &project, &owner) {
                        return Err(native_session_taken_error(
                            "codex thread",
                            thread_id,
                            &owner,
                        ));
                    }
                    if !req.headless {
                        let mut launch_cfg_guard = self
                            .apply_optional_launch_config_for_row(
                                &owner,
                                req.launch_config.as_ref(),
                            )
                            .await?;
                        let session = self
                            .explicit_resume_codex_appserver_row(owner, thread_id)
                            .await?;
                        if let Some(ref mut guard) = launch_cfg_guard {
                            guard.commit();
                        }
                        return Ok(SpawnResponse {
                            session_id: session,
                            agent_id: None,
                            state: None,
                        });
                    }
                }
            }
        }
        let effective_requested_key = if req.headless {
            req.resume
                .as_deref()
                .filter(|k| !k.is_empty())
                .or(requested_native_key)
                .map(str::to_owned)
        } else {
            requested_native_key.map(str::to_owned)
        };
        let defer_existing_id_resolution = req.kind.as_str() == "codex"
            && req.resume.is_some()
            && matches!(route, LaunchRoute::Headed(_));
        if !defer_existing_id_resolution {
            if let Some(identity) = self.resolve_existing_launch_id(&req).await? {
                if req.initial_prompt.is_some() {
                    return Err(Self::initial_prompt_not_fresh_error());
                }
                if let Some(row) = Sessions::new(&self.store)
                    .active_runtime_session_for_agent(&identity.agent_id)
                    .await
                    .map_err(|e| e.to_contract_error())?
                {
                    if req.headless {
                        if !matches!(req.backend.as_deref(), None | Some("acp"))
                            || !row.is_agent()
                            || row.transport.as_deref() != Some("acp")
                            || row.agent.as_deref() != Some(req.kind.as_str())
                        {
                            return Err(nexus_contracts::ContractError {
                                code: nexus_contracts::codes::INVALID_PARAMS,
                                message: format!(
                                    "headless ACP resume for agent {} does not match active runtime transport {:?} / harness {:?}",
                                    identity.agent_id, row.transport, row.agent
                                ),
                            });
                        }
                    }
                    let mut launch_cfg_guard = self
                        .apply_optional_launch_config_for_row(&row, req.launch_config.as_ref())
                        .await?;
                    let session = Box::pin(
                        self.explicit_resume_row(row, effective_requested_key.as_deref()),
                    )
                    .await?;
                    if let Some(ref mut guard) = launch_cfg_guard {
                        guard.commit();
                    }
                    return Ok(SpawnResponse {
                        session_id: session,
                        agent_id: None,
                        state: None,
                    });
                }
                project = identity.project.clone();
                req.name = identity.name.clone();
                req.project = Some(project.clone());
            }
        }
        if let Some(row) = self.same_identity_resume_row(&req, &project).await? {
            let mut launch_cfg_guard = self
                .apply_optional_launch_config_for_row(&row, req.launch_config.as_ref())
                .await?;
            let session = Box::pin(
                self.explicit_resume_row(row, effective_requested_key.as_deref()),
            )
            .await?;
            if let Some(ref mut guard) = launch_cfg_guard {
                guard.commit();
            }
            return Ok(SpawnResponse {
                session_id: session,
                agent_id: None,
                state: None,
            });
        }

        // Route the launch: headed vs headless vs no-TUI-binary error. The pure `launch_route`
        // function encodes the decision table (see its unit tests); `launch_agent` only acts on it.
        match route {
            LaunchRoute::Headed(program) => {
                return self
                    .launch_agent_with_program(req, &project, program, owner)
                    .await;
            }
            LaunchRoute::NoTuiBinary => {
                return Err(nexus_contracts::ContractError {
                    code: nexus_contracts::codes::INVALID_PARAMS,
                    message: format!("{:?} has no TUI binary; launch with --headless", req.kind),
                });
            }
            // Headless (or pty-absent degradation): fall through to the ACP path below.
            LaunchRoute::Headless => {}
        }

        // Mock-port fallback (Self::new): no concrete agent → just delegate to the bare port and
        // register the member so it is at least addressable (no loop wiring either way).
        let Some(agent) = &self.agent_concrete else {
            return self.launch_agent_via_port(req, &project, owner).await;
        };
        if req.headless && req.resume.as_deref().is_some_and(|k| !k.is_empty()) {
            return Err(nexus_contracts::ContractError {
                code: nexus_contracts::codes::INVALID_PARAMS,
                message: "headless ACP resume did not match an existing runtime with that native resume key; refusing fresh session".into(),
            });
        }

        // (1) Mint the canonical session id daemon-side so the member row, the adapter binding, and
        // the event loop all key on the SAME id.
        let launch_phase_start = std::time::Instant::now();
        let session = crate::daemon::daemon_ipc::live_command::take_reserved_live_spawn_session()
            .unwrap_or_else(nexus_common::new_session_id);
        let client_key = Self::new_client_key();
        let identity = self
            .resolve_launch_identity_for_session(&req, &project, &session)
            .await
            .map_err(|e| e.to_contract_error())?;
        let mut admission_fence = self
            .capture_launch_admission_epoch(&identity.agent_id, &session)
            .await;
        req.name = identity.name.clone();
        req.project = Some(identity.project.clone());
        let launch_label = identity.launch_label().to_string();
        let mut plugin_context_ms: u64 = 0;
        let mut launch_cfg_guard = if let Some(cfg) = req.launch_config.as_ref() {
            let cfg_started = std::time::Instant::now();
            let guard = crate::daemon::launch_config::apply_launch_config_before_spawn(
                std::path::Path::new(&self.nexus_home),
                &session,
                &identity.agent_id,
                cfg,
            )
            .await?;
            plugin_context_ms = plugin_context_ms.saturating_add(cfg_started.elapsed().as_millis() as u64);
            Some(guard)
        } else {
            None
        };

        let prepared_adapter = agent.prepare_adapter(&req.kind)?;
        let mut observation = self.reserve_adapter_observation(
            &identity.agent_id,
            &session,
            prepared_adapter.profile(),
            false,
        )?;

        // Build the per-agent launch context before registration so the persisted runtime cwd
        // matches the actual adapter cwd, including the daemon default when `req.cwd` is omitted.
        let (cwd, mut env) = self.agent_launch_ctx(
            &session,
            &identity.agent_id,
            identity.name.as_deref(),
            &identity.project,
            req.kind.clone(),
            &client_key,
            req.cwd.clone(),
        );

        // (2) Register the member first. With an initial prompt, hold the wake until the boot turn is
        // accepted so regular inbox/command traffic cannot overtake it.
        let registered = Self::runtime_descriptor(
            &session,
            &identity.agent_id,
            identity.name.as_deref(),
            &identity.project,
            req.kind.clone(),
            req.role.clone(),
            cwd.clone(),
        );
        let prepared_initial_prompt = if let Some(template) = req.initial_prompt.as_deref() {
            let prompt_prep_started = std::time::Instant::now();
            let prepared = match self.prepare_initial_prompt(&registered, template).await {
                Ok(prepared) => prepared,
                Err(error) => return Err(error),
            };
            plugin_context_ms = plugin_context_ms
                .saturating_add(prompt_prep_started.elapsed().as_millis() as u64);
            prepared
        } else {
            None
        };
        let tools_started = std::time::Instant::now();
        let mcp_hub = self
            .issue_mcp_hub_launch_config(
                &identity.agent_id,
                &session,
                &nexus_common::new_binding_id(),
                &launch_label,
                &identity.project,
                req.role.clone(),
                req.kind.as_str(),
                Some(&client_key),
                cwd.as_deref().map(std::path::Path::new),
            )
            .await?;
        let tools_ms = tools_started.elapsed().as_millis() as u64;
        let mut hub_guard = self.guard_issued_mcp_hub_token(mcp_hub.as_ref());
        let return_when_starting = req.return_when_starting;
        struct PreSpawnStartingGuard {
            state: AppState,
            session: SessionId,
            launch_gen: u64,
            armed: bool,
        }
        impl Drop for PreSpawnStartingGuard {
            fn drop(&mut self) {
                if self.armed {
                    self.state
                        .clear_launch_state_if_gen(&self.session, self.launch_gen);
                }
            }
        }
        let mut pre_spawn_starting_guard = if return_when_starting {
            let launch_gen = self.mark_launch_starting(
                &session,
                Some(&identity.agent_id),
                identity.name.as_deref(),
            );
            Some(PreSpawnStartingGuard {
                state: self.clone(),
                session: session.clone(),
                launch_gen,
                armed: true,
            })
        } else {
            None
        };
        let registration_started = std::time::Instant::now();
        if prepared_initial_prompt.is_some() {
            if let Err(error) = self
                .register_prepared_initial_prompt_runtime(&registered, &client_key, "acp", owner)
                .await
            {
                hub_guard.revoke_now().await;
                return Err(error);
            }
        } else if let Err(error) = self
            .register_prepared_runtime(&registered, &client_key, "acp", owner)
            .await
            .map_err(|e| e.to_contract_error())
        {
            hub_guard.revoke_now().await;
            return Err(error);
        }
        if let Some(auto_reply) = req.auto_reply {
            if let Err(error) = self
                .persist_launch_auto_reply(&identity.agent_id, identity.name.as_deref(), auto_reply)
                .await
            {
                hub_guard.revoke_now().await;
                return Err(error);
            }
        }

        // Establish the resurrection capsule before opening the adapter. A successful ACP
        // session/new reports its native session id from `open_session_for`, whose identity port
        // updates this row in place. Persisting the descriptor afterward with `None` would erase
        // (or, on a new row, miss) the only key that can resume the harness across daemon restart.
        if let Err(error) = self
            .persist_runtime_resurrection_descriptor(&registered, "headless", "acp", None)
            .await
            .map_err(|e| e.to_contract_error())
        {
            hub_guard.revoke_now().await;
            return Err(error);
        }

        // (5) Open + bind the adapter under that id + project. An init failure retains the (errored)
        // session and surfaces `agent.status=errored`, then propagates — the member row + loop remain.
        let committed = if let Some(observer) = observation.as_ref() {
            observer.commit(self).await
        } else {
            Ok(())
        };
        // Move the ORIGINAL armed observer before polling open. Deferred ownership captures only
        // leaf services, never AppState/LoopWiring (whose turn executor retains this Agent).
        let lifecycle = Arc::new(super::initial_launch::InitialLaunchLifecycle::new(
            self,
            &registered,
            observation.take(),
        ));
        // T-1234: the agent's default approval mode, applied once the ACP session is open.
        let initial_session_mode = self
            .acp_initial_mode(Some(identity.agent_id.as_str()), req.kind.as_str(), None)
            .await;
        let registration_ms = registration_started.elapsed().as_millis() as u64;
        let accounts_started = std::time::Instant::now();
        let headless_proxy_attached = match self
            .prepare_headless_proxy_env(&req.kind, &identity.agent_id, &session, &mut env)
            .await
        {
            Ok(attached) => attached,
            Err(error) => {
                hub_guard.revoke_now().await;
                if req.initial_prompt.is_some() {
                    self.mark_initial_prompt_failed(&registered, &error.message)
                        .await;
                    self.fail_initial_prompt_runtime(&registered).await;
                }
                return Err(error);
            }
        };
        let accounts_ms = accounts_started.elapsed().as_millis() as u64;
        let bg_state = self.clone();
        let bg_agent = Arc::clone(agent);
        let bg_session = session.clone();
        let bg_agent_id = identity.agent_id.clone();
        enum HeadlessLaunchFinish {
            Ready(SpawnResponse),
            AwaitingAuthentication(SpawnResponse),
        }
        let finish_launch = async move {
        let open_started = std::time::Instant::now();
        // Keep the freshly registered runtime's heartbeat alive while a slow ACP harness
        // completes initialize + session/new, so the presence reconciler cannot retire the
        // in-flight runtime row before `open_initial_session_for_with_mcp_hub` finishes.
        struct LaunchHeartbeatGuard(tokio::task::JoinHandle<()>);
        impl Drop for LaunchHeartbeatGuard {
            fn drop(&mut self) {
                self.0.abort();
            }
        }
        let heartbeat_interval_ms = (bg_state.heartbeat_ttl_ms.max(150) / 3).clamp(50, 15_000) as u64;
        let heartbeat_store = bg_state.store.clone();
        let heartbeat_session = bg_session.clone();
        let _launch_heartbeat_guard = LaunchHeartbeatGuard(tokio::spawn(async move {
            let mut ticker =
                tokio::time::interval(std::time::Duration::from_millis(heartbeat_interval_ms));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker.tick().await;
            loop {
                ticker.tick().await;
                let _ = Sessions::new(&heartbeat_store)
                    .touch_heartbeat(&heartbeat_session)
                    .await;
            }
        }));
        let opened = match committed {
            Ok(()) => {
                bg_agent
                    .open_initial_session_for_with_mcp_hub(
                        bg_session.clone(),
                        &launch_label,
                        &identity.project,
                        prepared_adapter,
                        cwd,
                        env,
                        lifecycle.sink(),
                        req.initial_prompt.is_some(),
                        lifecycle.clone(),
                        mcp_hub,
                        initial_session_mode,
                    )
                    .await
            }
            Err(error) => Err(error),
        };
        drop(_launch_heartbeat_guard);
        let open_session_ms = open_started.elapsed().as_millis() as u64;
        let process_ledger = match opened {
            Ok(nexus_agent::service::InitialLaunchOpen::AwaitingAuthentication(pending)) => {
                let lease = bg_state
                    .runtime_revive_gate
                    .acquire_for_runtime(Some(&identity.agent_id), &bg_session)
                    .await;
                let session_exists = Sessions::new(&bg_state.store)
                    .find_by_session_id(&bg_session)
                    .await
                    .ok()
                    .flatten()
                    .is_some();
                if lease.revocation_epoch() != admission_fence.admission_epoch || !session_exists {
                    drop(lease);
                    let _ = bg_agent.detach_session(&bg_session, true).await;
                    if headless_proxy_attached {
                        bg_state
                            .detach_headless_proxy_route(req.kind.as_str(), &bg_session)
                            .await;
                    }
                    hub_guard.revoke_now().await;
                    bg_state.teardown_failed_operator_stop_clear(&bg_session).await;
                    return Err(ContractError {
                        code: -32004,
                        message: "runtime lifecycle was stopped or replaced during launch".into(),
                    });
                }
                if let Err(error) = lifecycle.persist_pending(&bg_agent, &pending).await {
                    drop(lease);
                    if headless_proxy_attached {
                        bg_state
                            .detach_headless_proxy_route(req.kind.as_str(), &bg_session)
                            .await;
                    }
                    hub_guard.revoke_now().await;
                    return Err(error);
                }
                drop(lease);
                // Addressable is not Ready. Do not wake delivery or replay an initial prompt.
                // Pending auth owns the open session and teardown will revoke its token.
                hub_guard.disarm();
                if let Some(ref mut guard) = launch_cfg_guard {
                    guard.commit();
                }
                return Ok(HeadlessLaunchFinish::AwaitingAuthentication(SpawnResponse {
                    session_id: bg_session,
                    agent_id: Some(nexus_contracts::AgentId(identity.agent_id)),
                    state: None,
                }));
            }
            Ok(nexus_agent::service::InitialLaunchOpen::Ready(receipt)) => {
                observation = lifecycle.take_observation();
                if let Some(observer) = observation.as_mut() {
                    observer.opened(receipt)
                } else {
                    receipt.process_ids()
                }
            }
            Err(error) => {
                if headless_proxy_attached {
                    bg_state
                        .detach_headless_proxy_route(req.kind.as_str(), &bg_session)
                        .await;
                }
                hub_guard.revoke_now().await;
                if req.initial_prompt.is_some() {
                    bg_state
                        .mark_initial_prompt_failed(&registered, &error.message)
                        .await;
                }
                if req.initial_prompt.is_some()
                    || Self::is_launch_reservation_rollback_error(&error)
                {
                    bg_state.fail_initial_prompt_runtime(&registered).await;
                }
                bg_state
                    .rollback_new_launch_reservation_if_refused(
                        &registered,
                        identity.created_new_agent,
                        &error,
                    )
                    .await;
                return Err(error);
            }
        };
        if let Some(entry) = process_ledger {
            bg_state
                .set_runtime_process_ledger_best_effort(&bg_session, entry, "acp launch")
                .await;
        }

        if let Some(observation) = observation.as_mut() {
            // Registration already materialized this fresh runtime. Revalidate its exact active
            // binding under presence before accepting native observations or delivering a prompt.
            if let Err(error) = observation.activate(&bg_state, &bg_agent).await {
                if headless_proxy_attached {
                    bg_state
                        .detach_headless_proxy_route(req.kind.as_str(), &bg_session)
                        .await;
                }
                hub_guard.revoke_now().await;
                if req.initial_prompt.is_some() {
                    bg_state
                        .mark_initial_prompt_failed(&registered, &error.message)
                        .await;
                    bg_state.fail_initial_prompt_runtime(&registered).await;
                } else {
                    let _ = bg_agent.detach_session(&bg_session, true).await;
                }
                return Err(error);
            }
        }

        let model_apply_ms = if req.model.is_some() || req.effort.is_some() {
            let model_started = std::time::Instant::now();
            if let Err(error) = bg_state
                .apply_acp_launch_model_and_effort(
                    &bg_session,
                    req.kind.as_str(),
                    req.model.as_deref(),
                    req.effort.as_deref(),
                )
                .await
            {
                if headless_proxy_attached {
                    bg_state
                        .detach_headless_proxy_route(req.kind.as_str(), &bg_session)
                        .await;
                }
                hub_guard.revoke_now().await;
                if req.initial_prompt.is_some() {
                    bg_state
                        .mark_initial_prompt_failed(&registered, &error.message)
                        .await;
                }
                bg_state.fail_initial_prompt_runtime(&registered).await;
                bg_state
                    .purge_failed_fresh_launch_reservation(&registered)
                    .await;
                return Err(error);
            }
            model_started.elapsed().as_millis() as u64
        } else {
            0
        };

        let prompt_handoff_ms = if let Some(prepared) = prepared_initial_prompt {
            let ring_cb: Option<Arc<dyn Fn() + Send + Sync>> = bg_state.loop_wiring.as_ref().map(|w| {
                let w = w.clone();
                let sid = registered.session.clone();
                Arc::new(move || w.ring(&sid)) as Arc<dyn Fn() + Send + Sync>
            });
            let bus_hold = bg_agent.arm_initial_prompt_bus_hold(
                &registered.session,
                bg_state.initial_prompt_bus_hold_timeout(),
                ring_cb,
            );
            // Start the per-agent event loop BEFORE handing over the first prompt so live
            // presence, streaming, and delivery wiring are already active when Turn 1 begins.
            // The bounded RAII `bus_hold` prevents concurrent bus mail from overtaking Turn 1
            // during the brief handover window, and always releases on acceptance, failure,
            // cancellation, or timeout.
            if let Err(error) = bg_state
                .wake_registered_runtime_if_admitted(&registered, admission_fence)
                .await
            {
                hub_guard.revoke_now().await;
                bg_state
                    .mark_initial_prompt_failed(&registered, &error.message)
                    .await;
                bg_state.fail_initial_prompt_runtime(&registered).await;
                bus_hold.release_without_ring();
                return Err(error);
            }
            let prompt_started = std::time::Instant::now();
            if let Err(error) = bg_state
                .deliver_prepared_initial_prompt_for_acceptance(
                    &registered,
                    prepared,
                    &mut admission_fence,
                )
                .await
            {
                hub_guard.revoke_now().await;
                bg_state.fail_initial_prompt_runtime(&registered).await;
                bus_hold.release_without_ring();
                bg_state
                    .rollback_new_launch_reservation_if_refused(
                        &registered,
                        identity.created_new_agent,
                        &error,
                    )
                    .await;
                return Err(error);
            }
            // Turn 1 now holds `active_turns` + `turn_lock`; release the pre-handover hold and
            // wake the EventLoop so any queued bus mail waits behind Turn 1 cleanly.
            bus_hold.release_and_ring();
            prompt_started.elapsed().as_millis() as u64
        } else {
            if let Err(error) = bg_state
                .wake_registered_runtime_if_admitted(&registered, admission_fence)
                .await
            {
                hub_guard.revoke_now().await;
                return Err(error);
            }
            0
        };

        tracing::info!(
            target: nexus_common::STRUCTURED_EVENT_TARGET,
            event = "agent.launch.phases",
            outcome = "ok",
            agent = %launch_label,
            agent_id = %identity.agent_id,
            session_id = %bg_session,
            harness = %req.kind,
            mode = "headless",
            accounts_ms,
            tools_ms,
            plugin_context_ms,
            registration_ms,
            open_session_ms,
            model_apply_ms,
            prompt_handoff_ms,
            total_ms = launch_phase_start.elapsed().as_millis() as u64,
            "headless ACP launch phase timings"
        );

        bg_state.kick_setup_monitor();
        let result = bg_state
            .finish_fresh_launch(&identity.agent_id, bg_session, admission_fence)
            .await;
        if result.is_ok() {
            hub_guard.disarm();
            if let Some(ref mut guard) = launch_cfg_guard {
                guard.commit();
            }
        }
        result.map(HeadlessLaunchFinish::Ready)
        };

        if return_when_starting {
            let bg_launch_gen = pre_spawn_starting_guard.as_ref().map(|g| g.launch_gen);
            if let Some(ref mut guard) = pre_spawn_starting_guard {
                guard.armed = false;
            }
            struct BackgroundLaunchDropGuard {
                state: AppState,
                session: SessionId,
                launch_gen: Option<u64>,
                armed: bool,
            }
            impl Drop for BackgroundLaunchDropGuard {
                fn drop(&mut self) {
                    if self.armed {
                        if let Some(launch_gen) = self.launch_gen {
                            self.state.mark_launch_failed_if_gen(
                                &self.session,
                                launch_gen,
                                "background launch aborted unexpectedly".into(),
                            );
                        } else {
                            self.state.mark_launch_failed(
                                &self.session,
                                "background launch aborted unexpectedly".into(),
                            );
                        }
                    }
                }
            }
            let notify_state = self.clone();
            let notify_session = session.clone();
            tokio::spawn(async move {
                let mut drop_guard = BackgroundLaunchDropGuard {
                    state: notify_state.clone(),
                    session: notify_session.clone(),
                    launch_gen: bg_launch_gen,
                    armed: true,
                };
                match finish_launch.await {
                    Ok(HeadlessLaunchFinish::Ready(_)) => {
                        drop_guard.armed = false;
                        if let Some(launch_gen) = bg_launch_gen {
                            notify_state.mark_launch_ready_if_gen(&notify_session, launch_gen);
                        } else {
                            notify_state.mark_launch_ready(&notify_session);
                        }
                    }
                    Ok(HeadlessLaunchFinish::AwaitingAuthentication(_)) => {
                        drop_guard.armed = false;
                        let msg = "agent requires authentication before accepting prompts".to_string();
                        if let Some(launch_gen) = bg_launch_gen {
                            notify_state.mark_launch_failed_if_gen(&notify_session, launch_gen, msg);
                        } else {
                            notify_state.mark_launch_failed(&notify_session, msg);
                        }
                    }
                    Err(error) => {
                        drop_guard.armed = false;
                        tracing::warn!(
                            target: nexus_common::STRUCTURED_EVENT_TARGET,
                            event = "agent.launch.phases",
                            outcome = "error",
                            session_id = %notify_session,
                            error = %error.message,
                            "background headless ACP launch failed"
                        );
                        if let Some(launch_gen) = bg_launch_gen {
                            notify_state.mark_launch_failed_if_gen(
                                &notify_session,
                                launch_gen,
                                error.message,
                            );
                        } else {
                            notify_state.mark_launch_failed(&notify_session, error.message);
                        }
                    }
                }
            });
            return Ok(SpawnResponse {
                session_id: session,
                agent_id: Some(nexus_contracts::AgentId(bg_agent_id)),
                state: Some("starting".into()),
            });
        }

        match finish_launch.await? {
            HeadlessLaunchFinish::Ready(resp)
            | HeadlessLaunchFinish::AwaitingAuthentication(resp) => Ok(resp),
        }
    }

    /// PTY-native launch: spawn `program` in a daemon-owned PTY via the [`PtySupervisor`],
    /// make the launched session an addressable + wakeable bus member (`register_and_wake`, exactly
    /// as the ACP path), and tail its harness transcript so the conversation streams to the web
    /// console + a `turn_end` rings the bell (lets the drainer push pending mail into the PTY). The
    /// supervisor's [`PtyTransport`] is already the daemon's turn-exec (wired by [`wire_pty`]) and is
    /// bound to this session inside `launch`, so a later `send` to the agent lands in its PTY with no
    /// manual `bind`. Production callers reach this via [`launch_agent`] with `harness_program(kind)`;
    /// tests call it directly with the platform's passive shell for a deterministic, offline
    /// harness stand-in.
    pub async fn launch_agent_with_program(
        &self,
        req: SpawnRequest,
        project: &str,
        program: &str,
        owner: Option<&Caller>,
    ) -> Result<SpawnResponse, nexus_contracts::ContractError> {
        let headed_launch_start = std::time::Instant::now();
        self.plugin_manager
            .ensure_boot_migrations_ready(std::time::Duration::from_secs(30))
            .await?;
        let harness_contract = harness_registry_by_id(&req.kind);
        let requested_native_key = harness_contract
            .requested_native_resume_key(&req.harness_args)
            .map_err(|error| NexusError::Invalid(error.to_string()).to_contract_error())?;
        let nexus_exe = std::env::current_exe()
            .ok()
            .and_then(|p| p.to_str().map(String::from))
            .unwrap_or_else(|| "nexus".to_string());

        let session = crate::daemon::daemon_ipc::live_command::take_reserved_live_spawn_session()
            .unwrap_or_else(nexus_common::new_session_id);
        let client_key = Self::new_client_key();
        let mut resume_identity = None;
        if req.initial_prompt.is_some() && req.resume.is_some() {
            return Err(Self::initial_prompt_not_fresh_error());
        }
        if req.kind.as_str() == "codex" {
            if let Some(thread_id) = req.resume.as_deref() {
                if let Some(identity) = self
                    .resolve_codex_resume_identity(thread_id, &req, project)
                    .await?
                {
                    if let Some(row) = self.codex_resume_session_row(&identity).await? {
                        let mut resume_cfg_guard = self
                            .apply_optional_launch_config_for_row(&row, req.launch_config.as_ref())
                            .await?;
                        let session = self
                            .explicit_resume_codex_appserver_row(row, thread_id)
                            .await?;
                        if let Some(ref mut guard) = resume_cfg_guard {
                            guard.commit();
                        }
                        return Ok(SpawnResponse {
                            session_id: session,
                            agent_id: None,
                            state: None,
                        });
                    }
                    resume_identity = Some(identity.identity);
                } else if let Some(owner) = self
                    .codex_resume_owner(thread_id)
                    .await
                    .map_err(|e| e.to_contract_error())?
                {
                    if !codex_resume_session_owner_matches(&req, project, &owner) {
                        return Err(native_session_taken_error(
                            "codex thread",
                            thread_id,
                            &owner,
                        ));
                    }
                    let mut resume_cfg_guard = self
                        .apply_optional_launch_config_for_row(&owner, req.launch_config.as_ref())
                        .await?;
                    let session = self
                        .explicit_resume_codex_appserver_row(owner, thread_id)
                        .await?;
                    if let Some(ref mut guard) = resume_cfg_guard {
                        guard.commit();
                    }
                    return Ok(SpawnResponse {
                        session_id: session,
                        agent_id: None,
                        state: None,
                    });
                }
            }
        }
        let identity = match resume_identity {
            Some(identity) => identity,
            None => self
                .resolve_launch_identity_for_session(&req, project, &session)
                .await
                .map_err(|e| e.to_contract_error())?,
        };
        let mut headed_plugin_context_ms: u64 = 0;
        let mut launch_cfg_guard = if let Some(cfg) = req.launch_config.as_ref() {
            let cfg_started = std::time::Instant::now();
            let guard = crate::daemon::launch_config::apply_launch_config_before_spawn(
                std::path::Path::new(&self.nexus_home),
                &session,
                &identity.agent_id,
                cfg,
            )
            .await?;
            headed_plugin_context_ms = headed_plugin_context_ms
                .saturating_add(cfg_started.elapsed().as_millis() as u64);
            Some(guard)
        } else {
            None
        };

        let name = identity.name.clone();
        let project = identity.project.clone();
        // Per-harness launch policy (daemon::harness_launch): Claude fresh
        // launches and all new Antigravity bindings (including external
        // `--conversation <id>` imports targeting a user workspace) spawn in a
        // private per-SESSION folder and receive the requested folder via
        // `--add-dir`; Antigravity reuses a requested cwd only when reviving an
        // already-owned daemon session directory. Other harnesses keep the
        // requested cwd / per-agent default.
        let is_resume_launch =
            claude_resume_session_id(&req.harness_args).is_some() || requested_native_key.is_some();
        let enforce_workspace_cwd = self
            .process_identity_policy
            .read()
            .map(|p| p.enforce_workspace_cwd)
            .unwrap_or(false);
        let validated_cwd = if !is_resume_launch {
            match crate::daemon::workspace_cwd::resolve_new_launch_cwd(
                req.cwd.as_deref(),
                std::path::Path::new(&self.nexus_home),
                None,
                &session.0,
                &identity.agent_id,
                req.kind.as_str(),
                "headed",
                enforce_workspace_cwd,
            ) {
                Ok(resolved) => Some(resolved),
                Err(err) if enforce_workspace_cwd => {
                    return Err(err.to_contract_error());
                }
                Err(_) => None,
            }
        } else {
            None
        };
        let effective_requested_cwd = if enforce_workspace_cwd {
            validated_cwd
                .as_ref()
                .and_then(|r| r.workspace_cwd.clone())
                .or_else(|| req.cwd.clone())
        } else {
            req.cwd.clone()
        };
        let launch_spec = harness_launch_spec(
            &req.kind,
            &identity.agent_id,
            &session.0,
            effective_requested_cwd,
            is_resume_launch,
        );
        let cwd = launch_spec.cwd.clone();
        ensure_agent_launch_cwd(&cwd, launch_spec.private_cwd);
        let effective_harness_args: Vec<String> = req
            .harness_args
            .iter()
            .cloned()
            .chain(launch_spec.extra_args.iter().cloned())
            .collect();
        // T-1234: the agent's default approval mode, unless the tail chose one explicitly.
        let mut effective_harness_args = self
            .launch_tail_with_default_mode(
                Some(identity.agent_id.as_str()),
                req.kind.as_str(),
                &effective_harness_args,
            )
            .await;
        let codex_launch_model = if req.kind.as_str() == "codex" {
            req.model.clone()
        } else {
            None
        };
        if req.model.is_some() || req.effort.is_some() {
            match req.kind.as_str() {
                "opencode" => {
                    if let Some(model) = req.model.as_deref() {
                        if !effective_harness_args
                            .iter()
                            .any(|a| a == "--model" || a == "-m")
                        {
                            effective_harness_args.push("--model".into());
                            effective_harness_args.push(model.to_string());
                        }
                    }
                }
                "claude" => {
                    if let Some(model) = req.model.as_deref() {
                        if !effective_harness_args.iter().any(|a| a == "--model") {
                            effective_harness_args.push("--model".into());
                            effective_harness_args.push(model.to_string());
                        }
                    }
                    if let Some(effort) = req.effort.as_deref() {
                        if !effective_harness_args.iter().any(|a| a == "--effort") {
                            effective_harness_args.push("--effort".into());
                            effective_harness_args.push(effort.to_string());
                        }
                    }
                }
                "codex" => {
                    if let Some(effort) = req.effort.as_deref() {
                        effective_harness_args.push("-c".into());
                        effective_harness_args.push(format!(
                            "model_reasoning_effort={}",
                            serde_json::to_string(effort).unwrap_or_else(|_| format!("\"{effort}\""))
                        ));
                    }
                }
                "agy" => {
                    if let Some(model) = req.model.as_deref() {
                        let slug = resolve_agy_launch_model_slug(
                            std::path::Path::new(&self.nexus_home),
                            model,
                            req.effort.as_deref(),
                        )?;
                        if !effective_harness_args.iter().any(|a| a == "--model") {
                            effective_harness_args.push("--model".into());
                            effective_harness_args.push(slug);
                        }
                    }
                }
                _ => {}
            }
        }

        if req.initial_prompt.is_some()
            && (claude_resume_session_id(&req.harness_args).is_some()
                || requested_native_key.is_some()
                || harness_contract.is_resume_or_reuse_tail(&req.harness_args))
        {
            return Err(Self::initial_prompt_not_fresh_error());
        }

        // Claude Code owns its native identity/session namespace. Nexus forwards an explicit
        // `--resume` key as an opaque best-effort hint and never reuses, replaces, or rejects a
        // Nexus runtime based on another row carrying the same Claude value.
        if harness_contract.headed_runtime_kind() == HeadedRuntimeKind::OpenCodePlugin {
            if let Some(native_key) = requested_native_key {
                if let Some(owner) = self
                    .opencode_native_owner(native_key)
                    .await
                    .map_err(|e| e.to_contract_error())?
                {
                    if owner.project != project || req.name.as_deref() != owner.name.as_deref() {
                        return Err(native_session_taken_error(
                            harness_contract.resume_key_description(),
                            native_key,
                            &owner,
                        ));
                    }
                    // Durable ownership survives a stopped process or daemon restart. Reuse
                    // the owner identity only after its actual transport has been restored.
                    let mut resume_cfg_guard = self
                        .apply_optional_launch_config_for_row(&owner, req.launch_config.as_ref())
                        .await?;
                    let session = self.explicit_resume_row(owner, Some(native_key)).await?;
                    if let Some(ref mut guard) = resume_cfg_guard {
                        guard.commit();
                    }
                    return Ok(SpawnResponse {
                        session_id: session,
                        agent_id: None,
                        state: None,
                    });
                }
            }
        }

        let supervisor = self
            .pty
            .as_ref()
            .expect("launch_agent_with_program requires a PtySupervisor");
        let mut admission_fence = self
            .capture_launch_admission_epoch(&identity.agent_id, &session)
            .await;
        let passive_test_program = is_passive_test_program(program);
        let headed_runtime = if passive_test_program {
            HeadedRuntimeKind::Screen
        } else {
            headed_runtime_kind(&req.kind)
        };

        // Headed OpenCode's serve/attach shim carries the captured identity in per-child config.
        // Never write shared project opencode.json; streaming and delivery use the plugin bridge.

        // Hermes headed launch is gateway-native: `PtySupervisor::launch_headed_pty` builds an isolated
        // HERMES_HOME with the Nexus platform plugin and a Unix-socket bridge. Do not touch
        // ~/.hermes and do not configure MCP for headed Hermes; gateway delivery/streaming replaces
        // both terminal typing and the old state.db polling forwarder.

        // (0) Headed codex uses the app-server bridge (structured streaming), NOT PTY scraping.
        // This branch returns early — it never reaches `spawn_pty_reply_reader`.
        if req.kind.as_str() == "codex" {
            let registered = Self::runtime_descriptor(
                &session,
                &identity.agent_id,
                name.as_deref(),
                &project,
                req.kind.clone(),
                req.role.clone(),
                Some(cwd.clone()),
            );
            // A fresh headed native thread is not resumable until its first real user turn.
            // Explicit prompts replace the default, including retaining empty-template errors.
            let initial_prompt = req
                .initial_prompt
                .as_deref()
                .or_else(|| req.resume.is_none().then_some("Connected to Nexus."));
            let prompt_prep_started = std::time::Instant::now();
            let prepared = match initial_prompt {
                Some(template) => self.prepare_initial_prompt(&registered, template).await?,
                None => None,
            };
            let codex_plugin_context_ms = headed_plugin_context_ms
                .saturating_add(prompt_prep_started.elapsed().as_millis() as u64);
            let codex_reg_started = std::time::Instant::now();
            if initial_prompt.is_some() {
                self.register_prepared_initial_prompt_runtime(
                    &registered,
                    &client_key,
                    "codex-appserver",
                    owner,
                )
                .await?;
            } else {
                // The app-server eagerly starts the fresh Codex thread below. Register the durable
                // runtime first so the MCP process spawned by that thread can authenticate on its
                // first attempt instead of permanently caching an unavailable store client.
                self.register_prepared_runtime(&registered, &client_key, "codex-appserver", owner)
                    .await
                    .map_err(|e| e.to_contract_error())?;
            }
            // Create the resurrection capsule before the app-server eagerly creates its thread.
            // Thread discovery updates this row in place; inserting it afterward with a fresh
            // launch's `None` resume key either misses or erases the only native correlation.
            let mut model_observation = self.reserve_native_observation(
                &identity.agent_id,
                &session,
                nexus_harness_codex::app_server::model_reporting::profile(),
            )?;
            model_observation.commit(self).await?;
            self.persist_runtime_resurrection_descriptor(
                &registered,
                "headed",
                "mux",
                req.resume.clone(),
            )
            .await
            .map_err(|e| e.to_contract_error())?;
            let codex_registration_ms = codex_reg_started.elapsed().as_millis() as u64;
            let events = self
                .loop_wiring
                .as_ref()
                .map(|w| w.events())
                .ok_or_else(|| nexus_contracts::ContractError {
                    code: -32004,
                    message: "codex headed launch requires loop wiring (events sink)".into(),
                })?;
            let size = default_unattached_pty_size();
            let state_dir = nexus_common::resolve_nexus_home()
                .to_string_lossy()
                .into_owned();
            let default_codex = nexus_harness_core::native_harness_program(
                "codex",
                nexus_harness_core::NativeProcessPlatform::current(),
            )
            .unwrap_or("codex");
            let codex_tools_started = std::time::Instant::now();
            let mcp_hub = self
                .issue_mcp_hub_launch_config(
                    &identity.agent_id,
                    &session,
                    &nexus_common::new_binding_id(),
                    name.as_deref().unwrap_or(&identity.agent_id),
                    &project,
                    req.role.clone(),
                    req.kind.as_str(),
                    Some(&client_key),
                    Some(std::path::Path::new(&cwd)),
                )
                .await?;
            let codex_tools_ms = codex_tools_started.elapsed().as_millis() as u64;
            let mut hub_guard = self.guard_issued_mcp_hub_token(mcp_hub.as_ref());
            let codex_accounts_started = std::time::Instant::now();
            let mut codex_proxy_attached = false;
            let codex_proxy_enabled = match self
                .resolve_and_validate_agent_proxy_enabled(&identity.agent_id, "codex")
                .await
            {
                Ok(enabled) => enabled,
                Err(error) => {
                    hub_guard.revoke_now().await;
                    if initial_prompt.is_some() {
                        self.mark_initial_prompt_failed(&registered, &error.message)
                            .await;
                    }
                    self.fail_initial_prompt_runtime(&registered).await;
                    return Err(error);
                }
            };
            match crate::daemon::proxy_control::policy::try_prepare_route_for_agent(
                "codex",
                &identity.agent_id,
                &session.0,
                codex_proxy_enabled,
                || {
                    crate::daemon::proxy_control::codex_route::prepare_codex_proxy_route(
                        self,
                        &identity.agent_id,
                        &session.0,
                        &session.0,
                    )
                },
            )
            .await
            {
                Ok(Some(route)) => {
                    supervisor.attach_codex_proxy_route(session.clone(), route);
                    codex_proxy_attached = true;
                }
                Ok(None) => {}
                Err(error) => {
                    hub_guard.revoke_now().await;
                    if initial_prompt.is_some() {
                        self.mark_initial_prompt_failed(&registered, &error.message)
                            .await;
                    }
                    self.fail_initial_prompt_runtime(&registered).await;
                    return Err(error);
                }
            }
            let codex_accounts_ms = codex_accounts_started.elapsed().as_millis() as u64;
            let codex_program_started = std::time::Instant::now();
            let launch_result = supervisor
                .launch_codex_appserver_with_mcp_hub(
                    &session,
                    &identity.agent_id,
                    name.as_deref(),
                    &project,
                    &client_key,
                    &nexus_exe,
                    &cwd,
                    size,
                    events,
                    default_codex,
                    codex_launch_model,
                    &state_dir,
                    req.resume.clone(),
                    Vec::new(),
                    &effective_harness_args,
                    Some(self.codex_thread_persistence_callback()),
                    "mux",
                    Some(model_observation.reporting()),
                    prepared.map(|prepared| {
                        Box::pin(async {
                            self.deliver_prepared_initial_prompt(
                                &registered,
                                prepared,
                                &mut admission_fence,
                            )
                            .await
                            .map_err(|error| error.message)
                        })
                            as std::pin::Pin<
                                Box<dyn std::future::Future<Output = Result<(), String>> + Send>,
                            >
                    }),
                    mcp_hub,
                )
                .await;
            if let Err(failure) = launch_result {
                if codex_proxy_attached {
                    if let Some(route) = supervisor.detach_codex_proxy_route(&session) {
                        let _ = route.retire().await;
                    }
                }
                hub_guard.revoke_now().await;
                let session_cleanup = failure.requires_session_cleanup();
                let error = nexus_contracts::ContractError {
                    code: nexus_contracts::codes::INTERNAL_ERROR,
                    message: format!("codex app-server launch failed: {failure}"),
                };
                if initial_prompt.is_some() {
                    self.mark_initial_prompt_failed(&registered, &error.message)
                        .await;
                }
                // Native-captured failures already retire their exact owner in the supervisor.
                // Never follow bookkeeping awaits with session-wide teardown in that category:
                // a successor may already own the transport, presence and native state rows.
                if session_cleanup {
                    self.fail_initial_prompt_runtime(&registered).await;
                }
                self.rollback_new_launch_reservation_if_refused(
                    &registered,
                    identity.created_new_agent,
                    &error,
                )
                .await;
                return Err(error);
            }
            let codex_program_start_ms = codex_program_started.elapsed().as_millis() as u64;
            tracing::info!(
                target: nexus_common::STRUCTURED_EVENT_TARGET,
                event = "agent.launch.phases",
                outcome = "ok",
                agent = %identity.launch_label(),
                agent_id = %identity.agent_id,
                session_id = %session,
                harness = %req.kind,
                mode = "headed",
                accounts_ms = codex_accounts_ms,
                tools_ms = codex_tools_ms,
                plugin_context_ms = codex_plugin_context_ms,
                registration_ms = codex_registration_ms,
                program_start_ms = codex_program_start_ms,
                total_ms = headed_launch_start.elapsed().as_millis() as u64,
                "headed launch phase timings"
            );
            self.kick_setup_monitor();
            if let Err(error) = self
                .wake_registered_runtime_if_admitted(&registered, admission_fence)
                .await
            {
                hub_guard.revoke_now().await;
                return Err(error);
            }
            if let Err(error) = supervisor
                .stamp_codex_appserver_process_ledger(&session)
                .await
                .map_err(|e| nexus_contracts::ContractError {
                    code: -32004,
                    message: format!("codex process-ledger persistence failed: {e}"),
                })
            {
                hub_guard.revoke_now().await;
                return Err(error);
            }
            self.spawn_raw_stream_writer_for_terminal(&session).await;
            if let Err(error) = model_observation
                .activate_codex(self, &supervisor.codex_transport())
                .await
            {
                hub_guard.revoke_now().await;
                return Err(error);
            }
            let result = self
                .finish_fresh_launch(&identity.agent_id, session, admission_fence)
                .await;
            if result.is_ok() {
                hub_guard.disarm();
                if let Some(ref mut guard) = launch_cfg_guard {
                    guard.commit();
                }
            }
            return result;
        }

        // (0b) Headed OpenCode uses a native plugin loaded inside `opencode serve`, plus a
        // foreground `opencode attach` TUI inside `nexus mux-host`. The transport binding is the
        // plugin bridge, not terminal keystrokes.
        if req.kind.as_str() == "opencode" {
            let registered = Self::runtime_descriptor(
                &session,
                &identity.agent_id,
                name.as_deref(),
                &project,
                req.kind.clone(),
                req.role.clone(),
                Some(cwd.clone()),
            );
            let prepared = match req.initial_prompt.as_deref() {
                Some(template) => self.prepare_initial_prompt(&registered, template).await?,
                None => None,
            };
            if req.initial_prompt.is_some() {
                self.register_prepared_initial_prompt_runtime(
                    &registered,
                    &client_key,
                    "opencode-plugin",
                    owner,
                )
                .await?;
            } else {
                // The captured model claim needs a durable runtime before native setup. Like the
                // app-server path, registration may survive a later failed/canceled launch.
                self.register_prepared_runtime(&registered, &client_key, "opencode-plugin", owner)
                    .await
                    .map_err(|e| e.to_contract_error())?;
            }
            let mut model_observation = self.reserve_native_observation(
                &identity.agent_id,
                &session,
                nexus_agent::adapter::opencode::native::model_profile(),
            )?;
            model_observation.commit(self).await?;
            let events = self
                .loop_wiring
                .as_ref()
                .map(|w| w.events())
                .ok_or_else(|| nexus_contracts::ContractError {
                    code: -32004,
                    message: "opencode headed launch requires loop wiring (events sink)".into(),
                })?;
            let size = default_unattached_pty_size();
            let state_dir = nexus_common::resolve_nexus_home()
                .to_string_lossy()
                .into_owned();
            let viewer_backend = "mux";
            let mcp_hub = self
                .issue_mcp_hub_launch_config(
                    &identity.agent_id,
                    &session,
                    &nexus_common::new_binding_id(),
                    name.as_deref().unwrap_or(&identity.agent_id),
                    &project,
                    req.role.clone(),
                    req.kind.as_str(),
                    Some(&client_key),
                    Some(std::path::Path::new(&cwd)),
                )
                .await?;
            let mut hub_guard = self.guard_issued_mcp_hub_token(mcp_hub.as_ref());
            let mut opencode_proxy_attached = false;
            let opencode_proxy_enabled = match self
                .resolve_and_validate_agent_proxy_enabled(&identity.agent_id, "opencode")
                .await
            {
                Ok(enabled) => enabled,
                Err(error) => {
                    hub_guard.revoke_now().await;
                    if req.initial_prompt.is_some() {
                        self.mark_initial_prompt_failed(&registered, &error.message)
                            .await;
                    }
                    self.fail_initial_prompt_runtime(&registered).await;
                    return Err(error);
                }
            };
            match crate::daemon::proxy_control::policy::try_prepare_route_for_agent(
                "opencode",
                &identity.agent_id,
                &session.0,
                opencode_proxy_enabled,
                || {
                    crate::daemon::proxy_control::opencode_route::prepare_opencode_proxy_route(
                        self,
                        &identity.agent_id,
                        &session.0,
                        &session.0,
                    )
                },
            )
            .await
            {
                Ok(Some(route)) => {
                    supervisor.attach_opencode_proxy_route(session.clone(), route);
                    opencode_proxy_attached = true;
                }
                Ok(None) => {}
                Err(error) => {
                    hub_guard.revoke_now().await;
                    if req.initial_prompt.is_some() {
                        self.mark_initial_prompt_failed(&registered, &error.message)
                            .await;
                    }
                    self.fail_initial_prompt_runtime(&registered).await;
                    return Err(error);
                }
            }
            let launch_result = supervisor
                .launch_opencode_plugin_with_mcp_hub(
                    &session,
                    &identity.agent_id,
                    name.as_deref(),
                    &project,
                    &client_key,
                    &cwd,
                    size,
                    events,
                    &state_dir,
                    &effective_harness_args,
                    requested_native_key,
                    false,
                    viewer_backend,
                    Some(model_observation.reporting()),
                    mcp_hub,
                )
                .await
                .map_err(|e| nexus_contracts::ContractError {
                    code: nexus_contracts::codes::INTERNAL_ERROR,
                    message: format!("opencode native-plugin launch failed: {e}"),
                });
            if let Err(error) = launch_result {
                if opencode_proxy_attached {
                    if let Some(route) = supervisor.detach_opencode_proxy_route(&session) {
                        let _ = route.retire().await;
                    }
                }
                hub_guard.revoke_now().await;
                if req.initial_prompt.is_some() {
                    self.mark_initial_prompt_failed(&registered, &error.message)
                        .await;
                }
                self.fail_initial_prompt_runtime(&registered).await;
                self.rollback_new_launch_reservation_if_refused(
                    &registered,
                    identity.created_new_agent,
                    &error,
                )
                .await;
                return Err(error);
            }
            if let Some(prepared) = prepared {
                if let Err(error) = self
                    .deliver_prepared_initial_prompt(&registered, prepared, &mut admission_fence)
                    .await
                {
                    hub_guard.revoke_now().await;
                    self.fail_initial_prompt_runtime(&registered).await;
                    self.rollback_new_launch_reservation_if_refused(
                        &registered,
                        identity.created_new_agent,
                        &error,
                    )
                    .await;
                    return Err(error);
                }
            }
            if let Err(error) = self
                .wake_registered_runtime_if_admitted(&registered, admission_fence)
                .await
            {
                hub_guard.revoke_now().await;
                return Err(error);
            }
            let descriptor = Self::runtime_descriptor(
                &session,
                &identity.agent_id,
                name.as_deref(),
                &project,
                req.kind.clone(),
                req.role.clone(),
                Some(cwd.clone()),
            );
            // The harness decides which accepted native identity belongs in its capsule.
            let reported_key = OpenCodeRuntimeStateRepo::new(&self.store)
                .find_by_runtime_id(&session)
                .await
                .map_err(|e| e.to_contract_error())?
                .and_then(|state| state.opencode_session_id);
            let native_resume_key = match harness_contract
                .capture_resurrection_key(requested_native_key, reported_key.as_deref())
                .map_err(|error| NexusError::Invalid(error.to_string()).to_contract_error())
            {
                Ok(key) => key,
                Err(error) => {
                    hub_guard.revoke_now().await;
                    return Err(error);
                }
            };
            if let Err(error) = self
                .persist_runtime_resurrection_descriptor(
                    &descriptor,
                    "headed",
                    viewer_backend,
                    native_resume_key,
                )
                .await
                .map_err(|e| e.to_contract_error())
            {
                hub_guard.revoke_now().await;
                return Err(error);
            }
            if let Err(error) = supervisor
                .stamp_bound_process_ledger(&session)
                .await
                .map_err(|e| nexus_contracts::ContractError {
                    code: -32004,
                    message: format!("opencode process-ledger persistence failed: {e}"),
                })
            {
                hub_guard.revoke_now().await;
                return Err(error);
            }
            self.spawn_raw_stream_writer_for_terminal(&session).await;
            if let Err(error) = model_observation.activate_plugin(self, &supervisor).await {
                hub_guard.revoke_now().await;
                return Err(error);
            }
            let result = self
                .finish_fresh_launch(&identity.agent_id, session, admission_fence)
                .await;
            if result.is_ok() {
                hub_guard.disarm();
                if let Some(ref mut guard) = launch_cfg_guard {
                    guard.commit();
                }
            }
            return result;
        }

        // (1) Bind the minted runtime identity to its native `nexus-mux` transport. Every headed
        // launch runs inside a per-agent `nexus mux-host` process (survives daemon restarts with the
        // exact same PID). The passive fixture runs via `supervisor.launch`.
        let descriptor = Self::runtime_descriptor(
            &session,
            &identity.agent_id,
            name.as_deref(),
            &project,
            req.kind.clone(),
            req.role.clone(),
            Some(cwd.clone()),
        );
        let profile = (headed_runtime == HeadedRuntimeKind::HermesGateway)
            .then(nexus_agent::adapter::hermes::native::model_profile);
        let viewer_backend = "mux";
        let persisted_resume_key = claude_resume_session_id(&effective_harness_args)
            .or(requested_native_key)
            .map(str::to_string);
        let headed_reg_started = std::time::Instant::now();
        let (registered, mut gateway_observation) = self
            .prepare_terminal_reporting(
                descriptor.clone(),
                req.initial_prompt.as_deref(),
                &client_key,
                owner,
                profile,
            )
            .await?;
        // Persist the resurrection capsule BEFORE spawning the PTY/bridge or starting any native
        // observer (matching the app-server path above) so early SessionStart hooks update an
        // existing row instead of silently hitting zero rows.
        self.persist_runtime_resurrection_descriptor(
            &descriptor,
            "headed",
            viewer_backend,
            persisted_resume_key.clone(),
        )
        .await
        .map_err(|e| e.to_contract_error())?;
        let headed_registration_ms = headed_reg_started.elapsed().as_millis() as u64;
        let size = default_unattached_pty_size();
        let mut hub_guard = self.guard_issued_mcp_hub_token(None);
        let mut headed_tools_ms: u64 = 0;
        let mut headed_accounts_ms: u64 = 0;
        let mut headed_program_start_ms: u64 = 0;
        let pty_output_result: Result<
            Option<broadcast::Receiver<Vec<u8>>>,
            nexus_contracts::ContractError,
        > = if passive_test_program {
            let pty_started = std::time::Instant::now();
            let launch_result = supervisor
                .launch(
                    &session,
                    program,
                    &identity.agent_id,
                    name.as_deref(),
                    &project,
                    &client_key,
                    &nexus_exe,
                    &cwd,
                    size,
                )
                .await
                .map_err(|e| nexus_contracts::ContractError {
                    code: nexus_contracts::codes::INTERNAL_ERROR,
                    message: format!("pty launch failed: {e}"),
                });
            headed_program_start_ms = pty_started.elapsed().as_millis() as u64;
            launch_result.map(|_| supervisor.pty_output(&session))
        } else {
            let tools_started = std::time::Instant::now();
            let mcp_hub = self
                .issue_mcp_hub_launch_config(
                    &identity.agent_id,
                    &session,
                    &nexus_common::new_binding_id(),
                    name.as_deref().unwrap_or(&identity.agent_id),
                    &project,
                    req.role.clone(),
                    req.kind.as_str(),
                    Some(&client_key),
                    Some(std::path::Path::new(&cwd)),
                )
                .await?;
            headed_tools_ms = tools_started.elapsed().as_millis() as u64;
            hub_guard = self.guard_issued_mcp_hub_token(mcp_hub.as_ref());
            let accounts_started = std::time::Instant::now();
            let mut claude_proxy_attached = false;
            let mut agy_proxy_attached = false;
            let mut codex_proxy_attached = false;
            let mut hermes_proxy_attached = false;
            let mut pi_proxy_attached = false;
            let headed_proxy_enabled = match self
                .resolve_and_validate_agent_proxy_enabled(&identity.agent_id, req.kind.as_str())
                .await
            {
                Ok(enabled) => enabled,
                Err(error) => {
                    hub_guard.revoke_now().await;
                    if let Some((registered, _)) = &registered {
                        self.mark_initial_prompt_failed(registered, &error.message)
                            .await;
                        self.fail_initial_prompt_runtime(registered).await;
                    }
                    return Err(error);
                }
            };
            if req.kind.as_str() == "claude" {
                match crate::daemon::proxy_control::policy::try_prepare_route_for_agent(
                    "claude",
                    &identity.agent_id,
                    &session.0,
                    headed_proxy_enabled,
                    || {
                        crate::daemon::proxy_control::claude_route::prepare_claude_proxy_route(
                            self,
                            &identity.agent_id,
                            &session.0,
                            &session.0,
                        )
                    },
                )
                .await
                {
                    Ok(Some(route)) => {
                        supervisor.attach_claude_proxy_route(session.clone(), route);
                        claude_proxy_attached = true;
                    }
                    Ok(None) => {}
                    Err(error) => {
                        hub_guard.revoke_now().await;
                        if let Some((registered, _)) = &registered {
                            self.mark_initial_prompt_failed(registered, &error.message)
                                .await;
                            self.fail_initial_prompt_runtime(registered).await;
                        }
                        return Err(error);
                    }
                }
            }
            if req.kind.as_str() == "agy" {
                match crate::daemon::proxy_control::policy::try_prepare_route_for_agent(
                    "agy",
                    &identity.agent_id,
                    &session.0,
                    headed_proxy_enabled,
                    || {
                        crate::daemon::proxy_control::agy_route::prepare_agy_proxy_route(
                            self,
                            &identity.agent_id,
                            &session.0,
                            &session.0,
                        )
                    },
                )
                .await
                {
                    Ok(Some(route)) => {
                        supervisor.attach_agy_proxy_route(session.clone(), route);
                        agy_proxy_attached = true;
                    }
                    Ok(None) => {}
                    Err(error) => {
                        hub_guard.revoke_now().await;
                        if let Some((registered, _)) = &registered {
                            self.mark_initial_prompt_failed(registered, &error.message)
                                .await;
                            self.fail_initial_prompt_runtime(registered).await;
                        }
                        return Err(error);
                    }
                }
            }
            if req.kind.as_str() == "codex" {
                match crate::daemon::proxy_control::policy::try_prepare_route_for_agent(
                    "codex",
                    &identity.agent_id,
                    &session.0,
                    headed_proxy_enabled,
                    || {
                        crate::daemon::proxy_control::codex_route::prepare_codex_proxy_route(
                            self,
                            &identity.agent_id,
                            &session.0,
                            &session.0,
                        )
                    },
                )
                .await
                {
                    Ok(Some(route)) => {
                        supervisor.attach_codex_proxy_route(session.clone(), route);
                        codex_proxy_attached = true;
                    }
                    Ok(None) => {}
                    Err(error) => {
                        hub_guard.revoke_now().await;
                        if let Some((registered, _)) = &registered {
                            self.mark_initial_prompt_failed(registered, &error.message)
                                .await;
                            self.fail_initial_prompt_runtime(registered).await;
                        }
                        return Err(error);
                    }
                }
            }
            if req.kind.as_str() == "hermes" {
                match crate::daemon::proxy_control::policy::try_prepare_route_for_agent(
                    "hermes",
                    &identity.agent_id,
                    &session.0,
                    headed_proxy_enabled,
                    || {
                        crate::daemon::proxy_control::hermes_route::prepare_hermes_proxy_route(
                            self,
                            &identity.agent_id,
                            &session.0,
                            &session.0,
                        )
                    },
                )
                .await
                {
                    Ok(Some(route)) => {
                        supervisor.attach_hermes_proxy_route(session.clone(), route);
                        hermes_proxy_attached = true;
                    }
                    Ok(None) => {}
                    Err(error) => {
                        hub_guard.revoke_now().await;
                        if let Some((registered, _)) = &registered {
                            self.mark_initial_prompt_failed(registered, &error.message)
                                .await;
                            self.fail_initial_prompt_runtime(registered).await;
                        }
                        return Err(error);
                    }
                }
            }
            if req.kind.as_str() == "pi" {
                match crate::daemon::proxy_control::policy::try_prepare_route_for_agent(
                    "pi",
                    &identity.agent_id,
                    &session.0,
                    headed_proxy_enabled,
                    || {
                        crate::daemon::proxy_control::pi_route::prepare_pi_proxy_route(
                            self,
                            &identity.agent_id,
                            &session.0,
                            &session.0,
                        )
                    },
                )
                .await
                {
                    Ok(Some(route)) => {
                        supervisor.attach_pi_proxy_route(session.clone(), route);
                        pi_proxy_attached = true;
                    }
                    Ok(None) => {}
                    Err(error) => {
                        hub_guard.revoke_now().await;
                        if let Some((registered, _)) = &registered {
                            self.mark_initial_prompt_failed(registered, &error.message)
                                .await;
                            self.fail_initial_prompt_runtime(registered).await;
                        }
                        return Err(error);
                    }
                }
            }
            headed_accounts_ms = accounts_started.elapsed().as_millis() as u64;
            let pty_started = std::time::Instant::now();
            let launch_result = supervisor
                .launch_headed_pty_observed_with_mcp_hub(
                    &session,
                    &req.kind,
                    &identity.agent_id,
                    name.as_deref(),
                    &project,
                    &client_key,
                    &nexus_exe,
                    &cwd,
                    size,
                    &effective_harness_args,
                    self.loop_wiring.as_ref().map(|w| w.events()),
                    self.loop_wiring.as_ref().map(|w| w.bell()),
                    gateway_observation
                        .as_ref()
                        .map(|observation| observation.reporting()),
                    mcp_hub,
                )
                .await
                .map_err(|e| nexus_contracts::ContractError {
                    code: nexus_contracts::codes::INTERNAL_ERROR,
                    message: format!("headed mux harness launch failed: {e}"),
                });
            headed_program_start_ms = pty_started.elapsed().as_millis() as u64;
            if launch_result.is_err() && claude_proxy_attached {
                if let Some(route) = supervisor.detach_claude_proxy_route(&session) {
                    let _ = route.retire().await;
                }
            }
            if launch_result.is_err() && agy_proxy_attached {
                if let Some(route) = supervisor.detach_agy_proxy_route(&session) {
                    let _ = route.retire().await;
                }
            }
            if launch_result.is_err() && codex_proxy_attached {
                if let Some(route) = supervisor.detach_codex_proxy_route(&session) {
                    let _ = route.retire().await;
                }
            }
            if launch_result.is_err() && hermes_proxy_attached {
                if let Some(route) = supervisor.detach_hermes_proxy_route(&session) {
                    let _ = route.retire().await;
                }
            }
            if launch_result.is_err() && pi_proxy_attached {
                if let Some(route) = supervisor.detach_pi_proxy_route(&session) {
                    let _ = route.retire().await;
                }
            }
            // Structured native harnesses stream from their stores; do not scrape their
            // full-screen TUIs. Generic screen harnesses still use pty_output + ScreenText.
            launch_result.map(|()| {
                if headed_runtime != HeadedRuntimeKind::Screen {
                    None
                } else {
                    supervisor.pty_output(&session).or_else(|| {
                        // Harness tracking lost between launch and here (race is impossible in
                        // practice, but return a dummy closed channel so nothing panics).
                        let (_, rx) = broadcast::channel::<Vec<u8>>(1);
                        Some(rx)
                    })
                }
            })
        };
        let pty_output = match pty_output_result {
            Ok(pty_output) => pty_output,
            Err(error) => {
                hub_guard.revoke_now().await;
                if let Some((registered, _)) = &registered {
                    self.mark_initial_prompt_failed(registered, &error.message)
                        .await;
                    self.fail_initial_prompt_runtime(registered).await;
                }
                return Err(error);
            }
        };

        // Claude's prompt transport settles only after the native hook forwarder observes a later
        // Stop/StopFailure record. Initial-prompt launches deliberately withhold the ordinary bus
        // wake until the boot turn is accepted, so start just this completion observer now—after
        // the PTY and sidecar paths exist, but before prompt_observed waits on its generation.
        let initial_prompt_needs_native_forwarder = registered.is_some()
            && matches!(
                headed_runtime,
                HeadedRuntimeKind::ClaudeNative | HeadedRuntimeKind::AntigravityNative
            );
        if initial_prompt_needs_native_forwarder {
            match headed_runtime {
                HeadedRuntimeKind::ClaudeNative => {
                    self.spawn_claude_native_forwarder_if_needed(&session).await;
                }
                HeadedRuntimeKind::AntigravityNative => {
                    self.spawn_antigravity_native_forwarder_if_needed(&session)
                        .await;
                }
                _ => {}
            }
        }

        // (2) Register the member + stand up its drain loop — addressable + wakeable, exactly as ACP.
        // Persist the resolved cwd so a later revive respawns the harness in the SAME folder.
        if let Some((registered, prepared)) = registered {
            if let Some(prepared) = prepared {
                if let Err(error) = self
                    .deliver_prepared_initial_prompt(&registered, prepared, &mut admission_fence)
                    .await
                {
                    hub_guard.revoke_now().await;
                    self.fail_initial_prompt_runtime(&registered).await;
                    self.rollback_new_launch_reservation_if_refused(
                        &registered,
                        identity.created_new_agent,
                        &error,
                    )
                    .await;
                    return Err(error);
                }
            }
            if let Err(error) = self
                .wake_registered_runtime_if_admitted(&registered, admission_fence)
                .await
            {
                hub_guard.revoke_now().await;
                return Err(error);
            }
        } else if let Err(error) = self
            .register_and_wake(
                &session,
                &identity.agent_id,
                name.as_deref(),
                &project,
                req.kind.clone(),
                req.role.clone(),
                &client_key,
                Some(cwd.clone()),
                "pty",
                owner,
            )
            .await
        {
            // Registration can reject the name before a session row exists. Dispose of
            // this launch by its freshly allocated session id, never by the disputed name.
            hub_guard.revoke_now().await;
            supervisor.kill_and_wait(&session).await;
            let _ = self.mark_session_offline(&session).await;
            return Err(error.to_contract_error());
        }
        let descriptor = Self::runtime_descriptor(
            &session,
            &identity.agent_id,
            name.as_deref(),
            &project,
            req.kind.clone(),
            req.role.clone(),
            Some(cwd.clone()),
        );
        if let Err(error) = self
            .persist_runtime_resurrection_descriptor(
                &descriptor,
                "headed",
                viewer_backend,
                persisted_resume_key,
            )
            .await
            .map_err(|e| e.to_contract_error())
        {
            hub_guard.revoke_now().await;
            return Err(error);
        }
        if let Err(error) = supervisor
            .stamp_bound_process_ledger(&session)
            .await
            .map_err(|e| nexus_contracts::ContractError {
                code: -32004,
                message: format!("pty process-ledger persistence failed: {e}"),
            })
        {
            hub_guard.revoke_now().await;
            return Err(error);
        }

        if let Some(observation) = gateway_observation.as_mut() {
            if let Err(error) = observation.finish_gateway(self, &supervisor).await {
                hub_guard.revoke_now().await;
                return Err(error);
            }
        }

        // (3) Wire the output stream. Headed structured harnesses use native forwarders; remaining
        // PTY harnesses still use the generic screen scraper.
        self.spawn_raw_stream_writer_for_terminal(&session).await;
        if let Some(w) = &self.loop_wiring {
            match headed_runtime {
                HeadedRuntimeKind::ClaudeNative => {
                    self.spawn_claude_native_forwarder_if_needed(&session).await;
                }
                HeadedRuntimeKind::AntigravityNative => {
                    self.spawn_antigravity_native_forwarder_if_needed(&session)
                        .await;
                }
                HeadedRuntimeKind::OpenCodePlugin => {
                    self.spawn_opencode_native_forwarder_if_needed(&session)
                        .await;
                }
                HeadedRuntimeKind::Screen => {
                    if let Some(pty_output) = pty_output {
                        spawn_pty_reply_reader(
                            session.clone(),
                            pty_output,
                            w.events(),
                            w.bell(),
                            1500,
                        );
                    }
                }
                HeadedRuntimeKind::CodexAppServer | HeadedRuntimeKind::HermesGateway => {}
            }
        }

        tracing::info!(
            target: nexus_common::STRUCTURED_EVENT_TARGET,
            event = "agent.launch.phases",
            outcome = "ok",
            agent = %identity.launch_label(),
            agent_id = %identity.agent_id,
            session_id = %session,
            harness = %req.kind,
            mode = "headed",
            accounts_ms = headed_accounts_ms,
            tools_ms = headed_tools_ms,
            plugin_context_ms = headed_plugin_context_ms,
            registration_ms = headed_registration_ms,
            program_start_ms = headed_program_start_ms,
            total_ms = headed_launch_start.elapsed().as_millis() as u64,
            "headed launch phase timings"
        );

        self.kick_setup_monitor();
        let result = self
            .finish_fresh_launch(&identity.agent_id, session, admission_fence)
            .await;
        if result.is_ok() {
            hub_guard.disarm();
            if let Some(ref mut guard) = launch_cfg_guard {
                guard.commit();
            }
        }
        result
    }
}

/// Default PTY dimensions (`120x40`) for unattached headed agent terminals so wrapped composer
/// lines and status bars do not crush small boxes into false unreadability.
fn default_unattached_pty_size() -> portable_pty::PtySize {
    portable_pty::PtySize {
        rows: nexus_pty::DEFAULT_UNATTACHED_PTY_ROWS,
        cols: nexus_pty::DEFAULT_UNATTACHED_PTY_COLS,
        pixel_width: 0,
        pixel_height: 0,
    }
}

/// True when launching on `ProxySlot::Generic` should emit a loud unavailability warning:
/// warns for `On` still unready after the startup wait, `Recovering`/`Degraded`, or `Off`
/// caused by `managed_proxy_unavailable` / `proxy_provision_failed` — never for intentional `Off`.
fn should_warn_generic_unavailable(
    slot: crate::daemon::proxy_control::lifecycle::ProxySlot,
    supervised: bool,
    routing_ready: bool,
    global_enabled: bool,
    last_reason: Option<&str>,
) -> bool {
    if slot != crate::daemon::proxy_control::lifecycle::ProxySlot::Generic
        || !supervised
        || routing_ready
    {
        return false;
    }
    global_enabled
        || last_reason.is_some_and(|r| {
            r.starts_with("managed_proxy_unavailable") || r.starts_with("proxy_provision_failed")
        })
}

#[cfg(test)]
mod generic_warn_tests {
    use super::should_warn_generic_unavailable;
    use crate::daemon::proxy_control::lifecycle::ProxySlot;

    #[test]
    fn warns_on_unready_timeout_and_failure_but_not_intentional_off() {
        // On + unready after timeout (global_enabled = true, routing_ready = false) -> WARN.
        assert!(should_warn_generic_unavailable(
            ProxySlot::Generic,
            true,
            false,
            true,
            None,
        ));
        // Auto-disabled because package is absent or failed provisioning -> WARN.
        assert!(should_warn_generic_unavailable(
            ProxySlot::Generic,
            true,
            false,
            false,
            Some("managed_proxy_unavailable: no native proxy package found"),
        ));
        assert!(should_warn_generic_unavailable(
            ProxySlot::Generic,
            true,
            false,
            false,
            Some("proxy_provision_failed: nesting exceeds limit"),
        ));
        // Intentional operator Off -> quiet.
        assert!(!should_warn_generic_unavailable(
            ProxySlot::Generic,
            true,
            false,
            false,
            Some("operator_disabled"),
        ));
        assert!(!should_warn_generic_unavailable(
            ProxySlot::Generic,
            true,
            false,
            false,
            None,
        ));
        // Ready or Legacy slot -> quiet.
        assert!(!should_warn_generic_unavailable(
            ProxySlot::Generic,
            true,
            true,
            true,
            None,
        ));
        assert!(!should_warn_generic_unavailable(
            ProxySlot::Legacy,
            true,
            false,
            true,
            None,
        ));
    }
}
