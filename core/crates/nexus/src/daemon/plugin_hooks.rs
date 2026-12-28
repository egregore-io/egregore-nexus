//! Tells plugins what has already happened. A listener never delays what it is told about.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use libsql::params;
use nexus_common::NexusError;
use nexus_contracts::{
    AcceptedMessageListeners, GatewayProjectionEffect, GatewayProjectionKind, Kind, Locality,
    Message, Provenance,
};
use nexus_store::repos::{HookNotice, HookNotices};
use nexus_store::Store;
use serde_json::{json, Value};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::cli::plugin_registry::ExtensionPointKind;
use crate::daemon::plugin_manager::{
    listeners_in_registry, PluginsFollower, ResolvedExtensionBinding,
};
use crate::daemon::plugin_runtime::PluginRuntime;
use crate::daemon::saved_data::{self, PluginListener};

/// After a failure a listener is told again a few times. Then it is left alone until there is
/// something new for it, so nobody is asked for ever.
const RETRY_AFTER: [Duration; 6] = [
    Duration::from_secs(1),
    Duration::from_secs(2),
    Duration::from_secs(5),
    Duration::from_secs(10),
    Duration::from_secs(20),
    Duration::from_secs(40),
];

/// How much a listener is told in one call.
const MAX_NOTICES: u32 = 32;
const MAX_NOTICE_BYTES: usize = 256 * 1024;

/// Tells the plugins that are switched on, until it is dropped.
pub struct PluginHooks {
    runtime: Arc<PluginRuntime>,
    store: Arc<Store>,
    messages: Arc<MessageListeners>,
    settled: Arc<MessageListeners>,
    running: tokio::sync::Mutex<Running>,
}

#[derive(Default)]
struct Running {
    data: HashMap<String, PluginListener>,
    messages: HashMap<String, MessageListener>,
    settled: HashMap<String, MessageListener>,
}

impl PluginHooks {
    pub fn start(
        runtime: Arc<PluginRuntime>,
        store: Arc<Store>,
        messages: Arc<MessageListeners>,
        settled: Arc<MessageListeners>,
    ) -> Arc<Self> {
        // From the first message on, also for a plugin that is not running yet.
        for (hook, listeners) in [
            (ExtensionPointKind::MessageAccepted, &messages),
            (ExtensionPointKind::MessageSettled, &settled),
        ] {
            match listeners_in_registry(runtime.manager().nexus_home(), hook.as_str()) {
                Ok(found) => listeners.set(found),
                Err(error) => tracing::warn!(
                    hook = hook.as_str(),
                    error = %error.message,
                    "cannot read who hears hook notices"
                ),
            }
        }
        let hooks = Arc::new(Self {
            runtime,
            store,
            messages,
            settled,
            running: Default::default(),
        });
        let follower: Weak<Self> = Arc::downgrade(&hooks);
        hooks.runtime.manager().set_follower(follower);
        hooks
    }
}

#[async_trait::async_trait]
impl PluginsFollower for PluginHooks {
    async fn plugins_changed(&self) -> Vec<(String, String)> {
        let mut running = self.running.lock().await;
        saved_data::follow_plugins(&self.runtime, &mut running.data);
        let mut deaf = follow_hook_listeners(
            &self.runtime,
            &self.store,
            ExtensionPointKind::MessageAccepted,
            &self.messages,
            &mut running.messages,
        )
        .await;
        deaf.extend(
            follow_hook_listeners(
                &self.runtime,
                &self.store,
                ExtensionPointKind::MessageSettled,
                &self.settled,
                &mut running.settled,
            )
            .await,
        );
        deaf
    }
}

pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// `false` when the listener has failed so often that only something new is worth a call.
pub(crate) async fn wait_after_failure(
    binding: &ResolvedExtensionBinding,
    failures: &mut usize,
) -> bool {
    let wait = RETRY_AFTER.get(*failures);
    *failures = if wait.is_some() { *failures + 1 } else { 0 };
    tracing::warn!(
        target: nexus_common::STRUCTURED_EVENT_TARGET,
        event = "plugin.hook.not_delivered",
        plugin_id = %binding.plugin_id,
        hook = %binding.binding.point.as_str(),
        retry_in_ms = wait.map(|wait| wait.as_millis() as u64),
        "a plugin did not take what its hook told it"
    );
    match wait {
        Some(wait) => {
            tokio::time::sleep(*wait).await;
            true
        }
        None => false,
    }
}

/// The plugins that hear of accepted messages.
pub struct MessageListeners {
    /// `None` as long as it could not be read.
    plugins: Mutex<Option<Vec<String>>>,
    noted: watch::Sender<u64>,
}

impl Default for MessageListeners {
    fn default() -> Self {
        Self {
            plugins: Mutex::default(),
            noted: watch::channel(0).0,
        }
    }
}

impl MessageListeners {
    fn set(&self, plugins: Vec<String>) {
        *lock(&self.plugins) = Some(plugins);
    }
}

impl AcceptedMessageListeners for MessageListeners {
    fn listeners(&self) -> Vec<String> {
        lock(&self.plugins).clone().unwrap_or_default()
    }

    fn noted(&self) {
        self.noted
            .send_modify(|count| *count = count.wrapping_add(1));
    }
}

struct MessageListener {
    binding: ResolvedExtensionBinding,
    task: JoinHandle<()>,
}

impl Drop for MessageListener {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Gives back the plugins that cannot be told of notices for `hook`, and why.
async fn follow_hook_listeners(
    runtime: &Arc<PluginRuntime>,
    store: &Arc<Store>,
    hook: ExtensionPointKind,
    messages: &Arc<MessageListeners>,
    running: &mut HashMap<String, MessageListener>,
) -> Vec<(String, String)> {
    let mut deaf = Vec::new();
    if !store.has_split_authority() {
        return deaf;
    }
    match listeners_in_registry(runtime.manager().nexus_home(), hook.as_str()) {
        Ok(listeners) => {
            // Whatever waits for a plugin that did not listen until now is from before it was
            // switched off, so it goes before the plugin is on the list again.
            let mut stay = listeners.clone();
            if let Some(before) = &*lock(&messages.plugins) {
                stay.retain(|listener| before.contains(listener));
            }
            messages.set(stay.clone());
            let notices = HookNotices::new(store, hook.as_str());
            match notices.keep_only(&stay).await {
                Ok(()) => {
                    // Not while a message is being accepted that has already looked at the list.
                    let _accepting = store.write_lock().lock_owned().await;
                    messages.set(listeners);
                }
                // The old notices would reach a plugin that is switched on now.
                Err(error) => {
                    tracing::warn!(%error, "cannot forget what was kept for plugins switched off");
                    let new = listeners
                        .into_iter()
                        .filter(|plugin| !stay.contains(plugin));
                    let reason = format!("old notices for it cannot be cleared ({error})");
                    deaf.extend(new.map(|plugin| (plugin, reason.clone())));
                }
            }
        }
        Err(error) => tracing::warn!(error = %error.message, "cannot read who hears messages"),
    }
    let mut current = HashMap::new();
    for binding in runtime.manager().bindings_for(hook) {
        let id = binding.plugin_id.clone();
        if deaf.iter().any(|(plugin, _)| *plugin == id) {
            continue;
        }
        let listener = match running.remove(&id) {
            Some(known) if known.binding == binding => known,
            _ => MessageListener {
                binding: binding.clone(),
                task: tokio::spawn(tell_messages(
                    Arc::clone(runtime),
                    Arc::clone(store),
                    binding,
                    messages.noted.subscribe(),
                )),
            },
        };
        current.insert(id, listener);
    }
    *running = current;
    deaf
}

/// Hands over what is noted, oldest first. A notice stays until the listener has answered, so
/// after a stop in between it comes again.
async fn tell_messages(
    runtime: Arc<PluginRuntime>,
    store: Arc<Store>,
    binding: ResolvedExtensionBinding,
    mut noted: watch::Receiver<u64>,
) {
    let notices = HookNotices::new(&store, binding.binding.point.as_str());
    let mut failures = 0;
    loop {
        noted.borrow_and_update();
        let go_on = match tell_next_messages(&runtime, &notices, &binding, failures + 1).await {
            Ok(more) => {
                failures = 0;
                more
            }
            Err(_) => wait_after_failure(&binding, &mut failures).await,
        };
        if !go_on && noted.changed().await.is_err() {
            return;
        }
    }
}

fn cannot_read_notices(error: NexusError) -> String {
    tracing::warn!(%error, "cannot read or note what a plugin is still to be told");
    error.to_string()
}

/// `false` when the listener has everything.
async fn tell_next_messages(
    runtime: &PluginRuntime,
    notices: &HookNotices<'_>,
    binding: &ResolvedExtensionBinding,
    attempt: usize,
) -> Result<bool, String> {
    let listener = &binding.plugin_id;
    let due = notices
        .due(listener, MAX_NOTICES, MAX_NOTICE_BYTES)
        .await
        .map_err(cannot_read_notices)?;
    let Some(last) = due.last().map(|notice| notice.seq) else {
        return Ok(false);
    };
    let messages: Vec<Value> = due
        .into_iter()
        .map(|HookNotice { payload, .. }| payload)
        .collect();
    let about: Vec<&str> = messages
        .iter()
        .filter_map(|message| message["messageId"].as_str())
        .collect();
    let about = about.join(",");
    let payload = match binding.binding.point {
        ExtensionPointKind::MessageSettled => json!({ "settled": messages }),
        _ => json!({ "messages": messages }),
    };
    runtime
        .call_hook(binding, &payload, about, attempt)
        .await?;
    notices
        .has_until(listener, last)
        .await
        .map_err(cannot_read_notices)?;
    Ok(true)
}

fn settled_outcome(state: &str, error_code: Option<&str>) -> Option<&'static str> {
    match state {
        "delivered" | "acked" => Some("delivered"),
        "unknown" => Some("unknown"),
        "error" => match error_code {
            Some(
                nexus_store::repos::inbox::DELIVERY_OUTCOME_UNKNOWN_ERROR_CODE
                | nexus_store::repos::inbox::COMPLETION_TIMEOUT_ERROR_CODE,
            ) => Some("unknown"),
            Some(
                nexus_store::repos::RECIPIENT_PURGED_ERROR_CODE
                | nexus_store::repos::inbox::CONTRACT_ERROR_CODE
                | "policy_denied"
                | "permission_denied"
                | "refused",
            ) => Some("refused"),
            _ => Some("failed"),
        },
        _ => None,
    }
}

fn is_message_visible_to_plugins(provenance: &Provenance, metadata: Option<&Value>) -> bool {
    if provenance.kind == Kind::Notification {
        return false;
    }
    if provenance.locality != Locality::Local {
        return false;
    }
    if matches!(
        provenance.access.as_deref(),
        Some("peer" | "peer:owner" | "device")
    ) {
        return false;
    }
    if !matches!(provenance.node.as_deref(), None | Some("local")) {
        return false;
    }
    if metadata
        .and_then(|meta| meta.get("peer"))
        .is_some_and(|v| !v.is_null())
    {
        return false;
    }
    true
}

fn message_visible_from_obligation_payload(raw: &str) -> bool {
    #[derive(serde::Deserialize)]
    struct Wrapped {
        message: Message,
    }
    let val = serde_json::from_str::<Value>(raw).ok();
    let metadata = val.as_ref().and_then(|v| {
        v.get("metadata")
            .or_else(|| v.get("message").and_then(|m| m.get("metadata")))
    });
    let msg = serde_json::from_str::<Wrapped>(raw)
        .map(|w| w.message)
        .or_else(|_| serde_json::from_str::<Message>(raw));
    let Ok(msg) = msg else {
        return false;
    };
    is_message_visible_to_plugins(&msg.provenance, metadata)
}

async fn message_visible_in_transport(
    store: &Store,
    message_id: &str,
) -> Result<Option<bool>, NexusError> {
    let _guard = store.write_lock().lock_owned().await;
    let mut rows = store
        .conn
        .query(
            "SELECT provenance, metadata_json FROM messages WHERE message_id = ?1 LIMIT 1",
            params![message_id],
        )
        .await
        .map_err(|e| NexusError::Store(e.to_string()))?;
    let Some(row) = rows
        .next()
        .await
        .map_err(|e| NexusError::Store(e.to_string()))?
    else {
        return Ok(None);
    };
    let prov_raw: String = row.get(0).map_err(|e| NexusError::Store(e.to_string()))?;
    let meta_raw: Option<String> = row.get(1).map_err(|e| NexusError::Store(e.to_string()))?;
    let Ok(provenance) = serde_json::from_str::<Provenance>(&prov_raw) else {
        return Ok(Some(false));
    };
    let metadata = meta_raw.and_then(|s| serde_json::from_str::<Value>(&s).ok());
    Ok(Some(is_message_visible_to_plugins(
        &provenance,
        metadata.as_ref(),
    )))
}

async fn message_visible_in_identity(
    store: &Store,
    message_id: &str,
) -> Result<bool, NexusError> {
    let conn = store.identity_conn();
    for (table, col) in [
        ("delivery_obligations", "payload_json"),
        ("bus_dead", "capsule"),
    ] {
        let mut exists = conn
            .query(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1 LIMIT 1",
                params![table],
            )
            .await
            .map_err(|e| NexusError::Store(e.to_string()))?;
        let present = exists
            .next()
            .await
            .map_err(|e| NexusError::Store(e.to_string()))?
            .is_some();
        drop(exists);
        if !present {
            continue;
        }
        let sql = format!("SELECT {col} FROM {table} WHERE message_id = ?1 LIMIT 1");
        let mut payload_rows = conn
            .query(&sql, params![message_id])
            .await
            .map_err(|e| NexusError::Store(e.to_string()))?;
        if let Some(row) = payload_rows
            .next()
            .await
            .map_err(|e| NexusError::Store(e.to_string()))?
        {
            let raw: String = row.get(0).map_err(|e| NexusError::Store(e.to_string()))?;
            return Ok(message_visible_from_obligation_payload(&raw));
        }
    }
    Ok(false)
}

async fn message_visible_for_settled_hook(
    store: &Store,
    message_id: &str,
) -> Result<bool, NexusError> {
    if let Some(visible) = message_visible_in_transport(store, message_id).await? {
        return Ok(visible);
    }
    message_visible_in_identity(store, message_id).await
}

/// Durably notes a settled delivery for plugins subscribed to `message.settled`, provided the
/// underlying message is visible to plugins.
pub(crate) async fn note_settled_delivery(
    store: &Store,
    listeners: &MessageListeners,
    effect: &GatewayProjectionEffect,
) {
    if !store.has_split_authority() || effect.kind != GatewayProjectionKind::DeliverySettled {
        return;
    }
    if listeners.listeners().is_empty() {
        return;
    }
    let Some(message_id) = effect
        .payload
        .get("messageId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    else {
        return;
    };
    let Some(recipient_id) = effect
        .payload
        .get("recipientAgentId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            effect
                .payload
                .get("recipientSessionId")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
        })
    else {
        return;
    };
    let Some(state) = effect.payload.get("state").and_then(Value::as_str) else {
        return;
    };
    let error_code = effect
        .payload
        .get("errorCode")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let Some(outcome) = settled_outcome(state, error_code) else {
        return;
    };
    let error_reason = effect
        .payload
        .get("errorReason")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let settled_at = effect
        .payload
        .get("ackedAt")
        .and_then(Value::as_i64)
        .or_else(|| effect.payload.get("deliveredAt").and_then(Value::as_i64))
        .or_else(|| effect.payload.get("failedAt").and_then(Value::as_i64))
        .unwrap_or(effect.occurred_at);

    let (reason, code) = if outcome == "delivered" {
        (Value::Null, Value::Null)
    } else {
        (
            error_reason
                .map(|s| Value::String(s.to_string()))
                .unwrap_or(Value::Null),
            error_code
                .map(|s| Value::String(s.to_string()))
                .unwrap_or(Value::Null),
        )
    };
    let notice = json!({
        "messageId": message_id,
        "recipient": { "id": recipient_id },
        "outcome": outcome,
        "reason": reason,
        "code": code,
        "settledAt": settled_at,
    });

    match message_visible_for_settled_hook(store, message_id).await {
        Ok(true) => {}
        Ok(false) => return,
        Err(error) => {
            tracing::warn!(%error, message_id, "cannot check visibility for settled hook notice");
            return;
        }
    }

    let txn = match store.begin_write_txn("message_settled_hook").await {
        Ok(txn) => txn,
        Err(error) => {
            tracing::warn!(%error, message_id, "cannot open transaction for settled hook notice");
            return;
        }
    };
    let plugins = listeners.listeners();
    if plugins.is_empty() {
        return;
    }
    if let Err(error) = HookNotices::add(
        &txn,
        nexus_bus::broadcast_messages::MESSAGE_SETTLED_HOOK,
        &notice,
        &plugins,
    )
    .await
    {
        tracing::warn!(%error, message_id, "cannot record settled hook notice");
        return;
    }
    if let Err(error) = txn.commit().await {
        tracing::warn!(%error, message_id, "cannot commit settled hook notice");
        return;
    }
    listeners.noted();
}
