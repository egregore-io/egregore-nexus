use super::{BridgeState, HermesGatewayBridge};
use nexus_contracts::headed_models::QueuedModelSwitchParams;
use nexus_contracts::{codes, ContractError};
use serde::Deserialize;
use serde_json::{json, Value};
use std::io::Write;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

const CONFIGURATION_WAIT: Duration = Duration::from_secs(15);

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Model {
    provider: String,
    model: String,
    efforts: Vec<String>,
    #[serde(default)]
    supports_reasoning: Option<bool>,
}

impl Model {
    fn id(&self) -> String {
        format!("{}/{}", self.provider, self.model)
    }

    fn valid(&self) -> bool {
        fn token(s: &str) -> bool {
            !s.is_empty()
                && !s.starts_with('-')
                && s.len() <= 192
                && s.bytes().all(|ch| {
                    ch.is_ascii_alphanumeric()
                        || matches!(ch, b'-' | b'_' | b':' | b'.' | b'/' | b'@')
                })
        }
        token(&self.provider)
            && token(&self.model)
            && self.efforts.len() <= 6
            && self.efforts.iter().all(|effort| {
                matches!(
                    effort.as_str(),
                    "none" | "minimal" | "low" | "medium" | "high" | "xhigh"
                )
            })
    }
}

#[derive(Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum ModelReceipt {
    Configured,
    ModelConfiguredEffortUnconfirmed,
    RejectedBeforeWrite,
    OutcomeUnknown,
}

#[derive(Default)]
pub(super) struct ModelConfiguration {
    catalog: Vec<Model>,
    root: Option<String>,
    revision: u64,
    active: Option<u64>,
    receipt: Option<ModelReceipt>,
    requested: Value,
    confirmed: Value,
    rejected: Value,
}

impl ModelConfiguration {
    pub(super) fn bind_root(&mut self, root: &Value) {
        let Some(root) = root.as_str().filter(|value| {
            !value.is_empty() && value.len() <= 256 && !value.chars().any(char::is_whitespace)
        }) else {
            return;
        };
        if self.root.as_deref() != Some(root) {
            self.root = Some(root.to_owned());
            self.active = None;
            self.receipt = None;
            self.requested = Value::Null;
            self.confirmed = Value::Null;
            self.rejected = Value::Null;
            self.revision += 1;
        }
    }

    pub(super) fn register_catalog(&mut self, value: &Value) {
        let Some(array) = value.as_array().filter(|array| array.len() <= 512) else {
            return;
        };
        let mut ids = std::collections::HashSet::new();
        self.catalog = array
            .iter()
            .filter_map(|entry| serde_json::from_value::<Model>(entry.clone()).ok())
            .filter(|entry| entry.valid() && ids.insert(entry.id()))
            .collect();
        self.revision += 1;
    }

    pub(super) fn accept_receipt(&mut self, value: &Value) {
        if self.active.is_some() && value["requestId"].as_u64() == self.active {
            self.receipt = serde_json::from_value(value["outcome"].clone()).ok();
        }
    }

    fn facts(&self, owner: &str) -> Value {
        json!({"bindingId":owner,"requested":self.requested,"confirmed":self.confirmed,
               "rejected":self.rejected,"reason":self.active.map(|_| "waiting_for_idle")})
    }
}

pub(super) fn model_state_from_guard(state: &BridgeState) -> Value {
    let root = state.model_root();
    let config = &state.config;
    let available = root.is_some() && !config.catalog.is_empty();
    let methods: Vec<_> = available
        .then_some(nexus_contracts::headed_models::QUEUE_MODEL_SWITCH)
        .into_iter()
        .collect();
    let owner = state
        .adapter_owner
        .map(|id| id.to_string())
        .unwrap_or_default();
    let catalog = available.then(|| {
        let options: Vec<_> = config
            .catalog
            .iter()
            .map(|entry| {
                let effort_availability = if !entry.efforts.is_empty() {
                    "available"
                } else if entry.supports_reasoning == Some(false) {
                    "unsupported"
                } else {
                    "unavailable"
                };
                json!({
                    "modelId": entry.id(),
                    "name": entry.model,
                    "efforts": entry.efforts,
                    "effortAvailability": effort_availability,
                })
            })
            .collect();
        json!({
            "source": nexus_harness_hermes::GATEWAY_MODEL_CATALOG_SOURCE,
            "options": options,
            "effortAvailability": "available",
        })
    });
    json!({"backend":"headed","revision":config.revision,"initialize":null,"session":null,
           "methods":methods,"reason":(!available).then_some("native_model_catalog_unavailable"),
           "modelCatalog":catalog,"nativeSessionId":root,"modelSwitch":config.facts(&owner),
           "reportedActive":config.confirmed})
}

impl HermesGatewayBridge {
    pub(crate) fn model_state(&self) -> Value {
        let state = self.state.0.lock().unwrap();
        model_state_from_guard(&state)
    }

    pub(crate) fn model_methods(&self) -> std::collections::BTreeSet<&'static str> {
        [nexus_contracts::headed_models::QUEUE_MODEL_SWITCH]
            .into_iter()
            .collect()
    }

    pub(crate) fn model_call(
        self: &Arc<Self>,
        method: &str,
        params: Value,
    ) -> Result<Value, nexus_contracts::RpcError> {
        if method != nexus_contracts::headed_models::QUEUE_MODEL_SWITCH {
            return Err(ContractError {
                code: codes::METHOD_NOT_FOUND,
                message: "unsupported native configuration method".into(),
            }
            .into());
        }
        let request = serde_json::from_value::<QueuedModelSwitchParams>(params)
            .map_err(|_| refusal("expected a native model selection"))?;
        Ok(self.queue_model(request)?)
    }

    fn queue_model(
        self: &Arc<Self>,
        params: QueuedModelSwitchParams,
    ) -> Result<Value, ContractError> {
        let authorized = super::super::services::acp_session::capture_configure_check()?;
        authorized().map_err(refusal)?;
        let ((binding, root, request_id, request, reply, frame), queued_notify) = {
            let mut state = self.state.0.lock().unwrap();
            if state.config.active.is_some() {
                return Err(refusal("a native model switch is already pending"));
            }
            let binding = state
                .adapter_owner
                .ok_or_else(|| refusal("native adapter unavailable"))?;
            let root = state
                .model_root()
                .ok_or_else(|| refusal("native session unavailable"))?
                .to_owned();
            let selected = state
                .config
                .catalog
                .iter()
                .find(|entry| {
                    entry.id() == params.model_id
                        && params
                            .effort
                            .as_ref()
                            .is_none_or(|effort| entry.efforts.contains(effort))
                })
                .ok_or_else(|| refusal("model or effort is not offered"))?
                .clone();
            let config = &mut state.config;
            config.revision += 1;
            let id = config.revision;
            config.active = Some(id);
            config.receipt = None;
            let request = json!({"bindingId":binding.to_string(),"requestId":id,"modelId":params.model_id,
                "effort":params.effort,"source":"nexus.queue_model_switch","observedAt":nexus_common::now()});
            config.requested = request.clone();
            let frame = json!({"t":"model_config","requestId":id,"sessionId":root,
                               "provider":selected.provider,"model":selected.model,"effort":params.effort});
            let reply = json!({"modelSwitch":config.facts(&binding.to_string())});
            let queued_notify = state
                .model_state_publisher
                .clone()
                .map(|cb| (cb, model_state_from_guard(&state)));
            ((binding, root, id, request, reply, frame), queued_notify)
        };
        if let Some((cb, snapshot)) = queued_notify {
            cb(snapshot);
        }
        let bridge = self.clone();
        tokio::spawn(async move {
            let settled =
                match tokio::time::timeout(Duration::from_secs(120), bridge.turn.lock()).await {
                    Ok(_turn) => {
                        let state = bridge.state.clone();
                        let root = root.clone();
                        tokio::task::spawn_blocking(move || {
                            apply(&state, binding, &root, request_id, frame, &*authorized)
                        })
                        .await
                        .unwrap_or(Err("native_model_outcome_unknown"))
                    }
                    Err(_) => Err("native_turn_still_open"),
                };
            let settled_notify = {
                let mut state = bridge.state.0.lock().unwrap();
                if state.adapter_owner != Some(binding) || state.config.active != Some(request_id) {
                    return;
                }
                state.config.active = None;
                state.config.revision += 1;
                let mut fact = request;
                fact["observedAt"] = json!(nexus_common::now());
                match settled {
                    Ok(receipt) => {
                        if receipt == ModelReceipt::ModelConfiguredEffortUnconfirmed {
                            let mut unconfirmed = fact.clone();
                            unconfirmed["reason"] = json!("native_effort_unconfirmed");
                            state.config.rejected = unconfirmed;
                        }
                        if let Value::Object(fields) = &mut fact {
                            if receipt == ModelReceipt::ModelConfiguredEffortUnconfirmed
                                || fields.get("effort").is_some_and(Value::is_null)
                            {
                                fields.remove("effort");
                            }
                        }
                        fact["source"] = json!(nexus_harness_hermes::GATEWAY_MODEL_CONFIG_SOURCE);
                        fact["kind"] = json!("configured");
                        fact["nativeSessionId"] = json!(root);
                        state.config.confirmed = fact;
                    }
                    Err(reason) => {
                        fact["reason"] = json!(reason);
                        state.config.rejected = fact;
                    }
                }
                state
                    .model_state_publisher
                    .clone()
                    .map(|cb| (cb, model_state_from_guard(&state)))
            };
            if let Some((cb, snapshot)) = settled_notify {
                cb(snapshot);
            }
        });
        Ok(reply)
    }
}

impl BridgeState {
    pub(super) fn model_root(&self) -> Option<&str> {
        self.adapter_owner.and(self.config.root.as_deref())
    }
}

fn refusal(reason: &str) -> ContractError {
    ContractError {
        code: codes::INVALID_PARAMS,
        message: reason.into(),
    }
}

fn apply(
    state: &(Mutex<BridgeState>, Condvar),
    owner: uuid::Uuid,
    root: &str,
    request: u64,
    frame: Value,
    authorized: &(dyn Fn() -> Result<(), &'static str> + Send + Sync),
) -> Result<ModelReceipt, &'static str> {
    let (lock, changed) = state;
    let mut guard = lock.lock().unwrap();
    let current = |state: &BridgeState| {
        state.adapter_owner == Some(owner)
            && state.model_root() == Some(root)
            && state.config.active == Some(request)
    };
    if !current(&guard) {
        return Err("native_binding_changed");
    }
    authorized()?;
    let writer = guard.adapter.as_mut().ok_or("native_adapter_unavailable")?;
    writeln!(writer, "{frame}").map_err(|_| "native_model_outcome_unknown")?;
    writer.flush().map_err(|_| "native_model_outcome_unknown")?;
    let end = Instant::now() + CONFIGURATION_WAIT;
    loop {
        if !current(&guard) {
            return Err("native_binding_changed");
        }
        if let Some(receipt) = guard.config.receipt {
            return match receipt {
                ModelReceipt::Configured | ModelReceipt::ModelConfiguredEffortUnconfirmed => {
                    Ok(receipt)
                }
                ModelReceipt::RejectedBeforeWrite => Err("native_model_rejected"),
                ModelReceipt::OutcomeUnknown => Err("native_model_outcome_unknown"),
            };
        }
        let remaining = end.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err("native_model_outcome_unknown");
        }
        guard = changed.wait_timeout(guard, remaining).unwrap().0;
    }
}
