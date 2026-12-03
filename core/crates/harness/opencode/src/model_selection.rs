use nexus_contracts::headed_models::QueuedModelSwitchParams;
use nexus_contracts::{codes, ContractError};
use serde::Deserialize;
use serde_json::{json, Value};

type ConfigureCheck = std::sync::Arc<dyn Fn() -> Result<(), &'static str> + Send + Sync>;

const MAX_OPTIONS: usize = 512;
const MAX_EFFORTS: usize = 32;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NativeCatalog {
    pub session_id: String,
    pub options: Vec<ModelOption>,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ModelOption {
    provider: String,
    model: String,
    name: String,
    efforts: Vec<String>,
}

fn token(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 512
        && !value.chars().any(|c| c.is_control() || c.is_whitespace())
}

impl ModelOption {
    fn key(&self) -> String {
        format!("{}/{}", self.provider, self.model)
    }

    fn valid(&self) -> bool {
        token(&self.provider)
            && !self.provider.contains('/')
            && token(&self.model)
            && !self.name.trim().is_empty()
            && self.name.len() <= 512
            && !self.name.chars().any(char::is_control)
            && self.efforts.len() <= MAX_EFFORTS
            && self.efforts.iter().all(|effort| token(effort))
    }
}

#[derive(Default)]
pub struct ModelSelection {
    options: Vec<ModelOption>,
    next_id: u64,
    queued: Option<Selection>,
    requested: Option<Value>,
    sent: Option<Value>,
    confirmed: Option<Value>,
    rejected: Option<Value>,
}

pub struct Selection {
    request_id: u64,
    option: ModelOption,
    effort: Option<String>,
    check: ConfigureCheck,
}

impl Selection {
    fn fact(&self, owner: &str, source: &str) -> Value {
        let mut fact = json!({
            "bindingId": owner, "requestId": self.request_id,
            "modelId": self.option.key(), "source": source,
            "observedAt": nexus_common::now()
        });
        if let Some(effort) = &self.effort {
            fact["effort"] = json!(effort);
        }
        fact
    }

    pub fn native_override(&self) -> Value {
        let mut value = json!({"model": {
            "providerID": self.option.provider, "modelID": self.option.model
        }});
        if let Some(effort) = &self.effort {
            value["variant"] = json!(effort);
        }
        value
    }

    pub fn matches(&self, native: &Value, root: &str, parent: &str) -> bool {
        native["role"] == "assistant"
            && native["sessionID"] == root
            && native["parentID"] == parent
            && native["id"].as_str().is_some_and(token)
            && native["providerID"] == self.option.provider
            && native["modelID"] == self.option.model
            && native.get("error").is_none_or(Value::is_null)
            && native["finish"]
                .as_str()
                .is_some_and(|finish| !finish.is_empty())
            && self
                .effort
                .as_ref()
                .is_none_or(|effort| native["variant"] == *effort)
    }
}

impl ModelSelection {
    pub fn set_catalog(&mut self, mut options: Vec<ModelOption>) -> bool {
        if options.len() > MAX_OPTIONS || options.iter().any(|option| !option.valid()) {
            self.options.clear();
            return false;
        }
        options.sort_by_cached_key(ModelOption::key);
        if options.windows(2).any(|w| w[0].key() == w[1].key()) {
            self.options.clear();
            return false;
        }
        self.options = options;
        true
    }

    pub fn available(&self) -> bool {
        !self.options.is_empty()
    }

    pub fn catalog(&self) -> Value {
        let options: Vec<_> = self
            .options
            .iter()
            .map(|option| {
                let effort_availability = if !option.efforts.is_empty() {
                    "available"
                } else {
                    "unsupported"
                };
                json!({
                    "modelId": option.key(),
                    "name": option.name,
                    "efforts": option.efforts,
                    "effortAvailability": effort_availability,
                })
            })
            .collect();
        json!({
            "source": "opencode.provider",
            "options": options,
            "effortAvailability": "available",
            "note": "Applies to the next Nexus prompt."
        })
    }

    fn offered(&self, selection: &Selection) -> bool {
        self.options.iter().any(|option| {
            option.provider == selection.option.provider
                && option.model == selection.option.model
                && selection
                    .effort
                    .as_ref()
                    .is_none_or(|effort| option.efforts.contains(effort))
        })
    }

    pub fn queue(
        &mut self,
        owner: &str,
        params: QueuedModelSwitchParams,
        check: ConfigureCheck,
    ) -> Result<Value, ContractError> {
        check().map_err(|message| ContractError {
            code: codes::UNAUTHORIZED,
            message: message.into(),
        })?;
        let option = self
            .options
            .iter()
            .find(|option| option.key() == params.model_id)
            .filter(|option| {
                params
                    .effort
                    .as_ref()
                    .is_none_or(|effort| option.efforts.contains(effort))
            })
            .cloned()
            .ok_or_else(|| ContractError {
                code: codes::INVALID_PARAMS,
                message: "model or variant is not offered by the native catalog".into(),
            })?;
        self.next_id = self
            .next_id
            .checked_add(1)
            .filter(|id| *id <= 9_007_199_254_740_991)
            .ok_or_else(|| ContractError {
                code: codes::INVALID_PARAMS,
                message: "model request id exhausted".into(),
            })?;
        let selection = Selection {
            request_id: self.next_id,
            option,
            effort: params.effort,
            check,
        };
        self.requested = Some(selection.fact(owner, "nexus.queue_model_switch"));
        self.queued = Some(selection);
        Ok(json!({"modelSwitch": self.facts(owner)}))
    }

    pub fn take(&mut self, owner: &str) -> Option<Selection> {
        let selection = self.queued.take()?;
        if !self.recheck(owner, &selection) {
            return None;
        }
        self.sent = Some(selection.fact(owner, "opencode.turn_override"));
        Some(selection)
    }

    pub fn recheck(&mut self, owner: &str, selection: &Selection) -> bool {
        let checked = (selection.check)().and_then(|()| {
            self.offered(selection)
                .then_some(())
                .ok_or("model_or_variant_no_longer_offered")
        });
        if let Err(reason) = checked {
            self.reject(owner, selection, reason);
        }
        checked.is_ok()
    }

    pub fn confirm(&mut self, owner: &str, selection: &Selection, root: &str) {
        let mut fact = selection.fact(owner, "opencode.native.message");
        fact["requestedModelId"] = fact["modelId"].clone();
        fact["nativeSessionId"] = json!(root);
        self.confirmed = Some(fact);
    }

    pub fn reject(&mut self, owner: &str, selection: &Selection, reason: &str) {
        let mut fact = selection.fact(owner, "opencode.turn_override");
        fact["reason"] = json!(reason);
        self.rejected = Some(fact);
    }

    pub fn facts(&self, owner: &str) -> Value {
        json!({
            "bindingId": owner, "requested": self.requested, "sent": self.sent,
            "confirmed": self.confirmed, "rejected": self.rejected,
            "reason": self.queued.as_ref().map(|_| "waiting_for_next_turn")
        })
    }
}
