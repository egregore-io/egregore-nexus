//! Connection-fenced native ACP configuration snapshot. No provider discovery or synthesis.
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

pub(super) enum NativeOpenKind {
    New,
    Load(String),
    Resume(String),
}

struct PendingOpen {
    id: Value,
    kind: NativeOpenKind,
}

/// Adapter-owned admission policy, not a claim of real-binary certification.
/// The default preserves existing adapters; an explicitly deferred adapter opts out.
#[derive(Clone, Copy)]
struct NativeConfigurationPolicy {
    model_configuration_verified: bool,
}

impl Default for NativeConfigurationPolicy {
    fn default() -> Self {
        Self {
            model_configuration_verified: true,
        }
    }
}

#[derive(Default)]
pub(super) struct NativeSessionState {
    policy: NativeConfigurationPolicy,
    pub owner: String,
    pub revision: u64,
    pub initialize: Option<Value>,
    initialize_admitted: bool,
    boolean_config: bool,
    pub session: Option<Value>,
    pub pending: Option<(Value, Option<Value>)>,
    pending_open: Option<PendingOpen>,
    /// Successful setter responses update state in receive order, before later notifications.
    /// One entry per reserved native request, never a supplementary admission queue.
    config_requests: HashMap<String, Value>,
    /// This catalog's connection ended; the catalog itself remains until teardown resets it.
    disconnected: bool,
}

impl NativeSessionState {
    pub fn set_model_configuration_verified(&mut self, verified: bool) {
        self.policy.model_configuration_verified = verified;
    }
    pub fn begin(&mut self, owner: &str) {
        *self = Self {
            owner: owner.into(),
            revision: self.revision + 1,
            policy: self.policy,
            ..Self::default()
        };
    }
    pub fn close(&mut self, owner: &str) {
        if self.owner == owner {
            self.begin("");
        }
    }
    pub fn disconnect(&mut self, owner: &str) {
        if self.owner == owner {
            self.disconnected = true;
        }
    }
    /// The connection incarnation owning this catalog while that connection is live.
    pub fn live_connection(&self) -> Option<&str> {
        (!self.owner.is_empty() && !self.disconnected).then_some(self.owner.as_str())
    }
    /// Captured once from this connection's admitted native bootstrap, never from
    /// a public initialize/read or a later catalog. A successful v1 reply is also
    /// required at mutation admission; pending/failed initialization grants nothing.
    pub fn admit_initialize(&mut self, owner: &str, boolean_config: bool) {
        if self.owner == owner && !self.initialize_admitted && self.initialize.is_none() {
            self.initialize_admitted = true;
            self.boolean_config = boolean_config;
        }
    }
    pub fn boolean_config_negotiated(&self) -> bool {
        self.boolean_config
            && self
                .initialize
                .as_ref()
                .is_some_and(|init| init["protocolVersion"].as_u64() == Some(1))
    }
    pub fn has_boolean_options(&self) -> bool {
        self.session
            .as_ref()
            .and_then(|session| session["configOptions"].as_array())
            .is_some_and(|options| options.iter().any(|option| option["type"] == "boolean"))
    }
    /// Whether this connection's captured `initialize` response advertises
    /// `agentCapabilities.sessionCapabilities.resume` as a JSON object (ACP v1
    /// `SessionResumeCapabilities`). Absent, `null`, or non-object values return `false`.
    pub fn supports_session_resume(&self, owner: &str) -> bool {
        self.owner == owner
            && self
                .initialize
                .as_ref()
                .and_then(|init| init.pointer("/agentCapabilities/sessionCapabilities/resume"))
                .is_some_and(Value::is_object)
    }
    /// Whether this connection currently holds a certified native session matching `expected`
    /// with no in-flight open request.
    pub fn has_certified_session(&self, owner: &str, expected: &str) -> bool {
        !expected.trim().is_empty()
            && self.owner == owner
            && self.pending_open.is_none()
            && self
                .session
                .as_ref()
                .and_then(|session| session["sessionId"].as_str())
                == Some(expected)
    }
    pub fn register_open(&mut self, owner: &str, id: Value, kind: NativeOpenKind) {
        if self.owner == owner {
            self.pending = Some((id.clone(), None));
            self.pending_open = Some(PendingOpen { id, kind });
        }
    }
    fn forget_open(&mut self, owner: &str, id: &Value) {
        if self.owner != owner {
            return;
        }
        if self
            .pending
            .as_ref()
            .is_some_and(|(pending, _)| pending == id)
        {
            self.pending = None;
        }
        if self
            .pending_open
            .as_ref()
            .is_some_and(|pending| &pending.id == id)
        {
            self.pending_open = None;
        }
    }
    pub fn response(&mut self, owner: &str, id: &Value, response: &Value) {
        if self.owner == owner {
            if self
                .pending_open
                .as_ref()
                .is_some_and(|pending| &pending.id == id)
            {
                let pending = self.pending_open.take().unwrap();
                use agent_client_protocol::schema::v1::{
                    LoadSessionResponse, NewSessionResponse, ResumeSessionResponse,
                };
                let session = match pending.kind {
                    NativeOpenKind::New => {
                        serde_json::from_value::<NewSessionResponse>(response.clone())
                            .ok()
                            .map(|_| response.clone())
                    }
                    NativeOpenKind::Load(root) => {
                        if serde_json::from_value::<LoadSessionResponse>(response.clone()).is_err()
                        {
                            None
                        } else if response.get("sessionId").is_some_and(|id| id != &root) {
                            None
                        } else {
                            let mut session = response.clone();
                            session["sessionId"] = json!(root);
                            Some(session)
                        }
                    }
                    NativeOpenKind::Resume(root) => {
                        if root.trim().is_empty()
                            || serde_json::from_value::<ResumeSessionResponse>(response.clone())
                                .is_err()
                        {
                            None
                        } else if response.get("sessionId").is_some_and(|id| id != &root) {
                            None
                        } else {
                            let mut session = response.clone();
                            session["sessionId"] = json!(root);
                            Some(session)
                        }
                    }
                };
                // Install before routing this response to its waiting caller. The receive loop
                // may process the next notification while that caller is still suspended.
                self.session = session;
                self.revision += 1;
            }
            let _ = self.config_response(owner, id, Some(response));
            if let Some((pending, value)) = &mut self.pending {
                if pending == id {
                    *value = Some(response.clone());
                }
            }
        }
    }
    pub fn register_config(&mut self, owner: &str, id: &Value, session: &Value) {
        if self.owner == owner {
            self.config_requests.insert(id.to_string(), session.clone());
        }
    }
    pub fn retire_configs(&mut self, owner: &str) {
        if self.owner == owner {
            self.config_requests.clear();
        }
    }
    /// Apply only correlated native facts, before forwarding the response or later updates.
    /// A successful mode setter is not evidence of its requested currentModeId.
    pub fn config_response(
        &mut self,
        owner: &str,
        id: &Value,
        response: Option<&Value>,
    ) -> Option<(String, Value)> {
        self.checked_config_response(owner, id, response)
            .ok()
            .flatten()
    }
    /// Reject contradictory explicit native identity before installing a snapshot. The
    /// transport must also reject that native response, before tolerant SDK decoding.
    pub fn checked_config_response(
        &mut self,
        owner: &str,
        id: &Value,
        response: Option<&Value>,
    ) -> Result<Option<(String, Value)>, ()> {
        if self.owner != owner {
            return Ok(None);
        }
        let Some(root) = self.config_requests.remove(&id.to_string()) else {
            return Ok(None);
        };
        if let Some(session) = self.session.as_mut().filter(|s| s["sessionId"] == root) {
            if response
                .and_then(|value| value.get("sessionId"))
                .is_some_and(|claimed| claimed != &root)
            {
                return Err(());
            }
            if let Some(options) = response
                .and_then(|response| response.get("configOptions"))
                .filter(|options| options.is_array())
            {
                session["configOptions"] = options.clone();
                self.revision += 1;
                // Forward the actual accepted native fact, never the requested value.
                // The reader publishes before exposing this response or reading another frame.
                return Ok(root
                    .as_str()
                    .zip(response)
                    .map(|(root, response)| (root.into(), response.clone())));
            }
        }
        Ok(None)
    }
    pub fn take_response(&mut self, fallback: Value) -> Value {
        self.pending
            .take()
            .and_then(|(_, value)| value)
            .unwrap_or(fallback)
    }
    pub fn update(&mut self, owner: &str, notification: &Value) {
        if self.owner != owner {
            return;
        }
        let Some(session) = &mut self.session else {
            return;
        };
        if notification["sessionId"] != session["sessionId"] {
            return;
        }
        let update = &notification["update"];
        match update["sessionUpdate"].as_str() {
            Some("config_option_update") if update["configOptions"].is_array() => {
                session["configOptions"] = update["configOptions"].clone();
                self.revision += 1;
            }
            Some("current_mode_update") if update["currentModeId"].is_string() => {
                if let Some(modes) = session.get_mut("modes") {
                    modes["currentModeId"] = update["currentModeId"].clone();
                    self.revision += 1;
                }
            }
            _ => {}
        }
    }
    pub fn methods(&self) -> Vec<&'static str> {
        let Some(session) = &self.session else {
            return vec![];
        };
        let mut methods = vec!["session/cancel"];
        if session.get("configOptions").is_some_and(Value::is_array) {
            methods.push("session/set_config_option");
        }
        if session.get("modes").is_some_and(Value::is_object) {
            methods.push("session/set_mode");
        }
        methods
    }
    pub fn snapshot(&self) -> Value {
        let mut snapshot = json!({"backend":"acp","revision":self.revision,"initialize":self.initialize,"session":self.session,"methods":self.methods()});
        if !self.policy.model_configuration_verified {
            snapshot["reason"] = json!("native_model_configuration_unverified");
        }
        snapshot
    }
    pub fn validate(
        &self,
        method: &str,
        params: &Value,
    ) -> Result<(), nexus_contracts::ContractError> {
        use nexus_contracts::{codes, ContractError};
        let invalid = |message: &str| ContractError {
            code: codes::INVALID_PARAMS,
            message: message.into(),
        };
        if !self.methods().contains(&method) {
            return Err(ContractError {
                code: codes::METHOD_NOT_FOUND,
                message: format!("native ACP method is not offered: {method}"),
            });
        }
        let session = self
            .session
            .as_ref()
            .ok_or_else(|| invalid("no native session"))?;
        if params["sessionId"] != session["sessionId"] {
            return Err(invalid("native ACP session binding changed"));
        }
        match method {
            "session/set_config_option" => {
                let id = params["configId"]
                    .as_str()
                    .ok_or_else(|| invalid("configId must be a string"))?;
                let option = session["configOptions"]
                    .as_array()
                    .and_then(|options| options.iter().find(|option| option["id"] == id))
                    .ok_or_else(|| invalid("unknown native configId"))?;
                if option["category"] == "model" && !self.policy.model_configuration_verified {
                    return Err(invalid("native_model_configuration_unverified"));
                }
                if option["type"] == "boolean" {
                    if !self.boolean_config_negotiated()
                        || !option["currentValue"].is_boolean()
                        || params["type"] != "boolean"
                        || !params["value"].is_boolean()
                    {
                        return Err(invalid(
                            "boolean config requires native v1 opt-in and a boolean value",
                        ));
                    }
                    return Ok(());
                }
                let value = params["value"]
                    .as_str()
                    .ok_or_else(|| invalid("value must be a select value ID"))?;
                if params
                    .get("type")
                    .is_some_and(|kind| kind != "select" && kind != "value_id")
                {
                    return Err(invalid("unsupported config value type"));
                }
                if option["type"] != "select"
                    || !option["options"].as_array().is_some_and(|options| {
                        options.iter().any(|candidate| {
                            candidate["value"] == value
                                || candidate["options"].as_array().is_some_and(|group| {
                                    group.iter().any(|candidate| candidate["value"] == value)
                                })
                        })
                    })
                {
                    return Err(invalid("value is not offered by native config option"));
                }
            }
            "session/set_mode" => {
                let id = params["modeId"]
                    .as_str()
                    .ok_or_else(|| invalid("modeId must be a string"))?;
                if !session["modes"]["availableModes"]
                    .as_array()
                    .is_some_and(|modes| modes.iter().any(|mode| mode["id"] == id))
                {
                    return Err(invalid("unknown native modeId"));
                }
            }
            "session/cancel" => {}
            _ => unreachable!(),
        }
        Ok(())
    }
}

/// Abandoned open requests cannot install a late catalog or borrow a later request's root.
pub(super) struct PendingNativeOpen {
    state: Arc<Mutex<NativeSessionState>>,
    owner: String,
    id: Value,
}

impl PendingNativeOpen {
    pub fn new(
        state: Arc<Mutex<NativeSessionState>>,
        owner: String,
        id: Value,
        kind: NativeOpenKind,
    ) -> Self {
        state
            .lock()
            .unwrap()
            .register_open(&owner, id.clone(), kind);
        Self { state, owner, id }
    }
}

impl Drop for PendingNativeOpen {
    fn drop(&mut self) {
        self.state
            .lock()
            .unwrap()
            .forget_open(&self.owner, &self.id);
    }
}
