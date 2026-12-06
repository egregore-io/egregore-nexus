//! Binding-local switch requests and independently observed native facts.
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use nexus_contracts::ModelObservation;
use serde_json::{json, Value};

use super::{model_catalog::ModelOption, CodexRpcError, Notification};

pub(super) use nexus_contracts::headed_models::QUEUE_MODEL_SWITCH as METHOD;
const MAX_DENIED_MODELS: usize = 1024;
const MAX_REFUSAL_TURNS: usize = 64;
const MAX_LOST_REFUSAL_TURNS: usize = 1024;
const MAX_TURN_OWNERS: usize = 1024;
const MAX_TURN_REFUSAL_MODELS: usize = 64;
const MAX_REFUSAL_ID_BYTES: usize = 1024;

fn bounded_refusal_id(value: &str) -> bool {
    !value.is_empty() && value.len() <= MAX_REFUSAL_ID_BYTES
}
pub(super) const READBACK_SOURCE: &str = "codex.appserver.thread/read";
const SETTINGS_SOURCE: &str = "codex.appserver.thread/settings/updated";
pub(super) const SETTINGS_UPDATE: &str = "thread/settings/update";
const SETTINGS_UPDATE_SOURCE: &str = "codex.appserver.thread/settings/update";

#[derive(Clone)]
pub(super) struct Selection {
    pub model_id: String,
    pub effort: Option<String>,
}

impl Selection {
    pub(super) fn validate(&self, options: &[ModelOption]) -> Result<(), &'static str> {
        let model = options
            .iter()
            .find(|m| m.model_id == self.model_id)
            .ok_or("model_not_offered")?;
        if self
            .effort
            .as_ref()
            .is_some_and(|effort| !model.efforts.contains(effort))
        {
            return Err("effort_not_offered");
        }
        Ok(())
    }

    fn fact(&self, source: &str) -> Value {
        let mut fact =
            json!({"modelId":self.model_id,"source":source,"observedAt":nexus_common::now()});
        if let Some(effort) = &self.effort {
            fact["effort"] = effort.clone().into();
        }
        fact
    }
}

pub(super) type ConfigureCheck = std::sync::Arc<dyn Fn() -> Result<(), &'static str> + Send + Sync>;

#[derive(Clone)]
pub(super) struct Request {
    id: u64,
    binding_id: String,
    account_generation: u64,
    after_event: u64,
    choice: Selection,
    check: ConfigureCheck,
    refusal_summary: Arc<TurnRequest>,
}
impl Request {
    fn fact(&self, source: &str) -> Value {
        let mut fact = self.choice.fact(source);
        fact["requestId"] = self.id.into();
        fact["bindingId"] = self.binding_id.clone().into();
        fact
    }
}

// A short-lived native readback fence, never retained in refusal history.
pub(super) struct ConfiguredReadback {
    request: Request,
    native_turn: String,
    observation_revision: u64,
    read_sequence: u64,
}

// Historical refusal context contains no authorization callback or live owner handle.
#[derive(Clone)]
struct TurnRequest {
    id: u64,
    account_generation: u64,
    after_event: u64,
    choice: Selection,
}

struct DirectSettings {
    request: Request,
    admitted: bool,
}
impl From<&Request> for TurnRequest {
    fn from(request: &Request) -> Self {
        Self {
            id: request.id,
            account_generation: request.account_generation,
            after_event: request.after_event,
            choice: request.choice.clone(),
        }
    }
}

// Ownership outlives refusal evidence: a turn that never refused still belongs
// to its native request. No model IDs, callbacks, or refusal facts live here.
#[derive(Clone, Copy, PartialEq, Eq)]
struct TurnOwner {
    request_id: u64,
    account_generation: u64,
}
impl From<&Request> for TurnOwner {
    fn from(request: &Request) -> Self {
        Self {
            request_id: request.id,
            account_generation: request.account_generation,
        }
    }
}
impl From<&TurnRequest> for TurnOwner {
    fn from(request: &TurnRequest) -> Self {
        Self {
            request_id: request.id,
            account_generation: request.account_generation,
        }
    }
}

struct RefusalProof {
    at: i64,
    explicit: bool,
}

/// Compact evidence relative to ONE already-known requested model. No raw native
/// error or foreign model identifiers are retained in the secondary pool.
#[derive(Default)]
struct RefusalFacts {
    explicit_requested: Option<(u64, i64)>,
    other_model_after: Option<u64>,
    unlabelled: Option<(u64, i64)>,
    rerouted_after: Option<u64>,
    uncertain_after: Option<u64>,
}
impl RefusalFacts {
    fn classify(&self, request: &TurnRequest) -> Option<RefusalProof> {
        if let Some((sequence, at)) = self.explicit_requested {
            if sequence > request.after_event {
                return Some(RefusalProof { at, explicit: true });
            }
        }
        if [
            self.other_model_after,
            self.rerouted_after,
            self.uncertain_after,
        ]
        .into_iter()
        .flatten()
        .any(|sequence| sequence > request.after_event)
        {
            return None;
        }
        self.unlabelled
            .filter(|(sequence, _)| *sequence > request.after_event)
            .map(|(_, at)| RefusalProof {
                at,
                explicit: false,
            })
    }
    fn latest_event(&self) -> u64 {
        [
            self.explicit_requested.map(|(sequence, _)| sequence),
            self.other_model_after,
            self.unlabelled.map(|(sequence, _)| sequence),
            self.rerouted_after,
            self.uncertain_after,
        ]
        .into_iter()
        .flatten()
        .max()
        .unwrap_or(0)
    }
}

#[derive(Default)]
struct TurnRefusals {
    account_generation: u64,
    lost_events_through: u64,
    request: Option<Arc<TurnRequest>>,
    rerouted_after: Option<u64>,
    unlabelled: Option<(u64, i64)>,
    models: HashMap<String, (u64, i64)>,
    summarized_other_after: Option<u64>,
    overflow_after: Option<u64>,
}
impl TurnRefusals {
    fn facts_for(&self, request: &TurnRequest) -> RefusalFacts {
        RefusalFacts {
            explicit_requested: self.models.get(&request.choice.model_id).copied(),
            other_model_after: self
                .models
                .iter()
                .filter(|(model, _)| **model != request.choice.model_id)
                .map(|(_, (sequence, _))| *sequence)
                .chain(self.summarized_other_after)
                .max(),
            unlabelled: self.unlabelled,
            rerouted_after: self.rerouted_after,
            uncertain_after: self
                .overflow_after
                .into_iter()
                .chain((self.lost_events_through > 0).then_some(self.lost_events_through))
                .max(),
        }
    }
    fn classify(&self, generation: u64) -> Option<RefusalProof> {
        let request = self.request.as_ref()?;
        if self.account_generation != generation || request.account_generation != generation {
            return None;
        }
        self.facts_for(request).classify(request)
    }
}

struct ArchivedRefusals {
    request: Arc<TurnRequest>,
    confirmed: bool,
    facts: RefusalFacts,
}
impl ArchivedRefusals {
    fn classify(&self, generation: u64) -> Option<RefusalProof> {
        (self.confirmed && self.request.account_generation == generation)
            .then(|| self.facts.classify(&self.request))
            .flatten()
    }
    fn restore(self) -> TurnRefusals {
        let mut models = HashMap::new();
        if let Some(proof) = self.facts.explicit_requested {
            models.insert(self.request.choice.model_id.clone(), proof);
        }
        TurnRefusals {
            account_generation: self.request.account_generation,
            lost_events_through: self.facts.uncertain_after.unwrap_or(0),
            request: self.confirmed.then_some(self.request),
            rerouted_after: self.facts.rerouted_after,
            unlabelled: self.facts.unlabelled,
            models,
            summarized_other_after: self.facts.other_model_after,
            overflow_after: None,
        }
    }
}

pub(super) struct State {
    binding_id: String,
    sequence: u64,
    account_generation: u64,
    event_sequence: u64,
    configured_observation_revision: u64,
    readback_sequence: u64,
    active_readback: Option<u64>,
    turn_owners: HashMap<String, TurnOwner>,
    turn_owner_order: VecDeque<String>,
    turn_owner_history_lost: bool,
    lost_refusal_turns: HashMap<String, ArchivedRefusals>,
    lost_refusal_order: VecDeque<String>,
    forgotten_refusal_loss_through: u64,
    refusal_turns: HashMap<String, TurnRefusals>,
    refusal_order: VecDeque<String>,
    pending: Option<Request>,
    in_flight: Option<Request>,
    accepted: Option<Request>,
    settings: Option<DirectSettings>,
    pub(super) settings_unsupported: bool,
    settings_not_sent: Value,
    settings_unconfirmed: Value,
    denied_models: HashSet<String>,
    denied_overflow: bool,
    /// Provider from this owner's exact setup reply. Settings updates may omit it.
    pub model_provider: Option<String>,
    pub reported_active: Value,
    requested: Value,
    sent: Value,
    confirmed: Value,
    rejected: Value,
    rerouted: Value,
}

impl Default for State {
    fn default() -> Self {
        Self {
            binding_id: nexus_common::new_binding_id(),
            sequence: 0,
            account_generation: 0,
            event_sequence: 0,
            configured_observation_revision: 0,
            readback_sequence: 0,
            active_readback: None,
            turn_owners: HashMap::new(),
            turn_owner_order: VecDeque::new(),
            turn_owner_history_lost: false,
            lost_refusal_turns: HashMap::new(),
            lost_refusal_order: VecDeque::new(),
            forgotten_refusal_loss_through: 0,
            refusal_turns: HashMap::new(),
            refusal_order: VecDeque::new(),
            pending: None,
            in_flight: None,
            accepted: None,
            settings: None,
            settings_unsupported: false,
            settings_not_sent: Value::Null,
            settings_unconfirmed: Value::Null,
            denied_models: HashSet::new(),
            denied_overflow: false,
            model_provider: None,
            reported_active: Value::Null,
            requested: Value::Null,
            sent: Value::Null,
            confirmed: Value::Null,
            rejected: Value::Null,
            rerouted: Value::Null,
        }
    }
}

impl State {
    // Native listings may include models refused by this account. Keep negative
    // evidence only on this captured connection; never guess from display text.
    pub(super) fn model_denied(&self, model: &str) -> bool {
        self.denied_overflow
            || self.denied_models.contains(model)
            || self.lost_refusal_turns.values().any(|turn| {
                turn.request.choice.model_id == model
                    && turn.classify(self.account_generation).is_some()
            })
            || self.refusal_turns.values().any(|turn| {
                turn.request
                    .as_ref()
                    .is_some_and(|request| request.choice.model_id == model)
                    && turn.classify(self.account_generation).is_some()
            })
    }

    pub(super) fn retain_usable(&self, options: &mut Vec<ModelOption>) {
        options.retain(|option| !self.model_denied(&option.model_id));
    }

    pub(super) fn account_updated(&mut self) {
        // Entitlements reset, but native turn IDs retain their binding-local
        // owners across an account change. Keep this positive correlation.
        self.account_generation = self.account_generation.wrapping_add(1);
        self.denied_models.clear();
        self.denied_overflow = false;
        self.refusal_turns.clear();
        self.refusal_order.clear();
        self.lost_refusal_turns.clear();
        self.lost_refusal_order.clear();
        self.forgotten_refusal_loss_through = 0;
    }

    fn deny_model(&mut self, model: &str) {
        if self.denied_models.len() < MAX_DENIED_MODELS || self.denied_models.contains(model) {
            self.denied_models.insert(model.to_owned());
        } else {
            // Do not silently forget known refusals if an adversarial connection
            // produces more distinct models than the bounded native catalog.
            self.denied_overflow = true;
        }
    }

    pub(super) fn facts(&self) -> Value {
        let mut facts = json!({"bindingId":self.binding_id,"requested":self.requested,"sent":self.sent,"confirmed":self.confirmed,
            "rejected":self.rejected,"rerouted":self.rerouted});
        if let Some(settings) = &self.settings {
            if !settings.admitted {
                // This is a durable internal wait, not a failed request and
                // not a claim that a native turn is currently open.
                facts["reason"] = "waiting_for_native_proof".into();
            }
        }
        if !self.settings_not_sent.is_null() {
            facts["notSent"] = self.settings_not_sent.clone();
        }
        if !self.settings_unconfirmed.is_null() {
            facts["unconfirmed"] = self.settings_unconfirmed.clone();
        }
        facts
    }

    fn new_request(&mut self, choice: Selection, check: ConfigureCheck) -> Request {
        self.sequence += 1;
        let refusal_summary = Arc::new(TurnRequest {
            id: self.sequence,
            account_generation: self.account_generation,
            after_event: self.event_sequence,
            choice: choice.clone(),
        });
        Request {
            id: self.sequence,
            binding_id: self.binding_id.clone(),
            account_generation: self.account_generation,
            after_event: self.event_sequence,
            choice,
            check,
            refusal_summary,
        }
    }

    pub(super) fn queue(&mut self, choice: Selection, check: ConfigureCheck) -> Value {
        let request = self.new_request(choice, check);
        self.requested = request.fact("nexus.queue_model_switch");
        self.pending = Some(request);
        json!({"modelSwitch":self.facts()})
    }

    pub(super) fn queue_settings(
        &mut self,
        choice: Selection,
        check: ConfigureCheck,
    ) -> Result<(u64, Value), &'static str> {
        if self.settings_unsupported {
            return Err("native_thread_settings_unsupported");
        }
        if self.settings.is_some() {
            return Err("native_model_switch_pending");
        }
        let request = self.new_request(choice, check);
        let id = request.id;
        self.requested = request.fact("nexus.queue_model_switch");
        self.sent = Value::Null;
        self.rejected = Value::Null;
        self.settings_not_sent = Value::Null;
        self.settings_unconfirmed = Value::Null;
        self.settings = Some(DirectSettings {
            request,
            admitted: false,
        });
        Ok((id, json!({"modelSwitch":self.facts()})))
    }

    fn settings_request(&self, id: u64) -> Option<&DirectSettings> {
        self.settings
            .as_ref()
            .filter(|settings| settings.request.id == id)
    }

    /// Check even while no turn event is arriving. The account and ACL captured
    /// when the user made the choice do not transfer to a successor owner.
    pub(super) fn settings_live(&mut self, id: u64) -> bool {
        let Some(settings) = self.settings_request(id) else {
            return false;
        };
        let reason = if settings.request.account_generation != self.account_generation {
            Some("native_account_changed")
        } else if self.model_denied(&settings.request.choice.model_id) {
            Some("model_not_usable")
        } else {
            (settings.request.check)().err()
        };
        if let Some(reason) = reason {
            self.finish_settings_failure(id, reason, false);
            return false;
        }
        true
    }

    pub(super) fn admit_settings(
        &mut self,
        id: u64,
        thread: &str,
        submit: &mut dyn FnMut(&Value) -> Result<(), CodexRpcError>,
    ) -> Result<(), CodexRpcError> {
        if !self.settings_live(id) {
            return Err(CodexRpcError::NotAdmitted(
                "native model choice no longer authorized",
            ));
        }
        let settings = self.settings.as_mut().unwrap();
        if settings.admitted {
            return Err(CodexRpcError::NotAdmitted(
                "native settings already admitted",
            ));
        }
        let mut params = json!({"threadId":thread,"model":settings.request.choice.model_id});
        if let Some(effort) = &settings.request.choice.effort {
            params["effort"] = effort.clone().into();
        }
        submit(&params)?;
        settings.admitted = true;
        self.sent = settings.request.fact(SETTINGS_UPDATE_SOURCE);
        self.sent["evidence"] = "local_admission".into();
        Ok(())
    }

    pub(super) fn finish_settings_failure(&mut self, id: u64, reason: &str, refused: bool) {
        if self.settings_request(id).is_none() {
            return;
        }
        let settings = self.settings.take().unwrap();
        let mut fact = settings.request.fact(SETTINGS_UPDATE_SOURCE);
        fact["reason"] = reason.into();
        if reason == "native_thread_settings_unsupported" {
            self.settings_unsupported = true;
            self.rejected = fact;
        } else if refused {
            self.rejected = fact;
        } else if settings.admitted {
            self.settings_unconfirmed = fact;
        } else {
            self.settings_not_sent = fact;
        }
    }

    pub(super) fn settings_read_fence(&mut self, id: u64) -> Option<u64> {
        (self.settings_live(id)
            && self
                .settings_request(id)
                .is_some_and(|settings| settings.admitted))
        .then_some(self.configured_observation_revision)
    }

    pub(super) fn confirm_settings(
        &mut self,
        id: u64,
        fence: u64,
        observation: &ModelObservation,
        effort: Option<&str>,
    ) -> bool {
        if !self.settings_live(id) || fence != self.configured_observation_revision {
            return false;
        }
        let settings = self.settings.as_ref().unwrap();
        if !settings.admitted
            || settings.request.choice.model_id != observation.model_id
            || settings
                .request
                .choice
                .effort
                .as_deref()
                .is_some_and(|wanted| Some(wanted) != effort)
        {
            return false;
        }
        self.observe(observation, effort);
        self.sent["evidence"] = "native_receipt".into();
        self.confirmed = self.reported_active.clone();
        self.confirmed["bindingId"] = self.binding_id.clone().into();
        self.confirmed["requestId"] = id.into();
        self.settings = None;
        true
    }

    pub(super) fn reject(&mut self, choice: &Selection, reason: &str) {
        self.rejected = choice.fact("nexus.queue_model_switch");
        self.rejected["bindingId"] = self.binding_id.clone().into();
        self.rejected["reason"] = reason.into();
    }

    /// Build and admit one request under the owner lock after the socket writer becomes ready.
    /// A cancelled wait before admission leaves the pending selection intact.
    pub(super) fn admit_start(
        &mut self,
        mut params: Value,
        active: bool,
        submit: &mut dyn FnMut(&Value) -> Result<(), CodexRpcError>,
    ) -> Result<Option<Request>, CodexRpcError> {
        // The socket writer is ready and the binding lock is held. Reject just the
        // stale override; the independently admitted ordinary turn keeps its own input.
        if let Some(request) = &self.pending {
            if active {
                return Err(CodexRpcError::NotAdmitted(
                    "active turn opened before turn/start; model choice remains queued",
                ));
            }
            let validation = if self.model_denied(&request.choice.model_id) {
                Err("model_not_usable")
            } else {
                (request.check)()
            };
            match validation {
                Ok(()) => {
                    params["model"] = request.choice.model_id.clone().into();
                    if let Some(effort) = &request.choice.effort {
                        params["effort"] = effort.clone().into();
                    }
                }
                Err(reason) => {
                    self.rejected = request.fact("nexus.queue_model_switch");
                    self.rejected["reason"] = reason.into();
                    self.pending = None;
                }
            }
        }
        // Attribute refusal evidence to the account at native dispatch, not
        // at picker queue time. Old requests may settle after account/updated.
        if let Some(request) = self.pending.as_mut() {
            request.account_generation = self.account_generation;
            request.after_event = self.event_sequence;
            request.refusal_summary = Arc::new(TurnRequest::from(&*request));
        }
        submit(&params)?;
        self.in_flight = self.pending.take();
        if let Some(request) = &self.in_flight {
            self.accepted = None;
            self.sent = request.fact("nexus.codex.turn_start_admission");
            self.sent["evidence"] = "local_admission".into();
        }
        Ok(self.in_flight.clone())
    }

    pub(super) fn finish(
        &mut self,
        request: &Request,
        result: &Result<Option<String>, CodexRpcError>,
    ) {
        if request.binding_id != self.binding_id {
            return;
        }
        // Correlation is a native fact even if this operation already settled
        // unknown and another request is now pending on the same binding.
        if let Ok(Some(turn)) = result {
            if bounded_refusal_id(turn) {
                self.remember_turn_owner(turn, TurnOwner::from(request));
            }
        }
        if self.in_flight.as_ref().map(|r| r.id) != Some(request.id) {
            return;
        }
        self.in_flight = None;
        if result.is_ok() || matches!(result, Err(CodexRpcError::Rpc { .. })) {
            self.sent["evidence"] = "native_receipt".into();
            self.sent["source"] = "codex.appserver.turn/start".into();
            self.sent["acknowledgedAt"] = nexus_common::now().into();
        }
        match result {
            Ok(Some(turn)) => {
                self.sent["nativeTurnId"] = turn.clone().into();
                self.accepted = Some(request.clone());
                if request.account_generation == self.account_generation && bounded_refusal_id(turn)
                {
                    self.refusal_turn(turn).request = Some(request.refusal_summary.clone());
                    self.fold_turn_refusal(turn);
                }
            }
            outcome => {
                if outcome
                    .as_ref()
                    .err()
                    .is_some_and(super::provider_limit::rpc_model_not_found)
                {
                    if let Err(CodexRpcError::Rpc {
                        data: Some(data), ..
                    }) = outcome
                    {
                        self.record_rpc_model_refusal(request, data);
                    }
                }
                self.rejected = request.fact("codex.appserver.turn/start");
                self.rejected["reason"] = match outcome {
                    Err(CodexRpcError::Rpc { .. }) => "turn_start_rejected",
                    Ok(None) => "native_turn_id_unavailable",
                    _ => "turn_start_outcome_unknown",
                }
                .into();
            }
        }
        self.lost_refusal_turns
            .retain(|_, summary| summary.confirmed || summary.request.id != request.id);
        self.lost_refusal_order
            .retain(|turn| self.lost_refusal_turns.contains_key(turn));
    }

    fn recorded_turn_owner(&self, turn: &str) -> Option<TurnOwner> {
        self.turn_owners.get(turn).copied().or_else(|| {
            self.refusal_turns
                .get(turn)
                .and_then(|evidence| evidence.request.as_deref())
                .or_else(|| {
                    self.lost_refusal_turns
                        .get(turn)
                        .filter(|evidence| evidence.confirmed)
                        .map(|evidence| evidence.request.as_ref())
                })
                .map(TurnOwner::from)
        })
    }

    fn remember_turn_owner(&mut self, turn: &str, owner: TurnOwner) {
        if self.recorded_turn_owner(turn).is_some() {
            return;
        }
        if self.turn_owner_order.len() == MAX_TURN_OWNERS {
            if let Some(expired) = self.turn_owner_order.pop_front() {
                self.turn_owners.remove(&expired);
                // Only missing-owner RPC inference becomes uncertain. Fresh
                // native receipts still establish independently known owners.
                self.turn_owner_history_lost = true;
            }
        }
        self.turn_owner_order.push_back(turn.to_owned());
        self.turn_owners.insert(turn.to_owned(), owner);
    }

    fn record_rpc_model_refusal(&mut self, request: &Request, data: &Value) {
        if request.account_generation != self.account_generation {
            return;
        }
        let model = super::provider_limit::refusal_model(data);
        let native_turn = super::provider_limit::refusal_turn(data);
        if let Some(turn) = native_turn
            .and_then(Value::as_str)
            .filter(|turn| bounded_refusal_id(turn))
        {
            // RPC ownership identifies this request, while the native turn id
            // supplies the same model-attribution context as a notification.
            let same_owner = self
                .recorded_turn_owner(turn)
                .map_or(!self.turn_owner_history_lost, |owner| {
                    owner == TurnOwner::from(request)
                });
            if same_owner {
                self.remember_turn_owner(turn, TurnOwner::from(request));
                self.refusal_turn(turn).request = Some(request.refusal_summary.clone());
                self.model_error(turn, model.as_deref());
                return;
            }
            // A turn already owned by another request cannot be rebound by
            // this error. Only explicit requested-model proof can stand alone.
        }
        self.event_sequence = self.event_sequence.wrapping_add(1);
        let sequence = self.event_sequence;
        let at = nexus_common::now();
        let mut facts = RefusalFacts::default();
        match model.as_deref() {
            Some(model) if !bounded_refusal_id(model) => facts.uncertain_after = Some(sequence),
            Some(model) if model == request.choice.model_id => {
                facts.explicit_requested = Some((sequence, at))
            }
            Some(_) => facts.other_model_after = Some(sequence),
            None => facts.unlabelled = Some((sequence, at)),
        }
        // Without an identified native turn, post-dispatch routing/loss cannot
        // be excluded. Explicit requested-model proof still wins in classify.
        facts.rerouted_after = self
            .refusal_turns
            .values()
            .filter_map(|turn| turn.rerouted_after)
            .chain(
                self.lost_refusal_turns
                    .values()
                    .filter_map(|turn| turn.facts.rerouted_after),
            )
            .max();
        if native_turn.is_some() {
            facts.uncertain_after = Some(sequence);
        }
        if self.forgotten_refusal_loss_through > request.after_event {
            facts.uncertain_after = Some(sequence);
        }
        if facts.classify(&request.refusal_summary).is_some() {
            self.deny_model(&request.choice.model_id);
        }
    }

    fn remember_lost_refusal_turn(&mut self, turn: String, evidence: TurnRefusals) {
        let Some(request) = evidence.request.clone().or_else(|| {
            self.in_flight
                .as_ref()
                .map(|request| request.refusal_summary.clone())
        }) else {
            return;
        };
        if request.account_generation != self.account_generation {
            return;
        }
        let facts = evidence.facts_for(&request);
        if facts.latest_event() <= request.after_event {
            return;
        }
        let confirmed = evidence.request.is_some();
        if !self.lost_refusal_turns.contains_key(&turn) {
            if self.lost_refusal_order.len() == MAX_LOST_REFUSAL_TURNS {
                if let Some(expired) = self.lost_refusal_order.pop_front() {
                    if let Some(summary) = self.lost_refusal_turns.remove(&expired) {
                        self.forgotten_refusal_loss_through = self
                            .forgotten_refusal_loss_through
                            .max(summary.facts.latest_event());
                    }
                    if self.rejected["nativeTurnId"] == expired
                        && self.rejected["reason"] == "model_not_found"
                    {
                        self.rejected = Value::Null;
                    }
                }
            }
            self.lost_refusal_order.push_back(turn.clone());
        }
        self.lost_refusal_turns.insert(
            turn,
            ArchivedRefusals {
                request,
                confirmed,
                facts,
            },
        );
    }

    fn refusal_turn(&mut self, turn: &str) -> &mut TurnRefusals {
        if !self.refusal_turns.contains_key(turn) {
            let archived = self.lost_refusal_turns.remove(turn);
            if archived.is_some() {
                self.lost_refusal_order.retain(|id| id != turn);
            }
            if self.refusal_order.len() == MAX_REFUSAL_TURNS {
                let protected = self
                    .accepted
                    .as_ref()
                    .filter(|request| request.account_generation == self.account_generation)
                    .and_then(|_| self.sent["nativeTurnId"].as_str())
                    .map(str::to_owned);
                let candidate = self
                    .refusal_order
                    .iter()
                    .position(|id| Some(id) != protected.as_ref());
                if let Some(expired) = candidate.and_then(|index| self.refusal_order.remove(index))
                {
                    if let Some(evidence) = self.refusal_turns.remove(&expired) {
                        self.remember_lost_refusal_turn(expired, evidence);
                    }
                }
            }
            let evidence =
                archived
                    .map(ArchivedRefusals::restore)
                    .unwrap_or_else(|| TurnRefusals {
                        account_generation: self.account_generation,
                        lost_events_through: self.forgotten_refusal_loss_through,
                        ..Default::default()
                    });
            self.refusal_order.push_back(turn.to_owned());
            self.refusal_turns.insert(turn.to_owned(), evidence);
        }
        self.refusal_turns.get_mut(turn).unwrap()
    }

    fn fold_turn_refusal(&mut self, turn: &str) {
        let classified = self.refusal_turns.get(turn).and_then(|evidence| {
            let request = evidence.request.as_ref()?;
            let proof = evidence.classify(self.account_generation)?;
            Some((request.clone(), proof))
        });
        if let Some((request, proof)) = classified {
            if proof.explicit {
                self.deny_model(&request.choice.model_id);
            }
            self.rejected = request.choice.fact("codex.appserver.turn_error");
            self.rejected["requestId"] = request.id.into();
            self.rejected["bindingId"] = self.binding_id.clone().into();
            self.rejected["reason"] = "model_not_found".into();
            self.rejected["nativeTurnId"] = turn.into();
            self.rejected["observedAt"] = proof.at.into();
        } else if self.rejected["nativeTurnId"] == turn
            && self.rejected["reason"] == "model_not_found"
        {
            self.rejected = Value::Null;
        }
    }

    pub(super) fn model_error(&mut self, turn: &str, model: Option<&str>) {
        if !bounded_refusal_id(turn) {
            return;
        }
        self.event_sequence = self.event_sequence.wrapping_add(1);
        let sequence = self.event_sequence;
        let at = nexus_common::now();
        let current_request = (self.sent["nativeTurnId"].as_str() == Some(turn))
            .then(|| {
                self.accepted
                    .as_ref()
                    .filter(|request| request.account_generation == self.account_generation)
                    .map(|request| request.refusal_summary.clone())
            })
            .flatten();
        let evidence = self.refusal_turn(turn);
        if let Some(request) = current_request {
            evidence.request = Some(request);
        }
        if let Some(model) = model {
            if !bounded_refusal_id(model) {
                evidence.overflow_after = Some(sequence);
            } else if evidence.models.len() < MAX_TURN_REFUSAL_MODELS
                || evidence.models.contains_key(model)
            {
                evidence.models.insert(model.to_owned(), (sequence, at));
            } else {
                evidence.overflow_after = Some(sequence);
            }
        } else {
            evidence.unlabelled = Some((sequence, at));
        }
        self.fold_turn_refusal(turn);
    }

    pub(super) fn capture_configured_readback(
        &mut self,
        request: &Request,
        native_turn: &str,
    ) -> Option<ConfiguredReadback> {
        if !self.readback_request_is_current(request, native_turn) {
            return None;
        }
        self.readback_sequence = self.readback_sequence.wrapping_add(1);
        self.active_readback = Some(self.readback_sequence);
        Some(ConfiguredReadback {
            request: request.clone(),
            native_turn: native_turn.into(),
            observation_revision: self.configured_observation_revision,
            read_sequence: self.readback_sequence,
        })
    }

    fn readback_request_is_current(&self, request: &Request, native_turn: &str) -> bool {
        request.binding_id == self.binding_id
            && request.account_generation == self.account_generation
            && request.id == self.sequence
            && self
                .accepted
                .as_ref()
                .is_some_and(|accepted| accepted.id == request.id)
            && self.sent["evidence"] == "native_receipt"
            && self.sent["nativeTurnId"].as_str() == Some(native_turn)
            && !self.model_denied(&request.choice.model_id)
    }

    pub(super) fn readback_is_current(&self, snapshot: &ConfiguredReadback) -> bool {
        self.active_readback == Some(snapshot.read_sequence)
            && snapshot.observation_revision == self.configured_observation_revision
            && self.readback_request_is_current(&snapshot.request, &snapshot.native_turn)
    }

    pub(super) fn retire_configured_readback(&mut self, snapshot: &ConfiguredReadback) {
        if self.binding_id == snapshot.request.binding_id
            && self.active_readback == Some(snapshot.read_sequence)
        {
            self.active_readback = None;
        }
    }

    pub(super) fn observe_configured_readback(
        &mut self,
        snapshot: &ConfiguredReadback,
        observation: &ModelObservation,
        effort: Option<&str>,
    ) -> bool {
        if !self.readback_is_current(snapshot) {
            return false;
        }
        self.retire_configured_readback(snapshot);
        // This is independent current configuration, not execution telemetry or
        // proof that our request caused the observed value.
        self.configured_observation_revision = self.configured_observation_revision.wrapping_add(1);
        self.reported_active = json!(observation);
        self.reported_active["kind"] = "configured".into();
        if let Some(effort) = effort {
            self.reported_active["effort"] = effort.into();
        }
        let request = &snapshot.request;
        if observation.model_id == request.choice.model_id
            && request
                .choice
                .effort
                .as_deref()
                .is_none_or(|wanted| Some(wanted) == effort)
        {
            self.confirmed = self.reported_active.clone();
            self.confirmed["bindingId"] = self.binding_id.clone().into();
            self.confirmed["requestId"] = request.id.into();
            // Correlate the configuration read to the accepted start without
            // placing that turn ID on the native configuration observation.
            self.confirmed["nativeTurnId"] = snapshot.native_turn.clone().into();
        }
        true
    }

    pub(super) fn observe(&mut self, observation: &ModelObservation, effort: Option<&str>) {
        self.configured_observation_revision = self.configured_observation_revision.wrapping_add(1);
        self.reported_active = json!(observation);
        self.reported_active["kind"] = "configured".into();
        if let Some(effort) = effort {
            self.reported_active["effort"] = effort.into();
        }
        if observation.source.as_str() != SETTINGS_SOURCE {
            return;
        }
        let Some(request) = self.in_flight.as_ref().or(self.accepted.as_ref()) else {
            return;
        };
        if request.choice.model_id == observation.model_id
            && request
                .choice
                .effort
                .as_deref()
                .is_none_or(|wanted| Some(wanted) == effort)
        {
            self.confirmed = self.reported_active.clone();
            self.confirmed["requestId"] = request.id.into();
            self.confirmed["bindingId"] = self.binding_id.clone().into();
        }
    }

    pub(super) fn settings(note: &Notification, thread: &str) -> Option<ModelObservation> {
        let model = note.params.pointer("/threadSettings/model")?.as_str()?;
        let observation = ModelObservation {
            model_id: model.into(),
            provider_id: None,
            source: nexus_contracts::ModelObservationSource::new(SETTINGS_SOURCE).unwrap(),
            observed_at: nexus_common::now(),
            native_session_id: Some(thread.into()),
            native_turn_id: None,
            native_message_id: None,
            native_reported_at: None,
        };
        observation.validate().ok().map(|_| observation)
    }

    pub(super) fn reroute(&mut self, note: &Notification) {
        let Some(turn) = note.params["turnId"]
            .as_str()
            .filter(|s| bounded_refusal_id(s))
        else {
            return;
        };
        let (Some(from), Some(to)) = (
            note.params["fromModel"].as_str().filter(|s| !s.is_empty()),
            note.params["toModel"].as_str().filter(|s| !s.is_empty()),
        ) else {
            return;
        };
        self.event_sequence = self.event_sequence.wrapping_add(1);
        let sequence = self.event_sequence;
        if from != to {
            self.refusal_turn(turn).rerouted_after = Some(sequence);
        }
        self.fold_turn_refusal(turn);
        self.rerouted = json!({"bindingId":self.binding_id,"fromModel":from,"toModel":to,"nativeTurnId":turn,
            "observedAt":nexus_common::now(),"source":"codex.appserver.model/rerouted"});
        if let Some(reason) = note.params["reason"].as_str() {
            self.rerouted["reason"] = reason.into();
        }
    }
}
