// SPDX-License-Identifier: Apache-2.0
//! Dedicated Gateway-owned output-hook JSONL runner (`hook-runner`).

use crate::codec::{
    HOOK_PROTOCOL, agent_recording_identity, validate_binding, validate_event, validate_token,
};
use crate::delivery_notify::{PactDeliveryNotifier, extract_user_input_notifications};
use crate::gap::validate_gap;
use crate::protocol::{
    RecorderError, Result, decode_json, encode_response, read_frame, require, require_fields,
    validate_checkpoint,
};
use crate::storage::AgentHookRecorder;
use serde_json::{Map, Value, json};
use std::collections::{HashMap, VecDeque};
use std::io::{self, BufReader, Write};
use std::path::{Path, PathBuf};

pub const SINGLE_PROTOCOL: &str = "nexus.processing/v1";
pub const BATCH_PROTOCOL: &str = "nexus.processing.batch/v1";
pub const GAP_PROTOCOL: &str = "nexus.recording.gap/v1";
pub const DEFAULT_MAX_OPEN_LANES: usize = 24;

struct LanePool {
    root: PathBuf,
    gateway: String,
    generation: String,
    max_open: usize,
    lanes: HashMap<String, AgentHookRecorder>,
    lru: VecDeque<String>,
    notifier: PactDeliveryNotifier,
}

impl LanePool {
    fn new(root: PathBuf, gateway: String, generation: String, max_open: usize) -> Self {
        Self {
            root,
            gateway,
            generation,
            max_open: max_open.clamp(1, 64),
            lanes: HashMap::new(),
            lru: VecDeque::new(),
            notifier: PactDeliveryNotifier::start(),
        }
    }

    fn touch_lru(&mut self, key: &str) {
        self.lru.retain(|k| k != key);
        self.lru.push_back(key.to_string());
    }

    fn evict_if_needed(&mut self) {
        while self.lanes.len() >= self.max_open {
            if let Some(oldest) = self.lru.pop_front() {
                self.lanes.remove(&oldest);
            } else {
                break;
            }
        }
    }

    fn acquire(&mut self, binding: &Value) -> Result<(String, &mut AgentHookRecorder)> {
        let (gw, agent_id, _) = validate_binding(binding)?;
        let key = agent_recording_identity(gw, agent_id)?;
        if !self.lanes.contains_key(&key) {
            self.evict_if_needed();
            let rec = AgentHookRecorder::open_or_create(
                &self.root,
                &self.gateway,
                agent_id,
                &self.generation,
            )?;
            self.lanes.insert(key.clone(), rec);
        }
        self.touch_lru(&key);
        let rec = self
            .lanes
            .get_mut(&key)
            .ok_or_else(|| RecorderError::new("recorder_failure"))?;
        Ok((key, rec))
    }

    fn release(&mut self, key: &str) {
        self.lanes.remove(key);
        self.lru.retain(|k| k != key);
    }

    fn extract_observed(&self, req: &Map<String, Value>) -> Result<(Value, Value)> {
        require(
            req.get("protocol").and_then(Value::as_str) == Some(SINGLE_PROTOCOL),
            "invalid_request",
        )?;
        require(
            req.get("event").and_then(Value::as_str) == Some("agent.output"),
            "invalid_request",
        )?;
        validate_token(
            req.get("requestId")
                .ok_or_else(|| RecorderError::new("invalid_request"))?,
        )?;
        let inv_id = validate_token(
            req.get("invocationId")
                .ok_or_else(|| RecorderError::new("invalid_request"))?,
        )?;
        let req_gen = validate_token(
            req.get("generation")
                .ok_or_else(|| RecorderError::new("invalid_request"))?,
        )?;
        require(req_gen == self.generation, "identity_mismatch")?;
        let raw_binding = req
            .get("binding")
            .and_then(Value::as_object)
            .ok_or_else(|| RecorderError::new("invalid_request"))?;
        require_fields(raw_binding, &["agentId", "runtimeId", "sessionId"])?;
        let doc = req
            .get("document")
            .ok_or_else(|| RecorderError::new("invalid_request"))?;

        let binding = json!({
            "gateway": self.gateway,
            "agentId": raw_binding["agentId"],
            "sessionId": raw_binding["sessionId"],
        });
        let observed = json!({
            "protocol": HOOK_PROTOCOL,
            "invocationId": inv_id,
            "binding": Value::Object(raw_binding.clone()),
            "document": doc,
        });
        let validated = validate_event(&observed, &binding)?;
        Ok((binding, validated))
    }

    fn handle_single(&mut self, req: &Map<String, Value>) -> Value {
        let mut resp = Map::new();
        for key in ["protocol", "requestId", "invocationId", "generation"] {
            if let Some(v) = req.get(key) {
                resp.insert(key.to_string(), v.clone());
            } else {
                resp.insert(key.to_string(), Value::Null);
            }
        }
        let (binding, observed) = match self.extract_observed(req) {
            Ok(pair) => pair,
            Err(err) => {
                resp.insert("error".to_string(), json!({ "code": err.code }));
                return Value::Object(resp);
            }
        };
        let key = match agent_recording_identity(
            &self.gateway,
            binding["agentId"].as_str().unwrap_or(""),
        ) {
            Ok(k) => k,
            Err(err) => {
                resp.insert("error".to_string(), json!({ "code": err.code }));
                return Value::Object(resp);
            }
        };
        let write_res = match self.acquire(&binding) {
            Ok((_, writer)) => writer.record(&binding, &observed),
            Err(err) => Err(err),
        };
        match write_res {
            Ok(_) => {
                for note in extract_user_input_notifications(&binding, &[observed]) {
                    self.notifier.notify(note);
                }
                resp.insert("result".to_string(), json!({ "action": "continue" }));
            }
            Err(err) => {
                self.release(&key);
                let code = if err.code == "recording_locked" {
                    "backpressure"
                } else {
                    "unavailable"
                };
                resp.insert("error".to_string(), json!({ "code": code }));
            }
        }
        Value::Object(resp)
    }

    fn handle_batch(&mut self, req: &Map<String, Value>) -> Value {
        let mut resp = Map::new();
        for key in ["protocol", "requestId", "generation"] {
            if let Some(v) = req.get(key) {
                resp.insert(key.to_string(), v.clone());
            } else {
                resp.insert(key.to_string(), Value::Null);
            }
        }
        let parsed = (|| -> Result<(Value, Vec<Value>, Option<String>)> {
            for k in req.keys() {
                require(
                    matches!(
                        k.as_str(),
                        "protocol" | "requestId" | "generation" | "events" | "checkpoint"
                    ),
                    "invalid_request",
                )?;
            }
            validate_token(
                req.get("requestId")
                    .ok_or_else(|| RecorderError::new("invalid_request"))?,
            )?;
            let req_gen = validate_token(
                req.get("generation")
                    .ok_or_else(|| RecorderError::new("invalid_request"))?,
            )?;
            require(req_gen == self.generation, "identity_mismatch")?;
            let checkpoint = match req.get("checkpoint") {
                None | Some(Value::Null) => None,
                Some(v) => validate_checkpoint(v)?.map(|s| s.to_string()),
            };
            let events = req
                .get("events")
                .and_then(Value::as_array)
                .ok_or_else(|| RecorderError::new("invalid_request"))?;
            require(!events.is_empty(), "invalid_request")?;

            let mut common_binding: Option<Value> = None;
            let mut observed = Vec::with_capacity(events.len());
            for item in events {
                let item_obj = item
                    .as_object()
                    .ok_or_else(|| RecorderError::new("invalid_request"))?;
                let (b, ev) = self.extract_observed(item_obj)?;
                if let Some(prev) = &common_binding {
                    require(prev == &b, "binding_mismatch")?;
                } else {
                    common_binding = Some(b);
                }
                observed.push(ev);
            }
            Ok((common_binding.unwrap(), observed, checkpoint))
        })();

        let (binding, observed, checkpoint) = match parsed {
            Ok(v) => v,
            Err(err) => {
                resp.insert("error".to_string(), json!({ "code": err.code }));
                return Value::Object(resp);
            }
        };
        let count = observed.len();
        let key = match agent_recording_identity(
            &self.gateway,
            binding["agentId"].as_str().unwrap_or(""),
        ) {
            Ok(k) => k,
            Err(err) => {
                resp.insert("error".to_string(), json!({ "code": err.code }));
                return Value::Object(resp);
            }
        };
        let write_res = match self.acquire(&binding) {
            Ok((_, writer)) => writer.record_batch(&binding, &observed, checkpoint.as_deref()),
            Err(err) => Err(err),
        };
        match write_res {
            Ok(_) => {
                for note in extract_user_input_notifications(&binding, &observed) {
                    self.notifier.notify(note);
                }
                resp.insert(
                    "result".to_string(),
                    json!({ "action": "continue", "count": count }),
                );
            }
            Err(err) => {
                self.release(&key);
                let code = if err.code == "recording_locked" {
                    "backpressure"
                } else {
                    "unavailable"
                };
                resp.insert("error".to_string(), json!({ "code": code }));
            }
        }
        Value::Object(resp)
    }

    fn handle_gap(&mut self, req: &Map<String, Value>) -> Value {
        let mut resp = Map::new();
        for key in ["protocol", "requestId", "generation"] {
            if let Some(v) = req.get(key) {
                resp.insert(key.to_string(), v.clone());
            } else {
                resp.insert(key.to_string(), Value::Null);
            }
        }
        let parsed = (|| -> Result<(Value, Value, Option<String>)> {
            for k in req.keys() {
                require(
                    matches!(
                        k.as_str(),
                        "protocol" | "requestId" | "generation" | "binding" | "gap" | "checkpoint"
                    ),
                    "invalid_request",
                )?;
            }
            validate_token(
                req.get("requestId")
                    .ok_or_else(|| RecorderError::new("invalid_request"))?,
            )?;
            let req_gen = validate_token(
                req.get("generation")
                    .ok_or_else(|| RecorderError::new("invalid_request"))?,
            )?;
            require(req_gen == self.generation, "identity_mismatch")?;
            let checkpoint = match req.get("checkpoint") {
                None | Some(Value::Null) => None,
                Some(v) => validate_checkpoint(v)?.map(|s| s.to_string()),
            };
            let b_obj = req
                .get("binding")
                .and_then(Value::as_object)
                .ok_or_else(|| RecorderError::new("invalid_request"))?;
            require_fields(b_obj, &["agentId", "sessionId"])?;
            let full_binding = json!({
                "gateway": self.gateway,
                "agentId": b_obj["agentId"],
                "sessionId": b_obj["sessionId"],
            });
            validate_binding(&full_binding)?;
            let gap = validate_gap(
                req.get("gap")
                    .ok_or_else(|| RecorderError::new("invalid_request"))?,
            )?;
            Ok((full_binding, gap, checkpoint))
        })();

        let (binding, gap, checkpoint) = match parsed {
            Ok(v) => v,
            Err(err) => {
                resp.insert("error".to_string(), json!({ "code": err.code }));
                return Value::Object(resp);
            }
        };
        let gap_id = gap["gapId"].as_str().unwrap_or("").to_string();
        let key = match agent_recording_identity(
            &self.gateway,
            binding["agentId"].as_str().unwrap_or(""),
        ) {
            Ok(k) => k,
            Err(err) => {
                resp.insert("error".to_string(), json!({ "code": err.code }));
                return Value::Object(resp);
            }
        };
        let write_res = match self.acquire(&binding) {
            Ok((_, writer)) => writer.record_gap(&binding, &gap, checkpoint.as_deref()),
            Err(err) => Err(err),
        };
        match write_res {
            Ok(res) => {
                resp.insert(
                    "result".to_string(),
                    json!({
                        "action": "continue",
                        "status": res["status"],
                        "gapId": gap_id,
                    }),
                );
            }
            Err(err) => {
                self.release(&key);
                resp.insert("error".to_string(), json!({ "code": err.code }));
            }
        }
        Value::Object(resp)
    }
}

pub fn run_hook_runner(
    root: &Path,
    gateway: &str,
    generation: &str,
    max_open_lanes: usize,
) -> i32 {
    if !root.is_absolute()
        || root
            .components()
            .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        eprintln!("--root must be an absolute private directory");
        return 2;
    }
    let mut pool = LanePool::new(
        root.to_path_buf(),
        gateway.to_string(),
        generation.to_string(),
        max_open_lanes,
    );
    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut reader = BufReader::new(stdin.lock());
    let mut out = stdout.lock();

    loop {
        let raw = match read_frame(&mut reader) {
            Ok(Some(bytes)) => bytes,
            Ok(None) => return 0,
            Err(_) => return 1,
        };
        let req_val = match decode_json(&raw) {
            Ok(v) => v,
            Err(_) => return 1,
        };
        let Some(req_obj) = req_val.as_object() else {
            return 1;
        };
        let proto = req_obj.get("protocol").and_then(Value::as_str).unwrap_or("");
        let response = match proto {
            BATCH_PROTOCOL => pool.handle_batch(req_obj),
            GAP_PROTOCOL => pool.handle_gap(req_obj),
            _ => pool.handle_single(req_obj),
        };
        let wire = match encode_response(&response) {
            Ok(b) => b,
            Err(_) => return 1,
        };
        if out.write_all(&wire).is_err() || out.flush().is_err() {
            return 1;
        }
    }
}
