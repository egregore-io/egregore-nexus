//! Daemon IPC handlers for the first-class routed Lens store (`lens.store.*`):
//! - `lens.store.read`
//! - `lens.store.batch`
//! - `lens.store.receipt`
//! - `lens.store.changes`
//!
//! Security & transport invariants:
//! - Every call requires a verified `DaemonIpcCaller` (local operator, paired device via Gateway
//!   `daemonIpcCallerFor`, or verified agent/service principal).
//! - Zero raw SQL or SQLite-specific types/errors cross this boundary.
//! - Table definitions live inside the storage backend itself (no client schema endpoint).
//! - Runs under `Query` (zero `command_intents` rows); writes serialize through `LensStoreBackend`.
//! - `lens.store.receipt` and caller-scoped `lens.store.changes` enforce strict principal isolation.

use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use nexus_contracts::{codes, DaemonIpcCaller, DaemonIpcResponse, Kind, Locality, RpcError, Tier};
use nexus_store::{
    LensBatchRequest, LensChangeSignal, LensChangeVisibility, LensReadRequest, LensStoreError,
    LensWriteOp, MAX_LENS_CHANGES_LIMIT,
};
use serde::Deserialize;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use crate::daemon::app::AppState;

use super::failure;

const MAX_LENS_WAIT_MS: u64 = 25_000;
const MAX_CONCURRENT_LENS_WAITERS: usize = 64;

fn lens_waiter_semaphore() -> &'static Arc<tokio::sync::Semaphore> {
    static SEM: OnceLock<Arc<tokio::sync::Semaphore>> = OnceLock::new();
    SEM.get_or_init(|| Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_LENS_WAITERS)))
}

pub(super) fn is_lens_store_method(method: &str) -> bool {
    matches!(
        method,
        "lens.store.read" | "lens.store.batch" | "lens.store.receipt" | "lens.store.changes"
    )
}

#[derive(Debug, Clone)]
struct VerifiedLensCaller {
    principal: String,
}

fn caller_has_scope(access: Option<&str>, allowed: &[&str]) -> bool {
    let Some(raw) = access else {
        return false;
    };
    raw.split(',')
        .map(str::trim)
        .any(|tok| allowed.iter().any(|want| tok.eq_ignore_ascii_case(want)))
}

fn resolve_verified_lens_caller(
    caller: Option<&DaemonIpcCaller>,
    is_write: bool,
) -> Result<VerifiedLensCaller, (i32, String)> {
    let Some(c) = caller else {
        return Err((
            codes::UNAUTHORIZED,
            "lens.store.* requires a verified user caller identity".into(),
        ));
    };
    // Wire `lens.store.*` is restricted to:
    // 1. Verified local registered `Tier::System` programs holding server-stamped
    //    `system:full_operator` delegation (e.g. Lens desktop acting for the operator), scoped
    //    to `system:<agent_id>` so receipts and caller-scoped changes stay isolated while
    //    `Shared` changes flow across clients.
    // 2. Verified human/user principals (local operator, owner passkey, or scoped paired device).
    // Ordinary agents and plain/non-delegated system programs are refused; trusted closed-client
    // daemon writes use `AppState::lens_store` directly in-process.
    if super::is_delegated_system_ipc_caller(c) {
        let Some(aid) = c
            .agent_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return Err((
                codes::UNAUTHORIZED,
                "delegated system caller missing verified agentId".into(),
            ));
        };
        return Ok(VerifiedLensCaller {
            principal: format!("system:{aid}"),
        });
    }

    if c.kind != Kind::Human || c.agent_id.is_some() || c.tier == Tier::System {
        return Err((
            codes::FORBIDDEN,
            "lens.store.* requires a verified human user identity or a registered full_operator system program (agents and plain system callers are refused)"
                .into(),
        ));
    }

    let is_local_operator = c.locality == Locality::Local;
    if !is_local_operator {
        let is_owner_passkey = c.tier == Tier::Admin
            || caller_has_scope(c.access.as_deref(), &["owner"]);
        if !is_owner_passkey {
            if is_write {
                if !caller_has_scope(c.access.as_deref(), &["operate", "message"]) {
                    return Err((
                        codes::FORBIDDEN,
                        "paired device lacks write scope ('operate' or 'message') for lens.store.batch"
                            .into(),
                    ));
                }
            } else if !caller_has_scope(c.access.as_deref(), &["read", "operate", "message"]) {
                return Err((
                    codes::FORBIDDEN,
                    "paired device lacks 'read' scope for lens.store read/changes".into(),
                ));
            }
        }
    }

    let principal = if let Some(pid) = c
        .principal_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        pid.to_string()
    } else if is_local_operator {
        let label = c.name.as_deref().unwrap_or("").trim();
        if label.is_empty() {
            "local:operator".to_string()
        } else {
            format!("local:{label}")
        }
    } else {
        return Err((
            codes::UNAUTHORIZED,
            "external user caller missing verified principalId".into(),
        ));
    };

    Ok(VerifiedLensCaller { principal })
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct LensBatchWireRequest {
    subject: String,
    mutation_id: String,
    #[serde(default)]
    expected_revision: Option<i64>,
    #[serde(default)]
    visibility: LensChangeVisibility,
    #[serde(default = "default_batch_op_label")]
    operation: String,
    operations: Vec<LensWriteOp>,
}

fn default_batch_op_label() -> String {
    "batch".to_string()
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct LensReceiptWireRequest {
    mutation_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct LensChangesWireRequest {
    #[serde(default)]
    subject: Option<String>,
    #[serde(default)]
    after_seq: i64,
    #[serde(default)]
    wait_ms: Option<u64>,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    expected_boot_epoch: Option<String>,
}

fn compute_batch_intent_digest(req: &LensBatchWireRequest) -> String {
    let canonical = serde_json::to_vec(&json!({
        "subject": req.subject,
        "operation": req.operation,
        "operations": req.operations,
    }))
    .unwrap_or_default();
    hex::encode(Sha256::digest(&canonical))
}

fn lens_store_failure(request_id: String, err: LensStoreError) -> DaemonIpcResponse {
    match err {
        LensStoreError::Invalid(msg) => failure(request_id, codes::INVALID_PARAMS, msg),
        LensStoreError::Forbidden(msg) => DaemonIpcResponse::failure(
            request_id,
            RpcError {
                code: codes::FORBIDDEN,
                message: msg,
                data: Some(json!({ "kind": "forbidden" })),
            },
        ),
        LensStoreError::Conflict {
            kind,
            message,
            data,
        } => {
            let mut merged = match data {
                Some(Value::Object(map)) => map,
                _ => Map::new(),
            };
            merged.insert("kind".to_string(), json!(kind));
            DaemonIpcResponse::failure(
                request_id,
                RpcError {
                    code: codes::CONFLICT,
                    message,
                    data: Some(Value::Object(merged)),
                },
            )
        }
        LensStoreError::RateLimited(msg) => DaemonIpcResponse::failure(
            request_id,
            RpcError {
                code: codes::COMMAND_QUEUE_FULL,
                message: msg,
                data: Some(json!({ "kind": "rate_limited" })),
            },
        ),
        LensStoreError::ResourceExhausted(msg) => DaemonIpcResponse::failure(
            request_id,
            RpcError {
                code: codes::COMMAND_QUEUE_FULL,
                message: msg,
                data: Some(json!({ "kind": "resource_exhausted" })),
            },
        ),
        LensStoreError::Backend(msg) => failure(request_id, codes::INTERNAL_ERROR, msg),
    }
}

pub(super) async fn handle_query(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    method: &str,
    params: Value,
) -> DaemonIpcResponse {
    let Some(store) = state.lens_store.as_ref() else {
        return failure(request_id, codes::NOT_FOUND, "not available");
    };
    let is_write = method == "lens.store.batch";
    let verified = match resolve_verified_lens_caller(caller.as_ref(), is_write) {
        Ok(v) => v,
        Err((code, msg)) => return failure(request_id, code, msg),
    };
    let boot_epoch = nexus_store::repos::DaemonState::new(&state.store)
        .boot_epoch()
        .await
        .ok()
        .flatten()
        .unwrap_or_default();

    match method {
        "lens.store.read" => {
            let req = match serde_json::from_value::<LensReadRequest>(params) {
                Ok(r) => r,
                Err(err) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid lens.store.read params: {err}"),
                    );
                }
            };
            match store.read(req).await {
                Ok(res) => DaemonIpcResponse::success(
                    request_id,
                    json!({
                        "rows": res.rows,
                        "truncated": res.truncated,
                        "revision": res.revision,
                        "seq": res.seq,
                        "bootEpoch": boot_epoch,
                        "elapsedMs": res.elapsed_ms,
                    }),
                ),
                Err(err) => lens_store_failure(request_id, err),
            }
        }
        "lens.store.batch" => {
            let wire = match serde_json::from_value::<LensBatchWireRequest>(params) {
                Ok(r) => r,
                Err(err) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid lens.store.batch params: {err}"),
                    );
                }
            };
            let intent_digest = compute_batch_intent_digest(&wire);
            let req = LensBatchRequest {
                caller_principal: verified.principal,
                subject: wire.subject,
                mutation_id: wire.mutation_id,
                intent_digest,
                expected_revision: wire.expected_revision,
                visibility: wire.visibility,
                operation_label: wire.operation,
                operations: wire.operations,
            };
            match store.batch(req).await {
                Ok(res) => DaemonIpcResponse::success(
                    request_id,
                    json!({
                        "subject": res.subject,
                        "mutationId": res.mutation_id,
                        "revision": res.revision,
                        "seq": res.seq,
                        "operationChanges": res.operation_changes,
                        "queueWaitMs": res.queue_wait_ms,
                        "elapsedMs": res.elapsed_ms,
                        "committedAtMs": res.committed_at_ms,
                        "bootEpoch": boot_epoch,
                    }),
                ),
                Err(err) => lens_store_failure(request_id, err),
            }
        }
        "lens.store.receipt" => {
            let req = match serde_json::from_value::<LensReceiptWireRequest>(params) {
                Ok(r) => r,
                Err(err) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid lens.store.receipt params: {err}"),
                    );
                }
            };
            match store.receipt(verified.principal, req.mutation_id).await {
                Ok(receipt) => DaemonIpcResponse::success(
                    request_id,
                    json!({
                        "found": receipt.is_some(),
                        "receipt": receipt,
                        "bootEpoch": boot_epoch,
                    }),
                ),
                Err(err) => lens_store_failure(request_id, err),
            }
        }
        "lens.store.changes" => {
            let req = match serde_json::from_value::<LensChangesWireRequest>(params) {
                Ok(r) => r,
                Err(err) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid lens.store.changes params: {err}"),
                    );
                }
            };
            let limit = req.limit.unwrap_or(100).clamp(1, MAX_LENS_CHANGES_LIMIT);
            let wait_ms = req.wait_ms.unwrap_or(0).min(MAX_LENS_WAIT_MS);

            // Subscribe BEFORE reading so no commit between read and wait can be missed.
            let mut rx = store.subscribe_changes();
            let first = match store
                .changes(
                    verified.principal.clone(),
                    req.subject.clone(),
                    req.after_seq,
                    limit,
                )
                .await
            {
                Ok(page) => page,
                Err(err) => return lens_store_failure(request_id, err),
            };

            if let Some(exp_epoch) = req
                .expected_boot_epoch
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                if !boot_epoch.is_empty() && exp_epoch != boot_epoch {
                    return DaemonIpcResponse::success(
                        request_id,
                        json!({
                            "gap": true,
                            "reason": "boot_epoch_mismatch",
                            "events": [],
                            "nextSeq": first.latest_seq,
                            "latestSeq": first.latest_seq,
                            "currentRevision": first.current_revision,
                            "bootEpoch": boot_epoch,
                        }),
                    );
                }
            }

            if first.gap || !first.events.is_empty() || wait_ms == 0 {
                return DaemonIpcResponse::success(
                    request_id,
                    json!({
                        "gap": first.gap,
                        "reason": first.reason,
                        "events": first.events,
                        "nextSeq": first.next_seq,
                        "latestSeq": first.latest_seq,
                        "currentRevision": first.current_revision,
                        "bootEpoch": boot_epoch,
                    }),
                );
            }

            let Ok(_wait_permit) = lens_waiter_semaphore().clone().try_acquire_owned() else {
                return DaemonIpcResponse::failure(
                    request_id,
                    RpcError {
                        code: codes::COMMAND_QUEUE_FULL,
                        message: "too many concurrent Lens change waiters".into(),
                        data: Some(json!({ "kind": "rate_limited" })),
                    },
                );
            };

            let deadline = Instant::now() + Duration::from_millis(wait_ms);
            loop {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break;
                }
                match tokio::time::timeout(remaining, rx.recv()).await {
                    Ok(Ok(LensChangeSignal::Committed {
                        event,
                        caller_principal,
                        visibility,
                    })) => {
                        if let Some(ref sub) = req.subject {
                            if &event.subject != sub {
                                continue;
                            }
                        }
                        if visibility != LensChangeVisibility::Shared
                            && caller_principal != verified.principal
                        {
                            continue;
                        }
                        break;
                    }
                    Ok(Err(tokio::sync::broadcast::error::RecvError::Lagged(_))) => break,
                    Ok(Err(tokio::sync::broadcast::error::RecvError::Closed)) => break,
                    Err(_) => break,
                }
            }

            match store
                .changes(verified.principal, req.subject, req.after_seq, limit)
                .await
            {
                Ok(page) => DaemonIpcResponse::success(
                    request_id,
                    json!({
                        "gap": page.gap,
                        "reason": page.reason,
                        "events": page.events,
                        "nextSeq": page.next_seq,
                        "latestSeq": page.latest_seq,
                        "currentRevision": page.current_revision,
                        "bootEpoch": boot_epoch,
                    }),
                ),
                Err(err) => lens_store_failure(request_id, err),
            }
        }
        _ => failure(
            request_id,
            codes::METHOD_NOT_FOUND,
            format!("unknown lens.store method: {method}"),
        ),
    }
}
