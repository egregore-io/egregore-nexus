//! T-1866 Slice 2 daemon IPC handlers for plugin-scoped `nexus.db` storage RPCs:
//! - `plugin.db.query`
//! - `plugin.db.execute`
//! - `plugin.db.batch`
//! - `plugin.db.tables`
//!
//! Authentication uses only the boot-scoped `nx_plg_*` bearer credential minted by the daemon on
//! plugin enable (never trusting a caller-supplied plugin id). Every statement runs under
//! `sqlite3_set_authorizer` and `sqlite3_progress_handler`, with writes serialized through the
//! single `PluginDbEngine` core-first writer queue.

use nexus_store::{
    PluginBatchMode, PluginDbError, SqlParam, SqlStatement, PLUGIN_CREDENTIAL_PREFIX,
};
use serde::Deserialize;
use serde_json::{json, Value};

use super::*;

pub(super) fn is_plugin_db_method(method: &str) -> bool {
    matches!(
        method,
        "plugin.db.query"
            | "plugin.db.execute"
            | "plugin.db.batch"
            | "plugin.db.tables"
            | "plugin.db.table_digest"
            | "plugin.db.whoami"
    )
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PluginQueryRequest {
    #[serde(default)]
    plugin_token: Option<String>,
    sql: String,
    #[serde(default)]
    params: Vec<Value>,
    #[serde(default)]
    max_rows: Option<usize>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PluginExecuteRequest {
    #[serde(default)]
    plugin_token: Option<String>,
    sql: String,
    #[serde(default)]
    params: Vec<Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct BatchStmtWire {
    sql: String,
    #[serde(default)]
    params: Vec<Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PluginBatchRequest {
    #[serde(default)]
    plugin_token: Option<String>,
    statements: Vec<BatchStmtWire>,
    #[serde(default)]
    mode: PluginBatchMode,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PluginTablesRequest {
    #[serde(default)]
    plugin_token: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PluginTableDigestRequest {
    #[serde(default)]
    plugin_token: Option<String>,
    table: String,
    columns: Vec<String>,
}

fn resolve_plugin_token(
    param_token: Option<String>,
    caller: Option<&DaemonIpcCaller>,
) -> Result<String, &'static str> {
    if let Some(tok) = param_token.filter(|s| !s.is_empty()) {
        return Ok(tok);
    }
    if let Some(key) = caller
        .and_then(|c| c.client_key.as_deref())
        .filter(|k| k.starts_with(PLUGIN_CREDENTIAL_PREFIX))
    {
        return Ok(key.to_string());
    }
    Err("missing boot-scoped plugin credential (pluginToken or nx_plg_* clientKey)")
}

fn parse_sql_params(raw: &[Value]) -> Result<Vec<SqlParam>, PluginDbError> {
    raw.iter().map(SqlParam::from_json).collect()
}

fn plugin_db_failure(request_id: String, err: PluginDbError) -> DaemonIpcResponse {
    match err {
        PluginDbError::Unauthorized(msg) => failure(request_id, codes::UNAUTHORIZED, msg),
        PluginDbError::Invalid(msg) => failure(request_id, codes::INVALID_PARAMS, msg),
        PluginDbError::AuthorizerDenied { message, denials } => DaemonIpcResponse::failure(
            request_id,
            RpcError {
                code: codes::FORBIDDEN,
                message,
                data: Some(json!({
                    "kind": "authorizer_denied",
                    "denials": denials,
                })),
            },
        ),
        PluginDbError::RateLimited(msg) => DaemonIpcResponse::failure(
            request_id,
            RpcError {
                code: codes::COMMAND_QUEUE_FULL,
                message: msg,
                data: Some(json!({ "kind": "rate_limited" })),
            },
        ),
        PluginDbError::ResourceExhausted(msg) => DaemonIpcResponse::failure(
            request_id,
            RpcError {
                code: codes::COMMAND_QUEUE_FULL,
                message: msg,
                data: Some(json!({ "kind": "resource_exhausted" })),
            },
        ),
        PluginDbError::Timeout(msg) => DaemonIpcResponse::failure(
            request_id,
            RpcError {
                code: codes::INTERNAL_ERROR,
                message: msg,
                data: Some(json!({ "kind": "timeout" })),
            },
        ),
        PluginDbError::Store(msg) => failure(request_id, codes::INTERNAL_ERROR, msg),
    }
}

pub(super) async fn handle_query(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    method: &str,
    params: Value,
) -> DaemonIpcResponse {
    let Some(engine) = state.plugin_db.as_ref() else {
        return failure(
            request_id,
            codes::INTERNAL_ERROR,
            "plugin database engine is not initialized on this daemon",
        );
    };

    match method {
        "plugin.db.query" => {
            let req = match serde_json::from_value::<PluginQueryRequest>(params) {
                Ok(r) => r,
                Err(err) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid plugin.db.query params: {err}"),
                    );
                }
            };
            let token = match resolve_plugin_token(req.plugin_token, caller.as_ref()) {
                Ok(t) => t,
                Err(msg) => return failure(request_id, codes::UNAUTHORIZED, msg),
            };
            let sql_params = match parse_sql_params(&req.params) {
                Ok(p) => p,
                Err(err) => return plugin_db_failure(request_id, err),
            };
            match engine
                .plugin_query(&token, SqlStatement::new(req.sql, sql_params), req.max_rows)
                .await
            {
                Ok(res) => DaemonIpcResponse::success(request_id, json!(res)),
                Err(err) => plugin_db_failure(request_id, err),
            }
        }
        "plugin.db.execute" => {
            let req = match serde_json::from_value::<PluginExecuteRequest>(params) {
                Ok(r) => r,
                Err(err) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid plugin.db.execute params: {err}"),
                    );
                }
            };
            let token = match resolve_plugin_token(req.plugin_token, caller.as_ref()) {
                Ok(t) => t,
                Err(msg) => return failure(request_id, codes::UNAUTHORIZED, msg),
            };
            let sql_params = match parse_sql_params(&req.params) {
                Ok(p) => p,
                Err(err) => return plugin_db_failure(request_id, err),
            };
            match engine
                .plugin_execute(&token, SqlStatement::new(req.sql, sql_params))
                .await
            {
                Ok(res) => DaemonIpcResponse::success(request_id, json!(res)),
                Err(err) => plugin_db_failure(request_id, err),
            }
        }
        "plugin.db.batch" => {
            let req = match serde_json::from_value::<PluginBatchRequest>(params) {
                Ok(r) => r,
                Err(err) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid plugin.db.batch params: {err}"),
                    );
                }
            };
            let token = match resolve_plugin_token(req.plugin_token, caller.as_ref()) {
                Ok(t) => t,
                Err(msg) => return failure(request_id, codes::UNAUTHORIZED, msg),
            };
            let mut statements = Vec::with_capacity(req.statements.len());
            for item in req.statements {
                let sql_params = match parse_sql_params(&item.params) {
                    Ok(p) => p,
                    Err(err) => return plugin_db_failure(request_id, err),
                };
                statements.push(SqlStatement::new(item.sql, sql_params));
            }
            match engine.plugin_batch(&token, statements, req.mode).await {
                Ok(res) => DaemonIpcResponse::success(request_id, json!(res)),
                Err(err) => plugin_db_failure(request_id, err),
            }
        }
        "plugin.db.whoami" => {
            let req = match serde_json::from_value::<PluginTablesRequest>(params) {
                Ok(r) => r,
                Err(err) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid plugin.db.whoami params: {err}"),
                    );
                }
            };
            let token = match resolve_plugin_token(req.plugin_token, caller.as_ref()) {
                Ok(t) => t,
                Err(msg) => return failure(request_id, codes::UNAUTHORIZED, msg),
            };
            match engine.authenticate(&token) {
                Ok(policy) => DaemonIpcResponse::success(
                    request_id,
                    json!({ "pluginId": policy.plugin_id, "prefix": policy.prefix }),
                ),
                Err(err) => plugin_db_failure(request_id, err),
            }
        }
        "plugin.db.tables" => {
            let req = match serde_json::from_value::<PluginTablesRequest>(params) {
                Ok(r) => r,
                Err(err) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid plugin.db.tables params: {err}"),
                    );
                }
            };
            let token = match resolve_plugin_token(req.plugin_token, caller.as_ref()) {
                Ok(t) => t,
                Err(msg) => return failure(request_id, codes::UNAUTHORIZED, msg),
            };
            match engine.plugin_list_tables(&token).await {
                Ok(tables) => DaemonIpcResponse::success(request_id, json!({ "tables": tables })),
                Err(err) => plugin_db_failure(request_id, err),
            }
        }
        "plugin.db.table_digest" => {
            let req = match serde_json::from_value::<PluginTableDigestRequest>(params) {
                Ok(r) => r,
                Err(err) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid plugin.db.table_digest params: {err}"),
                    );
                }
            };
            let token = match resolve_plugin_token(req.plugin_token, caller.as_ref()) {
                Ok(t) => t,
                Err(msg) => return failure(request_id, codes::UNAUTHORIZED, msg),
            };
            match engine
                .plugin_table_digest(&token, &req.table, req.columns)
                .await
            {
                Ok(summary) => DaemonIpcResponse::success(request_id, json!(summary)),
                Err(err) => plugin_db_failure(request_id, err),
            }
        }
        _ => failure(
            request_id,
            codes::METHOD_NOT_FOUND,
            format!("unknown plugin.db method: {method}"),
        ),
    }
}
