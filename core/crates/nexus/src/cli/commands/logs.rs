//! `nexus logs` — query, filter, tail, archive, and inspect the canonical event catalog
//! against `$NEXUS_HOME/logs/logs.db` (T-1414, D-95).

use std::process::ExitCode;
use std::time::Duration;

use clap::Args;
use nexus_common::{
    now, parse_time_spec, resolve_nexus_home, LogLevel, LogOutcome, StructuredLogRecord,
    DEFAULT_LOG_ARCHIVE_DAYS, EVENT_CATALOG,
};
use nexus_store::{
    append_emergency_spool, nexus_logs_db_path, nexus_logs_dir, retention_failure_log_record,
    retention_log_record, LogQuery, LogRetentionConfig, LogsDb,
};

#[derive(Args, Debug, Clone)]
pub struct LogsArgs {
    /// Filter by agent name or durable agent ID (e.g. `vector`).
    #[arg(long)]
    pub agent: Option<String>,

    /// Filter by dotted event name or glob pattern (repeatable, e.g. `recording.*`).
    #[arg(long = "event", short = 'e')]
    pub events: Vec<String>,

    /// Minimum severity level: debug | info | warn | error.
    #[arg(long, short = 'l')]
    pub level: Option<String>,

    /// Show logs since a relative duration (`10m`, `2h`, `7d`) or ISO-8601 UTC timestamp.
    #[arg(long)]
    pub since: Option<String>,

    /// Show logs up to a relative duration or ISO-8601 UTC timestamp.
    #[arg(long)]
    pub until: Option<String>,

    /// Filter by end-to-end `trace_id` (`tr_...`).
    #[arg(long)]
    pub trace: Option<String>,

    /// Filter by `client_message_id` (correlates with T-1422 / T-1456 delivery).
    #[arg(long = "message")]
    pub client_message_id: Option<String>,

    /// Filter by component (`daemon`, `gateway`, `proxy`, `recorder`, `accounts`, `cli`, `installer`, `lens.*`).
    #[arg(long = "component", short = 'c')]
    pub components: Vec<String>,

    /// Filter by outcome (`ok`, `fail`, `retry`, `skip`, `held`, `timeout`, `cancelled`).
    #[arg(long)]
    pub outcome: Option<String>,

    /// Case-insensitive substring search across summary, event, error, and data.
    #[arg(long)]
    pub search: Option<String>,

    /// Maximum rows to return (default 200).
    #[arg(short = 'n', long, default_value_t = 200)]
    pub limit: usize,

    /// Follow live log entries as they arrive in `logs.db`.
    #[arg(short = 'f', long)]
    pub follow: bool,

    /// Print the canonical dotted event catalog and exit.
    #[arg(long)]
    pub catalog: bool,

    /// Run 30-day archive compaction now and print stats.
    #[arg(long)]
    pub archive_now: bool,

    /// Run tiered log retention now (default: 3d debug/info, 30d warn/error) with incremental vacuum.
    #[arg(long)]
    pub prune_now: bool,

    /// Retention window in days for `debug`/`info` logs when running `--prune-now` (default 3 or `NEXUS_LOG_RETENTION_DAYS`).
    #[arg(long)]
    pub info_retention_days: Option<u64>,

    /// Retention window in days for `warn`/`error` logs when running `--prune-now` (default 30 or `NEXUS_LOG_WARN_ERROR_RETENTION_DAYS`).
    #[arg(long)]
    pub warn_error_retention_days: Option<u64>,

    /// Retention window in days when running `--archive-now` (default 30).
    #[arg(long, default_value_t = DEFAULT_LOG_ARCHIVE_DAYS)]
    pub retention_days: u64,

    /// Get or set the unified Nexus + Lens log verbosity (`errors` | `everything` | `default`).
    #[command(subcommand)]
    pub command: Option<LogsSubcommand>,
}

#[derive(clap::Subcommand, Debug, Clone)]
pub enum LogsSubcommand {
    /// Show or update the unified log verbosity setting (`errors` | `everything` | `default`).
    Level {
        /// New mode: `errors`, `everything`, or `default` (clears override back to channel default).
        mode: Option<String>,
    },
}

enum LogsIpcError {
    /// Daemon IPC endpoint is absent or refusing connections (genuinely offline).
    Offline(String),
    /// Daemon answered with an error/refusal, or caller/protocol validation failed.
    Remote(String),
}

async fn call_logs_settings_ipc(
    nexus_home: &std::path::Path,
    method: &str,
    params: serde_json::Value,
) -> Result<serde_json::Value, LogsIpcError> {
    let caller = crate::cli::read_client::ambient_daemon_ipc_caller()
        .map_err(|err| LogsIpcError::Remote(err.message))?;
    let req = nexus_contracts::DaemonIpcRequest {
        version: nexus_contracts::DAEMON_IPC_PROTOCOL_VERSION,
        request_id: uuid::Uuid::new_v4().to_string(),
        token: String::new(),
        caller: Some(caller),
        call: nexus_contracts::DaemonIpcCall::Query {
            method: method.to_string(),
            params,
        },
    };
    let resp = crate::daemon::daemon_ipc::call_daemon_ipc(
        nexus_home,
        req,
        std::time::Duration::from_secs(5),
    )
    .await
    .map_err(|err| {
        if matches!(
            err.kind(),
            std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
        ) {
            LogsIpcError::Offline(err.to_string())
        } else {
            LogsIpcError::Remote(err.to_string())
        }
    })?;
    if let Some(err) = resp.error {
        return Err(LogsIpcError::Remote(err.message));
    }
    resp.result
        .ok_or_else(|| LogsIpcError::Remote(format!("empty daemon IPC response for '{method}'")))
}

async fn run_level(mode: Option<String>, json_output: bool) -> ExitCode {
    let nexus_home = resolve_nexus_home();
    if let Some(raw) = mode {
        let lower = raw.trim().to_ascii_lowercase();
        let norm = if matches!(lower.as_str(), "default" | "reset" | "channel") {
            "default".to_string()
        } else if let Some(parsed) = nexus_common::LogMode::parse(&lower) {
            parsed.as_str().to_string()
        } else {
            eprintln!("nexus logs level: invalid mode '{raw}' (expected errors|everything|default)");
            return ExitCode::from(2);
        };
        let (payload, offline_pending) = match call_logs_settings_ipc(
            &nexus_home,
            "local.logs.settings.set",
            serde_json::json!({ "mode": norm }),
        )
        .await
        {
            Ok(val) => (val, false),
            Err(LogsIpcError::Remote(msg)) => {
                eprintln!("nexus logs level: daemon refused change: {msg}");
                return ExitCode::FAILURE;
            }
            Err(LogsIpcError::Offline(_)) => {
                let override_mode = if norm == "default" {
                    None
                } else {
                    nexus_common::LogMode::parse(&norm)
                };
                if let Err(err) = nexus_common::persist_log_mode(&nexus_home, override_mode) {
                    eprintln!("nexus logs level: failed to persist setting: {err}");
                    return ExitCode::FAILURE;
                }
                let (effective, source, channel) =
                    nexus_common::resolve_effective_log_mode(&nexus_home);
                (
                    serde_json::json!({
                        "mode": effective.as_str(),
                        "source": source,
                        "channel": channel,
                        "version": env!("CARGO_PKG_VERSION"),
                        "liveApplied": false,
                        "pendingRestart": true,
                    }),
                    true,
                )
            }
        };
        if json_output {
            println!(
                "{}",
                serde_json::to_string_pretty(&payload).unwrap_or_else(|_| "{}".into())
            );
        } else if offline_pending {
            println!(
                "log level: {} (source: {}, channel: {}, daemon offline; pending next start)",
                payload["mode"].as_str().unwrap_or("unknown"),
                payload["source"].as_str().unwrap_or("unknown"),
                payload["channel"].as_str().unwrap_or("unknown"),
            );
        } else {
            println!(
                "log level: {} (source: {}, channel: {})",
                payload["mode"].as_str().unwrap_or("unknown"),
                payload["source"].as_str().unwrap_or("unknown"),
                payload["channel"].as_str().unwrap_or("unknown"),
            );
        }
        return ExitCode::SUCCESS;
    }
    let (payload, offline) = match call_logs_settings_ipc(
        &nexus_home,
        "local.logs.settings.get",
        serde_json::json!({}),
    )
    .await
    {
        Ok(val) => (val, false),
        Err(LogsIpcError::Remote(msg)) => {
            eprintln!("nexus logs level: daemon refused query: {msg}");
            return ExitCode::FAILURE;
        }
        Err(LogsIpcError::Offline(_)) => {
            let (effective, source, channel) =
                nexus_common::resolve_effective_log_mode(&nexus_home);
            (
                serde_json::json!({
                    "mode": effective.as_str(),
                    "source": source,
                    "channel": channel,
                    "version": env!("CARGO_PKG_VERSION"),
                    "daemonOffline": true,
                }),
                true,
            )
        }
    };
    if json_output {
        println!(
            "{}",
            serde_json::to_string_pretty(&payload).unwrap_or_else(|_| "{}".into())
        );
    } else if offline {
        println!(
            "log level: {} (source: {}, channel: {}, daemon offline)",
            payload["mode"].as_str().unwrap_or("unknown"),
            payload["source"].as_str().unwrap_or("unknown"),
            payload["channel"].as_str().unwrap_or("unknown"),
        );
    } else {
        println!(
            "log level: {} (source: {}, channel: {})",
            payload["mode"].as_str().unwrap_or("unknown"),
            payload["source"].as_str().unwrap_or("unknown"),
            payload["channel"].as_str().unwrap_or("unknown"),
        );
    }
    ExitCode::SUCCESS
}

pub async fn run(args: LogsArgs, json_output: bool) -> ExitCode {
    if let Some(LogsSubcommand::Level { mode }) = args.command {
        return run_level(mode, json_output).await;
    }
    if args.catalog {
        if json_output {
            println!(
                "{}",
                serde_json::to_string_pretty(&EVENT_CATALOG).unwrap_or_else(|_| "[]".into())
            );
        } else {
            for entry in EVENT_CATALOG {
                println!(
                    "{:<34} {:<11} {:<6} {}",
                    entry.event, entry.component, entry.default_level, entry.description
                );
            }
        }
        return ExitCode::SUCCESS;
    }

    let min_level = match args.level.as_deref() {
        Some(raw) => match LogLevel::parse(raw) {
            Some(lvl) => Some(lvl),
            None => {
                eprintln!("nexus logs: invalid --level '{raw}' (expected debug|info|warn|error)");
                return ExitCode::from(2);
            }
        },
        None => None,
    };

    let outcome = match args.outcome.as_deref() {
        Some(raw) => match LogOutcome::parse(raw) {
            Some(o) => Some(o),
            None => {
                eprintln!(
                    "nexus logs: invalid --outcome '{raw}' (expected ok|fail|retry|skip|held|timeout|cancelled)"
                );
                return ExitCode::from(2);
            }
        },
        None => None,
    };

    let current_ms = now();
    let since_ms = match args.since.as_deref() {
        Some(raw) => match parse_time_spec(raw, current_ms) {
            Ok(ts) => Some(ts),
            Err(err) => {
                eprintln!("nexus logs: invalid --since: {err}");
                return ExitCode::from(2);
            }
        },
        None => None,
    };
    let until_ms = match args.until.as_deref() {
        Some(raw) => match parse_time_spec(raw, current_ms) {
            Ok(ts) => Some(ts),
            Err(err) => {
                eprintln!("nexus logs: invalid --until: {err}");
                return ExitCode::from(2);
            }
        },
        None => None,
    };

    let nexus_home = resolve_nexus_home();
    let logs_dir = nexus_logs_dir(&nexus_home);
    let db_path = nexus_logs_db_path(&nexus_home);

    let db = match LogsDb::open(&db_path).await {
        Ok(db) => db,
        Err(err) => {
            if args.prune_now {
                let rec = retention_failure_log_record(
                    "cli",
                    "local",
                    "open_failed",
                    &format!("could not open {}: {err}", db_path.display()),
                );
                let _ = append_emergency_spool(&logs_dir, "cli", &[rec]);
            }
            eprintln!("nexus logs: could not open {}: {err}", db_path.display());
            return ExitCode::FAILURE;
        }
    };

    // Always drain any emergency spool lines so boot/crash/installer events show immediately.
    let _ = db.drain_spools(&logs_dir).await;

    if args.prune_now {
        let mut cfg = LogRetentionConfig::from_env();
        if let Some(days) = args.info_retention_days {
            cfg.retention_days = days;
        }
        if let Some(days) = args.warn_error_retention_days {
            cfg.warn_error_retention_days = days;
        }
        cfg = cfg.normalized();
        match db.enforce_retention(&logs_dir, &cfg, now()).await {
            Ok(stats) => {
                let (mode, _, _) = nexus_common::resolve_effective_log_mode(&nexus_home);
                if mode == nexus_common::LogMode::Everything {
                    let rec = retention_log_record("cli", "local", &stats);
                    if db.insert_batch(std::slice::from_ref(&rec)).await.is_err() {
                        let _ = append_emergency_spool(&logs_dir, "cli", &[rec]);
                    }
                }
                if let Some(warn) = &stats.auto_vacuum_warning {
                    eprintln!("nexus logs: warning: {warn}");
                }
                if json_output {
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&stats).unwrap_or_else(|_| "{}".into())
                    );
                } else {
                    println!(
                        "Pruned {} rows ({} debug/info >{}d, {} warn/error >{}d), archived {}, reclaimed {} pages ({} -> {} bytes){}.",
                        stats.deleted_total_rows,
                        stats.deleted_info_debug_rows,
                        stats.retention_days,
                        stats.deleted_warn_error_rows,
                        stats.warn_error_retention_days,
                        stats.archived_rows,
                        stats.pages_reclaimed,
                        stats.db_bytes_before,
                        stats.db_bytes_after,
                        if stats.has_more { " [more rows pending; re-run to continue]" } else { "" },
                    );
                }
                return ExitCode::SUCCESS;
            }
            Err(err) => {
                let rec = retention_failure_log_record("cli", "local", "retention_failed", &err);
                if db.insert_batch(std::slice::from_ref(&rec)).await.is_err() {
                    let _ = append_emergency_spool(&logs_dir, "cli", &[rec]);
                }
                eprintln!("nexus logs: prune failed: {err}");
                return ExitCode::FAILURE;
            }
        }
    }

    if args.archive_now {
        match db
            .archive_older_than(&logs_dir, args.retention_days, now())
            .await
        {
            Ok(stats) => {
                if json_output {
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&stats).unwrap_or_else(|_| "{}".into())
                    );
                } else {
                    println!(
                        "Archived {} rows (deleted {} rows older than {}d) into {} file(s).",
                        stats.archived_rows,
                        stats.deleted_rows,
                        args.retention_days,
                        stats.archive_files.len()
                    );
                }
                return ExitCode::SUCCESS;
            }
            Err(err) => {
                eprintln!("nexus logs: archive failed: {err}");
                return ExitCode::FAILURE;
            }
        }
    }

    let mut query = LogQuery {
        agent: args.agent.clone(),
        events: args.events.clone(),
        min_level,
        since_ms,
        until_ms,
        trace_id: args.trace.clone(),
        client_message_id: args.client_message_id.clone(),
        components: args.components.clone(),
        outcome,
        search: args.search.clone(),
        after_id: None,
        limit: args.limit,
        ascending: false,
    };

    let mut rows = match db.query(&query).await {
        Ok(rows) => rows,
        Err(err) => {
            eprintln!("nexus logs: query failed: {err}");
            return ExitCode::FAILURE;
        }
    };
    // Display chronologically (oldest -> newest) for natural reading & follow tailing.
    rows.reverse();

    let mut last_id = 0i64;
    for rec in &rows {
        if let Some(id) = rec.id {
            last_id = last_id.max(id);
        }
        print_record(rec, json_output);
    }

    if !args.follow {
        return ExitCode::SUCCESS;
    }

    query.ascending = true;
    query.limit = 200;
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                return ExitCode::SUCCESS;
            }
            _ = tokio::time::sleep(Duration::from_millis(400)) => {
                let _ = db.drain_spools(&logs_dir).await;
                query.after_id = Some(last_id);
                if let Ok(next_rows) = db.query(&query).await {
                    for rec in &next_rows {
                        if let Some(id) = rec.id {
                            last_id = last_id.max(id);
                        }
                        print_record(rec, json_output);
                    }
                }
            }
        }
    }
}

fn print_record(rec: &StructuredLogRecord, json_output: bool) {
    if json_output {
        if let Ok(line) = serde_json::to_string(rec) {
            println!("{line}");
        }
        return;
    }
    let level = rec.level.as_str().to_ascii_uppercase();
    let mut meta: Vec<String> = Vec::new();
    if let Some(agent) = rec.agent.as_deref() {
        meta.push(format!("agent={agent}"));
    }
    if let Some(trace) = rec.trace_id.as_deref() {
        meta.push(format!("trace={trace}"));
    }
    if let Some(outcome) = rec.outcome {
        meta.push(format!("outcome={}", outcome.as_str()));
    }
    if let Some(dur) = rec.duration_ms {
        meta.push(format!("{dur}ms"));
    }
    let meta_str = if meta.is_empty() {
        String::new()
    } else {
        format!(" [{}]", meta.join(" "))
    };
    println!(
        "{} {:<5} {:<10} {:<30} {}{}",
        rec.ts, level, rec.component, rec.event, rec.summary, meta_str
    );
    if let Some(err) = rec.error.as_ref() {
        let mut details = vec![format!("error={}", err.message)];
        if let Some(code) = err.exit_code {
            details.push(format!("exit_code={code}"));
        }
        if let Some(sig) = err.signal.as_deref() {
            details.push(format!("signal={sig}"));
        }
        if let Some(status) = err.http_status {
            details.push(format!("http={status}"));
        }
        println!("  {}", details.join(" "));
        if let Some(tail) = err.stderr_tail.as_deref().filter(|s| !s.is_empty()) {
            for line in tail.lines().take(12) {
                println!("    stderr: {line}");
            }
        }
    }
}
