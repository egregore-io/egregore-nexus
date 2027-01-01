//! The `nexus` binary entry point — **one binary = daemon + CLI**.
//!
//! `nexus daemon run` runs the always-on hub: it loads [`Config`], initializes tracing, opens +
//! migrates the [`Store`], reaps orphaned harness process groups from the durable runtime process
//! ledger (with a pre-ledger ACP env-scan fallback), builds the wired [`AppState`], and starts the
//! store-backed command worker. The daemon-owned local IPC endpoint is the only production ingress
//! for commands and read views; producers do not open the durable store.
//! `nexus daemon start|stop|restart|status|logs|doctor|install|uninstall` is the
//! operator-facing lifecycle surface. Every **other** subcommand is the agent's deliberate outbound
//! and is routed through [`nexus::cli::run`].
//! Identity is resolved server-side; canonical bus writes still happen through daemon services.

use std::future::Future;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;

use nexus::cli;
use nexus::daemon::AppState;
use nexus_common::{init_tracing, new_session_id, now, Config, NexusError};
use nexus_store::repos::DaemonState;

fn main() -> ExitCode {
    // Configure glibc arena count and mmap threshold BEFORE creating any Tokio worker or blocking
    // threads so every subsequent allocation uses the bounded arena configuration.
    nexus::daemon::memory::configure_process_allocator();

    // The daemon is its own pre-parse arm; every other subcommand is a CLI client call routed
    // through `cli::run`. We dispatch on `argv[1]` but still parse each arm through clap so `--help`
    // works for both `nexus daemon --help` and `nexus <client-cmd> --help`.
    let args: Vec<String> = std::env::args().collect();
    if args.get(1).map(String::as_str) == Some("mux-host") {
        let _ = nexus_common::isolate_child_session_keyring_for_pre_exec();
        init_tracing();
        let runtime = match nexus::daemon::memory::build_tokio_runtime(
            nexus::daemon::memory::ProcessRuntimeMode::MuxHost,
        ) {
            Ok(rt) => rt,
            Err(error) => {
                eprintln!("error: build mux-host runtime: {error}");
                return ExitCode::from(1);
            }
        };
        return runtime.block_on(async move {
            match nexus_mux::run_mux_host_from_args(&args[2..]).await {
                Ok(()) => ExitCode::SUCCESS,
                Err(e) => {
                    eprintln!("error: {e}");
                    ExitCode::from(1)
                }
            }
        });
    }
    if args.get(1).map(String::as_str) == Some("daemon") {
        // Parse through clap so `daemon --help`/bad-args behave correctly (clap exits for --help
        // and parse errors). Bare `nexus daemon` remains foreground-compatible and is equivalent to
        // `nexus daemon run`.
        let daemon = nexus::daemon::lifecycle::DaemonCli::parse().into_daemon_args();
        let is_daemon_run = matches!(
            daemon.command,
            None | Some(nexus::daemon::lifecycle::DaemonCommand::Run)
                | Some(nexus::daemon::lifecycle::DaemonCommand::Start(
                    nexus::daemon::lifecycle::StartArgs {
                        foreground: true,
                        ..
                    },
                ))
        );
        let mode = if is_daemon_run {
            nexus::daemon::memory::ProcessRuntimeMode::Daemon
        } else {
            nexus::daemon::memory::ProcessRuntimeMode::Cli
        };
        let runtime = match nexus::daemon::memory::build_tokio_runtime(mode) {
            Ok(rt) => rt,
            Err(error) => {
                eprintln!("error: build daemon runtime: {error}");
                return ExitCode::from(1);
            }
        };
        let (exit_code, daemon_singleton) = runtime.block_on(async move {
            if let Some(command) = daemon.command {
                if !is_daemon_run {
                    if matches!(
                        &command,
                        nexus::daemon::lifecycle::DaemonCommand::Start(_)
                            | nexus::daemon::lifecycle::DaemonCommand::Restart(_)
                    ) {
                        if let Err(error) = nexus::service_upgrade::repair_npm_services().await {
                            eprintln!("error: npm service upgrade incomplete: {error}");
                            return (ExitCode::from(1), None);
                        }
                    }
                    return (
                        nexus::daemon::lifecycle::run_lifecycle_command(command).await,
                        None,
                    );
                }
            }
            match run_daemon().await {
                Ok(singleton) => (ExitCode::SUCCESS, Some(singleton)),
                Err(e) => {
                    eprintln!("{}", daemon_error_message(e.as_ref()));
                    (ExitCode::from(1), None)
                }
            }
        });
        // Shut down the Tokio runtime (strictly bounded so a stuck blocking I/O thread cannot
        // hang process exit) BEFORE releasing `daemon_singleton`, keeping `daemon.pid` and
        // `daemon.lock` intact until the daemon process is genuinely exiting.
        runtime.shutdown_timeout(Duration::from_secs(2));
        drop(daemon_singleton);
        return exit_code;
    }

    // Only the exact status command belongs to the daemon. Leave worker flags and
    // plugin administration on the existing manifest-authorized path.
    let mut words = args.iter().skip(1).map(String::as_str).filter(|s| *s != "--json");
    let proxy_status = words.next() == Some("proxy") && words.next() == Some("status") && words.next().is_none();
    if !proxy_status {
        if let Some(code) = cli::external_subcommand::try_run_external_subcommand(&args) {
            return code;
        }
    }

    let runtime = match nexus::daemon::memory::build_tokio_runtime(
        nexus::daemon::memory::ProcessRuntimeMode::Cli,
    ) {
        Ok(rt) => rt,
        Err(error) => {
            eprintln!("error: build cli runtime: {error}");
            return ExitCode::from(1);
        }
    };
    runtime.block_on(async move {
        if proxy_status {
            let report = match cli::read_client::ReadClient::from_config().await {
                Ok(client) => client.proxy_health().await,
                Err(error) => Err(error),
            };
            return cli::render::finish(report, args.iter().any(|s| s == "--json"));
        }
        if args.len() == 1 {
            if let Err(error) = nexus::service_upgrade::repair_npm_services().await {
                eprintln!("error: npm service upgrade incomplete: {error}");
                return ExitCode::from(1);
            }
            match nexus::first_run::maybe_setup(&[]).await {
                Ok(true) => return ExitCode::SUCCESS,
                Ok(false) => {}
                Err(error) => {
                    eprintln!("error: {error}");
                    return ExitCode::from(1);
                }
            }
        }
        let cli = cli::parse_cli_with_plugin_help(&nexus_common::resolve_nexus_home());
        // Explicit stop/uninstall/check/doctor paths stay read-only with respect to upgrade startup.
        let repair = !matches!(
            &cli.command,
            cli::Command::Doctor(_)
                | cli::Command::Msg(_)
                | cli::Command::Dm(_)
                | cli::Command::Notify(_)
                | cli::Command::Send(_)
                | cli::Command::Post(_)
                | cli::Command::Publish(_)
                | cli::Command::Reply(_)
                | cli::Command::Status(_)
                | cli::Command::Read(_)
                | cli::Command::Listen(_)
                | cli::Command::Update(nexus::cli::commands::update::UpdateArgs { check: true })
                | cli::Command::Gateway(
                    nexus::cli::commands::gateway::GatewayCmd::Stop(_)
                        | nexus::cli::commands::gateway::GatewayCmd::Uninstall
                )
        );
        if repair {
            if let Err(error) = nexus::service_upgrade::repair_npm_services().await {
                eprintln!("error: npm service upgrade incomplete: {error}");
                return ExitCode::from(1);
            }
        }
        let setup = async {
            if matches!(&cli.command, cli::Command::Doctor(_)) {
                return Ok(());
            }
            if matches!(&cli.command, cli::Command::Launch(_))
                && nexus::first_run::prepare_launch().await?
            {
                return Ok(());
            }
            nexus::first_run::maybe_setup(&args[1..]).await.map(|_| ())
        };
        if let Err(error) = setup.await {
            eprintln!("error: {error}");
            return ExitCode::from(1);
        }
        cli::run(cli).await
    })
}

fn find_executable_in_path(name: &str) -> Option<std::path::PathBuf> {
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        let candidate = dir.join(name);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

fn daemon_error_message(e: &(dyn std::error::Error + 'static)) -> String {
    if e.downcast_ref::<std::io::Error>()
        .is_some_and(|io| io.kind() == std::io::ErrorKind::AlreadyExists)
    {
        e.to_string()
    } else {
        format!("error: {e}")
    }
}

/// Boot the daemon: config -> tracing -> store (open + migrate) -> `AppState` -> command worker.
/// Gateway/CLI/MCP producers write command intents and read store projections.
async fn run_daemon(
) -> Result<nexus::daemon::process_guard::DaemonSingleton, Box<dyn std::error::Error>> {
    let config = Config::load();
    init_tracing();

    let lifecycle_paths = nexus::daemon::lifecycle::DaemonPaths::resolve();
    #[cfg(windows)]
    nexus::daemon::win_pipe_security::ensure_private_dir_win32(&lifecycle_paths.home)
        .map_err(|e| format!("secure nexus home {}: {e}", lifecycle_paths.home.display()))?;
    let logs_dir = nexus_store::nexus_logs_dir(&lifecycle_paths.home);
    let boot_node_id = nexus_common::derive_node_id().unwrap_or_else(|_| "local".into());
    let _logs_db_writer =
        nexus_store::spawn_logs_db_writer(logs_dir.clone(), "daemon", boot_node_id.clone());
    nexus_common::register_structured_log_sink(
        "daemon",
        boot_node_id.clone(),
        _logs_db_writer.sink(),
    );
    tracing::info!(
        target: nexus_common::STRUCTURED_EVENT_TARGET,
        event = "daemon.boot.start",
        outcome = "ok",
        nexus_home = %lifecycle_paths.home.display(),
        logs_db = %nexus_store::nexus_logs_db_path(&lifecycle_paths.home).display(),
        "Nexus daemon starting with unified logs.db sink"
    );
    let mut daemon_binary_changed = false;
    if let Ok(exe_path) = std::env::current_exe() {
        let (snap, changed_prev) =
            nexus_common::check_and_record_binary_snapshot(&logs_dir, "nexus", &exe_path);
        if let Some(prev) = changed_prev {
            daemon_binary_changed = true;
            tracing::warn!(
                target: nexus_common::STRUCTURED_EVENT_TARGET,
                event = "daemon.binary.changed",
                resolved_path = %snap.resolved_path,
                prev_resolved_path = %prev.resolved_path,
                sha256 = snap.sha256.as_deref().unwrap_or(""),
                prev_sha256 = prev.sha256.as_deref().unwrap_or(""),
                "Nexus binary changed on disk since previous boot"
            );
        } else {
            tracing::info!(
                target: nexus_common::STRUCTURED_EVENT_TARGET,
                event = "daemon.binary.snapshot",
                resolved_path = %snap.resolved_path,
                is_symlink = snap.is_symlink,
                sha256 = snap.sha256.as_deref().unwrap_or(""),
                "Nexus binary snapshot recorded"
            );
        }
    }
    // Snapshot well-known harness binaries (including `agy`) at boot to detect unexpected self-replacements.
    for harness_bin in ["agy", "claude", "codex", "opencode", "hermes"] {
        if let Some(found) = find_executable_in_path(harness_bin) {
            let (snap, changed_prev) =
                nexus_common::check_and_record_binary_snapshot(&logs_dir, harness_bin, &found);
            if let Some(prev) = changed_prev {
                tracing::warn!(
                    target: nexus_common::STRUCTURED_EVENT_TARGET,
                    event = "agent.launch.binary_changed",
                    harness = harness_bin,
                    resolved_path = %snap.resolved_path,
                    prev_resolved_path = %prev.resolved_path,
                    sha256 = snap.sha256.as_deref().unwrap_or(""),
                    prev_sha256 = prev.sha256.as_deref().unwrap_or(""),
                    "Harness binary changed on disk since previous boot"
                );
            } else {
                tracing::info!(
                    target: nexus_common::STRUCTURED_EVENT_TARGET,
                    event = "agent.launch.binary_snapshot",
                    harness = harness_bin,
                    resolved_path = %snap.resolved_path,
                    is_symlink = snap.is_symlink,
                    sha256 = snap.sha256.as_deref().unwrap_or(""),
                    "Harness binary snapshot recorded at boot"
                );
            }
        }
    }
    // Claim the local daemon state before binding public surfaces so a second daemon cannot start
    // against the same store and process-owned harness state. Returned to `main` so `daemon.pid`
    // and `daemon.lock` stay on disk until Tokio runtime shutdown completes.
    let state_dir = lifecycle_paths.home.to_string_lossy().to_string();
    let daemon_singleton = nexus::daemon::process_guard::DaemonSingleton::acquire(&state_dir)?;
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    if nexus::daemon::lifecycle::is_default_nexus_home(&lifecycle_paths.home) {
        nexus::service_upgrade::protect_service_upgrade_record(&lifecycle_paths.home)?;
    }
    match nexus_common::derive_node_id() {
        Ok(node_id) => tracing::info!(%node_id, "nexus daemon node identity derived"),
        Err(error) => {
            tracing::error!(%error, "nexus daemon node identity unavailable (peer linking disabled)")
        }
    }
    if let Some(attribution) = nexus::daemon::lifecycle::read_shutdown_attribution(&lifecycle_paths)
    {
        tracing::warn!(%attribution, "daemon shutdown attribution recorded");
    }

    // Opening the daemon store applies the identity/continuity schema and creates a fresh anonymous
    // transport database. No second process opens either authority directly.
    let store = Arc::new(
        nexus::daemon::lifecycle::open_daemon_owned_store_with_lock(&config, &daemon_singleton)
            .await?,
    );
    // Hard cross-NEXUS_HOME isolation guard (T-1943): refuse startup BEFORE reaping PIDs,
    // advancing core_epoch, supervising proxy, or reviving sessions if this DB holds un-scrubbed
    // state belonging to another NEXUS_HOME.
    nexus::daemon::home_isolation::enforce_daemon_home_isolation(&store, &lifecycle_paths.home)
        .await
        .map_err(std::io::Error::other)?;
    let _retention_watch =
        nexus_store::delivery_retention::watch(&store, lifecycle_paths.home.join("retention.json"))
            .await?;
    nexus_store::repos::Topics::new(&store)
        .restore_projection()
        .await?;
    let ledger_sweep = nexus::daemon::process_ledger::reap_runtime_process_ledger(&store).await?;
    if ledger_sweep.candidates > 0 || ledger_sweep.failures > 0 {
        tracing::warn!(
            candidates = ledger_sweep.candidates,
            groups_signalled = ledger_sweep.groups_signalled,
            cleared = ledger_sweep.cleared,
            failures = ledger_sweep.failures,
            "daemon boot swept runtime process groups from durable ledger"
        );
    }
    // Never infer ownership from a host-wide ACP command-line scan.
    let boot_epoch = format!("boot_{}", new_session_id().0.trim_start_matches("s_"));
    DaemonState::new(&store)
        .set_boot_epoch(&boot_epoch, now())
        .await?;
    if daemon_binary_changed {
        DaemonState::new(&store)
            .set_upgrade_boot_epoch(&boot_epoch, now())
            .await?;
    }
    tracing::info!(%boot_epoch, "nexus daemon boot epoch recorded");

    let gateway_stream =
        nexus::daemon::gateway_stream_socket::GatewayStreamPublisher::new_with_projection_config(
            16_384,
            config.gateway_projection,
            boot_epoch.clone(),
        );
    if nexus::daemon::pact_recorder::daemon_recorder_cutover_enabled() {
        // Hold agent_hook supersession across boot until bundled plugins are registered and
        // `reconcile_daemon_pact_recorder` resolves the authoritative PACT recorder state.
        gateway_stream.set_agent_hook_superseded_by_daemon(true);
    }
    let projection_state_resync = gateway_stream.state_resync_notifier();
    let gateway_stream_socket = nexus::daemon::gateway_stream_socket::spawn_gateway_stream_socket(
        store.clone(),
        gateway_stream.clone(),
        boot_epoch.clone(),
    )
    .map_err(|error| {
        tracing::warn!(%error, "gateway stream push socket disabled");
        error
    })
    .ok();
    let hook_decisions_broker =
        nexus::daemon::hook_decisions::HookDecisionBroker::open(&lifecycle_paths.home)?;
    let hook_decision_server = nexus::daemon::hook_decisions::spawn_hook_decision_server(
        hook_decisions_broker.clone(),
        &lifecycle_paths.home,
    )?;
    // Attach the durable hook-decision broker BEFORE `spawn_boot_respawn` runs so adopted headed
    // runtimes receive screen approval tracking, revived app-server runtimes receive brokered
    // approvals, and synchronous hook runtimes find `endpoint.json` immediately on boot.
    // Arm the proxy boot barrier when proxy routing is enabled so adoption and startup revive
    // wait (bounded) for the proxy supervisor to become ready before launching agents (T-1683).
    let wait_for_proxy_boot = nexus::daemon::proxy_control::policy::proxy_enabled_env();
    let state = AppState::wire_pty_for_daemon_boot(
        store.clone(),
        &config,
        Some(gateway_stream.clone()),
        Some(hook_decisions_broker),
        wait_for_proxy_boot,
    );
    let proxy_recorder_feed_shutdown = tokio_util::sync::CancellationToken::new();
    let spawn_proxy_feed = |feeder: nexus::daemon::pact_recorder::PactRecorderFeeder| {
        let adapters = nexus::harness_registry::builtin_model_exchange_adapters();
        let feed_ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let handler = Arc::new(
            nexus::daemon::proxy_control::recorder_feed::AdapterRegistryExchangeHandler::open(
                &lifecycle_paths.home,
                adapters,
            ),
        );
        nexus::daemon::proxy_control::recorder_feed::spawn_proxy_recorder_feed_client(
            nexus::daemon::proxy_control::recorder_feed::ProxyRecorderFeedClientConfig {
                native_sink: state.ws.clone(),
                nexus_home: lifecycle_paths.home.clone(),
                store: store.clone(),
                feeder,
                handler,
                core_events: Some(state.core_events.clone()),
                feed_ready,
                shutdown: proxy_recorder_feed_shutdown.clone(),
            },
        )
    };
    struct ProxyBootSettleGuard<'a>(&'a AppState);
    impl Drop for ProxyBootSettleGuard<'_> {
        fn drop(&mut self) {
            self.0.mark_proxy_boot_settled();
        }
    }
    let proxy_boot_guard = ProxyBootSettleGuard(&state);
    struct PluginBootMigrationsGuard<'a>(&'a AppState);
    impl Drop for PluginBootMigrationsGuard<'_> {
        fn drop(&mut self) {
            self.0.plugin_manager.mark_boot_migrations_settled();
        }
    }
    let plugin_boot_migrations_guard = PluginBootMigrationsGuard(&state);
    // After the Gateway accepts a projection loss boundary, republish durable identities and
    // threads it could no longer receive (T-1004).
    let _projection_state_resync =
        nexus::daemon::projection_state_resync::spawn_projection_state_resync(
            store.clone(),
            Arc::new(state.ws.clone()),
            projection_state_resync,
        );

    // --- Store-backed ingress: producers submit command rows; the daemon executes them. ---
    state.wait_for_runtime_identity_ready().await?;
    if let Err(error) = state.ensure_owner_identity().await {
        tracing::warn!(
            target: "nexus::boot",
            %error,
            "failed to ensure durable human owner identity on boot; will retry lazily"
        );
    }
    if state.is_startup_revive_degraded() {
        tracing::error!(
            target: "nexus::boot",
            degraded_reason = nexus::daemon::app::STARTUP_REVIVE_DEGRADED_PLAN_CAPTURE_FAILED,
            "nexus daemon started in narrow degraded mode; startup revive disabled and recovery witnesses preserved"
        );
    }
    tracing::info!("nexus daemon runtime identity directory restored");
    nexus_store::repos::daemon_state::recover_prompt_receipts(&state.store).await?;
    if let Err(error) = nexus::daemon::workspace_cwd::migrate_legacy_workspace_cwds(
        &state.store,
        state.nexus_home_path(),
        None,
    )
    .await
    {
        tracing::warn!(
            target: "nexus::boot",
            %error,
            "T-1865 legacy workspace cwd migration failed; continuing without modifying legacy rows"
        );
    }
    match nexus_harness_codex::storage::CodexRuntimeStateRepo::new(&state.store)
        .migrate_legacy_synthetic_codex_homes(state.nexus_home_path())
        .await
    {
        Ok(migrated) if migrated > 0 => {
            tracing::info!(
                target: "nexus::boot",
                event = "codex.synthetic_home_migration.complete",
                migrated,
                "migrated legacy synthetic CODEX_HOME rows off runtime/codex-sessions (old dirs left on disk)"
            );
        }
        Ok(_) => {}
        Err(error) => {
            tracing::warn!(
                target: "nexus::boot",
                %error,
                "legacy synthetic CODEX_HOME migration failed; continuing without deleting legacy dirs"
            );
        }
    }
    let daemon_ipc = nexus::daemon::daemon_ipc::spawn_daemon_ipc(
        state.clone(),
        boot_epoch.clone(),
        &lifecycle_paths.home,
    )?;
    // The local desktop can show signing availability even without a Gateway.
    // This projection is never read by the daemon or used as proof of authority.
    let mut notices = state.session_mints.subscribe_owner_notice();
    if std::io::IsTerminal::is_terminal(&std::io::stderr()) {
        if let Some(message) = notices.borrow().message() {
            eprintln!("{message}");
        }
    }
    let status_path = lifecycle_paths.home.join("daemon-keyring-status.json");
    let status_boot = boot_epoch.clone();
    tokio::spawn(async move {
        loop {
            let notice = *notices.borrow_and_update();
            let status = serde_json::json!({
                "daemonBootId": status_boot,
                "ownerNotice": notice,
            });
            let path = status_path.clone();
            let write = tokio::task::spawn_blocking(move || {
                nexus_common::mcp_hub::write_private_file_atomic(&path, &status.to_string())
            });
            if !matches!(write.await, Ok(Ok(()))) {
                tracing::warn!("could not publish local keyring status");
            }
            if notices.changed().await.is_err() {
                break;
            }
        }
    });
    let proc_worker_watcher = nexus::daemon::subagents::spawn_proc_worker_watcher(
        store.clone(),
        state.subagents.clone(),
        nexus::daemon::subagents::DEFAULT_PROC_WORKER_WATCH_INTERVAL,
    );
    tracing::info!(
        endpoint = %daemon_ipc.endpoint().path.display(),
        "nexus daemon local IPC running"
    );
    // Idempotent, resumable, read-only Core message history backfill
    // (`core_thread_messages`, `core_non_thread_messages`, `core_delivery_receipts`) before
    // plugin boot reconciliation and Gateway startup; leaves legacy store untouched for rollback
    // and never blocks daemon startup on legacy history conflicts or unreadable legacy files.
    let legacy_history_path =
        nexus::cli::plugin_registry::legacy_gateway_store_path(state.nexus_home_path());
    if let Some(report) = nexus_store::repos::thread_import::run_boot_legacy_history_import(
        &state.store,
        &legacy_history_path,
    )
    .await
    {
        if !report.already_imported && report.legacy_present && !report.has_warnings() {
            tracing::info!(
                threads = report.threads_verified,
                non_threads = report.non_threads_verified,
                receipts = report.receipts_verified,
                by_kind = ?report.by_kind,
                "imported legacy message history into nexus.db"
            );
        }
    }
    match nexus::cli::plugin_registry::ensure_bundled_plugins_registered(
        state.nexus_home_path(),
        None,
    ) {
        Ok(registered) if !registered.is_empty() => {
            tracing::info!(
                plugins = ?registered,
                "auto-registered bundled nexus plugins on fresh home"
            );
        }
        Ok(_) => {}
        Err(error) => {
            tracing::warn!(
                error = %error.message,
                "failed to auto-register bundled nexus plugins"
            );
        }
    }
    // Fast pre-migration reconcile (<5ms, zero `on-enable` hooks) so any newly bundled `proxy`
    // plugin and its `NEXUS_PLUGIN_DB_TOKEN` are active immediately and `nexus-proxy` can start
    // BEFORE slow plugin `on-enable` hooks (such as `gateway`).
    if let Err(error) = state
        .plugin_manager
        .boot_reconcile_without_migrations()
        .await
    {
        tracing::warn!(
            error = %error.message,
            "pre-proxy plugin reconcile encountered an error"
        );
    }
    let mut mcp_hub_supervisor =
        nexus::daemon::mcp_hub_supervisor::spawn_mcp_hub_supervisor(lifecycle_paths.home.clone());
    if let Some(hub) = mcp_hub_supervisor.as_ref() {
        match hub.wait_initial_ready(Duration::from_secs(10)).await {
            Ok(()) => tracing::info!(
                target: "nexus::mcp_hub",
                "daemon-supervised MCP Hub ready"
            ),
            Err(error) => tracing::warn!(
                target: "nexus::mcp_hub",
                %error,
                "daemon-supervised MCP Hub not ready within boot budget"
            ),
        }
    }
    // Reconcile the daemon-owned PACT recorder AFTER bundled plugins are registered on a fresh
    // home (and before Gateway or agents start) so the very first agent turn records into PACT
    // without requiring a daemon restart.
    state.warn_pending_chat_backups("daemon_started").await;
    state.reconcile_daemon_pact_recorder().await;
    let mut proxy_recorder_feed_task = gateway_stream.daemon_pact_feeder().map(spawn_proxy_feed);
    let pact_recorder_watch_shutdown = tokio_util::sync::CancellationToken::new();
    let pact_recorder_watch_task = {
        let watch_state = state.clone();
        let watch_cancel = pact_recorder_watch_shutdown.clone();
        let mut lifecycle_rx = state.plugin_manager.subscribe_lifecycle_generation();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = watch_cancel.cancelled() => break,
                    changed = lifecycle_rx.changed() => {
                        if changed.is_err() {
                            break;
                        }
                        watch_state.reconcile_daemon_pact_recorder().await;
                    }
                }
            }
        })
    };
    // Start the proxy supervisor BEFORE slow plugin `on-enable` hooks and run `boot_reconcile()`
    // concurrently with initial proxy readiness so a slow `gateway` `on-enable` hook never blocks
    // proxy startup or triggers headed-session respawns on binary upgrade (8.3.71.1).
    let proxy_boot_fut = async {
        let _settle_guard = proxy_boot_guard;
        match nexus::daemon::proxy_control::supervisor::spawn_proxy_supervisor(state.clone()).await
        {
            Ok(Some(mut handle)) => {
                let ready = handle.wait_initial_ready(Duration::from_secs(10)).await;
                let (control_port, model_port) = handle
                    .provisioned_for(handle.primary_slot())
                    .map(|p| (p.control_port, p.model_port))
                    .unwrap_or((0, 0));
                tracing::info!(
                    target: "nexus::proxy",
                    ready = ready.is_ok(),
                    error = ready.as_ref().err().map(String::as_str).unwrap_or(""),
                    control_port,
                    model_port,
                    "nexus daemon proxy supervisor started"
                );
                Some(handle)
            }
            Ok(None) => None,
            Err(error) => {
                tracing::warn!(
                    target: "nexus::proxy",
                    %error,
                    "nexus daemon proxy supervisor unavailable; agents will launch directly"
                );
                None
            }
        }
    };
    let plugin_reconcile_fut = async {
        let _migrations_guard = plugin_boot_migrations_guard;
        match state.plugin_manager.boot_reconcile().await {
            Ok(report) => {
                tracing::info!(
                    loaded = ?report.loaded_plugins,
                    migrated = ?report.migrated_plugins,
                    skipped = report.skipped_plugins.len(),
                    cleared_volatile_rows = report.cleared_volatile_rows,
                    "post-IPC plugin boot reconciliation complete"
                );
            }
            Err(error) => {
                tracing::warn!(
                    error = %error.message,
                    "post-IPC plugin boot reconciliation encountered an error"
                );
            }
        }
        // Use the activated provider credential before releasing the launch fence.
        if let Err(error) =
            nexus::daemon::account_launch::reconcile_upgrade_binding_parity_via_provider(
                state.nexus_home_path(),
                &state.store,
                &state.plugin_manager,
            )
            .await
        {
            tracing::warn!(
                %error,
                "upgrade binding parity reconcile via accounts.provider encountered an error"
            );
        }
    };
    let (proxy_supervisor, ()) = tokio::join!(proxy_boot_fut, plugin_reconcile_fut);
    state.reconcile_daemon_pact_recorder().await;
    if proxy_recorder_feed_task.is_none() {
        proxy_recorder_feed_task = gateway_stream.daemon_pact_feeder().map(spawn_proxy_feed);
    }
    if mcp_hub_supervisor.is_none() {
        mcp_hub_supervisor = nexus::daemon::mcp_hub_supervisor::spawn_mcp_hub_supervisor(
            lifecycle_paths.home.clone(),
        );
        if let Some(hub) = mcp_hub_supervisor.as_ref() {
            if let Err(error) = hub.wait_initial_ready(Duration::from_secs(10)).await {
                tracing::warn!(
                    target: "nexus::mcp_hub",
                    %error,
                    "daemon-supervised MCP Hub not ready after plugin boot reconcile"
                );
            }
        }
    }
    let gateway_supervisor = nexus::daemon::gateway_supervisor::spawn_gateway_supervisor(
        lifecycle_paths.home.clone(),
        state.gateway_supervisor_status.clone(),
    );
    // T-1923 Slice 3: trigger idempotent one-time MCP Hub grant migration (`AllowLocal -> explicit
    // local * Allow + DenyAll in Log-Only mode`) asynchronously without blocking daemon startup.
    {
        let migration_state = state.clone();
        tokio::spawn(async move {
            migration_state
                .migrate_mcp_hub_grants_to_deny_all_log_only()
                .await;
        });
    }
    let command_worker = nexus::daemon::command_worker::spawn(state.clone());
    tracing::info!("nexus daemon command worker running");

    // A daemon restart must preserve headed harness terminals. Existing tmux/app-server processes
    // are durable runtime attachments; boot revive/rebind reconciles liveness instead of treating
    // restart as a destructive lifecycle command.
    tokio::select! {
        _ = shutdown_signal() => {},
        _ = state.wait_for_shutdown_request() => {},
    }
    // Single shared <5s shutdown deadline across every graceful teardown phase so worst-case
    // daemon restart stays strictly within 5s even if IPC, command lanes, or a transport is
    // wedged (phases 1-5 cap sum: 1.00 + 0.75 + 1.50 + 1.00 + 0.35 = 4.60s, leaving 0.40s for
    // finalize_shutdown).
    let shutdown_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let remaining_until = |deadline: tokio::time::Instant| {
        deadline.saturating_duration_since(tokio::time::Instant::now())
    };
    // Arm shutdown unconditionally BEFORE the bounded `begin_shutdown` await so a timeout waiting
    // on `store.write_lock()` can never skip setting `command_worker_shutting_down`.
    state.arm_command_worker_shutdown();
    let begin_budget = remaining_until(shutdown_deadline).min(Duration::from_millis(1_000));
    if tokio::time::timeout(
        begin_budget,
        nexus::daemon::command_worker::begin_shutdown(&state),
    )
    .await
    .is_err()
    {
        tracing::warn!("nexus daemon begin_shutdown exceeded budget; proceeding with teardown");
    }
    // Stop accepting fresh IPC and hook-decision connections and stop the worker watcher
    // concurrently within the shared budget.
    let server_budget = remaining_until(shutdown_deadline).min(Duration::from_millis(750));
    let stop_proc_workers = tokio::time::timeout(server_budget, proc_worker_watcher.shutdown());
    let (_, _, watcher_stopped) = tokio::join!(
        daemon_ipc.shutdown_with_budget(server_budget),
        hook_decision_server.shutdown_with_budget(server_budget),
        stop_proc_workers,
    );
    if watcher_stopped.is_err() {
        tracing::warn!("nexus daemon worker watcher exceeded shutdown budget");
    }
    let drain_deadline =
        shutdown_deadline.min(tokio::time::Instant::now() + Duration::from_millis(1_500));
    match drain_command_worker(
        command_worker,
        nexus::daemon::command_worker::wait_for_active_turns(&state),
        drain_deadline,
    )
    .await
    {
        CommandDrainOutcome::Drained => {
            tracing::info!("nexus daemon command lanes drained for shutdown")
        }
        CommandDrainOutcome::WorkerFailed(error) => {
            tracing::warn!(%error, "nexus daemon command worker ended abnormally during shutdown")
        }
        CommandDrainOutcome::TimedOut => {
            tracing::warn!("nexus daemon command drain timed out; cancelling ambiguous work");
        }
    }
    tracing::info!("nexus daemon tearing down recorded transports for shutdown");
    let teardown_budget = remaining_until(shutdown_deadline)
        .saturating_sub(Duration::from_millis(650))
        .min(Duration::from_millis(1_000));
    let transports = match tokio::time::timeout(
        teardown_budget,
        state.teardown_owned_transports_for_shutdown(),
    )
    .await
    {
        Ok(count) => count,
        Err(_) => {
            tracing::warn!("nexus daemon transport teardown exceeded remaining shutdown budget");
            0
        }
    };
    tracing::info!(
        transports,
        "nexus daemon transport teardown attempts complete"
    );
    if let Some(gateway_supervisor) = gateway_supervisor {
        let gw_budget = remaining_until(shutdown_deadline)
            .saturating_sub(Duration::from_millis(450))
            .min(Duration::from_millis(500));
        gateway_supervisor.shutdown_with_budget(gw_budget).await;
    }
    if let Some(proxy_supervisor) = proxy_supervisor {
        let proxy_budget = remaining_until(shutdown_deadline)
            .saturating_sub(Duration::from_millis(450))
            .min(Duration::from_millis(500));
        proxy_supervisor.shutdown_with_budget(proxy_budget).await;
    }
    if let Some(mcp_hub_supervisor) = mcp_hub_supervisor {
        let hub_budget = remaining_until(shutdown_deadline)
            .saturating_sub(Duration::from_millis(425))
            .min(Duration::from_millis(500));
        mcp_hub_supervisor.shutdown_with_budget(hub_budget).await;
    }
    // Terminate supervised plugin workers (and abort their stderr drain tasks) before runtime
    // shutdown so Windows child pipe readers never deadlock `Runtime::drop`.
    let plugin_worker_budget = remaining_until(shutdown_deadline)
        .saturating_sub(Duration::from_millis(400))
        .min(Duration::from_millis(500));
    let stopped_workers = state
        .plugin_runtime
        .workers()
        .stop_all_workers_with_budget(plugin_worker_budget)
        .await;
    tracing::info!(
        stopped_workers,
        "nexus daemon stopped supervised plugin workers for shutdown"
    );
    // Managed offline still needs model admission during transport teardown; stay strictly within
    // the shared 5s deadline while reserving 400ms for `finalize_shutdown`.
    let model_budget = remaining_until(shutdown_deadline)
        .saturating_sub(Duration::from_millis(400))
        .min(Duration::from_millis(350));
    let model_result = state.drain_model_reporting_for_shutdown(model_budget).await;
    proxy_recorder_feed_shutdown.cancel();
    if let Some(feed_task) = proxy_recorder_feed_task {
        let _ = tokio::time::timeout(Duration::from_millis(500), feed_task).await;
    }
    pact_recorder_watch_shutdown.cancel();
    let _ = pact_recorder_watch_task.await;
    state.shutdown_daemon_pact_recorder().await;
    finalize_shutdown(
        model_result,
        nexus::daemon::lifecycle::reap_claimed_command_intents(&store),
        || {
            drop(gateway_stream_socket);
            if let Some(plugin_db) = state.plugin_db.as_ref() {
                plugin_db.shutdown_read_pool();
            }
        },
        nexus::daemon::lifecycle::checkpoint_wal(&store),
    )
    .await?;
    Ok(daemon_singleton)
}

#[derive(Debug)]
enum CommandDrainOutcome {
    Drained,
    WorkerFailed(tokio::task::JoinError),
    TimedOut,
}

/// Join the worker once, then spend only the remaining drain deadline on active turns.
/// A timeout after the join must not poll the consumed `JoinHandle` again. Only a join that
/// timed out still owns an unconsumed handle to abort and reap; native turns are not killed.
async fn drain_command_worker<F>(
    mut worker: tokio::task::JoinHandle<()>,
    active_turns: F,
    deadline: tokio::time::Instant,
) -> CommandDrainOutcome
where
    F: Future<Output = ()>,
{
    let worker_result = match tokio::time::timeout_at(deadline, &mut worker).await {
        Ok(result) => result,
        Err(_) => {
            worker.abort();
            let _ = worker.await;
            return CommandDrainOutcome::TimedOut;
        }
    };
    if tokio::time::timeout_at(deadline, active_turns)
        .await
        .is_err()
    {
        if let Err(error) = worker_result {
            tracing::warn!(%error, "nexus daemon command worker ended abnormally before active-turn drain timed out");
        }
        return CommandDrainOutcome::TimedOut;
    }
    match worker_result {
        Ok(()) => CommandDrainOutcome::Drained,
        Err(error) => CommandDrainOutcome::WorkerFailed(error),
    }
}

/// Finish normal Result-error paths without skipping later cleanup. Cancellation or panic of
/// this helper is not a cleanup guarantee. Model tasks outlive a canceled waiter only while the
/// runtime remains alive.
async fn finalize_shutdown<R, D, C>(
    model_result: Result<(), NexusError>,
    reap: R,
    release_stream: D,
    checkpoint: C,
) -> Result<u64, NexusError>
where
    R: Future<Output = Result<u64, NexusError>>,
    D: FnOnce(),
    C: Future<Output = Result<(), NexusError>>,
{
    match &model_result {
        Ok(()) => tracing::info!("nexus daemon model reporting drained for shutdown"),
        Err(error) => {
            tracing::warn!(%error, "nexus daemon model reporting drain failed during shutdown")
        }
    }
    tracing::info!("nexus daemon draining command lanes for shutdown");
    let reap_result = reap.await;
    if let Ok(reaped) = &reap_result {
        tracing::info!(
            reaped,
            "nexus daemon reaped in-flight command intents for shutdown"
        );
    }
    release_stream();
    // A failed final checkpoint remains warning-only (#29), including when an earlier phase
    // failed. Retain model/reaper causes until every normal-result cleanup has been attempted.
    if let Err(error) = checkpoint.await {
        tracing::warn!(%error, "final WAL checkpoint failed during shutdown");
    }
    match (model_result, reap_result) {
        (Ok(()), result) => result,
        (Err(model), Ok(_)) => Err(model),
        (Err(model), Err(reap)) => Err(NexusError::Internal(format!(
            "model reporting drain failed: {model}; command-intent reaping failed: {reap}"
        ))),
    }
}

/// Resolve when the process receives a shutdown signal: Ctrl-C (SIGINT) or, on Unix, SIGTERM (what
/// `kill <pid>` sends). Lifecycle stop/restart routes through this path and then tears down every
/// recorded daemon-owned transport before final WAL/discovery cleanup.
async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        use tokio::signal::unix::{signal, SignalKind};
        match signal(SignalKind::terminate()) {
            Ok(mut s) => {
                s.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {}
        _ = term => {}
    }
}

#[cfg(test)]
#[path = "../tests/unit/main_entrypoint.rs"]
mod main_entrypoint_contracts;
