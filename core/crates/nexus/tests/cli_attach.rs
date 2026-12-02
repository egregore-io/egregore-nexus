//! `nexus attach` is a viewer: it must never launch, revive or resume a runtime (T-69).

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use nexus::cli::commands::attach::{self, attach_refusal_message, AttachArgs};
use nexus::cli::read_client::ReadClient;
use nexus::cli::store_client::StoreClient;
use nexus::daemon::AppState;
use nexus_common::Config;
use nexus_contracts::{codes, ContractError, Kind, Presence, RegisterRequest, SessionId, Tier};
use nexus_harness_codex::storage::{CodexRuntimeLaunch, CodexRuntimeStateRepo};
use nexus_store::repos::Sessions;
use nexus_store::Store;

async fn state() -> AppState {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store, &Config::default());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");
    state
}

fn store_client(store: Arc<Store>) -> StoreClient {
    StoreClient::from_store_with_caller_for_tests(
        store,
        "operator",
        "default",
        Some("ck_operator".into()),
        Tier::Admin,
        Kind::Human,
    )
}

fn read_client(store: Arc<Store>) -> ReadClient {
    ReadClient::from_store_with_caller_for_tests(
        store,
        "operator",
        "default",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    )
}

async fn command_count(store: &Store) -> usize {
    let mut rows = store
        .conn
        .query("SELECT COUNT(*) FROM command_intents", ())
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();
    row.get::<i64>(0).unwrap() as usize
}

/// A stopped headed Codex runtime with a stored native thread: fully revivable, so the old
/// attach path would have submitted a `harness.launch` for it.
async fn seed_stopped_revivable_codex(state: &AppState, name: &str) -> SessionId {
    let registered = state
        .identity
        .register(RegisterRequest {
            agent_id: None,
            name: Some(name.into()),
            harness: nexus_contracts::HarnessId::new("codex").unwrap(),
            harness_session_id: "hs_ck_codex".into(),
            project: "default".into(),
            client_key: "ck_codex".into(),
            runtime_credential: None,
            tier: Tier::Agent,
            kind: Some(Kind::Agent),
            locality: Default::default(),
            access: None,
            role: None,
            cwd: Some("/work/codex".into()),
        })
        .await
        .unwrap();
    let sessions = Sessions::new(&state.store);
    sessions
        .set_transport(&registered.session_id, "codex-appserver")
        .await
        .unwrap();
    sessions
        .set_presence(&registered.session_id, Presence::Offline)
        .await
        .unwrap();
    let codex_state = CodexRuntimeStateRepo::new(&state.store);
    codex_state
        .upsert_launch(CodexRuntimeLaunch {
            runtime_id: registered.session_id.clone(),
            codex_thread_id: None,
            codex_home: PathBuf::from("/tmp/codex-home"),
            app_server_sock: PathBuf::from("/tmp/codex.sock"),
            app_server_pid: None,
            mcp_sidecar_pids_json: None,
            app_server_adopted: false,
        })
        .await
        .unwrap();
    codex_state
        .set_thread(&registered.session_id, "codex-thread-rex", None)
        .await
        .unwrap();
    registered.session_id
}

async fn attach_refuses_without_commands(state: &AppState, target: String) {
    let store = store_client(state.store.clone());
    let read = read_client(state.store.clone());
    // The old revive path blocked on its `harness.launch` journal row; a bounded wait turns a
    // regression into a failure instead of a hung test.
    let exit = tokio::time::timeout(
        Duration::from_secs(10),
        attach::attach(
            &store,
            &read,
            AttachArgs {
                name: target,
                saved_drafts: false,
            },
            false,
        ),
    )
    .await
    .expect("attach to a stopped runtime must return, not wait on a revive");

    assert_eq!(exit, ExitCode::from(1));
    assert_eq!(
        command_count(&state.store).await,
        0,
        "attach must not submit launch, revive, attach-event or any other command"
    );
}

#[tokio::test]
async fn t69_attach_by_name_refuses_a_stopped_revivable_runtime_without_any_command() {
    let state = state().await;
    seed_stopped_revivable_codex(&state, "rex").await;
    // Precondition: this runtime is one the removed path would have revived.
    read_client(state.store.clone())
        .attach_revive_plan("rex")
        .await
        .expect("fixture must be revivable");

    attach_refuses_without_commands(&state, "rex".into()).await;
}

#[tokio::test]
async fn t69_attach_by_session_id_refuses_a_stopped_revivable_runtime_without_any_command() {
    let state = state().await;
    let session = seed_stopped_revivable_codex(&state, "rex").await;

    attach_refuses_without_commands(&state, session.0).await;
}

#[tokio::test]
async fn t69_attach_refuses_an_unknown_target_without_any_command() {
    let state = state().await;

    attach_refuses_without_commands(&state, "nobody".into()).await;
}

#[test]
fn t69_refusal_names_explicit_resume_and_keeps_the_lookup_error() {
    let dead = attach_refusal_message("rex", None);
    assert!(dead.contains("attach never starts a runtime"), "{dead}");
    assert!(dead.contains("`nexus resume rex`"), "{dead}");

    let lookup = attach_refusal_message(
        "rex",
        Some(&ContractError {
            code: codes::NOT_FOUND,
            message: "error connecting to /tmp/stale.sock".into(),
        }),
    );
    assert!(
        lookup.starts_with("error connecting to /tmp/stale.sock"),
        "{lookup}"
    );
    assert!(lookup.contains("`nexus resume rex`"), "{lookup}");
}
