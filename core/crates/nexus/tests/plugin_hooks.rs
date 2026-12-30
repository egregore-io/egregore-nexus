//! Hooks of plugins: which ones a manifest may name, who hears what, and what stays noted.

#![cfg(unix)]

use std::collections::BTreeSet;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use nexus::cli::plugin_registry::{
    add_plugin, load_registry, validate_manifest, PluginManifest, PluginState,
};
use nexus::cli::store_client::StoreClient;
use nexus::daemon::app::AppState;
use nexus::daemon::{command_worker, daemon_ipc};
use nexus_common::{Config, StructuredLogRecord};
use nexus_contracts::{
    Caller, HarnessId, Kind, Locality, MessageId, RegisterRequest, SendContext, SendRequest,
    SendTarget, SessionId, Tier, VerifiedMessageProvenance,
};
use nexus_store::repos::DaemonState;
use nexus_store::{
    command_kinds, nexus_logs_db_path, nexus_logs_dir, spawn_logs_db_writer_with_config,
    DaemonStore, LogQuery, LogRetentionConfig, LogsDb, LogsDbWriterHandle, PluginWriteBudget,
    SqlStatement,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

struct Home {
    dir: tempfile::TempDir,
    state: AppState,
}

impl Home {
    async fn new() -> Self {
        let dir = tempfile::Builder::new()
            .prefix("nx-hooks-")
            .tempdir_in("/tmp")
            .unwrap();
        fs::write(dir.path().join("fake-nexus"), "#!/bin/sh\nexit 0\n").unwrap();
        let state = open(dir.path()).await;
        Self { dir, state }
    }

    fn path(&self) -> &Path {
        self.dir.path()
    }

    fn nexus_bin(&self) -> PathBuf {
        self.path().join("fake-nexus")
    }

    /// Installs a plugin from its manifest, given as JSON without the file list, and a script.
    async fn install(&self, mut manifest: Value, script: &str) {
        let id = manifest["id"].as_str().unwrap().to_string();
        let package = self.path().join("packages").join(&id);
        fs::create_dir_all(&package).unwrap();
        fs::write(package.join("program"), script).unwrap();
        fs::set_permissions(package.join("program"), fs::Permissions::from_mode(0o755)).unwrap();
        manifest["schemaVersion"] = json!(2);
        manifest["package"] = json!(format!("@test/{id}"));
        manifest["version"] = json!("1.0.0");
        manifest["binary"] = json!("program");
        manifest["files"] = json!({ "program": hex::encode(Sha256::digest(script)) });
        fs::write(package.join("nexus-plugin.json"), manifest.to_string()).unwrap();
        add_plugin(
            self.path(),
            package.to_str().unwrap(),
            None,
            true,
            true,
            &self.nexus_bin(),
        )
        .await
        .unwrap();
    }

    async fn disable(&self, id: &str) {
        self.state
            .plugin_manager
            .disable_plugin(id, &self.nexus_bin())
            .await
            .unwrap();
    }

    async fn enable(&self, id: &str) {
        self.state
            .plugin_manager
            .enable_plugin(id, true, &self.nexus_bin())
            .await
            .unwrap();
    }
}

/// Stops Nexus without a word to anyone and starts it again.
async fn restart(home: Home) -> Home {
    let Home { dir, state } = home;
    drop(state);
    let state = open(dir.path()).await;
    Home { dir, state }
}

async fn open(home: &Path) -> AppState {
    let path = home.join("nexus.db").to_string_lossy().into_owned();
    let store = DaemonStore::open(&path).await.unwrap();
    let mut config = Config::default();
    config.db_path = path;
    let state = AppState::wire(Arc::new(store.compatibility_store()), &config);
    state.wait_for_runtime_identity_ready().await.unwrap();
    state
}

#[test]
fn a_manifest_with_an_unknown_hook_is_readable_and_says_which_one_is_missing() {
    let manifest: PluginManifest = serde_json::from_value(json!({
        "schemaVersion": 2,
        "id": "listener",
        "package": "@test/listener",
        "version": "1.0.0",
        "binary": "program",
        "files": { "program": "a".repeat(64) },
        "hooks": [{ "hook": "moon.rises", "rpc": "listener.moon", "timeoutMs": 1000 }]
    }))
    .unwrap();
    let refusal = validate_manifest(&manifest).unwrap_err().message;
    assert!(refusal.contains("'listener'"), "{refusal}");
    assert!(refusal.contains("'moon.rises'"), "{refusal}");
}

#[tokio::test]
async fn an_unknown_hook_stops_only_the_plugin_that_names_it() {
    let home = Home::new().await;
    let idle = "#!/bin/sh\nexec cat >/dev/null\n";
    home.install(json!({ "id": "plain" }), idle).await;
    home.install(json!({ "id": "listener" }), idle).await;
    let file = home.path().join("plugins/registry.json");
    let mut registry: Value = serde_json::from_slice(&fs::read(&file).unwrap()).unwrap();
    for id in ["plain", "listener"] {
        registry["plugins"][id]["state"] = json!("enabled");
    }
    registry["plugins"]["listener"]["manifest"]["hooks"] =
        json!([{ "hook": "moon.rises", "rpc": "listener.moon", "timeoutMs": 1000 }]);
    fs::write(&file, registry.to_string()).unwrap();

    let report = home.state.plugin_manager.boot_reconcile().await.unwrap();

    assert_eq!(report.loaded_plugins, ["plain"]);
    let listener = &load_registry(home.path()).unwrap().plugins["listener"];
    let reason = &listener.last_failure.as_ref().unwrap().reason;
    assert!(reason.contains("'moon.rises'"), "{reason}");
    let kept: Value = serde_json::from_slice(&fs::read(&file).unwrap()).unwrap();
    assert_eq!(
        kept["plugins"]["listener"]["manifest"]["hooks"][0]["hook"],
        "moon.rises"
    );
    home.enable("plain").await;
}

/// A plugin that writes every request it gets into a file, one per line. `{delay}` seconds pass
/// before it answers. While the file `broken` is there it answers with an error, and with the file
/// `dies` it stops once before it answers.
fn listener(home: &Path, delay: &str) -> String {
    format!(
        r#"#!/usr/bin/python3
import json, os, sys, time
home = {home:?}
if "--plugin-worker" not in sys.argv:
    sys.exit(0)
for line in sys.stdin:
    request = json.loads(line)
    answer = {{"jsonrpc": "2.0", "id": request["id"]}}
    if os.path.exists(home + "/broken"):
        answer["error"] = {{"message": "broken"}}
    else:
        with open(home + "/heard-" + os.environ["NEXUS_PLUGIN_ID"], "a") as heard:
            heard.write(json.dumps(request) + "\n")
        if os.path.exists(home + "/dies"):
            os.remove(home + "/dies")
            sys.exit(1)
        time.sleep({delay})
        answer["result"] = {{}}
    print(json.dumps(answer), flush=True)
"#,
        home = home.to_str().unwrap()
    )
}

fn heard(home: &Path, plugin: &str) -> Vec<Value> {
    fs::read_to_string(home.join(format!("heard-{plugin}")))
        .unwrap_or_default()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap()["params"].clone())
        .collect()
}

/// Waits until the listener has been told `count` times, and a little longer for one too many.
async fn heard_after(home: &Path, plugin: &str, count: usize) -> Vec<Value> {
    for _ in 0..200 {
        if heard(home, plugin).len() >= count {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    heard(home, plugin)
}

/// A plugin with a published table, a published view of a private table and a private table.
fn shop() -> Value {
    let export = |name: &str, kind: &str| json!({ "name": name, "kind": kind, "access": "read", "schemaVersion": 1 });
    json!({
        "id": "shop",
        "storage": {
            "prefix": "shop_",
            "exports": [export("shop_prices", "table"), export("shop_open_orders", "view")]
        }
    })
}

fn reader(id: &str, names: &[&str]) -> Value {
    let consumes: Vec<Value> = names
        .iter()
        .map(|name| json!({ "plugin": "shop", "name": name, "access": "read" }))
        .collect();
    json!({
        "id": id,
        "storage": { "prefix": format!("{id}_"), "consumes": consumes },
        "hooks": [{
            "hook": "data.saved", "rpc": "saved", "transport": "worker", "timeoutMs": 10000
        }]
    })
}

impl Home {
    async fn save(&self, plugin: &str, sql: &str) {
        let engine = self.state.plugin_db.as_ref().unwrap();
        let token = self.state.plugin_manager.db_token_for(plugin).unwrap();
        engine
            .plugin_execute(&token, SqlStatement::new(sql, vec![]))
            .await
            .unwrap();
    }

    async fn open_shop(&self) {
        self.install(shop(), "#!/bin/sh\nexit 0\n").await;
        self.enable("shop").await;
        for sql in [
            "CREATE TABLE shop_prices (item TEXT, price INTEGER)",
            "CREATE TABLE shop_orders (item TEXT, open INTEGER)",
            "CREATE TABLE shop_notes (body TEXT)",
            "CREATE VIEW shop_open_orders AS SELECT item FROM shop_orders WHERE open = 1",
        ] {
            self.save("shop", sql).await;
        }
    }
}

fn changed(names: &[&str]) -> Value {
    json!({ "changed": [{ "plugin": "shop", "names": names }] })
}

#[tokio::test]
async fn a_plugin_hears_of_saved_data_it_may_read_and_of_nothing_else() {
    let home = Home::new().await;
    home.open_shop().await;
    let script = listener(home.path(), "0");
    home.install(
        reader("both", &["shop_prices", "shop_open_orders"]),
        &script,
    )
    .await;
    home.install(reader("prices", &["shop_prices"]), &script)
        .await;
    home.install(reader("nothing", &[]), &script).await;
    for id in ["both", "prices", "nothing"] {
        home.enable(id).await;
    }
    // First everything it may read, because what was before is not known.
    assert_eq!(
        heard_after(home.path(), "both", 1).await,
        [changed(&["shop_open_orders", "shop_prices"])]
    );
    assert_eq!(
        heard_after(home.path(), "prices", 1).await,
        [changed(&["shop_prices"])]
    );

    home.save("shop", "INSERT INTO shop_notes VALUES ('private')")
        .await;
    home.save(
        "shop",
        "UPDATE shop_prices SET price = 1 WHERE item = 'none'",
    )
    .await;
    home.save("shop", "INSERT INTO shop_orders VALUES ('tea', 1)")
        .await;

    assert_eq!(
        heard_after(home.path(), "both", 2).await[1..],
        [changed(&["shop_open_orders"])]
    );
    assert_eq!(heard(home.path(), "prices").len(), 1);

    home.save("shop", "INSERT INTO shop_prices VALUES ('tea', 3)")
        .await;
    assert_eq!(
        heard_after(home.path(), "prices", 2).await[1..],
        [changed(&["shop_prices"])]
    );
    assert!(heard(home.path(), "nothing").is_empty());
}

#[tokio::test]
async fn a_thousand_saves_become_a_few_notices_and_the_last_one_comes_after_the_last_save() {
    let home = Home::new().await;
    home.open_shop().await;
    home.install(
        reader("prices", &["shop_prices"]),
        &listener(home.path(), "0.2"),
    )
    .await;
    home.enable("prices").await;
    heard_after(home.path(), "prices", 1).await;
    let engine = home.state.plugin_db.as_ref().unwrap();
    engine
        .update_policy("shop", |policy| {
            policy.budget_override = Some(PluginWriteBudget::migration())
        })
        .unwrap();
    engine.set_global_write_budget_ms_per_sec(u64::MAX);

    let started = Instant::now();
    for _ in 0..1000 {
        home.save("shop", "INSERT INTO shop_prices VALUES ('tea', 3)")
            .await;
    }
    let saving = started.elapsed();
    let last_save = SystemTime::now();
    tokio::time::sleep(Duration::from_secs(1)).await;
    let last_notice = fs::metadata(home.path().join("heard-prices"))
        .and_then(|file| file.modified())
        .unwrap();
    assert!(last_notice + Duration::from_millis(5) >= last_save);
    let after = heard(home.path(), "prices").len();
    let most = 3 + saving.as_millis() as usize / 200;
    assert!(after <= most, "{after} notices in {saving:?}");
}

#[tokio::test]
async fn a_listener_that_failed_is_told_again() {
    let home = Home::new().await;
    home.open_shop().await;
    home.install(
        reader("prices", &["shop_prices"]),
        &listener(home.path(), "0"),
    )
    .await;
    fs::write(home.path().join("broken"), "").unwrap();
    home.enable("prices").await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(heard(home.path(), "prices").is_empty());
    fs::remove_file(home.path().join("broken")).unwrap();
    assert_eq!(
        heard_after(home.path(), "prices", 1).await,
        [changed(&["shop_prices"])]
    );
}

#[tokio::test]
async fn a_listener_of_saved_data_starts_from_everything_it_may_read() {
    let mut home = Home::new().await;
    home.open_shop().await;
    let script = listener(home.path(), "0");
    home.install(reader("prices", &["shop_prices"]), &script)
        .await;
    let all = changed(&["shop_prices"]);
    home.enable("prices").await;
    assert_eq!(heard_after(home.path(), "prices", 1).await.len(), 1);

    home.disable("prices").await;
    home.save("shop", "INSERT INTO shop_prices VALUES ('tea', 3)")
        .await;
    home.enable("prices").await;
    assert_eq!(
        heard_after(home.path(), "prices", 2).await,
        [all.clone(), all.clone()]
    );

    home = restart(home).await;
    home.state.plugin_manager.boot_reconcile().await.unwrap();
    assert_eq!(
        heard_after(home.path(), "prices", 3).await,
        [all.clone(), all.clone(), all]
    );
}

/// A plugin with a store of its own. It counts up with each call and says so, except that it ends
/// without an answer while the file `silent` is there.
fn store_keeper(home: &Path) -> String {
    format!(
        r#"#!/usr/bin/python3
import json, os, sys
home = {:?}
saved = home + "/saved"
for line in sys.stdin if "--plugin-worker" in sys.argv else []:
    request = json.loads(line)
    position = int(open(saved).read()) + 1 if os.path.exists(saved) else 1
    with open(saved, "w") as file:
        file.write(str(position))
    if os.path.exists(home + "/silent"):
        sys.exit(1)
    print(json.dumps({{"jsonrpc": "2.0", "id": request["id"],
        "result": {{"savedPosition": position}}}}), flush=True)
"#,
        home.to_str().unwrap()
    )
}

impl Home {
    async fn keep_store(&self) {
        let point = json!({
            "point": "lifecycle.transition", "rpc": "save", "transport": "worker",
            "order": 100, "timeoutMs": 10000, "failMode": "open"
        });
        let keeper = json!({ "id": "keeper", "provides": [point] });
        self.install(keeper, &store_keeper(self.path())).await;
        self.enable("keeper").await;
    }

    /// One call after which the store has a new position.
    async fn save_there(&self) {
        let runtime = &self.state.plugin_runtime;
        runtime
            .dispatch_lifecycle_transition(json!({}))
            .await
            .unwrap();
    }

    fn listens_to_saving(id: &str, dependencies: Value) -> Value {
        json!({
            "id": id, "dependencies": dependencies,
            "hooks": [{
                "hook": "data.saved", "rpc": "saved", "transport": "worker", "timeoutMs": 10000
            }]
        })
    }
}

fn saved_up_to(position: Value) -> Value {
    json!({ "changed": [{ "plugin": "keeper", "names": [], "savedPosition": position }] })
}

#[tokio::test]
async fn many_positions_become_a_few_notices_for_those_who_depend_on_the_plugin() {
    let home = Home::new().await;
    home.keep_store().await;
    let slow = listener(home.path(), "0.2");
    let depends = json!([{ "plugin": "keeper" }]);
    home.install(Home::listens_to_saving("reader", depends), &slow)
        .await;
    home.install(Home::listens_to_saving("stranger", json!([])), &slow)
        .await;
    home.enable("reader").await;
    home.enable("stranger").await;

    let started = Instant::now();
    for _ in 0..1000 {
        home.save_there().await;
    }
    let saving = started.elapsed();
    tokio::time::sleep(Duration::from_secs(1)).await;

    let notices = heard(home.path(), "reader");
    assert_eq!(notices.last(), Some(&saved_up_to(json!(1000))));
    let most = 3 + saving.as_millis() as usize / 200;
    assert!(
        notices.len() <= most,
        "{} notices in {saving:?}",
        notices.len()
    );
    assert!(heard(home.path(), "stranger").is_empty());
}

/// A connection to the socket of Nexus as a program on this computer has it.
struct Subscriber(tokio::net::UnixStream);

impl Subscriber {
    async fn connect(home: &Path, caller: Value) -> (Self, nexus_contracts::DaemonIpcResponse) {
        let endpoint = fs::read(home.join("daemon-ipc-endpoint.json")).unwrap();
        let endpoint: Value = serde_json::from_slice(&endpoint).unwrap();
        let path = endpoint["path"].as_str().unwrap();
        let mut stream = tokio::net::UnixStream::connect(path).await.unwrap();
        let request = json!({
            "version": endpoint["version"], "token": endpoint["token"], "requestId": "r",
            "caller": caller,
            "call": {
                "mode": "query", "method": "events.subscribe",
                "params": { "events": ["data.saved"] }
            }
        });
        let request = serde_json::from_value(request).unwrap();
        daemon_ipc::write_request_frame(&mut stream, &request)
            .await
            .unwrap();
        let answer = daemon_ipc::read_response_frame(&mut stream).await.unwrap();
        (Self(stream), answer)
    }

    async fn next(&mut self) -> Value {
        use tokio::io::AsyncReadExt as _;
        let read = async {
            let length = self.0.read_u32().await.unwrap();
            let mut frame = vec![0; length as usize];
            self.0.read_exact(&mut frame).await.unwrap();
            serde_json::from_slice::<Value>(&frame).unwrap()
        };
        let event = tokio::time::timeout(Duration::from_secs(10), read)
            .await
            .expect("no event came");
        assert_eq!(event["event"], "data.saved");
        event["data"].clone()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_local_program_of_the_person_subscribes_and_finds_what_got_lost() {
    let home = Home::new().await;
    DaemonState::new(&home.state.store)
        .set_boot_epoch("boot", nexus_common::now())
        .await
        .unwrap();
    let _ipc =
        daemon_ipc::spawn_daemon_ipc(home.state.clone(), "boot".into(), home.path()).unwrap();
    home.keep_store().await;
    home.agent("alpha").await;

    let agent = json!({
        "name": "alpha", "project": "default", "clientKey": "key-alpha",
        "kind": "agent", "locality": "local", "tier": "agent"
    });
    let (_, refused) = Subscriber::connect(home.path(), agent).await;
    assert!(refused.error.is_some(), "{refused:?}");

    let (mut person, answer) = Subscriber::connect(home.path(), person_on_the_wire()).await;
    assert!(answer.error.is_none(), "{answer:?}");
    home.save_there().await;
    assert_eq!(person.next().await, saved_up_to(json!(1)));

    // It saves and ends before it answers, so nobody knows up to where. That is told once.
    fs::write(home.path().join("silent"), "").unwrap();
    home.save_there().await;
    home.save_there().await;
    assert_eq!(person.next().await, saved_up_to(Value::Null));
    fs::remove_file(home.path().join("silent")).unwrap();
    let before: u64 = fs::read_to_string(home.path().join("saved"))
        .unwrap()
        .parse()
        .unwrap();
    home.save_there().await;
    assert_eq!(person.next().await, saved_up_to(json!(before + 1)));

    // After a lost connection the position is there at once.
    drop(person);
    home.save_there().await;
    let (mut person, _) = Subscriber::connect(home.path(), person_on_the_wire()).await;
    assert_eq!(person.next().await, saved_up_to(json!(before + 2)));

    // Somebody who does not read holds up nobody, and a burst comes together in a few notices.
    let (_asleep, _) = Subscriber::connect(home.path(), person_on_the_wire()).await;
    let started = Instant::now();
    for _ in 0..1000 {
        home.save_there().await;
    }
    let last = saved_up_to(json!(before + 1002));
    let mut told = 1;
    while person.next().await != last {
        told += 1;
    }
    let most = 3 + started.elapsed().as_millis() / 50;
    assert!(told <= most, "{told} notices, at most {most} expected");
}

fn person() -> Caller {
    Caller {
        agent_id: None,
        session: SessionId("local-operator".into()),
        name: "operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    }
}

fn message(to: SendTarget, body: &str) -> SendRequest {
    SendRequest {
        to,
        summary: None,
        body: body.into(),
        mention: vec![],
        metadata: None,
        idempotency_key: None,
        auto_reply: false,
    }
}

impl Home {
    async fn agent(&self, name: &str) -> Caller {
        let registered = self
            .state
            .identity
            .register(RegisterRequest {
                name: Some(name.into()),
                agent_id: None,
                harness: HarnessId::new("claude").unwrap(),
                harness_session_id: format!("native-{name}"),
                project: "default".into(),
                client_key: format!("key-{name}"),
                runtime_credential: None,
                tier: Tier::Agent,
                kind: Some(Kind::Agent),
                locality: Locality::Local,
                access: None,
                role: None,
                cwd: None,
            })
            .await
            .unwrap();
        Caller {
            agent_id: registered.agent_id,
            session: registered.session_id,
            name: name.into(),
            tier: Tier::Agent,
            ..person()
        }
    }

    async fn send(&self, from: &Caller, to: SendTarget, body: &str) -> String {
        let ack = self.state.bus.send(from, message(to, body)).await.unwrap();
        ack.message_id.0
    }

    /// What the program of the agent does when it takes a message in.
    async fn take_in(&self, message: &str) {
        self.state
            .store
            .conn
            .execute(
                "UPDATE in_flight SET state = 'injecting' WHERE message_id = ?1",
                [message],
            )
            .await
            .unwrap();
    }

    async fn listen_to_messages(&self, script: &str) {
        self.install(
            json!({
                "id": "diary",
                "hooks": [{
                    "hook": "message.accepted", "rpc": "messages",
                    "transport": "worker", "timeoutMs": 10000
                }]
            }),
            script,
        )
        .await;
        self.enable("diary").await;
    }

    async fn heard_messages(&self, count: usize) -> Vec<Value> {
        let messages = || -> Vec<Value> {
            heard(self.path(), "diary")
                .iter()
                .flat_map(|call| call["messages"].as_array().unwrap().clone())
                .collect()
        };
        for _ in 0..200 {
            if messages().len() >= count {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        messages()
    }
}

#[tokio::test]
async fn a_reply_says_which_message_it_answers_who_wrote_it_and_to_whom() {
    let home = Home::new().await;
    home.listen_to_messages(&listener(home.path(), "0")).await;
    let alpha = home.agent("alpha").await;
    let beta = home.agent("beta").await;
    let question = home
        .send(&person(), SendTarget::dm_name("alpha"), "shorter?")
        .await;
    home.take_in(&question).await;
    let reply = home.send(&alpha, SendTarget::Reply, "yes").await;
    let aside = home
        .send(&alpha, SendTarget::dm_name("beta"), "between us")
        .await;

    let heard = home.heard_messages(3).await;

    let ids: Vec<&str> = heard
        .iter()
        .map(|message| message["messageId"].as_str().unwrap())
        .collect();
    assert_eq!(ids, [&question, &reply, &aside]);
    let owner = heard[0]["from"]["id"].as_str().unwrap();
    assert!(owner.starts_with("h_"), "{owner}");
    assert_eq!(heard[0]["from"]["kind"], "human");
    assert_eq!(heard[0]["to"]["ids"], json!([alpha.agent_id]));
    assert_eq!(heard[0]["answers"], json!([]));
    assert_eq!(
        heard[1]["from"],
        json!({ "id": alpha.agent_id, "kind": "agent" })
    );
    assert_eq!(heard[1]["to"]["ids"], json!([owner]));
    assert_eq!(heard[1]["answers"], json!([question]));
    assert_eq!(heard[1]["body"], "yes");
    assert_eq!(heard[2]["to"]["ids"], json!([beta.agent_id]));
    assert_eq!(heard[2]["answers"], json!([]));
}

#[tokio::test]
async fn only_an_answer_within_the_same_conversation_counts() {
    let home = Home::new().await;
    home.listen_to_messages(&listener(home.path(), "0")).await;
    let alpha = home.agent("alpha").await;
    home.agent("beta").await;
    let question = home
        .send(&person(), SendTarget::dm_name("alpha"), "shorter?")
        .await;
    let foreign = home
        .send(&person(), SendTarget::dm_name("beta"), "not for alpha")
        .await;
    let context = SendContext {
        answers: [question.as_str(), foreign.as_str(), "m_none"]
            .map(|id| MessageId(id.into()))
            .to_vec(),
        ..Default::default()
    };
    home.state
        .bus
        .send_in_context(
            &alpha,
            message(SendTarget::dm_name("operator"), "yes"),
            context,
        )
        .await
        .unwrap();
    assert_eq!(
        home.heard_messages(3).await[2]["answers"],
        json!([question])
    );
}

#[tokio::test]
async fn an_accepted_message_comes_after_a_restart_and_once() {
    let mut home = Home::new().await;
    fs::write(home.path().join("broken"), "").unwrap();
    home.listen_to_messages(&listener(home.path(), "0")).await;
    let alpha = home.agent("alpha").await;
    let first = home
        .send(&alpha, SendTarget::dm_name("operator"), "1")
        .await;
    let second = home
        .send(&alpha, SendTarget::dm_name("operator"), "2")
        .await;
    tokio::time::sleep(Duration::from_millis(300)).await;

    fs::remove_file(home.path().join("broken")).unwrap();
    home = restart(home).await;
    // Nexus runs, the plugins do not yet.
    let third = home
        .send(&alpha, SendTarget::dm_name("operator"), "3")
        .await;
    home.state.plugin_manager.boot_reconcile().await.unwrap();

    let ids = |heard: Vec<Value>| -> Vec<String> {
        heard
            .iter()
            .map(|message| message["messageId"].as_str().unwrap().to_string())
            .collect()
    };
    let expected = [first, second, third];
    assert_eq!(ids(home.heard_messages(3).await), expected);
    home = restart(home).await;
    home.state.plugin_manager.boot_reconcile().await.unwrap();
    assert_eq!(ids(home.heard_messages(4).await), expected);
}

#[tokio::test]
async fn a_message_comes_again_when_the_plugin_dies_before_it_has_answered() {
    let home = Home::new().await;
    home.listen_to_messages(&listener(home.path(), "0")).await;
    let alpha = home.agent("alpha").await;
    fs::write(home.path().join("dies"), "").unwrap();
    let first = home
        .send(&alpha, SendTarget::dm_name("operator"), "1")
        .await;
    assert_eq!(home.heard_messages(2).await.len(), 2);
    let second = home
        .send(&alpha, SendTarget::dm_name("operator"), "2")
        .await;

    let heard = home.heard_messages(3).await;
    let ids: Vec<&str> = heard
        .iter()
        .map(|message| message["messageId"].as_str().unwrap())
        .collect();
    assert_eq!(ids, [&first, &first, &second]);
}

#[tokio::test]
async fn a_burst_comes_in_order_and_in_bundles() {
    let home = Home::new().await;
    home.listen_to_messages(&listener(home.path(), "0.2")).await;
    let alpha = home.agent("alpha").await;
    let mut sent = Vec::new();
    for number in 0..100 {
        let to = SendTarget::dm_name("operator");
        sent.push(home.send(&alpha, to, &number.to_string()).await);
    }

    let heard_messages = home.heard_messages(100).await;
    let ids: Vec<&str> = heard_messages
        .iter()
        .map(|message| message["messageId"].as_str().unwrap())
        .collect();
    assert_eq!(ids, sent);
    let calls = heard(home.path(), "diary");
    assert!(calls.len() < 100, "{} calls", calls.len());
    for call in calls {
        assert!(call["messages"].as_array().unwrap().len() <= 32);
    }
}

#[tokio::test]
async fn a_slow_or_dead_listener_delays_no_message() {
    let home = Home::new().await;
    home.listen_to_messages("#!/bin/sh\nexec sleep 100\n").await;
    let alpha = home.agent("alpha").await;
    let started = Instant::now();
    for _ in 0..20 {
        home.send(&alpha, SendTarget::dm_name("operator"), "hello")
            .await;
    }
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn messages_from_elsewhere_and_its_own_do_not_reach_a_plugin() {
    let home = Home::new().await;
    home.listen_to_messages(&listener(home.path(), "0")).await;
    let alpha = home.agent("alpha").await;
    home.agent("beta").await;
    let to_beta = || SendTarget::dm_name("beta");
    let peer = Caller {
        agent_id: None,
        session: SessionId("peer:laptop:gamma".into()),
        name: "gamma@laptop".into(),
        locality: Locality::Trusted,
        access: Some("peer".into()),
        principal_id: Some("peer:laptop:gamma".into()),
        ..alpha.clone()
    };
    let device = Caller {
        locality: Locality::External,
        access: Some("device".into()),
        ..alpha.clone()
    };
    for stranger in [peer, device] {
        home.state
            .bus
            .send_with_kind(&stranger, message(to_beta(), "from elsewhere"), Kind::Human)
            .await
            .unwrap();
    }
    let own = SendContext {
        provenance: VerifiedMessageProvenance {
            plugin: Some("diary".into()),
            ..Default::default()
        },
        ..Default::default()
    };
    home.state
        .bus
        .send_in_context(&person(), message(to_beta(), "from the diary"), own)
        .await
        .unwrap();
    let last = home.send(&alpha, to_beta(), "from here").await;

    let heard = home.heard_messages(1).await;
    assert_eq!(heard.len(), 1, "{heard:?}");
    assert_eq!(heard[0]["messageId"], json!(last));
}

#[tokio::test]
async fn a_plugin_that_is_switched_off_leaves_nothing_behind() {
    let home = Home::new().await;
    fs::write(home.path().join("broken"), "").unwrap();
    home.listen_to_messages(&listener(home.path(), "0")).await;
    let alpha = home.agent("alpha").await;
    let to_person = || SendTarget::dm_name("operator");
    let kept = || async {
        let mut rows = home
            .state
            .store
            .conn
            .query("SELECT COUNT(*) FROM hook_notices", ())
            .await
            .unwrap();
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
    };
    home.send(&alpha, to_person(), "before").await;
    assert_eq!(kept().await, 1);

    home.disable("diary").await;
    assert_eq!(kept().await, 0);
    home.send(&alpha, to_person(), "while it is off").await;
    assert_eq!(kept().await, 0);
    home.enable("diary").await;
    home.send(&alpha, to_person(), "waiting").await;
    assert_eq!(kept().await, 1);
    home.disable("diary").await;
    fs::remove_file(home.path().join("broken")).unwrap();
    home.enable("diary").await;
    let after = home.send(&alpha, to_person(), "after").await;

    let heard = home.heard_messages(1).await;
    assert_eq!(heard.len(), 1, "{heard:?}");
    assert_eq!(heard[0]["messageId"], json!(after));
}

/// The event log of this test program, written as the daemon writes it.
fn event_log() -> &'static Path {
    static LOG: std::sync::OnceLock<tempfile::NamedTempFile> = std::sync::OnceLock::new();
    LOG.get_or_init(|| {
        let file = tempfile::NamedTempFile::new().unwrap();
        let log = nexus_common::log::build_non_blocking_subscriber(None, file.reopen().unwrap());
        tracing::subscriber::set_global_default(log).unwrap();
        file
    })
    .path()
}

/// What is in it, without colours.
fn logged() -> String {
    let text = fs::read_to_string(event_log()).unwrap();
    let mut parts = text.split("\u{1b}[");
    let mut plain = parts.next().unwrap_or_default().to_string();
    for part in parts {
        plain.push_str(part.split_once('m').map_or("", |(_, rest)| rest));
    }
    plain
}

#[tokio::test]
async fn the_log_shows_each_call_of_a_message_and_how_it_ended_but_no_text() {
    event_log();
    let home = Home::new().await;
    let hooks = json!([{
        "hook": "message.accepted", "rpc": "messages", "transport": "worker", "timeoutMs": 10000
    }]);
    for id in ["diary", "archive"] {
        // The one that fails repeats the text in its error.
        let answer = if id == "diary" {
            r#""result": {}"#
        } else {
            r#""error": {"message": request["params"]["messages"][0]["body"]}"#
        };
        let script = format!(
            r#"#!/usr/bin/python3
import json, sys
for line in sys.stdin if "--plugin-worker" in sys.argv else []:
    request = json.loads(line)
    print(json.dumps({{"jsonrpc": "2.0", "id": request["id"], {answer}}}), flush=True)
"#
        );
        home.install(json!({ "id": id, "hooks": hooks }), &script)
            .await;
        home.enable(id).await;
    }
    let alpha = home.agent("alpha").await;
    let secret = "the-garden-is-green";
    let sent = home
        .send(&alpha, SendTarget::dm_name("operator"), secret)
        .await;

    let mut calls = Vec::new();
    for _ in 0..200 {
        calls = logged()
            .lines()
            .filter(|line| line.contains(&sent) && line.contains("to_plugin"))
            .map(str::to_string)
            .collect();
        if calls.len() >= 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let of = |plugin: &str| -> Vec<&String> {
        let plugin = format!("plugin_id={plugin}");
        calls.iter().filter(|line| line.contains(&plugin)).collect()
    };
    assert_eq!(of("diary").len(), 1, "{calls:#?}");
    assert!(of("diary")[0].contains("ended=\"done\""), "{calls:#?}");
    let failed = of("archive");
    assert!(failed.len() >= 2, "{calls:#?}");
    for (number, line) in failed.iter().enumerate() {
        assert!(line.contains("ended=\"failed\""), "{line}");
        assert!(line.contains(&format!("attempt={}", number + 1)), "{line}");
        assert!(line.contains("duration_ms="), "{line}");
    }
    assert!(!logged().contains(secret));
}

/// A plugin that hears of messages and whose program answers with what `answer` puts into the
/// Python dictionary of that name. `calls` counts from 1.
fn answering(answer: &str) -> String {
    format!(
        r#"#!/usr/bin/python3
import json, os, socket, struct, sys
calls = 0
for line in sys.stdin if "--plugin-worker" in sys.argv else []:
    calls += 1
    request = json.loads(line)
    answer = {{}}
{answer}
    print(json.dumps(dict(answer, jsonrpc="2.0", id=request["id"])), flush=True)
"#
    )
}

/// The lines about calls in the plugin, once there are at least `count` with this in them.
async fn logged_calls(about: &str, count: usize) -> Vec<String> {
    let calls = || -> Vec<String> {
        logged()
            .lines()
            .filter(|line| line.contains("to_plugin") && line.contains(about))
            .map(str::to_string)
            .collect()
    };
    for _ in 0..200 {
        if calls().len() >= count {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    calls()
}

#[tokio::test]
async fn a_notice_stays_until_the_log_calls_its_delivery_done() {
    event_log();
    let home = Home::new().await;
    home.listen_to_messages(&answering(
        r#"    answer["result"] = [{"isError": True}, {"allow": False}, {}][min(calls, 3) - 1]"#,
    ))
    .await;
    let alpha = home.agent("alpha").await;
    let sent = home
        .send(&alpha, SendTarget::dm_name("operator"), "hello")
        .await;

    let calls = logged_calls(&sent, 3).await;

    assert_eq!(calls.len(), 3, "{calls:#?}");
    for (call, ended) in calls.iter().zip(["failed", "refused", "done"]) {
        assert!(call.contains(&format!("ended=\"{ended}\"")), "{call}");
    }
}

#[tokio::test]
async fn an_error_that_reads_like_a_crash_is_still_an_answer_and_not_in_the_log() {
    event_log();
    let home = Home::new().await;
    let text = "the-tree-is-old";
    home.listen_to_messages(&answering(&format!(
        r#"    open({:?}, "a").write("called\n")
    answer["error"] = {{"message": "plugin worker closed stdout unexpectedly {text}"}}"#,
        home.path().join("calls").to_str().unwrap()
    )))
    .await;
    let alpha = home.agent("alpha").await;
    let sent = home
        .send(&alpha, SendTarget::dm_name("operator"), "hello")
        .await;

    let logged_calls = logged_calls(&sent, 1).await;

    let called = fs::read_to_string(home.path().join("calls")).unwrap();
    assert_eq!(called.lines().count(), logged_calls.len(), "{called}");
    assert!(!logged().contains(text));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_log_takes_no_words_from_a_request_that_nexus_refuses() {
    event_log();
    let home = Home::new().await;
    DaemonState::new(&home.state.store)
        .set_boot_epoch("boot", nexus_common::now())
        .await
        .unwrap();
    let _ipc =
        daemon_ipc::spawn_daemon_ipc(home.state.clone(), "boot".into(), home.path()).unwrap();
    let text = "the-cellar-is-dry";
    let ask = r#"    home = os.environ["NEXUS_HOME"]
    endpoint = json.load(open(home + "/daemon-ipc-endpoint.json"))
    words = {key: "TEXT" for key in ["messageId", "stepId", "toolCallId", "traceId", "agent",
        "name", "sessionId", "clientMessageId", "originProof", "to"]}
    for call in [{"mode": "query", "method": "TEXT", "params": words},
                 {"mode": "query", "method": "plugin.db.query", "params": words},
                 {"mode": "command", "commandId": "TEXT", "kind": "TEXT", "params": words},
                 {"mode": "command", "commandId": "c", "kind": "message.post.send", "params": words}]:
        asked = json.dumps({"version": endpoint["version"], "token": endpoint["token"],
            "requestId": "tr_TEXT:TEXT", "call": call}).encode()
        nexus = socket.socket(socket.AF_UNIX)
        nexus.connect(endpoint["path"])
        nexus.sendall(struct.pack(">I", len(asked)) + asked)
        nexus.recv(4)
    answer["result"] = {}"#;
    home.listen_to_messages(&answering(&ask.replace("TEXT", text)))
        .await;
    let alpha = home.agent("alpha").await;
    let sent = home
        .send(&alpha, SendTarget::dm_name("operator"), "hello")
        .await;

    let calls = logged_calls(&sent, 1).await;

    assert!(calls[0].contains("ended=\"done\""), "{calls:#?}");
    let log = logged();
    let asked = log
        .lines()
        .filter(|line| line.contains("from_plugin") && !line.contains("ended=\"done\""))
        .count();
    assert!(asked >= 4, "{asked}");
    let with_text: Vec<&str> = log.lines().filter(|line| line.contains(text)).collect();
    assert!(with_text.is_empty(), "{with_text:#?}");
}

/// The database of the event log, written by the writer of the daemon.
struct EventDatabase {
    directory: tempfile::TempDir,
    writer: LogsDbWriterHandle,
}

impl EventDatabase {
    fn of_this_program() -> &'static Self {
        static DATABASE: std::sync::OnceLock<EventDatabase> = std::sync::OnceLock::new();
        DATABASE.get_or_init(|| {
            event_log();
            let directory = tempfile::tempdir().unwrap();
            let never = LogRetentionConfig {
                enabled: false,
                ..Default::default()
            };
            let writer = spawn_logs_db_writer_with_config(
                nexus_logs_dir(directory.path()),
                "daemon",
                "here",
                never,
            );
            nexus_common::register_structured_log_sink("daemon", "here", writer.sink());
            Self { directory, writer }
        })
    }

    /// What this plugin has written, once there are at least `count` lines.
    async fn written_by(&self, plugin: &str, count: usize) -> Vec<StructuredLogRecord> {
        let plugin = json!(plugin);
        let mut lines = Vec::new();
        for _ in 0..200 {
            self.writer.flush(Duration::from_secs(5));
            lines = self.lines().await;
            lines.retain(|line| line.data.as_ref().unwrap()["plugin_id"] == plugin);
            if lines.len() >= count {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        lines
    }

    async fn lines(&self) -> Vec<StructuredLogRecord> {
        let path = nexus_logs_db_path(self.directory.path());
        written(&LogsDb::open(&path).await.unwrap()).await
    }
}

async fn written(database: &LogsDb) -> Vec<StructuredLogRecord> {
    let query = LogQuery {
        events: vec!["plugin.worker.stderr".into()],
        limit: 5000,
        ..Default::default()
    };
    database.query(&query).await.unwrap()
}

fn texts(lines: &[StructuredLogRecord]) -> Vec<&str> {
    lines
        .iter()
        .map(|line| line.data.as_ref().unwrap()["line"].as_str().unwrap())
        .collect()
}

impl Home {
    async fn listen_as(&self, id: &str, transport: &str, script: &str) {
        let hook = json!({
            "hook": "message.accepted", "rpc": "messages",
            "transport": transport, "timeoutMs": 10000
        });
        self.install(json!({ "id": id, "hooks": [hook] }), script)
            .await;
        self.enable(id).await;
    }
}

#[tokio::test]
async fn what_a_plugin_writes_stays_three_days_in_the_event_log_and_is_nowhere_else() {
    let events = EventDatabase::of_this_program();
    let home = Home::new().await;
    // Once while it works, and once as its last words, without the end of the line.
    let script = answering(&format!(
        r#"    if not os.path.exists({stopped:?}):
        open({stopped:?}, "w").close()
        sys.stderr.write("error: the-pond-is-deep")
        sys.stderr.flush()
        os._exit(1)
    print("error: the-pond-is-cold", file=sys.stderr, flush=True)
    answer["result"] = {{}}"#,
        stopped = home.path().join("stopped").to_str().unwrap()
    ));
    home.listen_as("pond", "worker", &script).await;
    let alpha = home.agent("alpha").await;
    home.send(&alpha, SendTarget::dm_name("operator"), "hello")
        .await;

    let lines = events.written_by("pond", 2).await;

    assert_eq!(
        texts(&lines).into_iter().collect::<BTreeSet<_>>(),
        BTreeSet::from(["error: the-pond-is-cold", "error: the-pond-is-deep"])
    );
    for line in &lines {
        assert_eq!(line.level, nexus_common::LogLevel::Info);
    }
    assert!(!logged().contains("the-pond-is"));

    // The same lines under the rules of the daemon, in a database of their own, as other tests
    // still write into this one.
    let later = tempfile::tempdir().unwrap();
    let database = LogsDb::open(&nexus_logs_db_path(later.path()))
        .await
        .unwrap();
    database.insert_batch(&lines).await.unwrap();
    let rules = LogRetentionConfig::default();
    let hour = 3_600_000;
    let after = |hours: i64| lines[0].ts_ms + hours * hour;
    let directory = nexus_logs_dir(later.path());
    let clean = |now| database.enforce_retention(&directory, &rules, now);
    clean(after(71)).await.unwrap();
    assert_eq!(written(&database).await.len(), 2);
    clean(after(73)).await.unwrap();
    assert!(written(&database).await.is_empty());
    clean(after(24 * 40)).await.unwrap();
    let archived = fs::read_dir(directory.join("archive")).map_or(0, |files| {
        files
            .filter(|file| {
                let file = file.as_ref().unwrap().path();
                file.extension().is_some_and(|kind| kind == "jsonl")
            })
            .count()
    });
    assert_eq!(archived, 0);
}

#[tokio::test]
async fn the_last_words_of_a_plugin_are_read_to_the_end() {
    let events = EventDatabase::of_this_program();
    let home = Home::new().await;
    // Many lines at once, a broken character, a line that is far too long, and no end of the line.
    let farewell = r#"import os, sys, time
words = b"".join(b"line %d\n" % number for number in range(200))
words += b"broken \xff character\n" + b"x" * 100000 + b"\nlast"
WAIT
while words:
    words = words[os.write(2, words):]
os._exit(1)
"#;
    // In a program that goes on for a moment after the plugin has ended, the end comes late.
    let once = format!("#!/usr/bin/python3\n{}", farewell.replace("WAIT", ""));
    let late = format!(
        "#!/usr/bin/python3\nimport os, sys\nif '--plugin-worker' not in sys.argv: sys.exit(0)\n\
         sys.stdin.readline()\nif os.fork(): os._exit(1)\nos.close(0); os.close(1)\n{}",
        farewell.replace("WAIT", "time.sleep(0.3)")
    );
    home.listen_as("once", "oneshot", &once).await;
    home.listen_as("late", "worker", &late).await;
    let alpha = home.agent("alpha").await;
    home.send(&alpha, SendTarget::dm_name("operator"), "hello")
        .await;

    for plugin in ["once", "late"] {
        let lines = events.written_by(plugin, 203).await;
        let lines = &lines[lines.len() - 203..];
        let mut texts = texts(lines);
        texts.sort_unstable();
        assert!(texts.contains(&"line 0"), "{plugin}");
        assert!(texts.contains(&"line 199"), "{plugin}");
        assert!(texts.contains(&"last"), "{plugin}");
        assert!(texts.contains(&"broken \u{fffd} character"), "{plugin}");
        let long = lines
            .iter()
            .find(|line| line.data.as_ref().unwrap()["cut"] == true)
            .unwrap();
        let long = long.data.as_ref().unwrap()["line"].as_str().unwrap();
        assert_eq!(long.len(), 16 * 1024, "{plugin}");
    }
}

#[tokio::test]
async fn words_in_the_place_of_a_trace_id_go_nowhere() {
    event_log();
    let home = Home::new().await;
    let script = r#"#!/usr/bin/python3
import sys, time
if "--plugin-worker" in sys.argv:
    sys.stdin.readline()
    if not "SLOW":
        sys.exit(1)
    time.sleep(60)
"#;
    for (id, slow) in [("ends", ""), ("sleeps", "yes")] {
        let point = json!({
            "point": "lifecycle.transition", "rpc": "stopped", "transport": "worker",
            "order": 100, "timeoutMs": 1000, "failMode": "open"
        });
        let script = script.replace("SLOW", slow);
        home.install(json!({ "id": id, "provides": [point] }), &script)
            .await;
        home.enable(id).await;
    }
    let text = "the-river-is-wide";

    let params = json!({ "state": "stopped", "traceId": text });
    let runtime = &home.state.plugin_runtime;
    runtime.dispatch_lifecycle_transition(params).await.unwrap();

    let log = logged();
    for (plugin, event) in [
        ("ends", "plugin.worker.restarting"),
        ("ends", "plugin.rpc.failed_open"),
        ("sleeps", "plugin.rpc.failed_open"),
    ] {
        let told = log
            .lines()
            .any(|line| line.contains(event) && line.contains(&format!("plugin_id={plugin}")));
        assert!(told, "{plugin} {event}");
    }
    assert!(!log.contains(text));
}

#[tokio::test]
async fn a_plugin_stays_off_until_its_old_notices_are_cleared() {
    let home = Home::new().await;
    fs::write(home.path().join("broken"), "").unwrap();
    home.listen_to_messages(&listener(home.path(), "0")).await;
    let alpha = home.agent("alpha").await;
    let to_person = || SendTarget::dm_name("operator");
    home.send(&alpha, to_person(), "before").await;
    let database = &home.state.store.conn;
    database
        .execute(
            "CREATE TRIGGER stuck BEFORE DELETE ON hook_notices_due
             BEGIN SELECT RAISE(ABORT, 'the disk is stuck'); END",
            (),
        )
        .await
        .unwrap();
    home.disable("diary").await;
    fs::remove_file(home.path().join("broken")).unwrap();
    let switch_on = || async {
        home.state
            .plugin_manager
            .enable_plugin("diary", true, &home.nexus_bin())
            .await
    };

    let refused = switch_on().await.unwrap_err().message;

    assert!(refused.contains("stays switched off"), "{refused}");
    assert!(refused.contains("the disk is stuck"), "{refused}");
    let registry = || load_registry(home.path()).unwrap();
    assert_eq!(registry().plugins["diary"].state, PluginState::Disabled);
    home.send(&alpha, to_person(), "while it cannot").await;
    assert!(home.heard_messages(1).await.is_empty());

    database.execute("DROP TRIGGER stuck", ()).await.unwrap();
    switch_on().await.unwrap();
    let after = home.send(&alpha, to_person(), "after").await;
    let heard = home.heard_messages(1).await;
    assert_eq!(heard.len(), 1, "{heard:?}");
    assert_eq!(heard[0]["messageId"], json!(after));
}

/// What the Gateway does with a message of a local program: it hands it on to Nexus itself.
async fn stand_in_gateway(home: &Path) {
    let client = StoreClient::from_daemon_for_tests(home.to_path_buf());
    let app = axum::Router::new().route(
        "/api/v1/messages",
        axum::routing::post(move |axum::Json(body): axum::Json<Value>| async move {
            let ack: Value = client
                .command(command_kinds::message_post::SEND, &body)
                .await
                .unwrap();
            (axum::http::StatusCode::CREATED, axum::Json(ack))
        }),
    );
    serve_as_gateway(home, app).await;
}

/// Serves this where local programs look for the Gateway.
async fn serve_as_gateway(home: &Path, app: axum::Router) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let file = home.join("gateway.json");
    let discovery = json!({
        "pid": std::process::id(),
        "url": format!("http://{}", listener.local_addr().unwrap()),
        "localBusToken": "of-this-test"
    });
    fs::write(&file, discovery.to_string()).unwrap();
    fs::set_permissions(&file, fs::Permissions::from_mode(0o600)).unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
}

/// Writes down what it hears, and posts when it is asked to.
fn speaker(home: &Path) -> String {
    format!(
        r#"#!/usr/bin/python3
import json, os, subprocess, sys
home = {home:?}
if "--plugin-worker" not in sys.argv:
    sys.exit(0)
for line in sys.stdin:
    request = json.loads(line)
    with open(home + "/heard-diary", "a") as heard:
        heard.write(json.dumps(request) + "\n")
    for message in request["params"]["messages"]:
        if message["body"].startswith("speak"):
            sent = subprocess.run(
                [{nexus:?}, "msg", "post", "talk", "-m", "heard " + message["body"]],
                env=dict(os.environ, NEXUS_NO_AUTOSTART="1"), capture_output=True, text=True)
            with open(home + "/sent", "a") as log:
                log.write(f"{{sent.returncode}}\n" if sent.returncode == 0 else sent.stderr)
    print(json.dumps({{"jsonrpc": "2.0", "id": request["id"], "result": {{}}}}), flush=True)
"#,
        home = home.to_str().unwrap(),
        nexus = env!("CARGO_BIN_EXE_nexus")
    )
}

async fn a_plugin_does_not_hear_itself() {
    event_log();
    let home = Home::new().await;
    DaemonState::new(&home.state.store)
        .set_boot_epoch("boot", nexus_common::now())
        .await
        .unwrap();
    let _ipc =
        daemon_ipc::spawn_daemon_ipc(home.state.clone(), "boot".into(), home.path()).unwrap();
    let _worker = command_worker::spawn(home.state.clone());
    home.listen_to_messages(&speaker(home.path())).await;
    let alpha = home.agent("alpha").await;
    let _: Value = StoreClient::from_daemon_for_tests(home.path().to_path_buf())
        .command(
            command_kinds::thread::CREATE,
            &json!({ "name": "talk", "members": [] }),
        )
        .await
        .unwrap();
    let to_person = || SendTarget::dm_name("operator");
    let file = home.path().join("sent");
    let sent = |times: usize| {
        let file = &file;
        async move {
            for _ in 0..600 {
                let sent = fs::read_to_string(file).unwrap_or_default();
                if sent.lines().count() >= times {
                    assert_eq!(sent, "0\n".repeat(times));
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            panic!("the plugin has not sent {times} times");
        }
    };

    home.send(&alpha, to_person(), "speak").await;
    sent(1).await;
    stand_in_gateway(home.path()).await;
    home.send(&alpha, to_person(), "speak again").await;
    sent(2).await;
    home.send(&alpha, to_person(), "last").await;

    let heard = home.heard_messages(3).await;
    let log = logged();
    let requests: Vec<&str> = log
        .lines()
        .filter(|line| line.contains("from_plugin") && line.contains("message.post.send"))
        .collect();
    assert_eq!(requests.len(), 2, "{requests:#?}");
    for line in requests {
        assert!(line.contains("plugin_id=diary"), "{line}");
        assert!(line.contains("ended=\"done\""), "{line}");
        assert!(line.contains("about=m_"), "{line}");
    }
    assert!(!log.contains("heard speak"));
    let bodies: Vec<&str> = heard
        .iter()
        .map(|message| message["body"].as_str().unwrap())
        .collect();
    assert_eq!(bodies, ["speak", "speak again", "last"]);
}

#[test]
fn a_plugin_does_not_hear_itself_with_or_without_the_gateway() {
    // As in Nexus itself: several threads, with enough stack for the unoptimised IPC futures.
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .thread_stack_size(16 * 1024 * 1024)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async { tokio::spawn(a_plugin_does_not_hear_itself()).await })
        .unwrap();
}

/// What the Gateway gets from local programs that post here, and a way to post as one of a plugin.
struct Posts {
    home: PathBuf,
    got: Arc<std::sync::Mutex<Vec<Value>>>,
}

impl Posts {
    async fn at(home: &Path) -> Self {
        let got = Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
        let gateway = Arc::clone(&got);
        let app = axum::Router::new().route(
            "/api/v1/messages",
            axum::routing::post(move |axum::Json(body): axum::Json<Value>| async move {
                gateway.lock().unwrap().push(body);
                let ack = json!({ "messageId": "m_1" });
                (axum::http::StatusCode::CREATED, axum::Json(ack))
            }),
        );
        serve_as_gateway(home, app).await;
        Self {
            home: home.into(),
            got,
        }
    }

    async fn post(&self, plugin: Option<&str>) -> std::process::Output {
        let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_nexus"));
        command
            .args(["msg", "post", "talk", "-m", "hello"])
            .env_clear()
            .env("PATH", std::env::var("PATH").unwrap_or_default())
            .env("HOME", &self.home)
            .env("NEXUS_HOME", &self.home)
            .env("NEXUS_NO_AUTOSTART", "1");
        if let Some(plugin) = plugin {
            command.env("NEXUS_PLUGIN_ID", plugin);
        }
        command.output().await.unwrap()
    }

    /// A plugin's program sends nothing and says why; the person's message goes out.
    async fn only_the_person_sends(&self) {
        let refused = self.post(Some("diary")).await;
        assert!(!refused.status.success());
        let reason = String::from_utf8_lossy(&refused.stderr).into_owned();
        assert!(reason.contains("which plugin"), "{reason}");
        assert!(self.got.lock().unwrap().is_empty());

        let sent = self.post(None).await;
        assert!(
            sent.status.success(),
            "{}",
            String::from_utf8_lossy(&sent.stderr)
        );
        let bodies = self.got.lock().unwrap().clone();
        assert_eq!(bodies.len(), 1);
        assert!(bodies[0].get("originProof").is_none(), "{bodies:?}");
    }
}

#[tokio::test]
async fn while_nexus_does_not_answer_a_plugin_does_not_send_but_a_person_does() {
    let home = tempfile::tempdir().unwrap();
    Posts::at(home.path()).await.only_the_person_sends().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_plugin_nexus_does_not_recognise_does_not_send_but_a_person_does() {
    let home = Home::new().await;
    DaemonState::new(&home.state.store)
        .set_boot_epoch("boot", nexus_common::now())
        .await
        .unwrap();
    let _ipc =
        daemon_ipc::spawn_daemon_ipc(home.state.clone(), "boot".into(), home.path()).unwrap();
    // One program of a plugin runs, but the one that sends does not belong to it.
    home.listen_to_messages(&listener(home.path(), "0")).await;
    home.agent("alpha").await;
    Posts::at(home.path()).await.only_the_person_sends().await;
}

#[tokio::test]
async fn a_proof_from_before_a_restart_is_refused_and_nothing_is_sent() {
    let mut home = Home::new().await;
    home.agent("alpha").await;
    let proof = home
        .state
        .plugin_manager
        .worker_pool()
        .origin_proof("diary");
    home = restart(home).await;
    let send = |proof: Value| {
        let body = json!({
            "to": { "verb": "dm", "name": "alpha" }, "body": "hello", "originProof": proof
        });
        let request = json!({
            "version": nexus_contracts::DAEMON_IPC_PROTOCOL_VERSION, "token": "t", "requestId": "r",
            "caller": person_on_the_wire(),
            "call": {
                "mode": "enqueue", "commandId": format!("c-{proof}"),
                "kind": command_kinds::message_post::SEND, "params": body
            }
        });
        let state = &home.state;
        async move {
            let request = serde_json::from_value(request).unwrap();
            Box::pin(daemon_ipc::handle_request(state, "t", request)).await
        }
    };

    let refused = send(json!(proof)).await.error.unwrap();
    assert!(refused.message.contains("which plugin"), "{refused:?}");
    let known = home
        .state
        .plugin_manager
        .worker_pool()
        .origin_proof("diary");
    for proof in [json!(known), Value::Null] {
        let answer = send(proof).await;
        assert!(answer.error.is_none(), "{answer:?}");
    }
}

fn person_on_the_wire() -> Value {
    json!({
        "name": "operator", "project": "default", "sessionId": "local-operator",
        "runtimeId": "local-operator", "kind": "human", "locality": "local", "tier": "admin"
    })
}

impl Home {
    async fn listen_to_settled(&self, script: &str) {
        self.install(
            json!({
                "id": "tracker",
                "hooks": [{
                    "hook": "message.settled", "rpc": "settled",
                    "transport": "worker", "timeoutMs": 10000
                }]
            }),
            script,
        )
        .await;
        self.enable("tracker").await;
    }

    async fn heard_settled(&self, count: usize) -> Vec<Value> {
        let settled = || -> Vec<Value> {
            heard(self.path(), "tracker")
                .iter()
                .flat_map(|call| call["settled"].as_array().cloned().unwrap_or_default())
                .collect()
        };
        for _ in 0..200 {
            if settled().len() >= count {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        settled()
    }
}

#[tokio::test]
async fn settled_hook_reports_delivered_failed_refused_and_unknown_in_order() {
    let home = Home::new().await;
    home.listen_to_settled(&listener(home.path(), "0")).await;
    let alpha = home.agent("alpha").await;
    let beta = home.agent("beta").await;
    let inbox = nexus_store::repos::Inbox::new(&home.state.store);

    let m_delivered = home
        .send(&person(), SendTarget::dm_name("alpha"), "one")
        .await;
    home.take_in(&m_delivered).await;
    inbox
        .mark_delivered(&MessageId(m_delivered.clone()), &alpha.session)
        .await
        .unwrap();
    home.state
        .project_delivery_settlement_for_message_for_test(
            &MessageId(m_delivered.clone()),
            &alpha.session,
        )
        .await;

    let m_failed = home
        .send(&beta, SendTarget::dm_name("alpha"), "two")
        .await;
    inbox
        .mark_delivery_error(
            &MessageId(m_failed.clone()),
            &alpha.session,
            nexus_store::repos::inbox::TARGET_UNREACHABLE_ERROR_CODE,
            "session is offline",
            None,
        )
        .await
        .unwrap();
    home.state
        .project_delivery_settlement_for_message_for_test(
            &MessageId(m_failed.clone()),
            &alpha.session,
        )
        .await;

    let m_refused = home
        .send(&person(), SendTarget::dm_name("alpha"), "three")
        .await;
    inbox
        .mark_delivery_error(
            &MessageId(m_refused.clone()),
            &alpha.session,
            nexus_store::repos::RECIPIENT_PURGED_ERROR_CODE,
            "recipient was removed",
            None,
        )
        .await
        .unwrap();
    home.state
        .project_delivery_settlement_for_message_for_test(
            &MessageId(m_refused.clone()),
            &alpha.session,
        )
        .await;

    let m_unknown = home
        .send(&person(), SendTarget::dm_name("alpha"), "four")
        .await;
    home.take_in(&m_unknown).await;
    inbox
        .mark_delivery_error(
            &MessageId(m_unknown.clone()),
            &alpha.session,
            nexus_store::repos::inbox::COMPLETION_TIMEOUT_ERROR_CODE,
            "native response source readiness timed out",
            None,
        )
        .await
        .unwrap();
    home.state
        .project_delivery_settlement_for_message_for_test(
            &MessageId(m_unknown.clone()),
            &alpha.session,
        )
        .await;

    let heard = home.heard_settled(4).await;
    assert_eq!(heard.len(), 4, "{heard:?}");

    let ids: Vec<&str> = heard
        .iter()
        .map(|item| item["messageId"].as_str().unwrap())
        .collect();
    assert_eq!(ids, [&m_delivered, &m_failed, &m_refused, &m_unknown]);

    let alpha_id = alpha.agent_id.as_ref().unwrap().0.as_str();
    for item in &heard {
        assert_eq!(item["recipient"], json!({ "id": alpha_id }));
        assert!(item["settledAt"].as_i64().unwrap_or(0) > 0);
    }

    assert_eq!(heard[0]["outcome"], "delivered");
    assert_eq!(heard[0]["reason"], Value::Null);
    assert_eq!(heard[0]["code"], Value::Null);

    assert_eq!(heard[1]["outcome"], "failed");
    assert_eq!(heard[1]["reason"], "session is offline");
    assert_eq!(heard[1]["code"], "target_unreachable");

    assert_eq!(heard[2]["outcome"], "refused");
    assert_eq!(heard[2]["reason"], "recipient was removed");
    assert_eq!(heard[2]["code"], "recipient_purged");

    assert_eq!(heard[3]["outcome"], "unknown");
    assert_eq!(heard[3]["reason"], "native response source readiness timed out");
    assert_eq!(heard[3]["code"], "completion_timeout");
}

#[tokio::test]
async fn settled_hook_survives_restart_until_taken() {
    let mut home = Home::new().await;
    fs::write(home.path().join("broken"), "1").unwrap();
    home.listen_to_settled(&listener(home.path(), "0")).await;
    let alpha = home.agent("alpha").await;

    let msg_id = home
        .send(&person(), SendTarget::dm_name("alpha"), "persist me")
        .await;
    nexus_store::repos::Inbox::new(&home.state.store)
        .mark_delivery_error(
            &MessageId(msg_id.clone()),
            &alpha.session,
            nexus_store::repos::inbox::TARGET_UNREACHABLE_ERROR_CODE,
            "temporarily offline",
            None,
        )
        .await
        .unwrap();
    home.state
        .project_delivery_settlement_for_message_for_test(&MessageId(msg_id.clone()), &alpha.session)
        .await;

    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(heard(home.path(), "tracker").is_empty());

    fs::remove_file(home.path().join("broken")).unwrap();
    home = restart(home).await;
    let heard = home.heard_settled(1).await;
    assert_eq!(heard.len(), 1, "{heard:?}");
    assert_eq!(heard[0]["messageId"], msg_id);
    assert_eq!(heard[0]["outcome"], "failed");
    assert_eq!(heard[0]["reason"], "temporarily offline");
}

#[tokio::test]
async fn settled_hook_hides_notifications_and_remote_messages() {
    let home = Home::new().await;
    home.listen_to_settled(&listener(home.path(), "0")).await;
    let alpha = home.agent("alpha").await;
    let inbox = nexus_store::repos::Inbox::new(&home.state.store);

    let notif = home
        .state
        .bus
        .notify(
            &person(),
            nexus_contracts::NotifySendRequest {
                target: nexus_contracts::NotifyTarget::Name {
                    name: "alpha".into(),
                },
                body: "internal notice".into(),
                source: Some("system".into()),
                idempotency_key: None,
                quiet: false,
            },
        )
        .await
        .unwrap()
        .message_id;
    inbox
        .mark_delivery_error(
            &notif,
            &alpha.session,
            nexus_store::repos::inbox::TARGET_UNREACHABLE_ERROR_CODE,
            "offline",
            None,
        )
        .await
        .unwrap();
    home.state
        .project_delivery_settlement_for_message_for_test(&notif, &alpha.session)
        .await;

    let remote_caller = Caller {
        locality: Locality::External,
        access: Some("peer".into()),
        ..person()
    };
    let remote = home
        .state
        .bus
        .send_in_context(
            &remote_caller,
            SendRequest {
                to: SendTarget::dm_name("alpha"),
                summary: None,
                body: "from remote peer".into(),
                mention: vec![],
                metadata: json!({ "peer": { "node": "other-node" } })
                    .as_object()
                    .cloned(),
                idempotency_key: None,
                auto_reply: false,
            },
            SendContext {
                provenance: VerifiedMessageProvenance {
                    node: Some("other-node".into()),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .message_id;
    inbox
        .mark_delivery_error(
            &remote,
            &alpha.session,
            nexus_store::repos::inbox::TARGET_UNREACHABLE_ERROR_CODE,
            "offline",
            None,
        )
        .await
        .unwrap();
    home.state
        .project_delivery_settlement_for_message_for_test(&remote, &alpha.session)
        .await;

    let visible = home
        .send(&person(), SendTarget::dm_name("alpha"), "local message")
        .await;
    inbox
        .mark_delivery_error(
            &MessageId(visible.clone()),
            &alpha.session,
            nexus_store::repos::inbox::TARGET_UNREACHABLE_ERROR_CODE,
            "offline",
            None,
        )
        .await
        .unwrap();
    home.state
        .project_delivery_settlement_for_message_for_test(&MessageId(visible.clone()), &alpha.session)
        .await;

    let heard = home.heard_settled(1).await;
    assert_eq!(heard.len(), 1, "{heard:?}");
    assert_eq!(heard[0]["messageId"], visible);
    assert_eq!(heard[0]["outcome"], "failed");
}

#[tokio::test]
async fn settled_hook_fires_when_transport_message_row_is_absent_after_restart() {
    let mut home = Home::new().await;
    home.listen_to_settled(&listener(home.path(), "0")).await;
    let alpha = home.agent("alpha").await;

    let msg_id = home
        .send(&person(), SendTarget::dm_name("alpha"), "in flight at crash")
        .await;
    home.take_in(&msg_id).await;
    home.state
        .store
        .identity_conn()
        .execute(
            "UPDATE delivery_obligations SET state = 'injecting' WHERE message_id = ?1",
            [msg_id.as_str()],
        )
        .await
        .unwrap();

    // Restart clears boot-scoped transport.db messages; restoration settles the injecting
    // obligation as unknown while only nexus.db.delivery_obligations holds the message payload.
    home = restart(home).await;
    home.state
        .store
        .conn
        .execute("DELETE FROM messages WHERE message_id = ?1", [msg_id.as_str()])
        .await
        .unwrap();
    home.state
        .restore_unsettled_delivery_obligations_once()
        .await
        .unwrap();

    let heard = home.heard_settled(1).await;
    assert_eq!(heard.len(), 1, "{heard:?}");
    assert_eq!(heard[0]["messageId"], msg_id);
    assert_eq!(
        heard[0]["recipient"],
        json!({ "id": alpha.agent_id.as_ref().unwrap().0 })
    );
    assert_eq!(heard[0]["outcome"], "unknown");
    assert_eq!(heard[0]["code"], "delivery_outcome_unknown");
}

#[tokio::test]
async fn a_failed_notice_still_commits_the_message_without_partial_delivery() {
    let home = Home::new().await;
    home.listen_to_messages(&listener(home.path(), "0")).await;
    let sender = home.agent("sender").await;
    home.state
        .store
        .conn
        .execute_batch(
            "CREATE TRIGGER reject_notice BEFORE INSERT ON hook_notices_due
         BEGIN SELECT RAISE(ABORT,'listener unavailable'); END;",
        )
        .await
        .unwrap();
    let id = home
        .send(&sender, SendTarget::dm_name("operator"), "still delivered")
        .await;
    let mut rows = home
        .state
        .store
        .conn
        .query(
            "SELECT body, (SELECT count(*) FROM hook_notices) FROM messages WHERE message_id = ?1",
            [id.as_str()],
        )
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<String>(0).unwrap(), "still delivered");
    assert_eq!(row.get::<i64>(1).unwrap(), 0);
    drop(rows);
    home.state
        .store
        .conn
        .execute("DROP TRIGGER reject_notice", ())
        .await
        .unwrap();
    let next = home
        .send(&sender, SendTarget::dm_name("operator"), "next")
        .await;
    assert_eq!(home.heard_messages(1).await[0]["messageId"], json!(next));
}
