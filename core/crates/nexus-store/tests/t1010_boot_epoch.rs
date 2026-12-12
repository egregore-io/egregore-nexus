//! Boot authoring through the existing public repository path, never a proxy setup setter.
//! All raw corruption/trigger writes target disposable test stores only.

use nexus_store::repos::daemon_state::runtime_binding_epoch_key;
use nexus_store::repos::{AgentRuntimes, DaemonState, NewAgentRuntime};
use nexus_store::{DaemonStore, Store};
use std::sync::Arc;

const CORE: &str = "core_epoch";
const MAX_CORE: u64 = 9_007_199_254_740_991;

struct OwnedTestDirectory(std::path::PathBuf);
impl Drop for OwnedTestDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

async fn memory() -> Store {
    let store = Store::open(":memory:").await.unwrap();
    store.migrate().await.unwrap();
    store
}

async fn raw(store: &Store, key: &str) -> Option<(String, i64)> {
    let mut rows = store
        .identity_conn()
        .query(
            "SELECT value,updated_at FROM daemon_state WHERE key=?1",
            libsql::params![key],
        )
        .await
        .unwrap();
    rows.next()
        .await
        .unwrap()
        .map(|row| (row.get::<String>(0).unwrap(), row.get::<i64>(1).unwrap()))
}

async fn seed(store: &Store, key: &str, value: &str) {
    store.identity_conn().execute(
        "INSERT INTO daemon_state(key,value,updated_at) VALUES(?1,?2,17) ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=excluded.updated_at",
        libsql::params![key,value],
    ).await.unwrap();
}

async fn runtime(store: &Store) {
    AgentRuntimes::new(store)
        .create(NewAgentRuntime {
            runtime_id: "runtime".into(),
            agent_id: "agent".into(),
            harness: "opaque".into(),
            cwd: None,
            transport: None,
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn a_new_boot_authors_one_core_ordinal_and_same_current_boot_is_a_full_noop() {
    let store = memory().await;
    let repo = DaemonState::new(&store);
    assert_eq!(repo.current_core_epoch().await.unwrap(), 0);
    assert_eq!(
        raw(&store, CORE).await,
        None,
        "reads must not initialize anything"
    );
    // Canonical zero is valid for a new boot, unlike corruption or exhaustion.
    let zero_store = memory().await;
    seed(&zero_store, "boot_epoch", "prior").await;
    seed(&zero_store, CORE, "0").await;
    DaemonState::new(&zero_store)
        .set_boot_epoch("new", 100)
        .await
        .unwrap();
    assert_eq!(raw(&zero_store, CORE).await, Some(("1".into(), 100)));
    assert_eq!(
        raw(&zero_store, "boot_epoch").await,
        Some(("new".into(), 100))
    );
    repo.set_boot_epoch("opaque-A", 100).await.unwrap();
    assert_eq!(raw(&store, CORE).await, Some(("1".into(), 100)));
    let before = (raw(&store, "boot_epoch").await, raw(&store, CORE).await);
    repo.set_boot_epoch("opaque-A", 200).await.unwrap();
    assert_eq!(
        (raw(&store, "boot_epoch").await, raw(&store, CORE).await),
        before
    );
    repo.set_boot_epoch("opaque-B", 300).await.unwrap();
    assert_eq!(raw(&store, CORE).await, Some(("2".into(), 300)));
    assert_eq!(
        repo.boot_epoch().await.unwrap().as_deref(),
        Some("opaque-B")
    );
    repo.set_boot_epoch("opaque-A", 400).await.unwrap();
    assert_eq!(
        repo.current_core_epoch().await.unwrap(),
        3,
        "no historical UUID journal or reset"
    );
}

#[tokio::test]
async fn simultaneous_same_boot_calls_do_not_allocate_multiple_ordinals() {
    let store = Arc::new(memory().await);
    let mut calls = Vec::new();
    for index in 0..12 {
        let store = store.clone();
        calls.push(tokio::spawn(async move {
            DaemonState::new(&store)
                .set_boot_epoch("one-boot", 100 + index)
                .await
                .unwrap();
        }));
    }
    for call in calls {
        call.await.unwrap();
    }
    assert_eq!(
        DaemonState::new(&store).current_core_epoch().await.unwrap(),
        1
    );
    let left = store.clone();
    let right = store.clone();
    let (a, b) = tokio::join!(
        async move { DaemonState::new(&left).set_boot_epoch("next-A", 200).await },
        async move { DaemonState::new(&right).set_boot_epoch("next-B", 201).await },
    );
    a.unwrap();
    b.unwrap();
    assert_eq!(
        DaemonState::new(&store).current_core_epoch().await.unwrap(),
        3
    );
}

#[tokio::test]
async fn same_current_boot_with_bad_numeric_state_stays_available_without_repair() {
    // STALE under the revised owner policy: proxy validation cannot prevent daemon startup.
    for numeric in [None, Some("0"), Some("broken"), Some("9007199254740991")] {
        let store = memory().await;
        seed(&store, "boot_epoch", "existing-boot").await;
        if let Some(value) = numeric {
            seed(&store, CORE, value).await;
        }
        let before = (raw(&store, "boot_epoch").await, raw(&store, CORE).await);
        DaemonState::new(&store)
            .set_boot_epoch("existing-boot", 100)
            .await
            .unwrap();
        assert_eq!(
            (raw(&store, "boot_epoch").await, raw(&store, CORE).await),
            before
        );
        let read = DaemonState::new(&store).current_core_epoch().await;
        if numeric.is_none() || numeric == Some("0") {
            assert_eq!(read.unwrap(), 0);
        } else {
            assert!(read.is_err(), "{numeric:?}");
        }
    }
}

#[tokio::test]
async fn bad_core_values_disable_proxy_reads_but_do_not_prevent_a_new_boot() {
    // STALE: bad proxy state must leave the numeric evidence untouched, not kill the daemon.
    for value in [
        "",
        "broken",
        "1tail",
        "1.5",
        "1e2",
        "-1",
        "+1",
        "01",
        " 1",
        "9007199254740991",
        "9007199254740992",
        "18446744073709551616",
    ] {
        let store = memory().await;
        seed(&store, "boot_epoch", "prior").await;
        seed(&store, CORE, value).await;
        DaemonState::new(&store)
            .set_boot_epoch("next", 100)
            .await
            .unwrap();
        assert_eq!(
            raw(&store, "boot_epoch").await,
            Some(("next".into(), 100)),
            "{value:?}"
        );
        assert_eq!(
            raw(&store, CORE).await,
            Some((value.into(), 17)),
            "{value:?}"
        );
        assert!(
            DaemonState::new(&store).current_core_epoch().await.is_err(),
            "{value:?}"
        );
    }
}

#[tokio::test]
async fn reaching_core_max_disables_proxy_reads_but_later_boots_still_commit() {
    let store = memory().await;
    let repo = DaemonState::new(&store);
    seed(&store, "boot_epoch", "prior").await;
    seed(&store, CORE, &(MAX_CORE - 2).to_string()).await;
    repo.set_boot_epoch("last-usable", 90).await.unwrap();
    assert_eq!(repo.current_core_epoch().await.unwrap(), MAX_CORE - 1);
    repo.set_boot_epoch("last", 100).await.unwrap();
    assert_eq!(raw(&store, CORE).await, Some((MAX_CORE.to_string(), 100)));
    assert!(repo.current_core_epoch().await.is_err());
    repo.set_boot_epoch("exhausted", 200).await.unwrap();
    assert_eq!(
        raw(&store, "boot_epoch").await,
        Some(("exhausted".into(), 200))
    );
    assert_eq!(raw(&store, CORE).await, Some((MAX_CORE.to_string(), 100)));
    assert!(repo.current_core_epoch().await.is_err());
    let before = (raw(&store, "boot_epoch").await, raw(&store, CORE).await);
    repo.set_boot_epoch("exhausted", 300).await.unwrap();
    assert_eq!(
        (raw(&store, "boot_epoch").await, raw(&store, CORE).await),
        before
    );
}

#[tokio::test]
async fn real_boot_pair_write_failures_roll_back_both_keys_and_release_the_writer() {
    // Proxy value refusal is degradable; an actual database write failure is not.
    for failed_key in ["boot_epoch", CORE] {
        let store = memory().await;
        seed(&store, "boot_epoch", "prior").await;
        seed(&store, CORE, "41").await;
        store.identity_conn().execute_batch(&format!(
            "CREATE TRIGGER reject_pair BEFORE UPDATE ON daemon_state WHEN NEW.key='{failed_key}' BEGIN SELECT RAISE(ABORT,'fixture pair write failure'); END;"
        )).await.unwrap();
        let before = (raw(&store, "boot_epoch").await, raw(&store, CORE).await);
        assert!(DaemonState::new(&store)
            .set_boot_epoch("reject", 100)
            .await
            .is_err());
        assert_eq!(
            (raw(&store, "boot_epoch").await, raw(&store, CORE).await),
            before
        );
        store
            .identity_conn()
            .execute_batch("DROP TRIGGER reject_pair")
            .await
            .unwrap();
        DaemonState::new(&store)
            .set_boot_epoch("accepted", 200)
            .await
            .unwrap();
        assert_eq!(
            DaemonState::new(&store).current_core_epoch().await.unwrap(),
            42
        );
    }
}

#[tokio::test]
async fn malformed_runtime_counters_keep_legacy_cast_semantics_without_blocking_stop() {
    // STALE: this slice must not change existing runtime binding/Stop policy.
    for (value, expected) in [
        ("", "1"),
        ("garbage", "1"),
        ("2tail", "3"),
        ("1.5", "2"),
        ("-1", "0"),
        ("+1", "2"),
        ("01", "2"),
        ("9223372036854775808", "9.22337203685478e+18"),
    ] {
        let store = memory().await;
        runtime(&store).await;
        let key = runtime_binding_epoch_key("runtime");
        seed(&store, &key, value).await;
        AgentRuntimes::new(&store).stop("runtime").await.unwrap();
        let row = AgentRuntimes::new(&store)
            .find_by_runtime_id("runtime")
            .await
            .unwrap()
            .unwrap();
        assert!(!row.active && row.stopped_at.is_some(), "{value:?}");
        assert_eq!(
            DaemonState::new(&store)
                .runtime_binding_epoch("runtime")
                .await
                .unwrap(),
            expected,
            "{value:?}"
        );
        assert_eq!(raw(&store, CORE).await, None);
    }
}

#[tokio::test]
async fn runtime_zero_wider_i64_range_and_overflow_preserve_the_original_sql_behavior() {
    for initial in [0u64, MAX_CORE + 1, i64::MAX as u64 - 1] {
        let store = memory().await;
        runtime(&store).await;
        let key = runtime_binding_epoch_key("runtime");
        seed(&store, &key, &initial.to_string()).await;
        AgentRuntimes::new(&store).stop("runtime").await.unwrap();
        assert_eq!(
            DaemonState::new(&store)
                .runtime_binding_epoch("runtime")
                .await
                .unwrap(),
            (initial + 1).to_string()
        );
        assert_eq!(raw(&store, CORE).await, None);
    }
    let store = memory().await;
    runtime(&store).await;
    let key = runtime_binding_epoch_key("runtime");
    seed(&store, &key, &i64::MAX.to_string()).await;
    AgentRuntimes::new(&store).stop("runtime").await.unwrap();
    assert_eq!(
        DaemonState::new(&store)
            .runtime_binding_epoch("runtime")
            .await
            .unwrap(),
        "9.22337203685478e+18"
    );
    assert!(
        !AgentRuntimes::new(&store)
            .find_by_runtime_id("runtime")
            .await
            .unwrap()
            .unwrap()
            .active
    );
}

#[tokio::test]
async fn the_boot_pair_is_persistent_identity_state_and_survives_split_store_reopen() {
    let directory = std::env::temp_dir().join(format!(
        "nexus-boot-pair-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir(&directory).unwrap();
    let cleanup = OwnedTestDirectory(directory);
    let path = cleanup.0.join("identity.db");
    {
        let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
        let store = daemon.compatibility_store();
        DaemonState::new(&store)
            .set_boot_epoch("first", 100)
            .await
            .unwrap();
        assert_eq!(
            DaemonState::new(&store).current_core_epoch().await.unwrap(),
            1
        );
        let mut tables = daemon
            .transport()
            .conn
            .query(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='daemon_state'",
                (),
            )
            .await
            .unwrap();
        assert!(tables.next().await.unwrap().is_none());
    }
    {
        let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
        let store = daemon.compatibility_store();
        let repo = DaemonState::new(&store);
        repo.set_boot_epoch("first", 200).await.unwrap();
        assert_eq!(raw(&store, CORE).await, Some(("1".into(), 100)));
        repo.set_boot_epoch("second", 300).await.unwrap();
        assert_eq!(repo.current_core_epoch().await.unwrap(), 2);
    }
    drop(cleanup);
}
