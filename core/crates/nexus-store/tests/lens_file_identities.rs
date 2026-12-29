//! File identity invariants through the embedded Lens store and its atomic batch API.
use nexus_store::lens_store::{
    LensBatchRequest, LensStoreBackend, LensStoreError, SqliteLensStore,
};
use serde_json::{json, Value};
use std::path::PathBuf;
use uuid::Uuid;

struct TestDir(PathBuf);

impl TestDir {
    async fn new() -> Self {
        // libsql must configure SQLite before the first direct SQLite handle.
        // All tests share this process and may be scheduled in any order.
        libsql::Builder::new_local(":memory:")
            .build()
            .await
            .unwrap();
        let dir = std::env::temp_dir().join(format!("lens-files-{}", Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        Self(dir)
    }
    fn path(&self) -> PathBuf {
        self.0.join("lens.db")
    }
}
impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const FIRST: &str = "file_11111111111111111111111111111111";
const SECOND: &str = "file_22222222222222222222222222222222";

fn insert(id: &str, project: Option<&str>) -> Value {
    json!({"op":"insert","table":"file_identities","row":{
        "file_id":id,"project_id":project,"path":r"C:\Notes\A.md","location":"c:/notes/a.md","revision":1
    }})
}

fn change(set: Value, revision: i64) -> Value {
    json!({"op":"update","table":"file_identities","set":set,"expectChanges":{"min":1,"max":1},
        "filter":[{"col":"file_id","op":"eq","value":FIRST},{"col":"revision","op":"eq","value":revision}]})
}

async fn batch(db: &SqliteLensStore, operations: Value) -> Result<(), LensStoreError> {
    db.batch(LensBatchRequest {
        caller_principal: "operator".into(),
        subject: "file-test".into(),
        mutation_id: Uuid::new_v4().to_string(),
        intent_digest: "digest".into(),
        expected_revision: None,
        visibility: Default::default(),
        operation_label: "file-test".into(),
        operations: serde_json::from_value(operations).unwrap(),
    })
    .await
    .map(|_| ())
}

async fn rows(db: &SqliteLensStore, table: &str) -> Value {
    let read = db
        .read(serde_json::from_value(json!({"table":table})).unwrap())
        .await
        .unwrap();
    json!(read.rows)
}

#[tokio::test]
async fn identity_and_anchor_are_atomic_and_survive_reopen_and_location_reuse() {
    let dir = TestDir::new().await;
    let db = SqliteLensStore::open(dir.path()).unwrap();
    let anchor = |id: &str| {
        json!({"op":"insert","table":"file_comment_anchors","row":{
            "thread_id":"th","file_id":id,"start_line":1,"end_line":1,"state":"placed","updated_at":1
        }})
    };
    assert!(batch(&db, json!([insert(FIRST, None), anchor(SECOND)]))
        .await
        .is_err());
    assert_eq!(rows(&db, "file_identities").await, json!([]));
    batch(&db, json!([insert(FIRST, None), anchor(FIRST)]))
        .await
        .unwrap();
    assert!(batch(&db, json!([insert(SECOND, None)])).await.is_err());
    drop(db);
    let db = SqliteLensStore::open(dir.path()).unwrap();
    assert_eq!(rows(&db, "file_identities").await[0]["file_id"], FIRST);
    let rename = change(
        json!({"path":"C:/Notes/B.md","location":"c:/notes/b.md","revision":2}),
        1,
    );
    batch(&db, json!([rename, insert(SECOND, None)]))
        .await
        .unwrap();
    assert!(batch(&db, json!([rename])).await.is_err());
    assert_eq!(rows(&db, "file_comment_anchors").await[0]["file_id"], FIRST);
    assert_eq!(
        rows(&db, "file_identities").await.as_array().unwrap().len(),
        2
    );
}

#[tokio::test]
async fn identities_are_permanent_and_scoped_to_the_original_project() {
    let dir = TestDir::new().await;
    let db = SqliteLensStore::open(dir.path()).unwrap();
    for bad in [
        "/tmp/a",
        "file_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
        "file_123",
    ] {
        assert!(batch(&db, json!([insert(bad, None)])).await.is_err());
    }
    batch(
        &db,
        json!([insert(FIRST, Some("a")), insert(SECOND, Some("b"))]),
    )
    .await
    .unwrap();
    for bad in [
        json!({"file_id":"file_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}),
        json!({"project_id":"c"}),
        json!({"path":null}),
        json!({"location":null}),
        json!({"revision":0}),
        json!({"revision":2}),
        json!({"path":"C:/Notes/A.md"}),
    ] {
        assert!(batch(&db, json!([change(bad, 1)])).await.is_err());
    }
    assert!(
        batch(&db, json!([{"op":"delete","table":"file_identities"}]))
            .await
            .is_err()
    );
    for id in [FIRST, "file_33333333333333333333333333333333"] {
        let mut replacement = insert(id, Some("a"));
        replacement["op"] = json!("upsert");
        assert!(batch(&db, json!([replacement])).await.is_err());
    }
    let guard = change(json!({"revision":1}), 1);
    let case_change = change(json!({"path":r"C:\Notes\a.md","revision":2}), 1);
    batch(&db, json!([guard, case_change])).await.unwrap();
    let detach = change(json!({"path":null,"location":null,"revision":3}), 2);
    batch(
        &db,
        json!([
            detach,
            insert("file_33333333333333333333333333333333", Some("a"))
        ]),
    )
    .await
    .unwrap();
    assert_eq!(
        rows(&db, "file_identities").await.as_array().unwrap().len(),
        3
    );
}

#[tokio::test]
async fn refuses_the_pre_release_path_schema_without_converting_it() {
    let dir = TestDir::new().await;
    let db = libsql::Builder::new_local(dir.path())
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    conn.execute("CREATE TABLE file_owners(path TEXT PRIMARY KEY)", ())
        .await
        .unwrap();
    let err = SqliteLensStore::open(dir.path()).err().unwrap();
    assert!(
        err.to_string()
            .contains("incompatible path-based Lens file schema"),
        "{err}"
    );
    assert!(conn
        .query("SELECT * FROM file_identities", ())
        .await
        .is_err());
}

#[tokio::test]
async fn refuses_pre_address_comment_entries_schema_without_converting_it() {
    let dir = TestDir::new().await;
    let db = libsql::Builder::new_local(dir.path())
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    conn.execute(
        "CREATE TABLE comment_entries(id TEXT PRIMARY KEY, thread_id TEXT NOT NULL)",
        (),
    )
    .await
    .unwrap();
    let err = SqliteLensStore::open(dir.path()).err().unwrap();
    assert!(
        err.to_string()
            .contains("incompatible pre-address Lens threads schema"),
        "{err}"
    );
    assert!(conn.query("SELECT * FROM review_files", ()).await.is_err());
}

#[tokio::test]
async fn attached_identity_can_be_adopted_once_in_place() {
    let dir = TestDir::new().await;
    let db = SqliteLensStore::open(dir.path()).unwrap();
    batch(&db, json!([insert(FIRST, None)])).await.unwrap();
    for bad in [
        json!({"project_id":"a"}),
        json!({"project_id":"a","revision":3}),
        json!({"project_id":"a","revision":2,"path":"C:/Notes/a.md"}),
        json!({"project_id":"a","revision":2,"location":"c:/notes/b.md"}),
        json!({"project_id":"a","revision":2,"path":null,"location":null}),
    ] {
        assert!(batch(&db, json!([change(bad, 1)])).await.is_err());
    }
    let adopt = change(json!({"project_id":"a","revision":2}), 1);
    batch(
        &db,
        json!([
            adopt,
            change(json!({"revision":2}), 2),
            insert(SECOND, Some("b"))
        ]),
    )
    .await
    .unwrap();
    for project in [None, Some("c")] {
        assert!(batch(
            &db,
            json!([change(json!({"project_id":project,"revision":3}), 2)])
        )
        .await
        .is_err());
    }
    drop(db);
    let db = SqliteLensStore::open(dir.path()).unwrap();
    let records = rows(&db, "file_identities").await;
    let adopted = records
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["file_id"] == FIRST)
        .unwrap();
    assert_eq!(adopted["project_id"], "a");
    assert_eq!(adopted["revision"], 2);
}

#[tokio::test]
async fn detached_identity_cannot_be_adopted() {
    let dir = TestDir::new().await;
    let db = SqliteLensStore::open(dir.path()).unwrap();
    let detach = change(json!({"path":null,"location":null,"revision":2}), 1);
    batch(&db, json!([insert(FIRST, None), detach]))
        .await
        .unwrap();
    let adopt = change(json!({"project_id":"a","revision":3}), 2);
    assert!(batch(&db, json!([adopt])).await.is_err());
}

#[tokio::test]
async fn scoped_and_unscoped_files_cannot_share_a_location_in_either_order() {
    for (first, second) in [(None, Some("a")), (Some("a"), None)] {
        let dir = TestDir::new().await;
        let db = SqliteLensStore::open(dir.path()).unwrap();
        batch(&db, json!([insert(FIRST, first)])).await.unwrap();
        for op in ["insert", "upsert"] {
            let mut other = insert(SECOND, second);
            other["op"] = json!(op);
            assert!(batch(&db, json!([other])).await.is_err());
        }
        let mut other = insert(SECOND, second);
        other["row"]["location"] = json!("c:/notes/b.md");
        other["row"]["path"] = json!("C:/Notes/B.md");
        batch(&db, json!([other])).await.unwrap();
        let rename = change(
            json!({"path":"C:/Notes/B.md","location":"c:/notes/b.md","revision":2}),
            1,
        );
        assert!(batch(&db, json!([rename])).await.is_err());
        assert_eq!(
            rows(&db, "file_identities").await.as_array().unwrap().len(),
            2
        );
    }
}

#[tokio::test]
async fn stale_location_and_location_collisions_return_file_identity_conflict() {
    let dir = TestDir::new().await;
    let db = SqliteLensStore::open(dir.path()).unwrap();
    batch(&db, json!([insert(FIRST, Some("proj_a"))]))
        .await
        .unwrap();

    // 1. Guarded update against a stale location/revision returns file_identity_conflict
    //    (compare_mismatch), never Forbidden.
    let stale_guard = json!({
        "op": "update",
        "table": "file_identities",
        "set": { "path": r"C:\Notes\B.md", "location": "c:/notes/b.md", "revision": 2 },
        "filter": [
            { "col": "file_id", "op": "eq", "value": FIRST },
            { "col": "location", "op": "eq", "value": "c:/notes/stale.md" },
            { "col": "revision", "op": "eq", "value": 1 }
        ],
        "expectChanges": { "min": 1, "max": 1 }
    });
    match batch(&db, json!([stale_guard])).await {
        Err(LensStoreError::Conflict {
            kind: "file_identity_conflict",
            data: Some(data),
            ..
        }) => {
            assert_eq!(data["cause"], "compare_mismatch");
            assert_eq!(data["table"], "file_identities");
            assert_eq!(data["operationIndex"], 0);
            assert_eq!(data["actual"], 0);
            assert_eq!(data["min"], 1);
        }
        other => panic!("expected file_identity_conflict(compare_mismatch), got {other:?}"),
    }

    // 2. Concurrent insert colliding on the same scoped location returns file_identity_conflict
    //    (location_conflict).
    match batch(&db, json!([insert(SECOND, Some("proj_a"))])).await {
        Err(LensStoreError::Conflict {
            kind: "file_identity_conflict",
            data: Some(data),
            ..
        }) => {
            assert_eq!(data["cause"], "location_conflict");
            assert_eq!(data["table"], "file_identities");
            assert_eq!(data["operationIndex"], 0);
        }
        other => panic!(
            "expected file_identity_conflict(location_conflict) on scoped insert, got {other:?}"
        ),
    }

    // 3. Concurrent unscoped insert colliding with an existing scoped file returns file_identity_conflict.
    match batch(&db, json!([insert(SECOND, None)])).await {
        Err(LensStoreError::Conflict {
            kind: "file_identity_conflict",
            data: Some(data),
            ..
        }) => {
            assert_eq!(data["cause"], "location_conflict");
            assert_eq!(data["operationIndex"], 0);
        }
        other => panic!(
            "expected file_identity_conflict(location_conflict) on unscoped insert, got {other:?}"
        ),
    }

    // 4. Insert a second file at another location, then move it onto FIRST's location ->
    //    both same-project (unique index) and unscoped/scoped (trigger) return file_identity_conflict.
    let mut second_b = insert(SECOND, Some("proj_a"));
    second_b["row"]["path"] = json!(r"C:\Notes\B.md");
    second_b["row"]["location"] = json!("c:/notes/b.md");
    batch(&db, json!([second_b])).await.unwrap();

    let move_into_occupied = json!({
        "op": "update",
        "table": "file_identities",
        "set": { "path": r"C:\Notes\A.md", "location": "c:/notes/a.md", "revision": 2 },
        "filter": [
            { "col": "file_id", "op": "eq", "value": SECOND },
            { "col": "revision", "op": "eq", "value": 1 }
        ],
        "expectChanges": { "min": 1, "max": 1 }
    });
    match batch(&db, json!([move_into_occupied])).await {
        Err(LensStoreError::Conflict {
            kind: "file_identity_conflict",
            data: Some(data),
            ..
        }) => {
            assert_eq!(data["cause"], "location_conflict");
            assert_eq!(data["operationIndex"], 0);
        }
        other => panic!("expected file_identity_conflict(location_conflict) on same-project move, got {other:?}"),
    }

    let mut third_unscoped = insert("file_33333333333333333333333333333333", None);
    third_unscoped["row"]["path"] = json!(r"C:\Notes\C.md");
    third_unscoped["row"]["location"] = json!("c:/notes/c.md");
    batch(&db, json!([third_unscoped])).await.unwrap();

    let move_unscoped_into_scoped = json!({
        "op": "update",
        "table": "file_identities",
        "set": { "path": r"C:\Notes\A.md", "location": "c:/notes/a.md", "revision": 2 },
        "filter": [
            { "col": "file_id", "op": "eq", "value": "file_33333333333333333333333333333333" },
            { "col": "revision", "op": "eq", "value": 1 }
        ],
        "expectChanges": { "min": 1, "max": 1 }
    });
    match batch(&db, json!([move_unscoped_into_scoped])).await {
        Err(LensStoreError::Conflict {
            kind: "file_identity_conflict",
            data: Some(data),
            ..
        }) => {
            assert_eq!(data["cause"], "location_conflict");
            assert_eq!(data["operationIndex"], 0);
        }
        other => panic!(
            "expected file_identity_conflict(location_conflict) on unscoped move, got {other:?}"
        ),
    }

    // 5. Invalid mutations (bad revision, bad file_id, duplicate file_id upsert, immutable project change)
    //    must stay constraint_violation, never file_identity_conflict.
    let mut bad_rev = insert("file_44444444444444444444444444444444", Some("proj_a"));
    bad_rev["row"]["revision"] = json!(2);
    match batch(&db, json!([bad_rev])).await {
        Err(LensStoreError::Conflict {
            kind: "constraint_violation",
            ..
        }) => {}
        other => panic!("expected constraint_violation for bad revision, got {other:?}"),
    }

    let mut bad_id = insert("file_bad", Some("proj_a"));
    bad_id["row"]["location"] = json!("c:/notes/a.md");
    match batch(&db, json!([bad_id])).await {
        Err(LensStoreError::Conflict {
            kind: "constraint_violation",
            ..
        }) => {}
        other => panic!("expected constraint_violation for invalid file_id, got {other:?}"),
    }

    let mut dup_id_upsert = insert(FIRST, Some("proj_a"));
    dup_id_upsert["op"] = json!("upsert");
    match batch(&db, json!([dup_id_upsert])).await {
        Err(LensStoreError::Conflict {
            kind: "constraint_violation",
            ..
        }) => {}
        other => {
            panic!("expected constraint_violation for duplicate file_id upsert, got {other:?}")
        }
    }

    match batch(
        &db,
        json!([change(
            json!({"project_id": "proj_other", "revision": 2}),
            1
        )]),
    )
    .await
    {
        Err(LensStoreError::Conflict {
            kind: "constraint_violation",
            ..
        }) => {}
        other => {
            panic!("expected constraint_violation for immutable project change, got {other:?}")
        }
    }
}
