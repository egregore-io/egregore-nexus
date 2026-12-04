//! Regression tests for `WriteTxn::commit` / `WriteTxn::rollback` retrying past concurrent open
//! `libsql::Rows` (`SQLITE_BUSY: cannot commit/rollback transaction - SQL statements in progress`)
//! on a shared `:memory:` connection.

use std::sync::Arc;
use std::time::Duration;

use nexus_common::NexusError;
use nexus_store::Store;

#[tokio::test]
async fn write_txn_commit_retries_past_concurrent_open_rows_on_memory_store() {
    let store = Arc::new(Store::open(":memory:").await.expect("store"));
    store
        .conn
        .execute(
            "CREATE TABLE commit_rows_probe (id INTEGER PRIMARY KEY, body TEXT)",
            (),
        )
        .await
        .expect("schema");
    store
        .conn
        .execute(
            "INSERT INTO commit_rows_probe (id, body) VALUES (1, 'a'), (2, 'b')",
            (),
        )
        .await
        .expect("seed");

    let txn = store
        .begin_write_txn("commit_with_concurrent_open_rows")
        .await
        .expect("begin_write_txn");
    txn.execute(
        "INSERT INTO commit_rows_probe (id, body) VALUES (3, 'c')",
        (),
    )
    .await
    .expect("insert inside txn");

    let (holding_tx, holding_rx) = tokio::sync::oneshot::channel();
    let reader_store = store.clone();
    let reader = tokio::spawn(async move {
        let mut rows = reader_store
            .conn
            .query("SELECT id FROM commit_rows_probe ORDER BY id", ())
            .await
            .expect("query");
        // Step one row so SQLite holds an active sqlite3_stmt across the await.
        let first = rows.next().await.expect("next row").expect("first row");
        assert_eq!(first.get::<i64>(0).expect("id"), 1);
        holding_tx.send(()).expect("signal reader holding");
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(rows);
    });

    holding_rx.await.expect("reader started");
    txn.commit()
        .await
        .expect("COMMIT must retry and succeed once concurrent Rows drops");
    reader.await.expect("reader task");

    let mut rows = store
        .conn
        .query("SELECT COUNT(*) FROM commit_rows_probe", ())
        .await
        .expect("count");
    let count = rows
        .next()
        .await
        .expect("row")
        .expect("count row")
        .get::<i64>(0)
        .expect("count");
    assert_eq!(count, 3);
}

#[tokio::test]
async fn write_txn_rollback_retries_past_concurrent_open_rows_on_memory_store() {
    let store = Arc::new(Store::open(":memory:").await.expect("store"));
    store
        .conn
        .execute(
            "CREATE TABLE rollback_rows_probe (id INTEGER PRIMARY KEY, body TEXT)",
            (),
        )
        .await
        .expect("schema");
    store
        .conn
        .execute(
            "INSERT INTO rollback_rows_probe (id, body) VALUES (1, 'a'), (2, 'b')",
            (),
        )
        .await
        .expect("seed");

    let txn = store
        .begin_write_txn("rollback_with_concurrent_open_rows")
        .await
        .expect("begin_write_txn");
    txn.execute(
        "INSERT INTO rollback_rows_probe (id, body) VALUES (3, 'c')",
        (),
    )
    .await
    .expect("insert inside txn");

    let (holding_tx, holding_rx) = tokio::sync::oneshot::channel();
    let reader_store = store.clone();
    let reader = tokio::spawn(async move {
        let mut rows = reader_store
            .conn
            .query("SELECT id FROM rollback_rows_probe ORDER BY id", ())
            .await
            .expect("query");
        let first = rows.next().await.expect("next row").expect("first row");
        assert_eq!(first.get::<i64>(0).expect("id"), 1);
        holding_tx.send(()).expect("signal reader holding");
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(rows);
    });

    holding_rx.await.expect("reader started");
    let cause = NexusError::Internal("synthetic failure".into());
    txn.rollback(&cause)
        .await
        .expect("ROLLBACK must retry and succeed once concurrent Rows drops");
    reader.await.expect("reader task");

    let mut rows = store
        .conn
        .query("SELECT COUNT(*) FROM rollback_rows_probe", ())
        .await
        .expect("count");
    let count = rows
        .next()
        .await
        .expect("row")
        .expect("count row")
        .get::<i64>(0)
        .expect("count");
    assert_eq!(count, 2);
}
