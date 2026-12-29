use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use nexus_harness_codex::rollout_trim::{
    find_codex_rollout_path, latest_rollout_turn_context_model, trim_rollout_at_last_compaction,
    TrimOutcome,
};

struct TestDir(PathBuf);

impl TestDir {
    fn new(tag: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let seq = SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "nexus-codex-rollout-trim-{tag}-{}-{nanos}-{seq}",
            std::process::id()
        ));
        fs::create_dir_all(&path).expect("create test dir");
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn trims_at_last_compaction_archives_losslessly_and_reads_latest_model() {
    let dir = TestDir::new("multi-compact");
    let sessions = dir.path().join("sessions/2026/07/13");
    fs::create_dir_all(&sessions).expect("create sessions dir");

    let thread_id = "019f575c-727f-77c0-a93d-65d4c1181537";
    let rollout_path = sessions.join(format!("rollout-2026-07-13T01-25-04-{thread_id}.jsonl"));

    let line_meta = r#"{"timestamp":"2026-07-13T01:25:04.000Z","type":"session_meta","payload":{"id":"019f575c-727f-77c0-a93d-65d4c1181537","cwd":"/repo"}}"#;
    let line_old_tc = r#"{"timestamp":"2026-07-13T01:26:00.000Z","type":"turn_context","payload":{"model":"gpt-5.0-old","effort":"medium"}}"#;
    let line_first_compact = r#"{"timestamp":"2026-07-13T02:00:00.000Z","type":"compacted","payload":{"message":"first"}}"#;
    let line_filler = format!(
        r#"{{"timestamp":"2026-07-13T03:00:00.000Z","type":"response_item","payload":{{"text":"{}"}}}}"#,
        "x".repeat(4096)
    );
    let line_last_compact = r#"{"timestamp":"2026-12-12T18:15:49.348Z","type":"compacted","payload":{"message":"latest","replacement_history":[{"type":"message","role":"user","content":"hi"}]}}"#;
    let line_latest_tc = r#"{"timestamp":"2026-12-12T18:15:50.000Z","type":"turn_context","payload":{"model":"gpt-6.3-astra","effort":"high","cwd":"/repo"}}"#;
    let line_tail = r#"{"timestamp":"2026-12-12T18:16:00.000Z","type":"event_msg","payload":{"type":"context_compacted"}}"#;

    let original = format!(
        "{line_meta}\n{line_old_tc}\n{line_first_compact}\n{line_filler}\n{line_last_compact}\n{line_latest_tc}\n{line_tail}\n"
    );
    fs::write(&rollout_path, &original).expect("write rollout");

    let expected_discarded = format!("{line_old_tc}\n{line_first_compact}\n{line_filler}\n");
    let expected_kept =
        format!("{line_meta}\n{line_last_compact}\n{line_latest_tc}\n{line_tail}\n");

    // Verify lookup & latest model reader before trim.
    let found = find_codex_rollout_path(dir.path(), thread_id).expect("find rollout");
    assert_eq!(found, rollout_path);
    assert_eq!(
        latest_rollout_turn_context_model(&rollout_path).as_deref(),
        Some("gpt-6.3-astra")
    );

    // Threshold 1024 bytes -> triggers trim.
    let outcome = trim_rollout_at_last_compaction(&rollout_path, 1024).expect("trim succeeds");
    let TrimOutcome::Trimmed {
        original_bytes,
        trimmed_bytes,
        archived_bytes,
        archive_path,
    } = outcome
    else {
        panic!("expected Trimmed, got {outcome:?}");
    };

    assert_eq!(original_bytes, original.len() as u64);
    assert_eq!(trimmed_bytes, expected_kept.len() as u64);
    assert_eq!(archived_bytes, expected_discarded.len() as u64);
    assert!(archive_path.exists(), "zst archive must exist");

    // Trimmed file must be exact session_meta + last compacted..EOF.
    let after = fs::read_to_string(&rollout_path).expect("read trimmed");
    assert_eq!(after, expected_kept);

    // Latest model reader must still return gpt-6.3-astra after trim.
    assert_eq!(
        latest_rollout_turn_context_model(&rollout_path).as_deref(),
        Some("gpt-6.3-astra")
    );

    // Decompress archive (zst or gz fallback) and verify byte-exact match with discarded prefix.
    let decompressed = if archive_path.extension().and_then(|e| e.to_str()) == Some("zst") {
        Command::new("zstd")
            .args(["-q", "-dc"])
            .arg(&archive_path)
            .output()
            .expect("run zstd -dc")
    } else {
        Command::new("gzip")
            .args(["-dc"])
            .arg(&archive_path)
            .output()
            .expect("run gzip -dc")
    };
    assert!(
        decompressed.status.success(),
        "archive decompress failed: {}",
        String::from_utf8_lossy(&decompressed.stderr)
    );
    assert_eq!(decompressed.stdout, expected_discarded.as_bytes());
}

#[test]
fn below_threshold_and_missing_compaction_are_noops() {
    let dir = TestDir::new("noops");
    let rollout_path = dir.path().join("rollout-small.jsonl");
    let content = concat!(
        "{\"type\":\"session_meta\",\"payload\":{\"id\":\"t1\"}}\n",
        "{\"type\":\"response_item\",\"payload\":{\"text\":\"hello\"}}\n",
    );
    fs::write(&rollout_path, content).expect("write");

    let below = trim_rollout_at_last_compaction(&rollout_path, 10_000).expect("below");
    assert!(matches!(below, TrimOutcome::BelowThreshold { .. }));

    let no_compact = trim_rollout_at_last_compaction(&rollout_path, 10).expect("no compact");
    assert!(matches!(no_compact, TrimOutcome::NoCompactionPoint));

    assert_eq!(fs::read_to_string(&rollout_path).unwrap(), content);
    let entries: Vec<_> = fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(entries.len(), 1, "no archive should be left behind");
    assert_eq!(latest_rollout_turn_context_model(&rollout_path), None);
}
