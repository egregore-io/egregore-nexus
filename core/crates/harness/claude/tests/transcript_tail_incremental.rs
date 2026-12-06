//! Unit & integration tests for Claude transcript incremental stat+seek tailing,
//! O(1) edge-sample continuity verification, cold-start persisted checkpoint seeding,
//! floor-bounded model parsing, and Linux inotify `TranscriptFileWatcher`.

use std::io::{Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::time::Duration;
#[cfg(target_os = "linux")]
use std::time::Instant;

use nexus_harness_claude::native::model_reporting::{
    ClaudeTranscriptCheckpoint, ClaudeTranscriptRead, ClaudeTranscriptTailCache,
    CONTINUITY_SAMPLE_BYTES,
};
use nexus_harness_claude::native::transcript_watch::TranscriptFileWatcher;
use serde_json::json;
use sha2::{Digest, Sha256};

fn temp_dir(label: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "nexus-claude-inc-{label}-{}-{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn assistant_line(id: &str, model: &str, pad_len: usize) -> String {
    let mut row = json!({
        "type": "assistant",
        "isSidechain": false,
        "sessionId": "native",
        "uuid": format!("uuid-{id}"),
        "message": {
            "type": "message",
            "role": "assistant",
            "id": id,
            "model": model,
            "content": [{"type": "text", "text": "hello"}],
            "stop_reason": "end_turn"
        }
    });
    if pad_len > 0 {
        row["padding"] = json!("p".repeat(pad_len));
    }
    format!("{row}\n")
}

fn user_line(id: &str, pad_len: usize) -> String {
    let mut row = json!({
        "type": "user",
        "isSidechain": false,
        "sessionId": "native",
        "uuid": id,
        "message": {"role": "user", "content": "hi"}
    });
    if pad_len > 0 {
        row["padding"] = json!("u".repeat(pad_len));
    }
    format!("{row}\n")
}

fn sha256_of(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

#[test]
fn stat_skip_reads_zero_bytes_when_file_is_unchanged() {
    let dir = temp_dir("stat-skip");
    let path = dir.join("transcript.jsonl");
    let initial = format!(
        "{}{}",
        user_line("u1", 200),
        assistant_line("m1", "claude-sonnet-4-5", 200)
    );
    std::fs::write(&path, &initial).unwrap();

    let mut cache = ClaudeTranscriptTailCache::new();
    let first = cache.read_incremental(&path, 262_144).unwrap();
    assert!(first.continues);
    assert!(first.complete);
    assert!(!first.stats.stat_skipped);
    assert_eq!(first.checked_offset, initial.len() as u64);

    let second = cache.read_incremental(&path, 262_144).unwrap();
    assert!(second.read.is_none());
    assert!(second.continues);
    assert!(second.complete);
    assert!(second.stats.stat_skipped);
    assert_eq!(second.stats.bytes_read, 0);
    assert_eq!(second.stats.bytes_hashed, 0);
    assert_eq!(second.stats.bytes_parsed, 0);
    assert_eq!(second.checked_offset, initial.len() as u64);

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn append_only_growth_reads_and_hashes_only_delta_with_exact_sha256() {
    let dir = temp_dir("append-growth");
    let path = dir.join("transcript.jsonl");

    // > 16 KiB initial file so both prefix and pre-offset boundary tail samples are exercised.
    let mut initial = String::new();
    for i in 0..20 {
        initial.push_str(&user_line(&format!("u-{i}"), 900));
    }
    assert!(initial.len() > 2 * CONTINUITY_SAMPLE_BYTES);
    std::fs::write(&path, &initial).unwrap();

    let mut cache = ClaudeTranscriptTailCache::new();
    let first = cache.read_incremental(&path, 262_144).unwrap();
    assert_eq!(first.checked_offset, initial.len() as u64);
    assert_eq!(
        cache.checkpoint_for(&path).unwrap().digest(),
        sha256_of(initial.as_bytes())
    );

    let appended = format!(
        "{}{}",
        user_line("u-new", 40),
        assistant_line("m-new", "claude-opus-4-6", 40)
    );
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    file.write_all(appended.as_bytes()).unwrap();
    drop(file);

    let second = cache.read_incremental(&path, 262_144).unwrap();
    assert!(second.continues);
    assert!(second.complete);
    assert!(!second.stats.stat_skipped);
    assert!(!second.stats.full_rescan);
    assert_eq!(
        second.stats.bytes_hashed,
        appended.len() as u64,
        "only newly committed delta bytes should be hashed"
    );
    assert_eq!(
        second.stats.bytes_parsed,
        appended.len() as u64,
        "only newly appended bytes should be parsed"
    );
    assert!(
        second.stats.bytes_read <= (2 * CONTINUITY_SAMPLE_BYTES + appended.len()) as u64,
        "read {} bytes, expected O(1) edge samples + delta",
        second.stats.bytes_read
    );

    let read = second.read.expect("growth poll returns delta read");
    assert_eq!(read.start_offset(), initial.len() as u64);
    let models = read.response_models_after(initial.len() as u64);
    assert_eq!(models.len(), 1);
    assert_eq!(models[0].0.native_message_id, "m-new");

    let full_bytes = std::fs::read(&path).unwrap();
    assert_eq!(
        cache.checkpoint_for(&path).unwrap().digest(),
        sha256_of(&full_bytes),
        "incremental checkpoint SHA-256 must match full-file SHA-256 bit-for-bit"
    );

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn partial_trailing_json_line_split_across_polls_never_advances_or_duplicates() {
    let dir = temp_dir("partial-line");
    let path = dir.join("transcript.jsonl");
    let initial = format!("{}{}", user_line("u0", 5000), user_line("u1", 5000));
    std::fs::write(&path, &initial).unwrap();

    let mut cache = ClaudeTranscriptTailCache::new();
    let p1 = cache.read_incremental(&path, 262_144).unwrap();
    assert_eq!(p1.checked_offset, initial.len() as u64);

    let full_line = assistant_line("m-partial", "claude-opus-4-6", 50);
    let split = full_line.find("\"content\"").unwrap();
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    file.write_all(&full_line.as_bytes()[..split]).unwrap();
    drop(file);

    // Poll while trailing line is incomplete: checked_offset and SHA-256 must stay at initial.len().
    let p2 = cache.read_incremental(&path, 262_144).unwrap();
    assert!(p2.continues);
    assert!(!p2.complete);
    assert_eq!(p2.checked_offset, initial.len() as u64);
    assert_eq!(p2.stats.bytes_hashed, 0);
    assert_eq!(
        cache.checkpoint_for(&path).unwrap().digest(),
        sha256_of(initial.as_bytes())
    );

    // Idle poll while incomplete line sits untouched at EOF: stat-skip avoids re-reading/re-parsing.
    let p3 = cache.read_incremental(&path, 262_144).unwrap();
    assert!(p3.stats.stat_skipped);
    assert_eq!(p3.stats.bytes_read, 0);
    assert_eq!(p3.checked_offset, initial.len() as u64);

    // Complete the partial line on disk.
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    file.write_all(&full_line.as_bytes()[split..]).unwrap();
    drop(file);

    let p4 = cache.read_incremental(&path, 262_144).unwrap();
    assert!(p4.continues);
    assert!(p4.complete);
    assert!(!p4.stats.stat_skipped);
    assert_eq!(p4.checked_offset, (initial.len() + full_line.len()) as u64);
    let read = p4.read.unwrap();
    let models = read.response_models_after(initial.len() as u64);
    assert_eq!(models.len(), 1);
    assert_eq!(models[0].0.native_message_id, "m-partial");

    let expected_all = format!("{initial}{full_line}");
    assert_eq!(
        cache.checkpoint_for(&path).unwrap().digest(),
        sha256_of(expected_all.as_bytes())
    );

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn continuity_breaks_detected_on_truncation_replacement_prefix_and_boundary_tail_overwrite() {
    let dir = temp_dir("continuity-breaks");

    let make_large = || {
        let mut s = String::new();
        for i in 0..20 {
            s.push_str(&user_line(&format!("row-{i}"), 900));
        }
        s
    };

    // 1. Truncation (len < checked_offset)
    {
        let path = dir.join("truncate.jsonl");
        let orig = make_large();
        std::fs::write(&path, &orig).unwrap();
        let mut cache = ClaudeTranscriptTailCache::new();
        assert!(cache.read_incremental(&path, 262_144).unwrap().continues);

        let shorter = user_line("short", 10);
        std::fs::write(&path, &shorter).unwrap();
        let res = cache.read_incremental(&path, 262_144).unwrap();
        assert!(!res.continues, "truncation must report !continues");
        assert!(res.stats.full_rescan);
        assert_eq!(res.checked_offset, shorter.len() as u64);
        assert_eq!(
            cache.checkpoint_for(&path).unwrap().digest(),
            sha256_of(shorter.as_bytes())
        );
    }

    // 2. Atomic rename replacement (new inode, larger length)
    {
        let path = dir.join("replace.jsonl");
        let tmp = dir.join("replace.tmp");
        let orig = make_large();
        std::fs::write(&path, &orig).unwrap();
        let mut cache = ClaudeTranscriptTailCache::new();
        assert!(cache.read_incremental(&path, 262_144).unwrap().continues);

        let mut replacement = orig.clone();
        replacement.push_str(&user_line("extra", 20));
        std::fs::write(&tmp, &replacement).unwrap();
        std::fs::rename(&tmp, &path).unwrap();

        let res = cache.read_incremental(&path, 262_144).unwrap();
        assert!(
            !res.continues,
            "atomic rename replacement must report !continues even with identical/longer bytes"
        );
        assert!(res.stats.full_rescan);
    }

    // 3. In-place prefix overwrite (same inode, larger length, mutated byte at offset 0..4096)
    {
        let path = dir.join("prefix_overwrite.jsonl");
        let mut orig = make_large().into_bytes();
        std::fs::write(&path, &orig).unwrap();
        let mut cache = ClaudeTranscriptTailCache::new();
        assert!(cache.read_incremental(&path, 262_144).unwrap().continues);

        orig[128] = if orig[128] == b'u' { b'v' } else { b'u' };
        let mut f = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        f.seek(SeekFrom::Start(0)).unwrap();
        f.write_all(&orig[..256]).unwrap();
        f.seek(SeekFrom::End(0)).unwrap();
        f.write_all(user_line("tail", 10).as_bytes()).unwrap();
        drop(f);

        let res = cache.read_incremental(&path, 262_144).unwrap();
        assert!(
            !res.continues,
            "in-place prefix overwrite on same inode must report !continues"
        );
        assert!(res.stats.full_rescan);
    }

    // 4. In-place boundary-tail overwrite right before checked_offset (same inode, appended)
    {
        let path = dir.join("tail_overwrite.jsonl");
        let orig = make_large().into_bytes();
        std::fs::write(&path, &orig).unwrap();
        let mut cache = ClaudeTranscriptTailCache::new();
        let first = cache.read_incremental(&path, 262_144).unwrap();
        assert!(first.continues);
        let checked = first.checked_offset;

        let mutate_at = checked - 64;
        let replacement_byte = if orig[mutate_at as usize] == b'u' {
            b'v'
        } else {
            b'u'
        };
        let mut f = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        f.seek(SeekFrom::Start(mutate_at)).unwrap();
        f.write_all(&[replacement_byte]).unwrap();
        f.seek(SeekFrom::End(0)).unwrap();
        f.write_all(user_line("tail", 10).as_bytes()).unwrap();
        drop(f);

        let res = cache.read_incremental(&path, 262_144).unwrap();
        assert!(
            !res.continues,
            "in-place boundary-tail overwrite on same inode must report !continues"
        );
        assert!(res.stats.full_rescan);
    }

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn cold_start_persisted_checkpoint_verification_seeds_incremental_cache_and_rejects_mismatch() {
    let dir = temp_dir("cold-start-seed");
    let path = dir.join("transcript.jsonl");

    // > 150 KiB (spans multiple 64 KiB CONTINUITY_BLOCK_SIZE chunks)
    let mut initial = String::new();
    for i in 0..160 {
        initial.push_str(&user_line(&format!("u-{i}"), 950));
    }
    assert!(initial.len() > 150 * 1024);
    std::fs::write(&path, &initial).unwrap();

    let persisted_offset = initial.len() as u64;
    let persisted_digest = sha256_of(initial.as_bytes());
    let mut wrong_digest = persisted_digest;
    wrong_digest[0] ^= 0xFF;

    let mut restarted_cache = ClaudeTranscriptTailCache::new();
    assert!(
        !restarted_cache
            .seed_from_persisted(&path, persisted_offset, wrong_digest)
            .unwrap(),
        "mismatched persisted SHA-256 must be rejected"
    );
    assert!(ClaudeTranscriptCheckpoint::capture_verified_prefix(
        &path,
        persisted_offset,
        wrong_digest
    )
    .unwrap()
    .is_none());

    assert!(
        restarted_cache
            .seed_from_persisted(&path, persisted_offset, persisted_digest)
            .unwrap(),
        "matching persisted SHA-256 must seed incremental cache"
    );
    assert_eq!(
        restarted_cache.checkpoint_for(&path).unwrap().digest(),
        persisted_digest
    );

    // Steady-state idle tick after cold-start seed skips completely.
    let idle = restarted_cache.read_incremental(&path, 262_144).unwrap();
    assert!(idle.stats.stat_skipped);
    assert_eq!(idle.stats.bytes_read, 0);

    // Append after restart reads only O(1) edge samples + appended bytes (never 150 KiB).
    let appended = assistant_line("post-restart", "claude-opus-4-6", 30);
    let mut f = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    f.write_all(appended.as_bytes()).unwrap();
    drop(f);

    let after = restarted_cache.read_incremental(&path, 262_144).unwrap();
    assert!(after.continues);
    assert!(after.stats.bytes_read <= (2 * CONTINUITY_SAMPLE_BYTES + appended.len()) as u64);
    assert_eq!(
        restarted_cache.checkpoint_for(&path).unwrap().digest(),
        sha256_of(format!("{initial}{appended}").as_bytes())
    );

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn response_models_after_floor_parses_only_records_at_or_after_floor() {
    let dir = temp_dir("floor-parse");
    let path = dir.join("transcript.jsonl");

    // Prefix contains malformed JSON + an old assistant record + api-request snapshot records.
    let old = format!(
        "{{broken-json-before-floor\n{}{}",
        assistant_line("old-model", "claude-haiku-4-5", 10),
        json!({"type": "api-request-blob", "sessionId": "native", "hash": "h1"})
    );
    let mut prefix = old;
    prefix.push('\n');
    let floor = prefix.len() as u64;

    let fresh1 = assistant_line("fresh-1", "claude-opus-4-6", 10);
    let fresh2 = assistant_line("fresh-2", "claude-sonnet-4-5", 10);
    std::fs::write(&path, format!("{prefix}{fresh1}{fresh2}")).unwrap();

    let read = ClaudeTranscriptRead::open(&path).unwrap();
    let models = read.response_models_after(floor);
    let ids: Vec<&str> = models
        .iter()
        .map(|(m, _)| m.native_message_id.as_str())
        .collect();
    assert_eq!(ids, vec!["fresh-1", "fresh-2"]);

    // Mid-line floor (pointing inside fresh1) must skip fresh1 and return only fresh2.
    let mid_line_floor = floor + 10;
    let after_mid = read.response_models_after(mid_line_floor);
    let mid_ids: Vec<&str> = after_mid
        .iter()
        .map(|(m, _)| m.native_message_id.as_str())
        .collect();
    assert_eq!(mid_ids, vec!["fresh-2"]);

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn unbounded_rescan_streams_large_file_with_exact_sha256_and_ignores_api_request() {
    let dir = temp_dir("large-rescan");
    let path = dir.join("transcript.jsonl");

    // > 4.5 MiB (> MAX_RESCAN_BUFFER_BYTES) so rescan exercises the 64 KiB streaming path.
    let line = format!(
        "{}{}",
        json!({"type": "api-request-blob", "sessionId": "native", "padding": "b".repeat(2000)}),
        "\n"
    );
    let mut all = Vec::with_capacity(5 * 1024 * 1024);
    {
        let mut out = std::io::BufWriter::new(std::fs::File::create(&path).unwrap());
        while all.len() < 5 * 1024 * 1024 {
            out.write_all(line.as_bytes()).unwrap();
            all.extend_from_slice(line.as_bytes());
        }
        let tail = assistant_line("tail-after-blobs", "claude-opus-4-6", 10);
        out.write_all(tail.as_bytes()).unwrap();
        all.extend_from_slice(tail.as_bytes());
        out.flush().unwrap();
    }

    let mut cache = ClaudeTranscriptTailCache::new();
    let res = cache.read_incremental(&path, usize::MAX).unwrap();
    assert!(res.continues);
    assert!(res.complete);
    assert_eq!(res.checked_offset, all.len() as u64);
    assert_eq!(
        cache.checkpoint_for(&path).unwrap().digest(),
        sha256_of(&all)
    );

    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn transcript_file_watcher_wakes_on_append_and_atomic_rename_and_degrades_when_missing() {
    let dir = temp_dir("watcher");
    let path = dir.join("transcript.jsonl");
    std::fs::write(&path, b"{\"type\":\"user\"}\n").unwrap();

    // Missing parent directory degrades gracefully without erroring or spinning.
    let missing = dir
        .join("does_not_exist")
        .join("nested")
        .join("transcript.jsonl");
    let mut missing_watcher = TranscriptFileWatcher::new(&missing);
    assert!(!missing_watcher.is_armed());
    assert!(
        tokio::time::timeout(Duration::from_millis(40), missing_watcher.wait())
            .await
            .is_err(),
        "missing path watcher should pend cleanly for fallback timer"
    );

    let mut watcher = TranscriptFileWatcher::new(&path);
    #[cfg(target_os = "linux")]
    {
        assert!(watcher.is_armed());

        // 1. Append wakes well before a 5s fallback timeout.
        let append_path = path.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(25)).await;
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(&append_path)
                .unwrap();
            f.write_all(b"{\"type\":\"assistant\"}\n").unwrap();
        });
        let t0 = Instant::now();
        tokio::time::timeout(Duration::from_secs(5), watcher.wait())
            .await
            .expect("inotify watcher must wake promptly on append");
        assert!(
            t0.elapsed() < Duration::from_secs(2),
            "append wake took {:?}",
            t0.elapsed()
        );

        // 2. Atomic-rename replacement wakes well before a 5s fallback timeout.
        let tmp_path = dir.join("transcript.jsonl.tmp");
        let target_path = path.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(25)).await;
            std::fs::write(&tmp_path, b"{\"type\":\"user\",\"replaced\":true}\n").unwrap();
            std::fs::rename(&tmp_path, &target_path).unwrap();
        });
        let t1 = Instant::now();
        tokio::time::timeout(Duration::from_secs(5), watcher.wait())
            .await
            .expect("inotify watcher must wake promptly on atomic rename replacement");
        assert!(
            t1.elapsed() < Duration::from_secs(2),
            "rename wake took {:?}",
            t1.elapsed()
        );
    }
    #[cfg(not(target_os = "linux"))]
    {
        assert!(!watcher.is_armed());
    }

    std::fs::remove_dir_all(dir).unwrap();
}
