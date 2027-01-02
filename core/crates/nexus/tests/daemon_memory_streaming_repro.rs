//! Measured memory-bound repro and regression tests for daemon/harness file readers.
//!
//! Uses a standalone process `#[global_allocator]` wrapper (`CountingAlloc`) to measure exact
//! peak live heap delta (`peak_live_delta_bytes`) while exercising the daemon's real
//! hook-log recovery, Claude resume/model-source discovery, and transcript archival paths
//! against multi-megabyte session files (representative of live 40-866 MiB files on disk).

use std::alloc::{GlobalAlloc, Layout, System};
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use nexus::daemon::transcript_archive::{archive_file_once, ArchiveFileRequest, ArchiveOutcome};
use nexus_contracts::ids::SessionId;
use nexus_harness_antigravity::native::bridge::AntigravityNativeBridgePaths;
use nexus_harness_antigravity::storage::AntigravityRuntimeStateRepo;
use nexus_harness_claude::native::model_reporting::capture_response_source;
use nexus_harness_claude::native::resume::harvest_claude_hook_resume_id;
use nexus_store::Store;

struct CountingAlloc;

static LIVE_BYTES: AtomicUsize = AtomicUsize::new(0);
static PEAK_LIVE_BYTES: AtomicUsize = AtomicUsize::new(0);
static TOTAL_ALLOC_BYTES: AtomicUsize = AtomicUsize::new(0);

fn update_peak(current: usize) {
    let mut prev = PEAK_LIVE_BYTES.load(Ordering::Relaxed);
    while current > prev {
        match PEAK_LIVE_BYTES.compare_exchange_weak(
            prev,
            current,
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            Ok(_) => break,
            Err(observed) => prev = observed,
        }
    }
}

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            let cur = LIVE_BYTES.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
            TOTAL_ALLOC_BYTES.fetch_add(layout.size(), Ordering::Relaxed);
            update_peak(cur);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE_BYTES.fetch_sub(layout.size(), Ordering::Relaxed);
        unsafe { System.dealloc(ptr, layout) };
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let out = unsafe { System.realloc(ptr, layout, new_size) };
        if !out.is_null() {
            if new_size >= layout.size() {
                let delta = new_size - layout.size();
                let cur = LIVE_BYTES.fetch_add(delta, Ordering::Relaxed) + delta;
                TOTAL_ALLOC_BYTES.fetch_add(delta, Ordering::Relaxed);
                update_peak(cur);
            } else {
                LIVE_BYTES.fetch_sub(layout.size() - new_size, Ordering::Relaxed);
            }
        }
        out
    }
}

#[global_allocator]
static GLOBAL_ALLOC: CountingAlloc = CountingAlloc;

// Serialize tests in this binary because `CountingAlloc` is process-global; holding this guard
// for each test body keeps sibling-thread allocations (such as large fixture builders) out of
// `measure_heap` while still counting every thread spawned by the measured operation itself.
static TEST_LOCK: Mutex<()> = Mutex::new(());

fn lock_test() -> std::sync::MutexGuard<'static, ()> {
    TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

#[derive(Debug, Clone, Copy)]
struct HeapMeasurement {
    peak_live_delta: usize,
    total_allocated: usize,
}

fn measure_heap<R>(f: impl FnOnce() -> R) -> (R, HeapMeasurement) {
    let base_live = LIVE_BYTES.load(Ordering::SeqCst);
    let base_total = TOTAL_ALLOC_BYTES.load(Ordering::SeqCst);
    PEAK_LIVE_BYTES.store(base_live, Ordering::SeqCst);
    let result = f();
    let peak = PEAK_LIVE_BYTES.load(Ordering::SeqCst);
    let total = TOTAL_ALLOC_BYTES
        .load(Ordering::SeqCst)
        .saturating_sub(base_total);
    (
        result,
        HeapMeasurement {
            peak_live_delta: peak.saturating_sub(base_live),
            total_allocated: total,
        },
    )
}

const FIXTURE_TARGET_BYTES: usize = 32 * 1024 * 1024;
const MAX_STREAMING_PEAK_LIVE_BYTES: usize = 8 * 1024 * 1024;
// `archive_file_once` streams in 64 KiB chunks (`transcript_archive.rs:457`), while runtime/store
// and allocator allocations during the 32 MiB fixture peak at 8.005-8.068 MiB depending on run
// (total_alloc 10.12-12.13 MiB across 6 runs). Allow 256 KiB of headroom so a real leak or full
// file load still fails immediately; the other checks stay strictly at 8 MiB.
const MAX_ARCHIVE_STREAMING_PEAK_LIVE_BYTES: usize = MAX_STREAMING_PEAK_LIVE_BYTES + 256 * 1024;

fn write_large_antigravity_hooks(path: &Path, conv_id: &str, transcript_path: &Path) -> u64 {
    let file = File::create(path).expect("create agy hooks.jsonl");
    let mut writer = BufWriter::new(file);
    let first = serde_json::json!({
        "event": "SessionStart",
        "at": 1_796_000_000_000_u64,
        "payload": {
            "conversation_id": conv_id,
            "transcript_path": transcript_path.to_string_lossy(),
        }
    });
    let first_line = format!("{first}\n");
    writer.write_all(first_line.as_bytes()).unwrap();
    let mut written = first_line.len();

    let pad = "x".repeat(7 * 1024);
    let body = serde_json::json!({
        "event": "PostToolUse",
        "at": 1_796_000_001_000_u64,
        "payload": {
            "conversation_id": conv_id,
            "tool_name": "run_command",
            "tool_response": pad,
        }
    });
    let body_line = format!("{body}\n");
    while written < FIXTURE_TARGET_BYTES {
        writer.write_all(body_line.as_bytes()).unwrap();
        written += body_line.len();
    }
    writer.flush().unwrap();
    written as u64
}

fn write_large_claude_hooks(path: &Path, session_id: &str, transcript_path: &Path) -> u64 {
    let file = File::create(path).expect("create claude hooks.jsonl");
    let mut writer = BufWriter::new(file);
    let first = serde_json::json!({
        "event": "SessionStart",
        "at": 1_796_000_000_000_u64,
        "payload": {
            "hook_event_name": "SessionStart",
            "session_id": session_id,
            "transcript_path": transcript_path.to_string_lossy(),
        }
    });
    let first_line = format!("{first}\n");
    writer.write_all(first_line.as_bytes()).unwrap();
    let mut written = first_line.len();

    let pad = "y".repeat(7 * 1024);
    let body = serde_json::json!({
        "event": "PostToolUse",
        "at": 1_796_000_001_000_u64,
        "payload": {
            "hook_event_name": "PostToolUse",
            "session_id": session_id,
            "tool_name": "Bash",
            "tool_response": pad,
        }
    });
    let body_line = format!("{body}\n");
    while written < FIXTURE_TARGET_BYTES {
        writer.write_all(body_line.as_bytes()).unwrap();
        written += body_line.len();
    }
    writer.flush().unwrap();
    written as u64
}

#[test]
fn antigravity_adopted_baseline_streams_large_hook_log_in_bounded_memory() {
    let _test_guard = lock_test();
    let tmp = tempfile::tempdir().unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    let conv_id = "10152e7f-8b46-4c02-9822-6133d9d14f84";
    let brain_root = tmp.path().join("brain");
    let transcript_path = brain_root
        .join(conv_id)
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    fs::create_dir_all(transcript_path.parent().unwrap()).unwrap();
    fs::write(&transcript_path, b"{\"role\":\"assistant\"}\n").unwrap();

    let session_id = SessionId("s_agy_mem_repro".into());
    let paths = AntigravityNativeBridgePaths::new(tmp.path(), &session_id);
    fs::create_dir_all(&paths.bridge_dir).unwrap();
    let hook_len = write_large_antigravity_hooks(&paths.hook_log_path, conv_id, &transcript_path);
    assert!(hook_len >= FIXTURE_TARGET_BYTES as u64);

    let store = rt.block_on(async {
        let store = Store::open(":memory:").await.unwrap();
        store.migrate().await.unwrap();
        AntigravityRuntimeStateRepo::new(&store)
            .ensure_schema()
            .await
            .unwrap();
        store
    });

    let (state, stats) = measure_heap(|| {
        rt.block_on(async {
            AntigravityRuntimeStateRepo::new(&store)
                .ensure_adopted_baseline(&session_id, &paths, None, None, Some(&brain_root))
                .await
                .unwrap()
        })
    });

    assert_eq!(state.antigravity_session_id.as_deref(), Some(conv_id));
    assert_eq!(state.transcript_path.as_deref(), Some(transcript_path.as_path()));
    assert_eq!(state.hook_cursor, hook_len as i64);
    eprintln!(
        "MEASURED antigravity_adopted_baseline: peak_live={:.3} MiB ({} B), total_alloc={:.3} MiB on {:.1} MiB hooks.jsonl",
        stats.peak_live_delta as f64 / (1024.0 * 1024.0),
        stats.peak_live_delta,
        stats.total_allocated as f64 / (1024.0 * 1024.0),
        hook_len as f64 / (1024.0 * 1024.0),
    );
    assert!(
        stats.peak_live_delta <= MAX_STREAMING_PEAK_LIVE_BYTES,
        "antigravity ensure_adopted_baseline peak live heap {} bytes ({:.2} MiB) exceeded {} MiB cap on {:.1} MiB hooks.jsonl (total alloc {:.2} MiB)",
        stats.peak_live_delta,
        stats.peak_live_delta as f64 / (1024.0 * 1024.0),
        MAX_STREAMING_PEAK_LIVE_BYTES / (1024 * 1024),
        hook_len as f64 / (1024.0 * 1024.0),
        stats.total_allocated as f64 / (1024.0 * 1024.0),
    );
}

#[test]
fn claude_resume_harvest_streams_large_hook_log_in_bounded_memory() {
    let _test_guard = lock_test();
    let tmp = tempfile::tempdir().unwrap();
    let session_id = "claude-sess-mem-repro-1";
    let transcript_path = tmp.path().join("claude-transcript.jsonl");
    fs::write(&transcript_path, b"{\"type\":\"assistant\"}\n").unwrap();
    let hook_path = tmp.path().join("hooks.jsonl");
    let hook_len = write_large_claude_hooks(&hook_path, session_id, &transcript_path);
    assert!(hook_len >= FIXTURE_TARGET_BYTES as u64);

    let (harvest, stats) = measure_heap(|| harvest_claude_hook_resume_id(&hook_path).unwrap());

    assert_eq!(harvest.session_id, session_id);
    assert_eq!(harvest.transcript_path.as_deref(), Some(transcript_path.as_path()));
    eprintln!(
        "MEASURED claude_resume_harvest: peak_live={:.3} MiB ({} B), total_alloc={:.3} MiB on {:.1} MiB hooks.jsonl",
        stats.peak_live_delta as f64 / (1024.0 * 1024.0),
        stats.peak_live_delta,
        stats.total_allocated as f64 / (1024.0 * 1024.0),
        hook_len as f64 / (1024.0 * 1024.0),
    );
    assert!(
        stats.peak_live_delta <= MAX_STREAMING_PEAK_LIVE_BYTES,
        "harvest_claude_hook_resume_id peak live heap {} bytes ({:.2} MiB) exceeded {} MiB cap on {:.1} MiB hooks.jsonl (total alloc {:.2} MiB)",
        stats.peak_live_delta,
        stats.peak_live_delta as f64 / (1024.0 * 1024.0),
        MAX_STREAMING_PEAK_LIVE_BYTES / (1024 * 1024),
        hook_len as f64 / (1024.0 * 1024.0),
        stats.total_allocated as f64 / (1024.0 * 1024.0),
    );
}

#[test]
fn claude_capture_response_source_streams_large_hook_log_in_bounded_memory() {
    let _test_guard = lock_test();
    let tmp = tempfile::tempdir().unwrap();
    let session_id = "claude-sess-capture-repro-1";
    let transcript_path = tmp.path().join("claude-transcript.jsonl");
    fs::write(&transcript_path, b"{\"type\":\"assistant\"}\n").unwrap();
    let hook_path = tmp.path().join("hooks.jsonl");
    let hook_len = write_large_claude_hooks(&hook_path, session_id, &transcript_path);
    assert!(hook_len >= FIXTURE_TARGET_BYTES as u64);

    let (captured, stats) = measure_heap(|| {
        capture_response_source(&hook_path, hook_len, Some(session_id), None)
            .unwrap()
            .expect("historical SessionStart must resolve")
    });

    assert_eq!(captured.root(), session_id);
    eprintln!(
        "MEASURED claude_capture_response_source: peak_live={:.3} MiB ({} B), total_alloc={:.3} MiB on {:.1} MiB hooks.jsonl",
        stats.peak_live_delta as f64 / (1024.0 * 1024.0),
        stats.peak_live_delta,
        stats.total_allocated as f64 / (1024.0 * 1024.0),
        hook_len as f64 / (1024.0 * 1024.0),
    );
    assert!(
        stats.peak_live_delta <= MAX_STREAMING_PEAK_LIVE_BYTES,
        "claude capture_response_source peak live heap {} bytes ({:.2} MiB) exceeded {} MiB cap on {:.1} MiB hooks.jsonl (total alloc {:.2} MiB)",
        stats.peak_live_delta,
        stats.peak_live_delta as f64 / (1024.0 * 1024.0),
        MAX_STREAMING_PEAK_LIVE_BYTES / (1024 * 1024),
        hook_len as f64 / (1024.0 * 1024.0),
        stats.total_allocated as f64 / (1024.0 * 1024.0),
    );
}

#[test]
fn transcript_archive_streams_large_tail_in_bounded_memory() {
    let _test_guard = lock_test();
    let tmp = tempfile::tempdir().unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    let source_path = tmp.path().join("source-transcript.jsonl");
    let archive_path = tmp.path().join("archive").join("transcript.jsonl");
    {
        let file = File::create(&source_path).unwrap();
        let mut writer = BufWriter::new(file);
        let chunk = vec![b'a'; 64 * 1024];
        let mut written = 0usize;
        while written < FIXTURE_TARGET_BYTES {
            writer.write_all(&chunk).unwrap();
            written += chunk.len();
        }
        writer.flush().unwrap();
    }
    let source_len = fs::metadata(&source_path).unwrap().len();
    assert!(source_len >= FIXTURE_TARGET_BYTES as u64);

    let store = rt.block_on(async {
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        store
    });

    let (outcome, stats) = measure_heap(|| {
        rt.block_on(async {
            archive_file_once(ArchiveFileRequest {
                store: Arc::clone(&store),
                runtime_id: "s_archive_mem_repro".into(),
                agent_id: Some("a_archive_mem_repro".into()),
                agent_name: "archive-repro".into(),
                project: "default".into(),
                harness: "claude".into(),
                source_kind: "file".into(),
                source_path: source_path.clone(),
                archive_path: archive_path.clone(),
                last_event: Some("Stop".into()),
            })
            .await
            .unwrap()
        })
    });

    assert_eq!(
        outcome,
        ArchiveOutcome::Advanced {
            bytes_archived: source_len as i64
        }
    );
    assert_eq!(fs::metadata(&archive_path).unwrap().len(), source_len);
    eprintln!(
        "MEASURED transcript_archive: peak_live={:.3} MiB ({} B), total_alloc={:.3} MiB on {:.1} MiB transcript",
        stats.peak_live_delta as f64 / (1024.0 * 1024.0),
        stats.peak_live_delta,
        stats.total_allocated as f64 / (1024.0 * 1024.0),
        source_len as f64 / (1024.0 * 1024.0),
    );
    assert!(
        stats.peak_live_delta <= MAX_ARCHIVE_STREAMING_PEAK_LIVE_BYTES,
        "archive_file_once peak live heap {} bytes ({:.2} MiB) exceeded {} bytes cap on {:.1} MiB transcript (total alloc {:.2} MiB)",
        stats.peak_live_delta,
        stats.peak_live_delta as f64 / (1024.0 * 1024.0),
        MAX_ARCHIVE_STREAMING_PEAK_LIVE_BYTES,
        source_len as f64 / (1024.0 * 1024.0),
        stats.total_allocated as f64 / (1024.0 * 1024.0),
    );
}

#[test]
fn claude_resume_harvest_streaming_preserves_multiline_malformed_and_ambiguity_rules() {
    let _test_guard = lock_test();
    use nexus_harness_claude::native::resume::HarvestError;

    let tmp = tempfile::tempdir().unwrap();

    // Missing hook log -> MissingHookLog
    assert_eq!(
        harvest_claude_hook_resume_id(&tmp.path().join("missing.jsonl")),
        Err(HarvestError::MissingHookLog)
    );

    // Multi-line JSON + corrupt line + later SessionStart rotation wins
    let rotated = tmp.path().join("rotated.jsonl");
    fs::write(
        &rotated,
        concat!(
            "{\n  \"event\": \"SessionStart\",\n  \"payload\": {\n    \"session_id\": \"sess-old\",\n    \"transcript_path\": \"/tmp/old.jsonl\"\n  }\n}\n",
            "{truncated-corrupt-line\n",
            "{\"event\":\"SessionStart\",\"payload\":{\"session_id\":\"sess-new\",\"transcript_path\":\"/tmp/new.jsonl\"}}\n",
            "{\"event\":\"Stop\",\"payload\":{\"session_id\":\"sess-old\"}}\n"
        ),
    )
    .unwrap();
    let harvest = harvest_claude_hook_resume_id(&rotated).unwrap();
    assert_eq!(harvest.session_id, "sess-new");
    assert_eq!(
        harvest.transcript_path.as_deref(),
        Some(Path::new("/tmp/new.jsonl"))
    );

    // Multiple session IDs with no SessionStart -> AmbiguousNativeSessionId
    let ambiguous = tmp.path().join("ambiguous.jsonl");
    fs::write(
        &ambiguous,
        concat!(
            "{\"event\":\"PostToolUse\",\"payload\":{\"session_id\":\"sess-a\"}}\n",
            "{\"event\":\"PostToolUse\",\"payload\":{\"session_id\":\"sess-b\"}}\n"
        ),
    )
    .unwrap();
    match harvest_claude_hook_resume_id(&ambiguous) {
        Err(HarvestError::AmbiguousNativeSessionId(ids)) => {
            assert!(ids.contains("sess-a"));
            assert!(ids.contains("sess-b"));
        }
        other => panic!("expected AmbiguousNativeSessionId, got {other:?}"),
    }

    // Valid SessionStart A followed by an oversized (>4 MiB) valid SessionStart B must fail
    // explicitly rather than silently discarding B and resuming stale session A.
    let oversized = tmp.path().join("oversized.jsonl");
    let mut writer = BufWriter::new(File::create(&oversized).unwrap());
    writeln!(
        writer,
        "{{\"event\":\"SessionStart\",\"payload\":{{\"session_id\":\"sess-a\",\"transcript_path\":\"/tmp/a.jsonl\"}}}}"
    )
    .unwrap();
    let pad = "x".repeat(4 * 1024 * 1024 + 1024);
    writeln!(
        writer,
        "{{\"event\":\"SessionStart\",\"payload\":{{\"session_id\":\"sess-b\",\"transcript_path\":\"/tmp/b.jsonl\",\"pad\":\"{pad}\"}}}}"
    )
    .unwrap();
    writer.flush().unwrap();
    match harvest_claude_hook_resume_id(&oversized) {
        Err(HarvestError::Io(msg)) => {
            assert!(msg.contains("exceeded"), "unexpected error message: {msg}");
        }
        other => panic!("expected HarvestError::Io for oversized SessionStart, got {other:?}"),
    }

    // Incomplete (unterminated) record crossing 4 MiB also fails explicitly with HarvestError::Io.
    let incomplete_oversized = tmp.path().join("incomplete_oversized.jsonl");
    let mut writer = BufWriter::new(File::create(&incomplete_oversized).unwrap());
    writeln!(
        writer,
        "{{\"event\":\"SessionStart\",\"payload\":{{\"session_id\":\"sess-a\",\"transcript_path\":\"/tmp/a.jsonl\"}}}}"
    )
    .unwrap();
    write!(
        writer,
        "{{\"event\":\"SessionStart\",\"payload\":{{\"session_id\":\"sess-b\",\"pad\":\"{pad}"
    )
    .unwrap();
    writer.flush().unwrap();
    match harvest_claude_hook_resume_id(&incomplete_oversized) {
        Err(HarvestError::Io(msg)) => {
            assert!(msg.contains("exceeded"), "unexpected error message: {msg}");
        }
        other => panic!("expected HarvestError::Io for incomplete oversized record, got {other:?}"),
    }

    // Bounded per-session tracking across >1024 distinct sessions still selects latest SessionStart.
    let many_sessions = tmp.path().join("many_sessions.jsonl");
    let mut writer = BufWriter::new(File::create(&many_sessions).unwrap());
    for i in 0..1100 {
        writeln!(
            writer,
            "{{\"event\":\"PostToolUse\",\"payload\":{{\"session_id\":\"sess-{i}\",\"transcript_path\":\"/tmp/s-{i}.jsonl\"}}}}"
        )
        .unwrap();
    }
    writeln!(
        writer,
        "{{\"event\":\"SessionStart\",\"payload\":{{\"session_id\":\"sess-final\",\"transcript_path\":\"/tmp/final.jsonl\"}}}}"
    )
    .unwrap();
    writer.flush().unwrap();
    let final_harvest = harvest_claude_hook_resume_id(&many_sessions).unwrap();
    assert_eq!(final_harvest.session_id, "sess-final");
    assert_eq!(
        final_harvest.transcript_path.as_deref(),
        Some(Path::new("/tmp/final.jsonl"))
    );
}

#[test]
fn antigravity_find_revive_spec_short_circuits_large_hook_log() {
    let _test_guard = lock_test();
    let tmp = tempfile::tempdir().unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    let conv_id = "20252e7f-8b46-4c02-9822-6133d9d14f84";
    let transcript_path = tmp.path().join("transcript_full.jsonl");
    let session_id = SessionId("s_agy_revive_repro".into());
    let paths = AntigravityNativeBridgePaths::new(tmp.path(), &session_id);
    fs::create_dir_all(&paths.bridge_dir).unwrap();
    let hook_len = write_large_antigravity_hooks(&paths.hook_log_path, conv_id, &transcript_path);
    assert!(hook_len >= FIXTURE_TARGET_BYTES as u64);

    let store = rt.block_on(async {
        let store = Store::open(":memory:").await.unwrap();
        store.migrate().await.unwrap();
        AntigravityRuntimeStateRepo::new(&store)
            .ensure_schema()
            .await
            .unwrap();
        store
    });

    let ((recovered, _, _), stats) = measure_heap(|| {
        rt.block_on(async {
            AntigravityRuntimeStateRepo::new(&store)
                .find_revive_spec(&session_id, Some(tmp.path()))
                .await
                .unwrap()
        })
    });
    assert_eq!(recovered.as_deref(), Some(conv_id));
    eprintln!(
        "MEASURED antigravity_find_revive_spec: peak_live={:.3} MiB ({} B), total_alloc={:.3} MiB on {:.1} MiB hooks.jsonl",
        stats.peak_live_delta as f64 / (1024.0 * 1024.0),
        stats.peak_live_delta,
        stats.total_allocated as f64 / (1024.0 * 1024.0),
        hook_len as f64 / (1024.0 * 1024.0),
    );
    assert!(
        stats.peak_live_delta <= MAX_STREAMING_PEAK_LIVE_BYTES,
        "find_revive_spec peak live heap {} bytes exceeded cap",
        stats.peak_live_delta
    );
    assert!(
        stats.total_allocated <= 2 * 1024 * 1024,
        "find_revive_spec should short-circuit on first valid record, allocated {} bytes",
        stats.total_allocated
    );
}
