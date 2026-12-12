use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use nexus::daemon::delivery_timeline::{
    clear_held, log_accepted, log_gate_decision, log_paste_attempted, log_queued, log_receipt,
    log_submit_pressed, record_held_and_maybe_snapshot, redact_composer_and_footer,
    HOLD_SNAPSHOT_THRESHOLD,
};
use nexus_common::log::{build_non_blocking_subscriber, DELIVERY_TIMELINE_TARGET};
use nexus_pty::TuiSubmitStrategy;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

struct CaptureSubscriber {
    events: Arc<Mutex<Vec<String>>>,
    next_id: AtomicU64,
}

impl CaptureSubscriber {
    fn new(events: Arc<Mutex<Vec<String>>>) -> Self {
        Self {
            events,
            next_id: AtomicU64::new(1),
        }
    }
}

struct LineVisitor(String);

impl Visit for LineVisitor {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0.push_str(&format!(" {}={:?}", field.name(), value));
    }
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.push_str(&format!(" {}={}", field.name(), value));
    }
}

impl Subscriber for CaptureSubscriber {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.target() == DELIVERY_TIMELINE_TARGET
    }
    fn new_span(&self, _span: &Attributes<'_>) -> Id {
        Id::from_u64(self.next_id.fetch_add(1, Ordering::Relaxed))
    }
    fn record(&self, _span: &Id, _values: &Record<'_>) {}
    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}
    fn event(&self, event: &Event<'_>) {
        if event.metadata().target() != DELIVERY_TIMELINE_TARGET {
            return;
        }
        let mut v = LineVisitor(format!("[{}]", event.metadata().level()));
        event.record(&mut v);
        self.events.lock().unwrap().push(v.0);
    }
    fn enter(&self, _span: &Id) {}
    fn exit(&self, _span: &Id) {}
}

struct NoopSubscriber;

impl Subscriber for NoopSubscriber {
    fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
        false
    }
    fn new_span(&self, _span: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _span: &Id, _values: &Record<'_>) {}
    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}
    fn event(&self, _event: &Event<'_>) {}
    fn enter(&self, _span: &Id) {}
    fn exit(&self, _span: &Id) {}
}

#[test]
fn t1194_delivery_timeline_logs_all_stages_greppable_by_message_id() {
    let captured = Arc::new(Mutex::new(Vec::<String>::new()));
    let subscriber = CaptureSubscriber::new(captured.clone());
    let _guard = tracing::subscriber::set_default(subscriber);

    let msg_id = "m_t1194_timeline_001";
    let ids = vec![msg_id.to_string()];
    let sid = "s_t1194_claude";

    log_accepted(msg_id, "Earl Tan", "trisha", "dm");
    log_queued(sid, &ids, 1);
    log_gate_decision(
        sid,
        "claude",
        &ids,
        "deferred",
        "dialog_detected",
        Some("Allow once"),
    );
    log_paste_attempted(sid, "claude", &ids);
    log_gate_decision(sid, "claude", &ids, "sent", "composer_ready", None);
    log_submit_pressed(sid, "claude", &ids, 1);
    log_receipt(sid, &ids, "accepted", "native_receipt");

    let lines = captured.lock().unwrap().clone();
    let grepped: Vec<&String> = lines.iter().filter(|l| l.contains(msg_id)).collect();
    assert!(
        grepped.len() >= 7,
        "every timeline stage must be greppable by message_id ({msg_id}): {lines:#?}"
    );
    assert!(grepped.iter().any(|l| l.contains("stage=accepted")));
    assert!(grepped.iter().any(|l| l.contains("stage=queued")));
    assert!(grepped.iter().any(|l| {
        l.contains("stage=gate_decision")
            && l.contains("dialog_detected")
            && l.contains("Allow once")
    }));
    assert!(grepped.iter().any(|l| l.contains("stage=paste_attempted")));
    assert!(grepped
        .iter()
        .any(|l| l.contains("stage=gate_decision") && l.contains("decision=sent")));
    assert!(grepped.iter().any(|l| l.contains("stage=submit_pressed")));
    assert!(grepped
        .iter()
        .any(|l| l.contains("stage=receipt") && l.contains("outcome=accepted")));
}

#[test]
fn t1194_held_over_30s_logs_redacted_composer_and_footer_snapshot() {
    let captured = Arc::new(Mutex::new(Vec::<String>::new()));
    let subscriber = CaptureSubscriber::new(captured.clone());
    let _guard = tracing::subscriber::set_default(subscriber);

    let pane = concat!(
        "──────────────────────────────\n",
        "❯ my private draft with sk-ant-api03-SUPERSECRETKEY1234567890\n",
        "──────────────────────────────\n",
        "  Bypass permissions · Bearer tok_live_9876543210abcdef12345678\n",
        "  esc to interrupt · 64% context\n",
    );

    let (composer, footer) = redact_composer_and_footer(pane, TuiSubmitStrategy::Claude);
    assert!(
        !composer.contains("SUPERSECRETKEY") && !composer.contains("my private draft"),
        "composer draft text and secrets must be redacted: {composer:?}"
    );
    assert!(
        composer.contains('❯'),
        "composer snapshot should preserve structural prompt glyph: {composer:?}"
    );
    assert!(
        !footer.contains("tok_live_9876543210abcdef12345678"),
        "footer secrets must be redacted: {footer:?}"
    );
    assert!(
        footer.contains("64% context"),
        "footer structural chrome should be preserved: {footer:?}"
    );

    let sid = "s_t1194_hold_snap";
    let msg_id = "m_t1194_held_002";
    let ids = vec![msg_id.to_string()];
    let t0 = Instant::now();

    // At +10s (< 30s): NO snapshot yet.
    assert!(!record_held_and_maybe_snapshot(
        sid,
        &ids,
        "typing_guard",
        None,
        pane,
        TuiSubmitStrategy::Claude,
        t0,
        HOLD_SNAPSHOT_THRESHOLD,
    ));
    assert!(!record_held_and_maybe_snapshot(
        sid,
        &ids,
        "typing_guard",
        None,
        pane,
        TuiSubmitStrategy::Claude,
        t0 + Duration::from_secs(10),
        HOLD_SNAPSHOT_THRESHOLD,
    ));
    assert!(captured.lock().unwrap().is_empty());

    // At +31s (> 30s): emits redacted snapshot greppable by message_id!
    assert!(record_held_and_maybe_snapshot(
        sid,
        &ids,
        "dialog_detected",
        Some("Allow once"),
        pane,
        TuiSubmitStrategy::Claude,
        t0 + Duration::from_secs(31),
        HOLD_SNAPSHOT_THRESHOLD,
    ));
    let lines = captured.lock().unwrap().clone();
    assert_eq!(lines.len(), 1);
    assert!(lines[0].contains("stage=held_snapshot"));
    assert!(lines[0].contains(msg_id));
    assert!(lines[0].contains("Allow once"));
    assert!(!lines[0].contains("SUPERSECRETKEY"));
    assert!(!lines[0].contains("tok_live_9876543210abcdef12345678"));

    // At +40s (only 9s since last snapshot): throttled, no duplicate spam!
    assert!(!record_held_and_maybe_snapshot(
        sid,
        &ids,
        "dialog_detected",
        Some("Allow once"),
        pane,
        TuiSubmitStrategy::Claude,
        t0 + Duration::from_secs(40),
        HOLD_SNAPSHOT_THRESHOLD,
    ));
    clear_held(sid, &ids);
}

#[test]
fn t1194_buffered_timeline_logging_adds_negligible_latency() {
    let ids = vec!["m_t1194_bench_001".to_string()];
    let sid = "s_t1194_bench";
    let iterations = 200u32;

    // 1. Baseline: tracing disabled (no-op subscriber).
    let baseline = tracing::subscriber::with_default(NoopSubscriber, || {
        let start = Instant::now();
        for _ in 0..iterations {
            log_accepted("m_t1194_bench_001", "Earl", "trisha", "dm");
            log_queued(sid, &ids, 1);
            log_paste_attempted(sid, "claude", &ids);
            log_gate_decision(sid, "claude", &ids, "sent", "composer_ready", None);
            log_submit_pressed(sid, "claude", &ids, 1);
            log_receipt(sid, &ids, "accepted", "native_receipt");
        }
        start.elapsed()
    });

    // 2. With production non-blocking buffered fmt subscriber enabled at INFO on DELIVERY_TIMELINE_TARGET.
    let enabled_sub = build_non_blocking_subscriber(None, std::io::sink());
    let with_logging = tracing::subscriber::with_default(enabled_sub, || {
        let start = Instant::now();
        for _ in 0..iterations {
            log_accepted("m_t1194_bench_001", "Earl", "trisha", "dm");
            log_queued(sid, &ids, 1);
            log_paste_attempted(sid, "claude", &ids);
            log_gate_decision(sid, "claude", &ids, "sent", "composer_ready", None);
            log_submit_pressed(sid, "claude", &ids, 1);
            log_receipt(sid, &ids, "accepted", "native_receipt");
        }
        start.elapsed()
    });

    let per_msg_off_us = baseline.as_secs_f64() * 1e6 / f64::from(iterations);
    let per_msg_on_us = with_logging.as_secs_f64() * 1e6 / f64::from(iterations);
    eprintln!(
        "t1194_latency_proof: iterations={iterations} off={per_msg_off_us:.1}us/msg on={per_msg_on_us:.1}us/msg delta={:.1}us/msg",
        per_msg_on_us - per_msg_off_us
    );
    // Full 6-stage timeline per message must add < 2ms (typically ~20-100us) even in debug mode!
    assert!(
        per_msg_on_us - per_msg_off_us < 2000.0,
        "delivery timeline logging overhead too high: off={per_msg_off_us:.1}us on={per_msg_on_us:.1}us"
    );
}
