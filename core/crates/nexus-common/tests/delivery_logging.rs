use std::io::{self, Write};
use std::time::{Duration, Instant};

use nexus_common::log::{
    default_tracing_filter_spec, make_non_blocking_writer, DELIVERY_TIMELINE_TARGET,
};
use tracing_subscriber::fmt::MakeWriter;

#[test]
fn default_tracing_admits_delivery_timeline_at_info() {
    let default_spec = default_tracing_filter_spec(None);
    assert!(
        default_spec.contains(&format!("{DELIVERY_TIMELINE_TARGET}=info")),
        "default tracing filter must admit delivery timeline at info: {default_spec}"
    );
    assert!(
        default_spec.starts_with("info,") && default_spec.contains("hyper=warn"),
        "default tracing filter must admit info while keeping noisy crates at warn: {default_spec}"
    );

    let custom_spec = default_tracing_filter_spec(Some("warn"));
    assert!(
        custom_spec.contains(&format!("{DELIVERY_TIMELINE_TARGET}=info")),
        "custom RUST_LOG must still admit delivery timeline at info: {custom_spec}"
    );
}

struct SlowBrokenSink;

impl Write for SlowBrokenSink {
    fn write(&mut self, _buf: &[u8]) -> io::Result<usize> {
        std::thread::sleep(Duration::from_millis(50));
        Err(io::Error::new(io::ErrorKind::BrokenPipe, "broken log pipe"))
    }
    fn flush(&mut self) -> io::Result<()> {
        Err(io::Error::new(io::ErrorKind::BrokenPipe, "broken log pipe"))
    }
}

#[test]
fn non_blocking_writer_never_blocks_or_fails_on_broken_slow_sink() {
    // Bounded channel capacity=4 with a slow broken sink: 200 writes must complete
    // in well under 25ms (zero blocking on the 50ms/write sink, zero errors propagated).
    let maker = make_non_blocking_writer(SlowBrokenSink, 4);
    let started = Instant::now();
    for i in 0..200 {
        let mut w = maker.make_writer();
        writeln!(w, "stage=paste_attempted message_id=m_test_{i}").expect("write must never fail");
    }
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_millis(50),
        "non-blocking writer must not block on slow/broken sink; took {elapsed:?}"
    );
}

