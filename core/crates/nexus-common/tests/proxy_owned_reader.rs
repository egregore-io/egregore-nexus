#[cfg(unix)]
#[test]
fn proxy_owned_reader_refuses_a_fifo_without_waiting_for_a_writer() {
    use std::os::unix::ffi::OsStrExt;
    use std::sync::mpsc;
    use std::time::{Duration, Instant};
    let dir = std::env::temp_dir().join(format!(
        "nexus-proxy-fifo-test-{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.canonicalize().unwrap().join("not-a-regular-file");
    let c_path = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) }, 0);
    let (send, done) = mpsc::channel();
    let read_path = path.clone();
    let reader = std::thread::spawn(move || {
        send.send(nexus_common::read_proxy_owned_file(&read_path, 128, true))
            .unwrap();
    });
    let started = Instant::now();
    loop {
        if let Ok(result) = done.try_recv() {
            reader.join().unwrap();
            std::fs::remove_dir_all(&dir).unwrap();
            assert!(result.is_err());
            return;
        }
        // A nonblocking writer succeeds only once the broken reader is waiting in open().
        // Release it before failing, so the RED cannot strand a test thread or build slot.
        let writer = unsafe {
            libc::open(
                c_path.as_ptr(),
                libc::O_WRONLY | libc::O_NONBLOCK | libc::O_CLOEXEC,
            )
        };
        if writer >= 0 {
            unsafe {
                libc::close(writer);
            }
            let result = done.recv_timeout(Duration::from_secs(3)).unwrap();
            reader.join().unwrap();
            std::fs::remove_dir_all(&dir).unwrap();
            assert!(result.is_err());
            panic!("proxy regular-file verification waited for a FIFO writer");
        }
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "fixture reader failed to finish"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}
