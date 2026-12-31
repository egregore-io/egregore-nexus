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

#[cfg(unix)]
#[test]
fn a_native_proxy_program_fits_and_a_larger_file_is_refused() {
    use nexus_common::{read_proxy_owned_file, MAX_PROXY_INSTALLATION_FILE_BYTES};
    use std::os::unix::fs::PermissionsExt;
    let dir = std::env::temp_dir().join(format!(
        "nexus-proxy-size-test-{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir(&dir).unwrap();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    let path = dir.canonicalize().unwrap().join("nexus-proxy");
    let read = |bytes: u64| {
        let file = std::fs::File::create(&path).unwrap();
        file.set_len(bytes).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
        read_proxy_owned_file(&path, MAX_PROXY_INSTALLATION_FILE_BYTES, false)
    };
    // The program with its own TLS, SQLite and decompression, for Linux.
    let native = read(4_700_000).map(|bytes| bytes.len());
    let largest = read(MAX_PROXY_INSTALLATION_FILE_BYTES as u64).map(|bytes| bytes.len());
    let larger = read(MAX_PROXY_INSTALLATION_FILE_BYTES as u64 + 1);
    std::fs::remove_dir_all(&dir).unwrap();
    assert_eq!(native.unwrap(), 4_700_000);
    assert_eq!(largest.unwrap(), MAX_PROXY_INSTALLATION_FILE_BYTES);
    assert!(larger.is_err());
}

#[test]
fn proxy_package_relative_paths_normalize_windows_and_unix_separators() {
    assert_eq!(
        nexus_common::normalize_proxy_package_rel_str(r"bin\nexus-proxy.mjs").unwrap(),
        "bin/nexus-proxy.mjs"
    );
    assert_eq!(
        nexus_common::normalize_proxy_package_rel_str("bin/nexus-proxy.mjs").unwrap(),
        "bin/nexus-proxy.mjs"
    );
    assert_eq!(
        nexus_common::normalize_proxy_package_rel_str(r".\bin\nexus-proxy.mjs").unwrap(),
        "bin/nexus-proxy.mjs"
    );
    assert_eq!(
        nexus_common::normalize_proxy_package_rel_str("./src/control-store.mjs").unwrap(),
        "src/control-store.mjs"
    );
    assert_eq!(
        nexus_common::normalize_proxy_package_rel_str("package.json").unwrap(),
        "package.json"
    );

    for rejected in [
        "",
        ".",
        "..",
        "../bin/nexus-proxy.mjs",
        r"..\bin\nexus-proxy.mjs",
        "bin/../package.json",
        "bin/./nexus-proxy.mjs",
        "/bin/nexus-proxy.mjs",
        r"\bin\nexus-proxy.mjs",
        r"C:\bin\nexus-proxy.mjs",
        r"C:bin\nexus-proxy.mjs",
        "bin//nexus-proxy.mjs",
        r"bin\\nexus-proxy.mjs",
        "bin/nexus-proxy.mjs/",
        r"bin\nexus-proxy.mjs\",
        "bin/nexus-proxy.mjs\0",
    ] {
        assert!(
            nexus_common::normalize_proxy_package_rel_str(rejected).is_err(),
            "expected relative path {rejected:?} to be rejected"
        );
    }

    let base = std::path::Path::new("/tmp/proxy-stage");
    assert_eq!(
        nexus_common::join_proxy_package_rel_path(base, r"bin\nexus-proxy.mjs").unwrap(),
        base.join("bin").join("nexus-proxy.mjs")
    );
}

#[test]
fn windows_verbatim_prefix_stripping_and_canonical_matching() {
    let unicode = r"C:\toolΔ\worker.mjs";
    assert_eq!(nexus_common::strip_windows_verbatim_str(unicode), unicode);
    assert_eq!(
        nexus_common::strip_windows_verbatim_str(r"\\?\C:\Users\operator\.nexus"),
        r"C:\Users\operator\.nexus"
    );
    assert_eq!(
        nexus_common::strip_windows_verbatim_str(r"\\?\UNC\server\share\nexus"),
        r"\\server\share\nexus"
    );
    assert_eq!(
        nexus_common::strip_windows_verbatim_str("/home/operator/.nexus"),
        "/home/operator/.nexus"
    );

    assert!(nexus_common::windows_canonical_paths_match(
        r"c:\Users\operator\.nexus\runtime\proxy-package\bin\nexus-proxy.mjs",
        r"\\?\C:\Users\operator\.nexus\runtime\proxy-package\bin\nexus-proxy.mjs"
    ));
    assert!(nexus_common::windows_canonical_paths_match(
        r"C:/Users/operator/.nexus/runtime/proxy-state\",
        r"\\?\C:\Users\operator\.nexus\runtime\proxy-state"
    ));
    assert!(!nexus_common::windows_canonical_paths_match(
        r"C:\Users\operator\.nexus\other",
        r"\\?\C:\Users\operator\.nexus\runtime"
    ));
}
