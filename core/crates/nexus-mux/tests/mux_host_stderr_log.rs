use std::io::Write;

use nexus_mux::spawn::{
    mux_host_log_path, open_rotating_mux_host_log_with_limits, MUX_HOST_LOG_MAX_BYTES,
    MUX_HOST_LOG_ROTATIONS,
};

#[test]
fn t1194_mux_host_stderr_log_rotates_and_keeps_private_permissions() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let home = tmp.path();
    let sid = "s_t1194_rot_test";

    assert!(MUX_HOST_LOG_MAX_BYTES >= 256 * 1024);
    assert!(MUX_HOST_LOG_ROTATIONS >= 2);

    let path = mux_host_log_path(home, sid);
    assert!(
        path.starts_with(home.join("logs")),
        "mux-host log must live under <nexus_home>/logs: {path:?}"
    );

    // Write enough bytes to trigger rotation with a tiny test cap (64 bytes, 2 backups).
    {
        let mut f = open_rotating_mux_host_log_with_limits(home, sid, 64, 2).expect("open 1");
        f.write_all(&vec![b'A'; 80]).expect("write 1");
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&path).expect("meta").permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "mux-host log must be 0600");
        let dir_mode = std::fs::metadata(home.join("logs"))
            .expect("dir meta")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(dir_mode, 0o700, "logs dir must be 0700");
    }

    // Second open sees len >= 64 -> rotates current to .1 and opens fresh log.
    {
        let mut f = open_rotating_mux_host_log_with_limits(home, sid, 64, 2).expect("open 2");
        f.write_all(&vec![b'B'; 80]).expect("write 2");
    }
    let rot1 = path.with_extension("log.1");
    let rot2 = path.with_extension("log.2");
    assert_eq!(std::fs::read(&rot1).expect("read .1"), vec![b'A'; 80]);

    // Third open rotates .1 -> .2 and current -> .1.
    {
        let mut f = open_rotating_mux_host_log_with_limits(home, sid, 64, 2).expect("open 3");
        f.write_all(b"fresh-line\n").expect("write 3");
    }
    assert_eq!(std::fs::read(&path).expect("read current"), b"fresh-line\n");
    assert_eq!(std::fs::read(&rot1).expect("read .1"), vec![b'B'; 80]);
    assert_eq!(std::fs::read(&rot2).expect("read .2"), vec![b'A'; 80]);
}
