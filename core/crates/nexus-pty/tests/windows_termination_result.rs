// Exercise the exact result mapper used by the vendored ConPTY child and cloned killer,
// without claiming native Windows process execution on a Unix test host.
#[path = "../../../vendor/portable-pty/src/win/termination.rs"]
mod termination;

#[test]
fn successful_termination_request_does_not_read_stale_last_error() {
    for success in [1, -1] {
        let result = termination::termination_result(success, || {
            panic!("GetLastError must not be read after a successful request")
        });
        assert!(result.is_ok());
    }
}

#[test]
fn failed_termination_request_returns_the_native_error_once() {
    let mut reads = 0;
    let result = termination::termination_result(0, || {
        reads += 1;
        std::io::Error::from_raw_os_error(5)
    });
    assert_eq!(result.unwrap_err().raw_os_error(), Some(5));
    assert_eq!(reads, 1);
}
