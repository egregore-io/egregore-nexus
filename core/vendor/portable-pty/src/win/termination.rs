use std::io::{Error, Result};

/// Interpret a Win32 termination request without waiting for process exit.
pub(super) fn termination_result(result: i32, last_error: impl FnOnce() -> Error) -> Result<()> {
    if result != 0 {
        Ok(())
    } else {
        Err(last_error())
    }
}
