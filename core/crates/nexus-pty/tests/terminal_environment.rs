use nexus_pty::command::apply_headed_terminal_environment;
use portable_pty::CommandBuilder;
use std::ffi::OsStr;

#[test]
fn raw_headed_terminal_replaces_service_presentation_environment() {
    let mut command = CommandBuilder::new("harness");
    command.env("TERM", "dumb");
    command.env("COLORTERM", "");
    command.env("NO_COLOR", "1");

    apply_headed_terminal_environment(&mut command);

    assert_eq!(command.get_env("TERM"), Some(OsStr::new("xterm-256color")));
    assert_eq!(command.get_env("COLORTERM"), Some(OsStr::new("truecolor")));
    assert_eq!(command.get_env("NO_COLOR"), None);
}
