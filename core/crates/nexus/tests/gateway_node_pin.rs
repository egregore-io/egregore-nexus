#![cfg(unix)]
use nexus::gateway_lifecycle::resolve_gateway_installation;
use std::fs;
use std::os::unix::fs::PermissionsExt;

fn executable(path: &std::path::Path, body: &str) {
    fs::write(path, body).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}
#[test]
fn pinned_npm_node_wins_over_an_edited_service_path_including_spaces_and_quotes() {
    let dir = tempfile::tempdir().unwrap();
    let node = dir.path().join("Node v22 ' install");
    let launcher = dir.path().join("nexus-gateway.mjs");
    executable(&node, "#!/bin/sh\nexit 0\n");
    let quoted = format!("'{}'", node.display().to_string().replace('\'', "'\\''"));
    executable(
        &launcher,
        &format!("#!/bin/sh\n':' //; exec {quoted} \"$0\" \"$@\"\nconsole.log('not executed');\n"),
    );
    let installed = resolve_gateway_installation(
        Some(launcher.clone().into_os_string()),
        Some("/unavailable-hand-edited-path".into()),
        false,
    )
    .unwrap();
    assert_eq!(installed.executable, node);
    assert_eq!(installed.args, vec![launcher.into_os_string()]);
}
#[test]
fn malformed_or_missing_pins_refuse_instead_of_substituting_another_node() {
    let dir = tempfile::tempdir().unwrap();
    let launcher = dir.path().join("nexus-gateway.mjs");
    for command in [
        "'/missing/node'",
        "'relative/node'",
        "$(printf /usr/bin/node)",
        "'/usr/bin/node'; /private-command",
    ] {
        executable(
            &launcher,
            &format!("#!/bin/sh\n':' //; exec {command} \"$0\" \"$@\"\n"),
        );
        assert!(resolve_gateway_installation(
            Some(launcher.clone().into_os_string()),
            Some("/usr/bin:/bin".into()),
            false
        )
        .is_err());
    }
}
#[test]
fn stock_node_shebang_still_resolves_the_callers_node() {
    let dir = tempfile::tempdir().unwrap();
    let node = dir.path().join("node");
    let launcher = dir.path().join("nexus-gateway");
    executable(&node, "#!/bin/sh\nexit 0\n");
    executable(&launcher, "#!/usr/bin/env node\n// fixture\n");
    let installation = resolve_gateway_installation(
        Some(launcher.into_os_string()),
        Some(dir.path().as_os_str().into()),
        false,
    )
    .unwrap();
    assert_eq!(installation.executable, node);
}
