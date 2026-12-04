use nexus_harness_codex::{parse_codex_exec_cmdline, CodexExecWorkerSpec};

#[test]
fn parses_direct_and_node_wrapped_codex_exec_cmdlines() {
    assert_eq!(
        parse_codex_exec_cmdline(&[
            "/usr/local/bin/codex".into(),
            "exec".into(),
            "-m".into(),
            "gpt-5.4".into(),
            "-C".into(),
            "/workspace/nexus".into(),
            "fix".into(),
        ]),
        Some(CodexExecWorkerSpec {
            who: "codex exec (nexus)".into(),
            model: Some("gpt-5.4".into()),
            task: Some("fix".into()),
        })
    );

    assert_eq!(
        parse_codex_exec_cmdline(&[
            "node".into(),
            "/opt/npm/bin/codex.js".into(),
            "--model=o3".into(),
            "exec".into(),
            "--full-auto".into(),
            "-".into(),
        ]),
        Some(CodexExecWorkerSpec {
            who: "codex exec".into(),
            model: Some("o3".into()),
            task: None,
        })
    );

    assert_eq!(
        parse_codex_exec_cmdline(&[
            "codex".into(),
            "app-server".into(),
            "--listen".into(),
            "unix:///tmp/codex.sock".into(),
        ]),
        None
    );
}
