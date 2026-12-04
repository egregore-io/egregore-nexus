use nexus_harness_core::{
    native_harness_program, native_npm_runner, resolve_executable_in_context, NativeProcessPlatform,
};

#[test]
fn windows_uses_native_harness_executable_names() {
    let platform = NativeProcessPlatform::Windows;

    assert_eq!(
        native_harness_program("claude", platform),
        Some("claude.exe")
    );
    assert_eq!(native_harness_program("codex", platform), Some("codex.exe"));
    assert_eq!(
        native_harness_program("opencode", platform),
        Some("opencode.exe")
    );
    assert_eq!(
        native_harness_program("hermes", platform),
        Some("hermes.exe")
    );
    assert_eq!(native_harness_program("agy", platform), Some("agy.exe"));
    assert_eq!(native_npm_runner(platform), "npx.cmd");
}

#[cfg(windows)]
#[test]
fn a_windows_build_selects_the_windows_process_contract() {
    assert_eq!(
        NativeProcessPlatform::current(),
        NativeProcessPlatform::Windows
    );
}

#[test]
fn unix_platforms_use_their_native_path_tokens() {
    let platform = NativeProcessPlatform::Unix;

    assert_eq!(native_harness_program("claude", platform), Some("claude"));
    assert_eq!(native_harness_program("codex", platform), Some("codex"));
    assert_eq!(
        native_harness_program("opencode", platform),
        Some("opencode")
    );
    assert_eq!(native_harness_program("hermes", platform), Some("hermes"));
    assert_eq!(native_harness_program("agy", platform), Some("agy"));
    assert_eq!(native_npm_runner(platform), "npx");
}

#[test]
fn missing_claude_reports_the_separate_install_command() {
    let program = native_harness_program("claude", NativeProcessPlatform::current()).unwrap();
    let path = [("PATH".into(), String::new())];
    let error = resolve_executable_in_context("claude", &[program], &[], None, &path)
        .expect_err("an empty PATH must not find Claude Code");
    assert!(error.contains("npm install -g @anthropic-ai/claude-code"));
}

#[test]
fn non_headed_harnesses_have_no_native_program() {
    for platform in [NativeProcessPlatform::Unix, NativeProcessPlatform::Windows] {
        assert_eq!(native_harness_program("pi", platform), None);
        assert_eq!(native_harness_program("other", platform), None);
    }
}

#[test]
fn canonical_agy_program_has_no_antigravity_alias() {
    assert_eq!(
        native_harness_program("agy", NativeProcessPlatform::Unix),
        Some("agy")
    );
    assert_eq!(
        native_harness_program("agy", NativeProcessPlatform::Windows),
        Some("agy.exe")
    );
    for platform in [NativeProcessPlatform::Unix, NativeProcessPlatform::Windows] {
        assert_eq!(native_harness_program("antigravity", platform), None);
    }
}
