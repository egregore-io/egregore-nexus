use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

fn run_fixture(mode: &str) {
    let root = std::env::temp_dir().join(format!(
        "nexus-opencode-config-{}",
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&root).unwrap();
    let source = root.join("serve.mjs");
    std::fs::write(&source, nexus_harness_opencode::SERVE_SOURCE).unwrap();
    let driver = r#"
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {EventEmitter} from 'node:events';
const mode=process.argv[3];
Object.assign(process.env, {
  NEXUS_OPENCODE_PLUGIN_PATH:'/fixture/nexus-plugin.mjs',
  NEXUS_OPENCODE_HOME:process.argv[2], NEXUS_OPENCODE_BIN:'fixture-native',
  NEXUS_CLI:'/fixture/nexus', NEXUS_NAME:'first', NEXUS_PROJECT:'project',
  NEXUS_CLIENT_KEY:'fixture-key', NEXUS_AGENT:'opencode',
  NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL:'', NEXUS_SKIP_AGENT_HOOK_INSTALL:'',
  OPENCODE_CONFIG_CONTENT:JSON.stringify({permission:{edit:'deny'},model:'user-model',
    agent:{custom:{mode:'primary'},nexus:{permission:{edit:'deny'},model:'agent-model',tools:{write:false}}},plugin:['user-plugin'],
    mcp:{'user-tool':{type:'local',command:['fixture-user']},'nexus-bus':{type:'local',command:['stale-key']}}}),
});
if(mode==='invalid') process.env.OPENCODE_CONFIG_CONTENT='{secret-fixture';
if(mode==='skip') process.env.NEXUS_SKIP_AGENT_HOOK_INSTALL='1';
let calls=0;
globalThis.capture = (_bin,_args,options) => {
  calls++;
  const config=JSON.parse(options.env.OPENCODE_CONFIG_CONTENT);
  assert.deepEqual(config.permission,{edit:'deny'});
  assert.equal(config.model,'user-model');
  assert.deepEqual(config.agent.custom,{mode:'primary'});
  assert.deepEqual(config.agent.nexus.permission,{edit:'deny'});
  assert.equal(config.agent.nexus.model,'agent-model');
  assert.deepEqual(config.agent.nexus.tools,{write:false});
  assert.deepEqual(config.plugin,calls===1?['user-plugin','/fixture/nexus-plugin.mjs']:['user-plugin']);
  assert.deepEqual(config.mcp['user-tool'],{type:'local',command:['fixture-user']});
  assert.deepEqual(config.mcp['nexus-bus'].command,mode==='skip'?['stale-key']:['/fixture/nexus','mcp','--as','first','--project','project','--client-key','fixture-key','--agent','opencode']);
  if(mode!=='skip') {
    assert.equal(config.default_agent,'nexus');
    assert.match(config.agent.nexus.prompt,/You are "first" on the Nexus bus/);
  }
  if(calls===1 && mode==='tui') {
    const child=new EventEmitter(); child.stdout=new EventEmitter(); child.stderr=new EventEmitter();
    child.pid=process.pid; child.exitCode=null; child.signalCode=null;
    setTimeout(()=>child.stdout.emit('data',Buffer.from('[nexus-opencode-session] fixture-session\n')),5);
    return child;
  }
  assert.equal(calls,mode==='tui'?2:1);
  if(mode==='tui') {
    assert.equal(_args[0],'attach');
    assert.equal(options.env.NEXUS_OPENCODE_PLUGIN_PATH,undefined);
    assert.equal(options.env.NEXUS_OPENCODE_BRIDGE_TOKEN,undefined);
  }
  throw new Error('fixture-captured');
};
globalThis.fetch=async()=>({});
process.on('unhandledRejection',error => {
  if(mode==='invalid') {
    assert.equal(calls,0);
    assert.equal(error.message,'invalid OPENCODE_CONFIG_CONTENT JSON');
    process.exit(0);
  }
  if(error.message==='fixture-captured') process.exit(0);
  console.error(error.message); process.exit(1);
});
const source=readFileSync(process.argv[1],'utf8').replace('import { spawn } from "node:child_process";','const spawn=globalThis.capture;');
await import(`data:text/javascript;base64,${Buffer.from(source).toString('base64')}`);
"#;
    let output = Command::new("node")
        .args(["--input-type=module", "-e", driver])
        .arg(&source)
        .arg(root.join("runtime"))
        .arg(mode)
        .current_dir(&root)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn preservation_serve_keeps_caller_configuration_and_captured_identity() {
    run_fixture("serve");
}

#[test]
fn preservation_attach_keeps_user_settings_without_nexus_recording_plugin() {
    run_fixture("tui");
}

#[test]
fn invalid_serve_config_rejects_before_spawn_without_secret_content() {
    run_fixture("invalid");
}

#[test]
fn skipped_hooks_keep_the_callers_mcp_configuration() {
    run_fixture("skip");
}

#[test]
fn parse_opencode_major_version_extracts_digits_and_rejects_noise() {
    assert_eq!(
        nexus_harness_opencode::parse_opencode_major_version("1.14.3"),
        Some(1)
    );
    assert_eq!(
        nexus_harness_opencode::parse_opencode_major_version("opencode v2.4.1"),
        Some(2)
    );
    assert_eq!(
        nexus_harness_opencode::parse_opencode_major_version("v2.6.7-rc.1"),
        Some(2)
    );
    assert_eq!(
        nexus_harness_opencode::parse_opencode_major_version("unknown"),
        None
    );
    assert_eq!(
        nexus_harness_opencode::parse_opencode_major_version(""),
        None
    );
}

#[cfg(unix)]
#[test]
fn serve_refuses_newer_major_opencode_before_spawning() {
    use std::os::unix::fs::PermissionsExt;
    let root = std::env::temp_dir().join(format!(
        "nexus-opencode-major2-refuse-{}",
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let bin_dir = root.join("bin");
    std::fs::create_dir_all(&bin_dir).unwrap();
    let serve_path = root.join("serve.mjs");
    std::fs::write(&serve_path, nexus_harness_opencode::SERVE_SOURCE).unwrap();
    std::fs::write(
        root.join("package.json"),
        r#"{"name":"opencode-ai","version":"2.6.7"}"#,
    )
    .unwrap();
    let marker = root.join("spawned");
    let fake_oc = bin_dir.join("opencode");
    std::fs::write(
        &fake_oc,
        format!("#!/bin/sh\ntouch '{}'\nexit 0\n", marker.display()),
    )
    .unwrap();
    let mut perms = std::fs::metadata(&fake_oc).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&fake_oc, perms).unwrap();

    let output = Command::new("node")
        .arg(&serve_path)
        .env("NEXUS_OPENCODE_BIN", &fake_oc)
        .env("NEXUS_OPENCODE_PLUGIN_PATH", "/fixture/nexus-plugin.mjs")
        .env("NEXUS_OPENCODE_HOME", root.join("runtime"))
        .env("NEXUS_CLI", "/fixture/nexus")
        .env("NEXUS_NAME", "first")
        .env("NEXUS_PROJECT", "project")
        .env("NEXUS_CLIENT_KEY", "fixture-key")
        .env("NEXUS_AGENT", "opencode")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(
        !marker.exists(),
        "opencode binary must never be executed on v2"
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stderr).trim(),
        nexus_harness_opencode::OPENCODE_HEADED_UNSUPPORTED_MESSAGE
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn detect_opencode_major_version_reads_package_json_without_spawning() {
    let root = std::env::temp_dir().join(format!(
        "nexus-opencode-pkg-version-{}",
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));

    // 1. Package layout: <pkg>/bin/opencode + <pkg>/package.json (major 2).
    let pkg_newer = root.join("pkg-newer");
    std::fs::create_dir_all(pkg_newer.join("bin")).unwrap();
    let bin_newer = pkg_newer.join("bin/opencode");
    std::fs::write(&bin_newer, "#!/bin/sh\nsleep 20\n").unwrap();
    std::fs::write(
        pkg_newer.join("package.json"),
        r#"{"name":"opencode-ai","version":"2.1.0"}"#,
    )
    .unwrap();
    let start = std::time::Instant::now();
    assert_eq!(
        nexus_harness_opencode::detect_opencode_major_version(&bin_newer),
        Some(2)
    );
    assert!(nexus_harness_opencode::opencode_requires_headless_mode(
        &bin_newer
    ));
    assert!(start.elapsed() < std::time::Duration::from_secs(1));

    // 2. Windows/npm shim layout: <prefix>/opencode.cmd + <prefix>/node_modules/@opencode/cli/package.json (major 1).
    let npm_legacy = root.join("npm-legacy");
    std::fs::create_dir_all(npm_legacy.join("node_modules/@opencode/cli")).unwrap();
    let shim_legacy = npm_legacy.join("opencode.cmd");
    std::fs::write(&shim_legacy, "@echo off\r\n").unwrap();
    std::fs::write(
        npm_legacy.join("node_modules/@opencode/cli/package.json"),
        r#"{"name":"@opencode/cli","version":"1.4.2"}"#,
    )
    .unwrap();
    assert_eq!(
        nexus_harness_opencode::detect_opencode_major_version(&shim_legacy),
        Some(1)
    );
    assert!(!nexus_harness_opencode::opencode_requires_headless_mode(
        &shim_legacy
    ));

    // 3. Unrelated package.json name is ignored -> None (unknown, starts as before).
    let other = root.join("other");
    std::fs::create_dir_all(other.join("bin")).unwrap();
    let bin_other = other.join("bin/opencode");
    std::fs::write(&bin_other, "").unwrap();
    std::fs::write(
        other.join("package.json"),
        r#"{"name":"unrelated-tool","version":"9.0.0"}"#,
    )
    .unwrap();
    assert_eq!(
        nexus_harness_opencode::detect_opencode_major_version(&bin_other),
        None
    );
    assert!(!nexus_harness_opencode::opencode_requires_headless_mode(
        &bin_other
    ));

    // 4. Standalone binary with no package.json or marker returns None (unknown, never spawns).
    let standalone = root.join("standalone");
    std::fs::create_dir_all(&standalone).unwrap();
    let bin_standalone = standalone.join("opencode");
    std::fs::write(&bin_standalone, "").unwrap();
    assert_eq!(
        nexus_harness_opencode::detect_opencode_major_version(&bin_standalone),
        None
    );
    assert!(!nexus_harness_opencode::opencode_requires_headless_mode(
        &bin_standalone
    ));

    // 4b. Standalone binary with adjacent opencode.version marker (as written by Lens installer).
    std::fs::write(standalone.join("opencode.version"), "2.4.0\n").unwrap();
    assert_eq!(
        nexus_harness_opencode::detect_opencode_major_version(&bin_standalone),
        Some(2)
    );
    assert!(nexus_harness_opencode::opencode_requires_headless_mode(
        &bin_standalone
    ));

    // 5. Symlinked package.json is ignored.
    #[cfg(unix)]
    {
        let sym_dir = root.join("sym");
        std::fs::create_dir_all(&sym_dir).unwrap();
        let sym_bin = sym_dir.join("opencode");
        std::fs::write(&sym_bin, "").unwrap();
        std::os::unix::fs::symlink(pkg_newer.join("package.json"), sym_dir.join("package.json"))
            .unwrap();
        assert_eq!(
            nexus_harness_opencode::detect_opencode_major_version(&sym_bin),
            None
        );
    }

    // 6. Resolved symlink target metadata always beats lexical wrapper metadata (both directions).
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for (label, prefix_ver, actual_ver, expected_major) in [
            ("link-1-to-actual-2", "1.9.0", "2.6.7", 2),
            ("link-2-to-actual-1", "2.6.7", "1.9.0", 1),
        ] {
            let case_root = root.join(label);
            let prefix_bin = case_root.join("prefix/bin");
            let prefix_pkg = case_root.join("prefix/lib/node_modules/opencode-ai");
            let actual_bin = case_root.join("actual/bin");
            std::fs::create_dir_all(&prefix_bin).unwrap();
            std::fs::create_dir_all(&prefix_pkg).unwrap();
            std::fs::create_dir_all(&actual_bin).unwrap();
            let real_exe = actual_bin.join("opencode");
            std::fs::write(&real_exe, "#!/bin/sh\nexit 0\n").unwrap();
            let mut perms = std::fs::metadata(&real_exe).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&real_exe, perms).unwrap();
            let link_exe = prefix_bin.join("opencode");
            std::os::unix::fs::symlink(&real_exe, &link_exe).unwrap();
            std::fs::write(
                prefix_pkg.join("package.json"),
                format!(r#"{{"name":"opencode-ai","version":"{prefix_ver}"}}"#),
            )
            .unwrap();
            std::fs::write(
                case_root.join("actual/package.json"),
                format!(r#"{{"name":"@opencode/cli","version":"{actual_ver}"}}"#),
            )
            .unwrap();

            // Rust reader checks resolved target first.
            assert_eq!(
                nexus_harness_opencode::detect_opencode_major_version(&link_exe),
                Some(expected_major),
                "rust mismatch for {label}"
            );
            assert_eq!(
                nexus_harness_opencode::detect_opencode_major_version(&real_exe),
                Some(expected_major),
                "rust direct mismatch for {label}"
            );

            // serve.mjs matches the exact same precedence.
            let serve_path = case_root.join("serve.mjs");
            std::fs::write(&serve_path, nexus_harness_opencode::SERVE_SOURCE).unwrap();
            let output = Command::new("node")
                .arg(&serve_path)
                .env("NEXUS_OPENCODE_BIN", &link_exe)
                .env("NEXUS_OPENCODE_PLUGIN_PATH", "/fixture/nexus-plugin.mjs")
                .env("NEXUS_OPENCODE_HOME", case_root.join("runtime"))
                .env("NEXUS_CLI", "/fixture/nexus")
                .env("NEXUS_NAME", "first")
                .env("NEXUS_PROJECT", "project")
                .env("NEXUS_CLIENT_KEY", "fixture-key")
                .env("NEXUS_AGENT", "opencode")
                .output()
                .unwrap();
            let stderr = String::from_utf8_lossy(&output.stderr);
            if expected_major >= 2 {
                assert!(!output.status.success(), "serve.mjs must refuse {label}");
                assert_eq!(
                    stderr.trim(),
                    nexus_harness_opencode::OPENCODE_HEADED_UNSUPPORTED_MESSAGE,
                    "serve.mjs unexpected stderr for {label}: {stderr}"
                );
            } else {
                assert!(
                    !stderr.contains(nexus_harness_opencode::OPENCODE_HEADED_UNSUPPORTED_MESSAGE),
                    "serve.mjs falsely refused {label}: {stderr}"
                );
            }
        }
    }

    std::fs::remove_dir_all(root).unwrap();
}
