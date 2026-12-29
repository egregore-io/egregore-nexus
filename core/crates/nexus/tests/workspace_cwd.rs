//! T-1865 Slice 1: Workspace-vs-process cwd split, canonical symlink-aware Nexus-storage guard,
//! fail-loud resume on deleted/inaccessible workspace, API/WS cwd sanitization, off-by-default
//! `enforce_workspace_cwd` switch, and generation-fenced internal mechanical-file cleanup.

#![cfg(unix)]

use std::fs;
use std::os::unix::fs::{symlink, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use nexus::daemon::gateway_stream_socket::{GatewayStreamFrame, GatewayStreamPublisher};
use nexus::daemon::process_identity::ProcessIdentityPolicy;
use nexus::daemon::workspace_cwd::{
    is_inside_nexus_storage, resolve_new_launch_cwd, resolve_resume_cwd, sanitize_projected_cwd,
    InternalStorageFence, WorkspaceCwdRejectReason,
};
use nexus::daemon::WsSink;
use nexus_contracts::{AgentId, EventSink, GatewayProjectionKind, SessionId};
use nexus_store::repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime};
use nexus_store::Store;

struct TempDir(PathBuf);
impl TempDir {
    fn new(prefix: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = PathBuf::from("/tmp").join(format!("{prefix}-{}-{nanos}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
    fn path(&self) -> &Path {
        &self.0
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn workspace_vs_process_cwd_tilde_symlink_guard_and_resume_fail_loud() {
    let tmp = TempDir::new("t1865-s1-cwd");
    let fake_home = tmp.path().join("home");
    let nexus_home = fake_home.join(".nexus");
    let legacy_session_dir = nexus_home.join("agents/a_1/sessions/s_1");
    let project_x = fake_home.join("projects/app-x");
    let outside_symlink_to_nexus = tmp.path().join("innocent-alias");
    let regular_file = tmp.path().join("not-a-dir.txt");

    fs::create_dir_all(&legacy_session_dir).unwrap();
    fs::create_dir_all(&project_x).unwrap();
    fs::write(&regular_file, "hello").unwrap();
    symlink(&legacy_session_dir, &outside_symlink_to_nexus).unwrap();

    let canon_home = fs::canonicalize(&fake_home).unwrap();
    let canon_project_x = fs::canonicalize(&project_x).unwrap();

    // 1. Default policy switch is OFF (log-only).
    assert!(!ProcessIdentityPolicy::default().enforce_workspace_cwd);
    assert!(!ProcessIdentityPolicy::load(&nexus_home).enforce_workspace_cwd);

    // 2. Omitted folder vs explicitly picked $HOME are strictly distinct!
    let omitted = resolve_new_launch_cwd(
        None,
        &nexus_home,
        Some(&fake_home),
        "s_omitted",
        "a_1",
        "claude",
        "headed",
        true,
    )
    .expect("omitted workspace must succeed");
    assert_eq!(omitted.workspace_cwd, None);
    assert_eq!(omitted.process_cwd, canon_home);

    let explicit_home = resolve_new_launch_cwd(
        Some("~"),
        &nexus_home,
        Some(&fake_home),
        "s_home",
        "a_1",
        "claude",
        "headed",
        true,
    )
    .expect("explicit ~ must succeed");
    assert_eq!(
        explicit_home.workspace_cwd.as_deref(),
        Some(canon_home.to_string_lossy().as_ref())
    );
    assert_eq!(explicit_home.process_cwd, canon_home);

    // 3. Tilde subpath expands cleanly to real project directory.
    let tilde_proj = resolve_new_launch_cwd(
        Some("~/projects/app-x"),
        &nexus_home,
        Some(&fake_home),
        "s_proj",
        "a_1",
        "agy",
        "headed",
        true,
    )
    .expect("~/projects/app-x must expand cleanly");
    assert_eq!(
        tilde_proj.workspace_cwd.as_deref(),
        Some(canon_project_x.to_string_lossy().as_ref())
    );
    assert_eq!(tilde_proj.process_cwd, canon_project_x);

    // 4. Direct Nexus storage path AND symlink alias pointing into Nexus storage are BOTH rejected!
    let direct_err = resolve_new_launch_cwd(
        Some(legacy_session_dir.to_str().unwrap()),
        &nexus_home,
        Some(&fake_home),
        "s_bad1",
        "a_1",
        "agy",
        "headed",
        true,
    )
    .expect_err("direct Nexus storage path must be rejected");
    assert_eq!(
        direct_err.reason,
        WorkspaceCwdRejectReason::NexusStoragePath
    );

    let symlink_err = resolve_new_launch_cwd(
        Some(outside_symlink_to_nexus.to_str().unwrap()),
        &nexus_home,
        Some(&fake_home),
        "s_bad2",
        "a_1",
        "claude",
        "headless",
        true,
    )
    .expect_err("symlink alias resolving inside Nexus storage must be rejected");
    assert_eq!(
        symlink_err.reason,
        WorkspaceCwdRejectReason::NexusStoragePath
    );
    assert!(is_inside_nexus_storage(
        &outside_symlink_to_nexus,
        &nexus_home
    ));

    // 5. Relative, nonexistent, and non-directory paths are rejected cleanly.
    assert_eq!(
        resolve_new_launch_cwd(
            Some("relative/dir"),
            &nexus_home,
            Some(&fake_home),
            "s_rel",
            "a_1",
            "codex",
            "headed",
            true
        )
        .unwrap_err()
        .reason,
        WorkspaceCwdRejectReason::NotAbsolute
    );
    assert_eq!(
        resolve_new_launch_cwd(
            Some(tmp.path().join("does-not-exist").to_str().unwrap()),
            &nexus_home,
            Some(&fake_home),
            "s_missing",
            "a_1",
            "codex",
            "headed",
            true
        )
        .unwrap_err()
        .reason,
        WorkspaceCwdRejectReason::NotFound
    );
    assert_eq!(
        resolve_new_launch_cwd(
            Some(regular_file.to_str().unwrap()),
            &nexus_home,
            Some(&fake_home),
            "s_file",
            "a_1",
            "codex",
            "headed",
            true
        )
        .unwrap_err()
        .reason,
        WorkspaceCwdRejectReason::NotDirectory
    );

    // 6. Resume with null workspace succeeds via neutral fallback; resume with persisted X preserves X;
    //    conflicting override fails loudly; deleted X fails loudly (NEVER silently falls back to $HOME).
    let resume_null = resolve_resume_cwd(
        None,
        None,
        &nexus_home,
        Some(&fake_home),
        "s_omitted",
        "a_1",
        "codex",
        "headed",
        true,
    )
    .expect("resume with null workspace must succeed");
    assert_eq!(resume_null.workspace_cwd, None);
    assert_eq!(resume_null.process_cwd, canon_home);

    let resume_ok = resolve_resume_cwd(
        Some(project_x.to_str().unwrap()),
        None,
        &nexus_home,
        Some(&fake_home),
        "s_proj",
        "a_1",
        "agy",
        "headed",
        true,
    )
    .expect("resume with existing workspace X must succeed");
    assert_eq!(resume_ok.process_cwd, canon_project_x);

    let conflict_err = resolve_resume_cwd(
        Some(project_x.to_str().unwrap()),
        Some(fake_home.to_str().unwrap()),
        &nexus_home,
        Some(&fake_home),
        "s_proj",
        "a_1",
        "agy",
        "headed",
        true,
    )
    .expect_err("conflicting override on resume must be rejected");
    assert_eq!(
        conflict_err.reason,
        WorkspaceCwdRejectReason::ResumeWorkspaceConflict
    );

    // Delete X -> resume MUST fail loudly, never falling back to $HOME.
    fs::remove_dir_all(&project_x).unwrap();
    let deleted_err = resolve_resume_cwd(
        Some(project_x.to_str().unwrap()),
        None,
        &nexus_home,
        Some(&fake_home),
        "s_proj",
        "a_1",
        "agy",
        "headed",
        true,
    )
    .expect_err("resume after deleting persisted workspace X must fail loudly");
    assert_eq!(
        deleted_err.reason,
        WorkspaceCwdRejectReason::ResumeWorkspaceInaccessible
    );

    // Unreadable X (chmod 000) -> resume MUST fail loudly (skip if running as root).
    let locked_dir = tmp.path().join("locked-x");
    fs::create_dir_all(&locked_dir).unwrap();
    fs::set_permissions(&locked_dir, fs::Permissions::from_mode(0o000)).unwrap();
    let is_root = unsafe { libc::geteuid() == 0 };
    if !is_root {
        let locked_err = resolve_resume_cwd(
            Some(locked_dir.to_str().unwrap()),
            None,
            &nexus_home,
            Some(&fake_home),
            "s_locked",
            "a_1",
            "claude",
            "headed",
            true,
        )
        .expect_err("resume on chmod 000 workspace X must fail loudly");
        assert_eq!(
            locked_err.reason,
            WorkspaceCwdRejectReason::ResumeWorkspaceInaccessible
        );
    }
    let _ = fs::set_permissions(&locked_dir, fs::Permissions::from_mode(0o700));
}

#[test]
fn generation_fenced_internal_storage_prevents_overlapping_cleanup_clobber() {
    let tmp = TempDir::new("t1865-s1-fence");
    let fence = InternalStorageFence::new(tmp.path());

    let gen1 = fence.acquire("s_overlap", "agy-plugin").unwrap();
    let gen2 = fence.acquire("s_overlap", "agy-plugin").unwrap();
    assert!(gen2.generation > gen1.generation);
    assert_ne!(gen1.dir, gen2.dir);
    assert_eq!(fence.live_generation_count("s_overlap", "agy-plugin"), 2);

    let g1_file = gen1.dir.join("plugin.json");
    let g2_file = gen2.dir.join("plugin.json");
    fs::write(&g1_file, r#"{"gen":1}"#).unwrap();
    fs::write(&g2_file, r#"{"gen":2}"#).unwrap();

    // Older generation exits while newer generation is active: ONLY gen-1 is deleted, gen-2 survives!
    fence.release_and_cleanup(&gen1).unwrap();
    assert!(!gen1.dir.exists(), "gen-1 dir must be removed");
    assert!(
        g2_file.is_file(),
        "gen-2 active mechanical files must remain untouched"
    );
    assert_eq!(fence.live_generation_count("s_overlap", "agy-plugin"), 1);

    // Newer generation exits (zero live generations remaining): gen-2 AND parent session dir removed!
    let parent_dir = gen2.dir.parent().unwrap().to_path_buf();
    fence.release_and_cleanup(&gen2).unwrap();
    assert!(!gen2.dir.exists());
    assert!(
        !parent_dir.exists(),
        "parent session dir must be cleaned when 0 generations remain"
    );
    assert_eq!(fence.live_generation_count("s_overlap", "agy-plugin"), 0);
}

#[tokio::test]
async fn ws_projection_sanitizes_legacy_nexus_storage_cwd() {
    let tmp = TempDir::new("t1865-s1-ws");
    let nexus_home = tmp.path().join("nexus-home");
    let legacy_dir = nexus_home.join("agents/agt_legacy/sessions/rt_legacy");
    let real_workspace = tmp.path().join("real-workspace");
    fs::create_dir_all(&legacy_dir).unwrap();
    fs::create_dir_all(&real_workspace).unwrap();

    assert_eq!(
        sanitize_projected_cwd(Some(legacy_dir.to_str().unwrap()), &nexus_home),
        None
    );
    assert_eq!(
        sanitize_projected_cwd(Some(real_workspace.to_str().unwrap()), &nexus_home).as_deref(),
        Some(real_workspace.to_str().unwrap())
    );

    let db_path = nexus_home.join("nexus.db");
    let store = Arc::new(
        Store::open(db_path.to_str().unwrap())
            .await
            .expect("open store"),
    );
    store.migrate().await.expect("migrate store");
    let publisher = GatewayStreamPublisher::new(32);
    let mut rx = publisher.subscribe();
    let ws = WsSink::new(32, Some(store.clone())).with_gateway_stream(publisher);

    for (aid, rid, cwd) in [
        (
            "agt_legacy",
            "rt_legacy",
            legacy_dir.to_string_lossy().into_owned(),
        ),
        (
            "agt_real",
            "rt_real",
            real_workspace.to_string_lossy().into_owned(),
        ),
    ] {
        Agents::new(&store)
            .create(NewAgent {
                agent_id: aid.into(),
                name: Some(aid.into()),
                project: "default".into(),
                default_harness: Some("agy".into()),
                tier: Some("agent".into()),
                role: None,
                owner: None,
            })
            .await
            .unwrap();
        AgentRuntimes::new(&store)
            .create(NewAgentRuntime {
                runtime_id: rid.into(),
                agent_id: aid.into(),
                harness: "agy".into(),
                cwd: Some(cwd),
                transport: Some("pty".into()),
                presence: Some("online".into()),
                active: true,
            })
            .await
            .unwrap();
        store
            .conn
            .execute(
                "INSERT INTO sessions (session_id, agent_id, name, agent, kind, tier, project, created_at)
                 VALUES (?1, ?2, ?2, 'agy', 'agent', 'agent', 'default', 1)",
                (rid, aid),
            )
            .await
            .unwrap();
    }

    ws.project_runtime_binding(
        &SessionId("rt_legacy".into()),
        &AgentId("agt_legacy".into()),
    )
    .await;
    ws.project_runtime_binding(&SessionId("rt_real".into()), &AgentId("agt_real".into()))
        .await;

    let mut seen_legacy_null = false;
    let mut seen_real_ws = false;
    while let Ok(frame) = rx.try_recv() {
        if let GatewayStreamFrame::Projection { event: ev } = frame {
            if ev.kind == GatewayProjectionKind::RuntimeUpserted {
                match ev.payload.get("runtimeId").and_then(|v| v.as_str()) {
                    Some("rt_legacy") => {
                        assert_eq!(ev.payload.get("cwd"), Some(&serde_json::Value::Null));
                        seen_legacy_null = true;
                    }
                    Some("rt_real") => {
                        assert_eq!(
                            ev.payload.get("cwd").and_then(|v| v.as_str()),
                            Some(real_workspace.to_str().unwrap())
                        );
                        seen_real_ws = true;
                    }
                    _ => {}
                }
            }
        }
    }
    assert!(
        seen_legacy_null,
        "legacy Nexus storage cwd must be sanitized to null on RuntimeUpserted"
    );
    assert!(
        seen_real_ws,
        "real workspace cwd must be preserved on RuntimeUpserted"
    );
}
