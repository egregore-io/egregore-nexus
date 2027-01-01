//! On-demand metadata only. Never walk a caller-selected directory or hold a database
//! handle while traversing files. A cancelled request leaves the worker permit with the walk.
use super::{codes, failure, AgentRuntimes, Agents, AppState, DaemonIpcResponse};
use crate::cli::plugin_registry::{load_registry, validate_state_dir_name};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fs, io,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::sync::Semaphore;

static WORKER: Semaphore = Semaphore::const_new(1);
const MAX_ITEMS: usize = 5000;
const MAX_VISITS: usize = 300_000;

pub(super) async fn list(state: &AppState, request_id: String) -> DaemonIpcResponse {
    let Ok(permit) = WORKER.try_acquire() else {
        return failure(
            request_id,
            codes::INTERNAL_ERROR,
            "Storage measurement already running",
        );
    };
    let home = PathBuf::from(state.nexus_home());
    let agents = Agents::new(&state.store)
        .list(None, false)
        .await
        .ok()
        .map(|rows| rows.into_iter().map(|a| (a.agent_id, a.name)).collect());
    let active = AgentRuntimes::new(&state.store)
        .list_live_daemon_owned()
        .await
        .ok()
        .map(|rows| rows.into_iter().map(|a| a.agent_id).collect());
    let task = tokio::task::spawn_blocking(move || {
        let _guard = permit;
        inventory(&home, agents, active)
    });
    match task.await {
        Ok(snapshot) => DaemonIpcResponse::success(request_id, snapshot),
        Err(_) => failure(
            request_id,
            codes::INTERNAL_ERROR,
            "Could not measure storage",
        ),
    }
}

#[derive(Default)]
struct Size {
    bytes: u64,
    files: u64,
    modified: Option<u64>,
    unknown: bool,
}
#[derive(Default)]
struct Walk {
    seen: HashSet<(u64, u64)>,
    visits: usize,
    pending: HashSet<(u64, u64)>,
}

#[cfg(unix)]
fn identity(_: &Path, meta: &fs::Metadata) -> io::Result<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    Ok((meta.dev(), meta.ino()))
}

#[cfg(windows)]
fn identity(path: &Path, _: &fs::Metadata) -> io::Result<(u64, u64)> {
    use std::os::windows::{fs::OpenOptionsExt, io::AsRawHandle};
    use windows_sys::Win32::Storage::FileSystem::{
        GetFileInformationByHandle, BY_HANDLE_FILE_INFORMATION, FILE_FLAG_OPEN_REPARSE_POINT,
    };
    let f = fs::OpenOptions::new()
        .access_mode(0)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    let mut info = BY_HANDLE_FILE_INFORMATION::default();
    // SAFETY: f remains open and info is writable until the API returns.
    if unsafe { GetFileInformationByHandle(f.as_raw_handle(), &mut info) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok((
        info.dwVolumeSerialNumber as u64,
        (u64::from(info.nFileIndexHigh) << 32) | u64::from(info.nFileIndexLow),
    ))
}

fn plain(m: &fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        if m.file_attributes() & 0x400 != 0 {
            return false;
        }
    }
    !m.is_symlink()
}
fn millis(t: SystemTime) -> Option<u64> {
    Some(t.duration_since(UNIX_EPOCH).ok()?.as_millis() as u64)
}

impl Walk {
    fn measure(&mut self, path: &Path, size: &mut Size, depth: usize) -> io::Result<()> {
        if depth > 48 || self.visits >= MAX_VISITS {
            return Err(io::Error::other("measurement limit"));
        }
        self.visits += 1;
        if self.visits % 512 == 0 {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        let meta = fs::symlink_metadata(path)?;
        if !plain(&meta) {
            return Err(io::Error::other("link"));
        }
        if meta.is_dir() {
            for child in fs::read_dir(path)? {
                if self.visits >= MAX_VISITS {
                    return Err(io::Error::other("measurement limit"));
                }
                let child = child?;
                if child.file_type()?.is_symlink() {
                    self.visits += 1;
                    continue;
                }
                self.measure(&child.path(), size, depth + 1)?;
            }
        } else if meta.is_file() {
            let file = identity(path, &meta)?;
            if self.seen.contains(&file) || !self.pending.insert(file) {
                return Ok(());
            }
            size.bytes += meta.len();
            size.files += 1;
            size.modified = size.modified.max(meta.modified().ok().and_then(millis));
        }
        Ok(())
    }
}

type Names = HashMap<String, Option<String>>;
#[derive(Default)]
struct Inventory {
    walk: Walk,
    items: BTreeMap<String, Value>,
    names: Option<Names>,
    active: Option<HashSet<String>>,
    truncated: bool,
}
impl Inventory {
    fn add(
        &mut self,
        kind: &str,
        id: &str,
        label: &str,
        path: Option<&Path>,
        owner: Option<&str>,
        in_use: Option<bool>,
    ) {
        let roots = path.into_iter().map(Path::to_owned).collect::<Vec<_>>();
        self.add_group(kind, id, label, &roots, owner, in_use);
    }
    fn add_group(
        &mut self,
        kind: &str,
        id: &str,
        label: &str,
        roots: &[PathBuf],
        owner: Option<&str>,
        in_use: Option<bool>,
    ) {
        if self.items.len() >= MAX_ITEMS {
            self.truncated = true;
            return;
        }
        let key = format!("{kind}:{id}");
        let mut size = Size::default();
        size.unknown = roots.is_empty()
            || roots.iter().any(|root| {
                !root
                    .ancestors()
                    .skip(1)
                    .all(|p| fs::symlink_metadata(p).is_ok_and(|m| m.is_dir() && plain(&m)))
                    || self.walk.measure(root, &mut size, 0).is_err()
            });
        // A failed root must not reserve hard links against later complete measurements.
        if size.unknown {
            self.walk.pending.clear();
            size.modified = None;
        } else {
            self.walk.seen.extend(self.walk.pending.drain());
        }
        let agent = owner.filter(|_| matches!(kind, "recording" | "search"));
        let former = agent.is_some_and(|o| self.names.as_ref().is_some_and(|n| !n.contains_key(o)));
        let title = agent
            .and_then(|o| self.names.as_ref()?.get(o)?.as_deref())
            .unwrap_or(label);
        let busy = in_use.or_else(|| Some(self.active.as_ref()?.contains(agent?)));
        self.items.insert(key.clone(),json!({"key":key,"kind":kind,"label":title,"owner":owner,
            "bytes":(!size.unknown).then_some(size.bytes),"files":(!size.unknown).then_some(size.files),
            "modifiedAt":size.modified,"inUse":busy,"former":former}));
    }
    // Only filenames and metadata are needed. Do not open conversation contents or
    // expose encoded project paths to the display.
    fn harness(&mut self, root: &Path, id: &str, label: &str) {
        use sha2::{Digest, Sha256};
        let mut files = Vec::new();
        let safe = root
            .ancestors()
            .all(|p| fs::symlink_metadata(p).is_ok_and(|m| m.is_dir() && plain(&m)));
        if !safe
            || collect_history(root, &mut files, &mut self.walk.visits, 0).is_err()
            || files.is_empty()
        {
            self.add(
                "harness",
                id,
                label,
                if safe
                    && files.is_empty()
                    && fs::read_dir(root).is_ok_and(|mut r| r.next().is_none())
                {
                    Some(root)
                } else {
                    None
                },
                Some(id),
                None,
            );
            return;
        }
        files.sort();
        for file in files {
            if self.items.len() >= MAX_ITEMS {
                self.truncated = true;
                break;
            }
            let relative = file.strip_prefix(root).expect("history child");
            let digest = Sha256::digest(relative.as_os_str().as_encoded_bytes());
            self.add(
                "harness",
                &format!("{id}:{digest:x}"),
                label,
                Some(&file),
                Some(id),
                None,
            );
        }
    }
    fn children(&mut self, root: &Path, kind: &str, label: &str) {
        let Ok(paths) = children(root) else {
            self.add(kind, "unknown", label, None, None, None);
            return;
        };
        let mut recordings = BTreeMap::<String, Vec<PathBuf>>::new();
        for path in paths {
            let Some(id) = path.file_name().and_then(|v| v.to_str()) else {
                self.truncated = true;
                continue;
            };
            if kind == "recording" {
                if !id.starts_with("nexus_agent_") && !id.starts_with("nexus_hook_") {
                    continue;
                }
                if let Some(agent) = manifest_agent(&path) {
                    recordings.entry(agent).or_default().push(path);
                } else {
                    self.add(kind, &format!("origin:{id}"), id, Some(&path), None, None);
                }
            } else {
                self.add(kind, id, id, Some(&path), Some(id), None);
            }
        }
        for (agent, roots) in recordings {
            self.add_group(
                kind,
                &format!("agent:{agent}"),
                &agent,
                &roots,
                Some(&agent),
                None,
            );
        }
    }
}
fn collect_history(
    dir: &Path,
    files: &mut Vec<PathBuf>,
    visits: &mut usize,
    depth: usize,
) -> io::Result<()> {
    if depth > 12 {
        return Err(io::Error::other("history depth limit"));
    }
    for entry in fs::read_dir(dir)? {
        *visits += 1;
        if *visits >= MAX_VISITS || files.len() >= MAX_ITEMS {
            return Err(io::Error::other("history measurement limit"));
        }
        let p = entry?.path();
        let m = fs::symlink_metadata(&p)?;
        if !plain(&m) {
            continue;
        }
        if m.is_dir() {
            collect_history(&p, files, visits, depth + 1)?;
        } else if m.is_file() {
            files.push(p);
        }
    }
    Ok(())
}
fn children(root: &Path) -> io::Result<Vec<PathBuf>> {
    if !root
        .ancestors()
        .all(|a| fs::symlink_metadata(a).is_ok_and(|m| plain(&m) && m.is_dir()))
    {
        return Err(io::Error::other("unknown directory"));
    }
    let mut paths = Vec::new();
    for (index, e) in fs::read_dir(root)?.enumerate() {
        if index >= MAX_ITEMS {
            return Err(io::Error::other("measurement limit"));
        }
        let e = e?;
        if e.file_type()?.is_dir() && plain(&fs::symlink_metadata(e.path())?) {
            paths.push(e.path());
        }
    }

    paths.sort();
    Ok(paths)
}
fn manifest_agent(root: &Path) -> Option<String> {
    let path = root.join("manifest.json");
    let m = fs::symlink_metadata(&path).ok()?;
    if !m.is_file() || !plain(&m) || m.len() > 32768 {
        return None;
    }
    let data: Value = serde_json::from_slice(&fs::read(path).ok()?).ok()?;
    let id = data
        .get("agent_id")
        .or_else(|| data.get("agentId"))
        .or_else(|| data.pointer("/binding/agentId"))?
        .as_str()?;
    (!id.is_empty() && id.len() <= 256).then(|| id.to_owned())
}

fn inventory(home: &Path, names: Option<Names>, active: Option<HashSet<String>>) -> Value {
    let mut inv = Inventory {
        names,
        active,
        ..Default::default()
    };
    match crate::daemon::pact_history::configured_root(home) {
        Ok(path) => inv.children(
            &path
                .unwrap_or_else(|| home.join("recordings"))
                .join("hooks"),
            "recording",
            "Recordings",
        ),
        Err(_) => inv.add("recording", "unknown", "Recordings", None, None, None),
    }
    inv.add(
        "logs",
        "daemon",
        "Nexus logs",
        Some(&home.join("logs")),
        None,
        Some(true),
    );
    // A custom or sealed daemon home must never fall back to personal histories.
    if let Some(user) = nexus_common::user_home_dir().filter(|u| u.join(".nexus") == home) {
        let state = std::env::var_os("XDG_STATE_HOME")
            .map(PathBuf::from)
            .filter(|p| p.is_absolute())
            .unwrap_or_else(|| user.join(".local/state"));
        inv.children(
            &state.join("nexus/pact-memory-index"),
            "search",
            "Chat search",
        );
        for (id, label, rel) in [
            ("codex", "Codex", ".codex/sessions"),
            ("archive", "Archived in Codex", ".codex/archived_sessions"),
            ("claude", "Claude", ".claude/projects"),
            (
                "antigravity",
                "Antigravity",
                ".gemini/antigravity-cli/conversations",
            ),
        ] {
            inv.harness(&user.join(rel), id, label);
        }
    } else {
        inv.add("search", "unknown", "Chat search", None, None, None);
        inv.add("harness", "unknown", "Agent chats", None, None, None);
    }
    if let Ok(registry) = load_registry(home) {
        let mut plugins: Vec<_> = registry.plugins.into_values().collect();
        plugins.sort_by(|a, b| a.id.cmp(&b.id));
        for record in plugins {
            let dir = validate_state_dir_name(&record.state_dir)
                .ok()
                .map(|s| home.join(s));
            inv.add(
                "plugin",
                &record.id,
                &record.id,
                dir.as_deref(),
                Some(&record.id),
                None,
            );
        }
    } else {
        inv.add("plugin", "unknown", "Plugin data", None, None, None);
    }
    if inv.truncated {
        inv.items.insert("unknown".into(),json!({"key":"unknown","kind":"other","label":"Other storage","bytes":null,"files":null,"modifiedAt":null,"inUse":null,"owner":null,"former":false}));
    }
    json!({"measuredAt":millis(SystemTime::now()),"entries":inv.items.into_values().collect::<Vec<_>>()})
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn inventory_counts_shared_files_once_and_keeps_former_agents() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let hooks = root.join("recordings/hooks");
        for name in ["a", "b"] {
            let dir = hooks.join(format!("nexus_agent_{name}"));
            fs::create_dir_all(&dir).unwrap();
            fs::write(
                dir.join("manifest.json"),
                format!(r#"{{"agentId":"{name}"}}"#),
            )
            .unwrap();
        }
        let file = hooks.join("nexus_agent_a/agent.pact");
        fs::write(&file, b"recording").unwrap();
        fs::hard_link(file, hooks.join("nexus_agent_b/shared")).unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(&root, hooks.join("nexus_agent_a/loop")).unwrap();
        let data = inventory(
            &root,
            Some(HashMap::from([("a".into(), Some("Current".into()))])),
            Some(HashSet::from(["a".into()])),
        );
        let rows = data["entries"].as_array().unwrap();
        let a = rows.iter().find(|r| r["owner"] == "a").unwrap();
        let b = rows.iter().find(|r| r["owner"] == "b").unwrap();
        assert_eq!(a["files"], 2);
        assert_eq!(a["label"], "Current");
        assert_eq!(a["inUse"], true);
        assert_eq!(b["files"], 1);
        assert_eq!(b["former"], true);
        assert!(rows.iter().find(|r| r["kind"] == "logs").unwrap()["bytes"].is_null());
        assert!(!data.to_string().contains(root.to_str().unwrap()));
    }
    #[test]
    fn multiple_origins_are_one_agent_and_incomplete_groups_release_links() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        for id in ["nexus_agent_a", "nexus_hook_old"] {
            let dir = root.join(id);
            fs::create_dir(&dir).unwrap();
            fs::write(dir.join("manifest.json"), r#"{"binding":{"agentId":"a"}}"#).unwrap();
        }
        let mut inv = Inventory::default();
        inv.add_group(
            "other",
            "bad",
            "Bad",
            &[root.join("nexus_agent_a"), root.join("missing")],
            None,
            None,
        );
        inv.children(&root, "recording", "Recordings");
        assert_eq!(inv.items.len(), 2);
        assert_eq!(inv.items["recording:agent:a"]["files"], 2);
        assert!(inv.items["other:bad"]["bytes"].is_null());
    }
    #[test]
    fn history_is_per_file_without_exposing_project_paths() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        fs::create_dir(root.join("private-project")).unwrap();
        for name in ["one.jsonl", "two.jsonl"] {
            fs::write(root.join("private-project").join(name), b"sample").unwrap();
        }
        let mut inv = Inventory {
            names: Some(HashMap::new()),
            ..Default::default()
        };
        inv.harness(&root, "claude", "Claude");
        assert_eq!(inv.items.len(), 2);
        assert!(!serde_json::to_string(&inv.items)
            .unwrap()
            .contains("private-project"));
        for row in inv.items.values() {
            assert_eq!(row["owner"], "claude");
            assert_eq!(row["bytes"], 6);
            assert_eq!(row["former"], false);
            assert!(row["inUse"].is_null());
        }
    }
    #[test]
    fn unknown_is_distinct_from_empty() {
        let temp = tempfile::tempdir().unwrap();
        let mut inv = Inventory::default();
        inv.add("logs", "empty", "Empty", Some(temp.path()), None, None);
        inv.add("logs", "missing", "Missing", None, None, None);
        assert_eq!(inv.items["logs:empty"]["bytes"], 0);
        assert!(inv.items["logs:missing"]["bytes"].is_null());
    }
}
