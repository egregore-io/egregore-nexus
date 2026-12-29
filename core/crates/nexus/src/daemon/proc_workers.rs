//! Single-pass `/proc` scanner for external worker child processes spawned under active runtimes.
//!
//! Pure `/proc` parsers and BFS attribution logic are separated from filesystem reads so unit
//! tests can evaluate synthetic `/proc` snapshots deterministically.

use std::collections::{HashMap, HashSet, VecDeque};

use nexus_contracts::{RuntimeSubagentKind, RuntimeSubagentSummary};
use nexus_harness_codex::{parse_codex_exec_cmdline, WORKER_ID_PREFIX};

/// Parsed `/proc/<pid>/stat` process metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProcStatEntry {
    pub pid: u32,
    pub ppid: u32,
    pub state: char,
    pub starttime: u64,
}

/// One process row in a `/proc` snapshot used for pure descendant attribution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcSnapshotEntry {
    pub pid: u32,
    pub ppid: u32,
    pub state: char,
    pub starttime: u64,
    pub argv: Vec<String>,
}

/// Complete `/proc` snapshot (synthetic in unit tests, or read from `/proc` on Linux).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcSnapshot {
    pub btime_secs: u64,
    pub clk_tck: u64,
    pub entries: Vec<ProcSnapshotEntry>,
}

/// Parse `btime <unix_seconds>` from `/proc/stat`.
pub fn parse_proc_stat_btime(contents: &str) -> Option<u64> {
    for line in contents.lines() {
        let trimmed = line.trim_start();
        if let Some(rest) = trimmed.strip_prefix("btime") {
            let first = rest.split_ascii_whitespace().next()?;
            if let Ok(btime) = first.parse::<u64>() {
                return Some(btime);
            }
        }
    }
    None
}

/// Parse `/proc/<pid>/stat`, finding fields strictly after `rfind(')')` so process names with
/// spaces or parentheses cannot shift field offsets.
pub fn parse_proc_pid_stat(pid: u32, contents: &str) -> Option<ProcStatEntry> {
    let rparen = contents.rfind(')')?;
    let tail = contents.get(rparen + 1..)?;
    let mut fields = tail.split_ascii_whitespace();
    let state = fields.next()?.chars().next()?;
    let ppid_raw: i64 = fields.next()?.parse().ok()?;
    let ppid = u32::try_from(ppid_raw).ok()?;
    // Fields after ')': 0=state, 1=ppid, ..., 19=starttime (field 22 overall).
    let starttime: u64 = fields.nth(17)?.parse().ok()?;
    Some(ProcStatEntry {
        pid,
        ppid,
        state,
        starttime,
    })
}

/// Split NUL-delimited `/proc/<pid>/cmdline` bytes into UTF-8 arguments.
pub fn parse_cmdline_bytes(bytes: &[u8]) -> Vec<String> {
    if bytes.is_empty() {
        return Vec::new();
    }
    let trimmed = bytes.strip_suffix(b"\0").unwrap_or(bytes);
    if trimmed.is_empty() {
        return Vec::new();
    }
    trimmed
        .split(|&b| b == 0)
        .map(|arg| String::from_utf8_lossy(arg).into_owned())
        .collect()
}

/// Convert `/proc/<pid>/stat` `starttime` (clock ticks since boot) into Unix milliseconds.
pub fn starttime_to_unix_ms(btime_secs: u64, clk_tck: u64, starttime_ticks: u64) -> Option<i64> {
    if clk_tck == 0 {
        return None;
    }
    let boot_ms = u128::from(btime_secs).checked_mul(1_000)?;
    let offset_ms = u128::from(starttime_ticks)
        .checked_mul(1_000)?
        .checked_div(u128::from(clk_tck))?;
    i64::try_from(boot_ms.checked_add(offset_ms)?).ok()
}

/// Scan a synthetic or live [`ProcSnapshot`] for external worker descendants under each
/// `(runtime_id, root_os_pid)`.
///
/// BFS traversal stops at PIDs belonging to other active runtimes so sibling agents never
/// cross-attribute workers.
pub fn scan_proc_snapshot_for_runtimes(
    snapshot: &ProcSnapshot,
    runtime_roots: &[(String, u32)],
) -> HashMap<String, Vec<RuntimeSubagentSummary>> {
    if runtime_roots.is_empty() {
        return HashMap::new();
    }

    let root_pids: HashSet<u32> = runtime_roots
        .iter()
        .map(|(_, pid)| *pid)
        .filter(|pid| *pid > 0)
        .collect();

    let mut by_pid: HashMap<u32, &ProcSnapshotEntry> =
        HashMap::with_capacity(snapshot.entries.len());
    let mut children_by_ppid: HashMap<u32, Vec<u32>> = HashMap::new();

    for entry in &snapshot.entries {
        if entry.pid == 0 || matches!(entry.state, 'Z' | 'X') {
            continue;
        }
        by_pid.insert(entry.pid, entry);
        if entry.ppid > 0 && entry.ppid != entry.pid {
            children_by_ppid
                .entry(entry.ppid)
                .or_default()
                .push(entry.pid);
        }
    }

    let mut result: HashMap<String, Vec<RuntimeSubagentSummary>> = HashMap::new();
    for (runtime_id, root_pid) in runtime_roots {
        if *root_pid == 0 {
            continue;
        }
        let mut queue = VecDeque::new();
        let mut visited = HashSet::new();
        queue.push_back(*root_pid);
        visited.insert(*root_pid);

        let mut workers = Vec::new();
        let mut seen_ids = HashSet::new();
        while let Some(pid) = queue.pop_front() {
            let Some(children) = children_by_ppid.get(&pid) else {
                continue;
            };
            for &child_pid in children {
                if root_pids.contains(&child_pid) {
                    continue;
                }
                if !visited.insert(child_pid) {
                    continue;
                }

                let Some(entry) = by_pid.get(&child_pid) else {
                    queue.push_back(child_pid);
                    continue;
                };
                if let Some(spec) = parse_codex_exec_cmdline(&entry.argv) {
                    // Stop descending beneath a matched `codex exec` worker so a Node.js launcher
                    // (`node .../codex.js exec ...`) and its spawned native `codex exec` child
                    // binary are counted once rather than twice.
                    let id = format!("{WORKER_ID_PREFIX}-{}-{}", entry.pid, entry.starttime);
                    if !seen_ids.insert(id.clone()) {
                        continue;
                    }
                    let started_at = starttime_to_unix_ms(
                        snapshot.btime_secs,
                        snapshot.clk_tck,
                        entry.starttime,
                    )
                    .unwrap_or(0);
                    workers.push(RuntimeSubagentSummary {
                        id,
                        who: spec.who,
                        kind: RuntimeSubagentKind::CodexExec,
                        task: spec.task,
                        started_at,
                        model: spec.model,
                        live: true,
                    });
                    continue;
                }
                queue.push_back(child_pid);
            }
        }

        if !workers.is_empty() {
            workers.sort_by(|a, b| {
                a.started_at
                    .cmp(&b.started_at)
                    .then_with(|| a.id.cmp(&b.id))
            });
            result.insert(runtime_id.clone(), workers);
        }
    }

    result
}

/// Scan the live OS process tree for worker descendants of active runtimes (cached briefly so
/// concurrent Gateway/IPC snapshots share one `/proc` pass).
#[cfg(target_os = "linux")]
pub fn scan_active_workers(
    runtime_roots: &[(String, u32)],
) -> HashMap<String, Vec<RuntimeSubagentSummary>> {
    use std::sync::{Mutex, OnceLock};
    use std::time::{Duration, Instant};

    const CACHE_TTL: Duration = Duration::from_millis(500);
    struct CachedScan {
        at: Instant,
        roots: Vec<(String, u32)>,
        result: HashMap<String, Vec<RuntimeSubagentSummary>>,
    }
    static CACHE: OnceLock<Mutex<Option<CachedScan>>> = OnceLock::new();

    if runtime_roots.is_empty() {
        return HashMap::new();
    }
    let mut normalized_roots = runtime_roots.to_vec();
    normalized_roots.sort();

    let cache = CACHE.get_or_init(|| Mutex::new(None));
    if let Some(entry) = cache.lock().unwrap().as_ref() {
        if entry.at.elapsed() < CACHE_TTL && entry.roots == normalized_roots {
            return entry.result.clone();
        }
    }

    let result = match read_linux_proc_snapshot(&normalized_roots) {
        Some(snapshot) => scan_proc_snapshot_for_runtimes(&snapshot, &normalized_roots),
        None => HashMap::new(),
    };
    *cache.lock().unwrap() = Some(CachedScan {
        at: Instant::now(),
        roots: normalized_roots,
        result: result.clone(),
    });
    result
}

#[cfg(not(target_os = "linux"))]
pub fn scan_active_workers(
    _runtime_roots: &[(String, u32)],
) -> HashMap<String, Vec<RuntimeSubagentSummary>> {
    HashMap::new()
}

#[cfg(target_os = "linux")]
fn read_linux_proc_snapshot(runtime_roots: &[(String, u32)]) -> Option<ProcSnapshot> {
    if runtime_roots.is_empty() {
        return None;
    }
    let proc_stat = std::fs::read_to_string("/proc/stat").ok()?;
    let btime_secs = parse_proc_stat_btime(&proc_stat)?;
    let raw_tck = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    let clk_tck = if raw_tck > 0 { raw_tck as u64 } else { 100 };

    let dir = std::fs::read_dir("/proc").ok()?;
    let mut stat_entries: HashMap<u32, ProcStatEntry> = HashMap::new();
    let mut children_by_ppid: HashMap<u32, Vec<u32>> = HashMap::new();

    for entry in dir.flatten() {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        let Ok(pid) = name_str.parse::<u32>() else {
            continue;
        };
        let stat_path = entry.path().join("stat");
        let Ok(stat_raw) = std::fs::read_to_string(&stat_path) else {
            continue;
        };
        let Some(parsed) = parse_proc_pid_stat(pid, &stat_raw) else {
            continue;
        };
        if matches!(parsed.state, 'Z' | 'X') {
            continue;
        }
        stat_entries.insert(pid, parsed);
        if parsed.ppid > 0 && parsed.ppid != parsed.pid {
            children_by_ppid
                .entry(parsed.ppid)
                .or_default()
                .push(parsed.pid);
        }
    }

    let root_pids: HashSet<u32> = runtime_roots
        .iter()
        .map(|(_, pid)| *pid)
        .filter(|pid| *pid > 0)
        .collect();
    let mut descendant_pids = HashSet::new();
    for &root_pid in &root_pids {
        let mut queue = VecDeque::new();
        let mut visited = HashSet::new();
        queue.push_back(root_pid);
        visited.insert(root_pid);
        while let Some(pid) = queue.pop_front() {
            let Some(children) = children_by_ppid.get(&pid) else {
                continue;
            };
            for &child in children {
                if root_pids.contains(&child) || !visited.insert(child) {
                    continue;
                }
                descendant_pids.insert(child);
                queue.push_back(child);
            }
        }
    }

    let mut entries = Vec::with_capacity(descendant_pids.len());
    for pid in descendant_pids {
        let Some(stat) = stat_entries.get(&pid) else {
            continue;
        };
        let cmdline_path = format!("/proc/{pid}/cmdline");
        let argv = std::fs::read(&cmdline_path)
            .map(|bytes| parse_cmdline_bytes(&bytes))
            .unwrap_or_default();
        entries.push(ProcSnapshotEntry {
            pid: stat.pid,
            ppid: stat.ppid,
            state: stat.state,
            starttime: stat.starttime,
            argv,
        });
    }

    Some(ProcSnapshot {
        btime_secs,
        clk_tck,
        entries,
    })
}
