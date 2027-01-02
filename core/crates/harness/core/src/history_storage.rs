//! Declarative disk locations for harness-native conversation histories.
//!
//! Keeping concrete harness paths and display labels in `nexus-harness-core`
//! lets the daemon storage inventory stay harness-agnostic.

use std::path::{Path, PathBuf};

/// A single history directory belonging to a harness (or harness archive).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryRootSpec {
    /// Stable owner identifier (for example `"claude"`, `"codex"`, `"archive"`, `"opencode"`).
    pub id: &'static str,
    /// Human-readable label shown in the storage inventory.
    pub label: &'static str,
    /// Full path to scan for history files.
    pub path: PathBuf,
    /// Stable scope string hashed into entry keys so filesystem paths stay opaque.
    pub scope: String,
}

/// Relative subtree descriptor inside a Nexus-owned per-session directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ScopedSubpathSpec {
    id: &'static str,
    label: &'static str,
    rel_path: &'static str,
    scope_base_rel: &'static str,
    scope_prefix: &'static str,
    scope_suffix: Option<&'static str>,
}

/// A Nexus-owned directory whose child directories hold harness session histories.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopedSessionDirSpec {
    /// Parent directory inside `nexus_home` whose immediate subdirectories represent sessions.
    pub parent: PathBuf,
    /// Fallback owner identifier used if `parent` cannot be read.
    pub error_owner: &'static str,
    /// Fallback entry key suffix used if `parent` cannot be read.
    pub error_key: &'static str,
    /// Fallback display label used if `parent` cannot be read.
    pub error_label: &'static str,
    shared_dir_name: Option<&'static str>,
    shared_subpaths: &'static [ScopedSubpathSpec],
    session_subpaths: &'static [ScopedSubpathSpec],
}

const OPENCODE_PLUGIN_SUBPATHS: &[ScopedSubpathSpec] = &[ScopedSubpathSpec {
    id: "opencode",
    label: "OpenCode",
    rel_path: "opencode-home",
    scope_base_rel: "opencode-home",
    scope_prefix: "opencode:plugin",
    scope_suffix: None,
}];

const CODEX_SHARED_SUBPATHS: &[ScopedSubpathSpec] = &[
    ScopedSubpathSpec {
        id: "codex",
        label: "Codex",
        rel_path: "codex-home/sessions",
        scope_base_rel: "codex-home",
        scope_prefix: "codex",
        scope_suffix: Some("sessions"),
    },
    ScopedSubpathSpec {
        id: "archive",
        label: "Archived in Codex",
        rel_path: "codex-home/archived_sessions",
        scope_base_rel: "codex-home",
        scope_prefix: "archive",
        scope_suffix: Some("archived_sessions"),
    },
];

const CODEX_SESSION_SUBPATHS: &[ScopedSubpathSpec] = &[
    ScopedSubpathSpec {
        id: "codex",
        label: "Codex",
        rel_path: "codex-home/sessions",
        scope_base_rel: "codex-home",
        scope_prefix: "codex",
        scope_suffix: Some("sessions"),
    },
    ScopedSubpathSpec {
        id: "archive",
        label: "Archived in Codex",
        rel_path: "codex-home/archived_sessions",
        scope_base_rel: "codex-home",
        scope_prefix: "archive",
        scope_suffix: Some("archived_sessions"),
    },
    ScopedSubpathSpec {
        id: "codex",
        label: "Codex",
        rel_path: "codex-home-proxied/sessions",
        scope_base_rel: "codex-home-proxied",
        scope_prefix: "codex",
        scope_suffix: Some("sessions"),
    },
    ScopedSubpathSpec {
        id: "archive",
        label: "Archived in Codex",
        rel_path: "codex-home-proxied/archived_sessions",
        scope_base_rel: "codex-home-proxied",
        scope_prefix: "archive",
        scope_suffix: Some("archived_sessions"),
    },
    ScopedSubpathSpec {
        id: "codex",
        label: "Codex",
        rel_path: "codex-home-session/sessions",
        scope_base_rel: "codex-home-session",
        scope_prefix: "codex",
        scope_suffix: Some("sessions"),
    },
    ScopedSubpathSpec {
        id: "archive",
        label: "Archived in Codex",
        rel_path: "codex-home-session/archived_sessions",
        scope_base_rel: "codex-home-session",
        scope_prefix: "archive",
        scope_suffix: Some("archived_sessions"),
    },
];

impl ScopedSessionDirSpec {
    /// Expand one immediate child directory under [`Self::parent`] into concrete history roots.
    pub fn expand_child(&self, nexus_home: &Path, child_dir: &Path) -> Vec<HistoryRootSpec> {
        let is_shared = self
            .shared_dir_name
            .is_some_and(|name| child_dir.file_name().and_then(|v| v.to_str()) == Some(name));
        let subpaths = if is_shared {
            self.shared_subpaths
        } else {
            self.session_subpaths
        };
        subpaths
            .iter()
            .map(|sub| {
                let scope_base = child_dir.join(sub.scope_base_rel);
                let rel = scope_base
                    .strip_prefix(nexus_home)
                    .unwrap_or(&scope_base)
                    .to_string_lossy();
                let scope = match sub.scope_suffix {
                    Some(suffix) => format!("{}:{rel}:{suffix}", sub.scope_prefix),
                    None => format!("{}:{rel}", sub.scope_prefix),
                };
                HistoryRootSpec {
                    id: sub.id,
                    label: sub.label,
                    path: child_dir.join(sub.rel_path),
                    scope,
                }
            })
            .collect()
    }
}

/// Personal harness history roots inside the user's home directory.
pub fn personal_history_roots(user_home: &Path) -> Vec<HistoryRootSpec> {
    [
        ("codex", "Codex", ".codex/sessions"),
        ("archive", "Archived in Codex", ".codex/archived_sessions"),
        ("claude", "Claude", ".claude/projects"),
        (
            "antigravity",
            "Antigravity",
            ".gemini/antigravity-cli/conversations",
        ),
    ]
    .into_iter()
    .map(|(id, label, rel)| HistoryRootSpec {
        id,
        label,
        path: user_home.join(rel),
        scope: id.to_owned(),
    })
    .collect()
}

/// Direct Nexus-owned harness history roots inside the active `nexus_home`.
pub fn nexus_direct_history_roots(nexus_home: &Path) -> Vec<HistoryRootSpec> {
    let shared_codex = nexus_home.join("runtime/shared/codex-bus/codex-home");
    let shared_scope = shared_codex
        .strip_prefix(nexus_home)
        .unwrap_or(&shared_codex)
        .to_string_lossy()
        .into_owned();
    vec![
        HistoryRootSpec {
            id: "opencode",
            label: "OpenCode",
            path: nexus_home.join("opencode-acp-sessions"),
            scope: "opencode:acp".to_owned(),
        },
        HistoryRootSpec {
            id: "codex",
            label: "Codex",
            path: shared_codex.join("sessions"),
            scope: format!("codex:{shared_scope}:sessions"),
        },
        HistoryRootSpec {
            id: "archive",
            label: "Archived in Codex",
            path: shared_codex.join("archived_sessions"),
            scope: format!("archive:{shared_scope}:archived_sessions"),
        },
    ]
}

/// Nexus-owned session parent directories whose children contain harness history roots.
pub fn nexus_scoped_session_dirs(nexus_home: &Path) -> Vec<ScopedSessionDirSpec> {
    vec![
        ScopedSessionDirSpec {
            parent: nexus_home.join("opencode-plugin-sessions"),
            error_owner: "opencode",
            error_key: "opencode:plugin",
            error_label: "OpenCode",
            shared_dir_name: None,
            shared_subpaths: &[],
            session_subpaths: OPENCODE_PLUGIN_SUBPATHS,
        },
        ScopedSessionDirSpec {
            parent: nexus_home.join("codex-sessions"),
            error_owner: "codex",
            error_key: "codex:private",
            error_label: "Codex",
            shared_dir_name: Some("shared"),
            shared_subpaths: CODEX_SHARED_SUBPATHS,
            session_subpaths: CODEX_SESSION_SUBPATHS,
        },
        ScopedSessionDirSpec {
            parent: nexus_home.join("runtime/codex-sessions"),
            error_owner: "codex",
            error_key: "codex:private",
            error_label: "Codex",
            shared_dir_name: None,
            shared_subpaths: &[],
            session_subpaths: CODEX_SESSION_SUBPATHS,
        },
    ]
}
