//! Linux desktop tray host for Nexus (`StatusNotifierItem` + `com.canonical.dbusmenu`).
//!
//! Pure Rust over session D-Bus (`zbus`) with zero GTK or Electron dependencies. Observes the
//! daemon via `live.subscribe` events and `org.freedesktop.systemd1` unit property changes with
//! no periodic polling timers, and never stops the daemon when the tray exits.

use std::collections::HashMap;
use std::env;
use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::process::{ExitCode, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::StreamExt;
use nexus_contracts::{
    DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, Locality, Tier,
    DAEMON_IPC_PROTOCOL_VERSION,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::sync::{mpsc, Notify};
use zbus::message::Type as MessageType;
use zbus::object_server::SignalContext;
use zbus::zvariant::{OwnedObjectPath, OwnedValue, Str, Value as ZValue};
use zbus::{interface, Connection, MatchRule, MessageStream};

use crate::daemon::daemon_ipc::{call_daemon_ipc, read_daemon_ipc_endpoint};
use crate::tray_model::{
    build_menu, embedded_ico_bytes, evaluate_quit_request, parse_roster_snapshot, select_ico_frame,
    should_complete_deferred_quit, DaemonRunState, LensOpenTarget, QuitDecision, QuitPrompt,
    RosterSnapshot, TrayAction, TrayIconState, TrayMenuItem, TraySnapshot,
};

pub const DEFAULT_SERVICE_UNIT: &str = "nexus-daemon.service";

const SNI_OBJECT_PATH: &str = "/StatusNotifierItem";
const MENU_OBJECT_PATH: &str = "/MenuBar";
const WATCHER_BUS_NAME: &str = "org.kde.StatusNotifierWatcher";
const WATCHER_OBJECT_PATH: &str = "/StatusNotifierWatcher";
const WATCHER_INTERFACE: &str = "org.kde.StatusNotifierWatcher";
const PORTAL_BUS_NAME: &str = "org.freedesktop.portal.Desktop";
const PORTAL_OBJECT_PATH: &str = "/org/freedesktop/portal/desktop";
const PORTAL_SETTINGS_INTERFACE: &str = "org.freedesktop.portal.Settings";
const SYSTEMD_BUS_NAME: &str = "org.freedesktop.systemd1";
const SYSTEMD_OBJECT_PATH: &str = "/org/freedesktop/systemd1";
const SYSTEMD_MANAGER_INTERFACE: &str = "org.freedesktop.systemd1.Manager";
const SYSTEMD_UNIT_INTERFACE: &str = "org.freedesktop.systemd1.Unit";
const DBUS_PROPERTIES_INTERFACE: &str = "org.freedesktop.DBus.Properties";

const ICON_SIZES: &[u32] = &[16, 20, 24, 32, 40, 48, 64];
const IPC_CALL_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_IPC_FRAME_BYTES: usize = 16 * 1024 * 1024;
const EVENT_COALESCE_DELAY: Duration = Duration::from_millis(50);
const STANDALONE_RECONNECT_DELAY: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LinuxTrayMode {
    Run,
    RestartService,
    StopUnsupported,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinuxTrayConfig {
    pub mode: LinuxTrayMode,
    pub nexus_home: PathBuf,
    pub lens_bin: Option<PathBuf>,
    pub service_unit: String,
    pub use_systemd: bool,
    pub icon_theme_dir: Option<PathBuf>,
    pub include_quit: bool,
    pub dialog_bin: PathBuf,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuitChoice {
    KeepRunning,
    QuitWhenDone,
    QuitNow,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestartChoice {
    KeepRunning,
    RestartNow,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct DeferredQuitRequest {
    id: u64,
    daemon_identity: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum DeferredRecheckOutcome {
    Stop,
    Retry(DeferredQuitRequest),
    Abort,
}

struct LifecycleGuard(Arc<AtomicBool>);

impl LifecycleGuard {
    fn try_acquire(flag: &Arc<AtomicBool>) -> Option<Self> {
        flag.compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
            .ok()
            .map(|_| Self(flag.clone()))
    }
}

impl Drop for LifecycleGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum RestartOutcome {
    Recovered,
    RecoveredAfterStart,
    Failed(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum TrayEvent {
    StartService,
    RequestRestart,
    RequestQuit,
    RequestQuitNow,
    ExecuteConfirmedStop,
    ExecuteDeferredStop {
        request_id: u64,
        daemon_identity: String,
    },
    DeferredStopRechecked {
        request_id: u64,
        daemon_identity: String,
        roster_generation: u64,
        checked: Option<(RosterSnapshot, bool)>,
        live_identity: Option<String>,
    },
    CancelDeferredQuit,
    OpenLens(LensOpenTarget),
    ShowLogs,
    QuitTrayOnly,
}

// Fixed, never-reused DBusMenu IDs for static actions so dynamic roster updates
// cannot shift an item's ID from a safe action onto a destructive one.
const MENU_ID_OPEN_LENS: i32 = 1;
const MENU_ID_START_NEXUS: i32 = 2;
const MENU_ID_RESTART_NEXUS: i32 = 3;
const MENU_ID_SHOW_LOGS: i32 = 4;
const MENU_ID_REQUEST_QUIT: i32 = 5;
const MENU_ID_QUIT_NOW: i32 = 6;
const MENU_ID_CANCEL_DEFERRED_QUIT: i32 = 7;
const MENU_ID_NEEDS_YOU_ALL: i32 = 8;
const DYNAMIC_MENU_ID_MIN: i32 = 0x1000;

#[derive(Debug, Clone)]
struct LensLaunchSpec {
    executable: PathBuf,
    user_data_dir: Option<PathBuf>,
    extra_args: Vec<String>,
}

#[derive(Debug, Clone)]
struct MenuNode {
    id: i32,
    props: HashMap<String, MenuProp>,
    children: Vec<MenuNode>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum MenuProp {
    Str(String),
    Bool(bool),
}

#[derive(Debug, Clone)]
struct MenuTree {
    root: MenuNode,
    nodes_by_id: HashMap<i32, MenuNode>,
    actions: HashMap<i32, TrayAction>,
    signature: String,
}

impl MenuTree {
    fn empty() -> Self {
        let root = MenuNode {
            id: 0,
            props: HashMap::from([(
                "children-display".to_string(),
                MenuProp::Str("submenu".to_string()),
            )]),
            children: Vec::new(),
        };
        let mut nodes_by_id = HashMap::new();
        nodes_by_id.insert(0, root.clone());
        Self {
            root,
            nodes_by_id,
            actions: HashMap::new(),
            signature: String::new(),
        }
    }

    fn layout_tuple(
        &self,
        parent_id: i32,
        recursion_depth: i32,
        property_names: &[String],
    ) -> (i32, HashMap<String, OwnedValue>, Vec<OwnedValue>) {
        let node = self.nodes_by_id.get(&parent_id).unwrap_or(&self.root);
        node_to_tuple(node, recursion_depth, property_names)
    }

    fn group_properties(
        &self,
        ids: &[i32],
        property_names: &[String],
    ) -> Vec<(i32, HashMap<String, OwnedValue>)> {
        let targets: Vec<i32> = if ids.is_empty() {
            let mut all: Vec<i32> = self.nodes_by_id.keys().copied().collect();
            all.sort_unstable();
            all
        } else {
            ids.to_vec()
        };
        targets
            .into_iter()
            .filter_map(|id| {
                let node = self.nodes_by_id.get(&id)?;
                Some((id, filter_props(&node.props, property_names)))
            })
            .collect()
    }

    fn get_property(&self, id: i32, name: &str) -> OwnedValue {
        self.nodes_by_id
            .get(&id)
            .and_then(|node| node.props.get(name))
            .map(menu_prop_to_owned_value)
            .unwrap_or_else(|| OwnedValue::from(Str::from_static("")))
    }
}

fn menu_prop_to_owned_value(prop: &MenuProp) -> OwnedValue {
    match prop {
        MenuProp::Str(s) => OwnedValue::from(Str::from(s.as_str())),
        MenuProp::Bool(b) => OwnedValue::from(*b),
    }
}

fn filter_props(
    props: &HashMap<String, MenuProp>,
    property_names: &[String],
) -> HashMap<String, OwnedValue> {
    let mut out = HashMap::new();
    for (k, v) in props {
        if property_names.is_empty() || property_names.iter().any(|name| name == k) {
            out.insert(k.clone(), menu_prop_to_owned_value(v));
        }
    }
    out
}

fn node_to_tuple(
    node: &MenuNode,
    recursion_depth: i32,
    property_names: &[String],
) -> (i32, HashMap<String, OwnedValue>, Vec<OwnedValue>) {
    let props = filter_props(&node.props, property_names);
    let children = if recursion_depth == 0 {
        Vec::new()
    } else {
        let next_depth = if recursion_depth > 0 {
            recursion_depth - 1
        } else {
            -1
        };
        node.children
            .iter()
            .filter_map(|child| {
                let child_tuple = node_to_tuple(child, next_depth, property_names);
                OwnedValue::try_from(ZValue::from(child_tuple)).ok()
            })
            .collect()
    };
    (node.id, props, children)
}

fn filter_menu_items(items: Vec<TrayMenuItem>, include_quit: bool) -> Vec<TrayMenuItem> {
    if include_quit {
        return items;
    }
    let mut filtered = Vec::new();
    for item in items {
        match item {
            TrayMenuItem::Action {
                action:
                    TrayAction::RequestQuit
                    | TrayAction::QuitNow
                    | TrayAction::CancelDeferredQuit
                    | TrayAction::RestartNexus,
                ..
            } => continue,
            TrayMenuItem::Label { ref label }
                if label.starts_with("Quitting when agents finish") =>
            {
                continue
            }
            TrayMenuItem::Submenu { label, items: sub } => {
                let sub_filtered = filter_menu_items(sub, include_quit);
                if !sub_filtered.is_empty() {
                    filtered.push(TrayMenuItem::Submenu {
                        label,
                        items: sub_filtered,
                    });
                }
            }
            other => filtered.push(other),
        }
    }
    // Collapse leading, trailing, and consecutive separators left after removing items.
    let mut clean = Vec::with_capacity(filtered.len());
    for item in filtered {
        if matches!(item, TrayMenuItem::Separator) {
            if clean.is_empty() || matches!(clean.last(), Some(TrayMenuItem::Separator)) {
                continue;
            }
        }
        clean.push(item);
    }
    while matches!(clean.last(), Some(TrayMenuItem::Separator)) {
        clean.pop();
    }
    clean
}

fn static_action_menu_id(action: &TrayAction) -> Option<i32> {
    match action {
        TrayAction::OpenLens(LensOpenTarget::Focus) => Some(MENU_ID_OPEN_LENS),
        TrayAction::StartNexus => Some(MENU_ID_START_NEXUS),
        TrayAction::RestartNexus => Some(MENU_ID_RESTART_NEXUS),
        TrayAction::ShowLogs => Some(MENU_ID_SHOW_LOGS),
        TrayAction::RequestQuit => Some(MENU_ID_REQUEST_QUIT),
        TrayAction::QuitNow => Some(MENU_ID_QUIT_NOW),
        TrayAction::CancelDeferredQuit => Some(MENU_ID_CANCEL_DEFERRED_QUIT),
        TrayAction::OpenLens(LensOpenTarget::NeedsYouAll) => Some(MENU_ID_NEEDS_YOU_ALL),
        TrayAction::OpenLens(LensOpenTarget::Logs) => Some(MENU_ID_SHOW_LOGS),
        TrayAction::OpenLens(LensOpenTarget::Agent { .. })
        | TrayAction::OpenLens(LensOpenTarget::NeedsYou { .. }) => None,
    }
}

fn allocate_dynamic_menu_id(key: &str, used: &mut std::collections::HashSet<i32>) -> i32 {
    let digest = Sha256::digest(key.as_bytes());
    let raw = u32::from_be_bytes([digest[0], digest[1], digest[2], digest[3]]) & 0x7FFF_FFFF;
    let mut id = DYNAMIC_MENU_ID_MIN.saturating_add((raw % 0x7FFE_F000) as i32);
    while used.contains(&id) || id < DYNAMIC_MENU_ID_MIN {
        id = if id == i32::MAX {
            DYNAMIC_MENU_ID_MIN
        } else {
            id + 1
        };
    }
    used.insert(id);
    id
}

fn build_dbus_menu(snapshot: &TraySnapshot, include_quit: bool) -> MenuTree {
    let items = filter_menu_items(build_menu(snapshot), include_quit);
    let mut used_ids = std::collections::HashSet::new();
    used_ids.insert(0);
    let mut nodes_by_id = HashMap::new();
    let mut actions = HashMap::new();
    let mut sig_parts = Vec::new();

    fn convert_items(
        items: &[TrayMenuItem],
        parent_key: &str,
        used_ids: &mut std::collections::HashSet<i32>,
        nodes_by_id: &mut HashMap<i32, MenuNode>,
        actions: &mut HashMap<i32, TrayAction>,
        sig_parts: &mut Vec<String>,
    ) -> Vec<MenuNode> {
        let mut out = Vec::with_capacity(items.len());
        for (idx, item) in items.iter().enumerate() {
            let (id, node) = match item {
                TrayMenuItem::Separator => {
                    let id = allocate_dynamic_menu_id(&format!("{parent_key}:sep:{idx}"), used_ids);
                    sig_parts.push(format!("{id}:sep"));
                    (
                        id,
                        MenuNode {
                            id,
                            props: HashMap::from([(
                                "type".to_string(),
                                MenuProp::Str("separator".into()),
                            )]),
                            children: Vec::new(),
                        },
                    )
                }
                TrayMenuItem::Label { label } => {
                    let id = allocate_dynamic_menu_id(
                        &format!("{parent_key}:lbl:{label}:{idx}"),
                        used_ids,
                    );
                    sig_parts.push(format!("{id}:lbl:{label}"));
                    (
                        id,
                        MenuNode {
                            id,
                            props: HashMap::from([
                                ("label".to_string(), MenuProp::Str(label.clone())),
                                ("enabled".to_string(), MenuProp::Bool(false)),
                                ("visible".to_string(), MenuProp::Bool(true)),
                            ]),
                            children: Vec::new(),
                        },
                    )
                }
                TrayMenuItem::Action {
                    label,
                    action,
                    default_item: _,
                } => {
                    let id = match static_action_menu_id(action) {
                        Some(fixed) if used_ids.insert(fixed) => fixed,
                        _ => {
                            let action_key = match action {
                                TrayAction::OpenLens(LensOpenTarget::Agent {
                                    agent_id,
                                    session_id,
                                    ..
                                }) => format!(
                                    "agent:{agent_id}:{}",
                                    session_id.as_deref().unwrap_or("")
                                ),
                                TrayAction::OpenLens(LensOpenTarget::NeedsYou {
                                    agent_id,
                                    decision_id,
                                    ..
                                }) => format!(
                                    "needs:{agent_id}:{}",
                                    decision_id.as_deref().unwrap_or("")
                                ),
                                _ => format!("{parent_key}:act:{label}:{idx}"),
                            };
                            allocate_dynamic_menu_id(&action_key, used_ids)
                        }
                    };
                    sig_parts.push(format!("{id}:act:{label}"));
                    actions.insert(id, action.clone());
                    (
                        id,
                        MenuNode {
                            id,
                            props: HashMap::from([
                                ("label".to_string(), MenuProp::Str(label.clone())),
                                ("enabled".to_string(), MenuProp::Bool(true)),
                                ("visible".to_string(), MenuProp::Bool(true)),
                            ]),
                            children: Vec::new(),
                        },
                    )
                }
                TrayMenuItem::Submenu { label, items: sub } => {
                    let key_kind = if label.contains("agent") {
                        "sub:working"
                    } else if label == "Nexus is running" {
                        "sub:running"
                    } else {
                        label.as_str()
                    };
                    let id =
                        allocate_dynamic_menu_id(&format!("{parent_key}:{key_kind}"), used_ids);
                    sig_parts.push(format!("{id}:sub:{label}:["));
                    let children = convert_items(
                        sub,
                        &format!("{parent_key}:{key_kind}"),
                        used_ids,
                        nodes_by_id,
                        actions,
                        sig_parts,
                    );
                    sig_parts.push("]".to_string());
                    (
                        id,
                        MenuNode {
                            id,
                            props: HashMap::from([
                                ("label".to_string(), MenuProp::Str(label.clone())),
                                ("enabled".to_string(), MenuProp::Bool(true)),
                                ("visible".to_string(), MenuProp::Bool(true)),
                                (
                                    "children-display".to_string(),
                                    MenuProp::Str("submenu".into()),
                                ),
                            ]),
                            children,
                        },
                    )
                }
            };
            nodes_by_id.insert(id, node.clone());
            out.push(node);
        }
        out
    }

    let children = convert_items(
        &items,
        "root",
        &mut used_ids,
        &mut nodes_by_id,
        &mut actions,
        &mut sig_parts,
    );
    let root = MenuNode {
        id: 0,
        props: HashMap::from([(
            "children-display".to_string(),
            MenuProp::Str("submenu".into()),
        )]),
        children,
    };
    nodes_by_id.insert(0, root.clone());
    MenuTree {
        root,
        nodes_by_id,
        actions,
        signature: sig_parts.join("|"),
    }
}

struct SharedTrayState {
    snapshot: TraySnapshot,
    light_bar: bool,
    icon_theme_dir: String,
    menu_tree: MenuTree,
    menu_revision: u32,
    last_icon_name: String,
    last_tooltip: String,
    deferred_quit: Option<DeferredQuitRequest>,
    next_deferred_quit_id: u64,
    active_daemon_identity: Option<String>,
    roster_generation: u64,
    deferred_recheck_in_flight: Option<u64>,
    deferred_recheck_dirty: bool,
}

impl SharedTrayState {
    fn new(icon_theme_dir: String, include_quit: bool, light_bar: bool) -> Self {
        let snapshot = TraySnapshot::default();
        let menu_tree = build_dbus_menu(&snapshot, include_quit);
        let last_icon_name = icon_name_for(snapshot.icon_state(), light_bar).to_string();
        let last_tooltip = snapshot.tooltip();
        Self {
            snapshot,
            light_bar,
            icon_theme_dir,
            menu_tree,
            menu_revision: 1,
            last_icon_name,
            last_tooltip,
            deferred_quit: None,
            next_deferred_quit_id: 1,
            active_daemon_identity: None,
            roster_generation: 0,
            deferred_recheck_in_flight: None,
            deferred_recheck_dirty: false,
        }
    }

    fn arm_deferred_quit(&mut self, daemon_identity: String) -> DeferredQuitRequest {
        let id = self.next_deferred_quit_id;
        self.next_deferred_quit_id = self.next_deferred_quit_id.wrapping_add(1).max(1);
        let req = DeferredQuitRequest {
            id,
            daemon_identity: daemon_identity.clone(),
        };
        self.active_daemon_identity = Some(daemon_identity);
        self.deferred_quit = Some(req.clone());
        self.deferred_recheck_in_flight = None;
        self.deferred_recheck_dirty = false;
        self.snapshot.quit_when_done = true;
        req
    }

    fn cancel_deferred_quit(&mut self) -> bool {
        let had = self.deferred_quit.take().is_some() || self.snapshot.quit_when_done;
        self.deferred_recheck_in_flight = None;
        self.deferred_recheck_dirty = false;
        self.snapshot.quit_when_done = false;
        had
    }

    fn reconcile_daemon_identity(&mut self, next_identity: Option<String>) -> bool {
        let changed = self.active_daemon_identity != next_identity;
        if changed {
            if self.deferred_quit.is_some() || self.snapshot.quit_when_done {
                eprintln!("nexus-tray: clearing deferred quit because daemon identity changed");
            }
            self.cancel_deferred_quit();
            self.active_daemon_identity = next_identity;
            self.roster_generation = self.roster_generation.wrapping_add(1);
        }
        changed
    }

    fn can_arm_deferred_quit(
        pre_dialog_identity: Option<&str>,
        live_identity: Option<&str>,
    ) -> Option<String> {
        let pre = pre_dialog_identity?;
        let live = live_identity?;
        if pre == live {
            Some(live.to_string())
        } else {
            None
        }
    }

    fn deferred_quit_matches(
        &self,
        request_id: u64,
        daemon_identity: &str,
        live_identity: Option<&str>,
    ) -> bool {
        matches!(
            self.deferred_quit.as_ref(),
            Some(req)
                if req.id == request_id
                    && req.daemon_identity == daemon_identity
                    && self.snapshot.quit_when_done
                    && self.snapshot.daemon_state.is_running()
                    && live_identity == Some(daemon_identity)
        )
    }

    fn consume_deferred_quit_if_matches(
        &mut self,
        request_id: u64,
        daemon_identity: &str,
        live_identity: Option<&str>,
    ) -> bool {
        if !self.deferred_quit_matches(request_id, daemon_identity, live_identity) {
            return false;
        }
        self.deferred_quit = None;
        self.deferred_recheck_in_flight = None;
        self.deferred_recheck_dirty = false;
        self.snapshot.quit_when_done = false;
        true
    }

    fn apply_deferred_recheck(
        &mut self,
        request_id: u64,
        daemon_identity: &str,
        roster_generation: u64,
        checked: Option<(RosterSnapshot, bool)>,
        live_identity: Option<&str>,
        lifecycle_busy: bool,
    ) -> DeferredRecheckOutcome {
        let was_dirty = self.deferred_recheck_dirty;
        if self.deferred_recheck_in_flight == Some(request_id) {
            self.deferred_recheck_in_flight = None;
            self.deferred_recheck_dirty = false;
        }
        if lifecycle_busy {
            return DeferredRecheckOutcome::Abort;
        }
        if live_identity != Some(daemon_identity) {
            self.reconcile_daemon_identity(live_identity.map(ToString::to_string));
            return DeferredRecheckOutcome::Abort;
        }
        if !self.deferred_quit_matches(request_id, daemon_identity, live_identity) {
            return DeferredRecheckOutcome::Abort;
        }
        // Reject stale recheck results before mutating snapshot state so an older idle reply
        // cannot overwrite newer roster state. If another idle event arrived while this recheck
        // was held, coalesce a fresh recheck at the latest generation instead of leaving Quit stuck.
        if self.roster_generation != roster_generation {
            if was_dirty && self.snapshot.activity_known && self.snapshot.working_agents.is_empty()
            {
                if let Some(ref req) = self.deferred_quit {
                    return DeferredRecheckOutcome::Retry(req.clone());
                }
            }
            return DeferredRecheckOutcome::Abort;
        }
        let fresh_proves_idle = checked.as_ref().is_some_and(|(_, idle)| *idle);
        match checked {
            Some((roster, _)) => {
                self.snapshot.daemon_state = DaemonRunState::Running;
                self.snapshot.activity_known = true;
                self.snapshot.working_agents = roster.working_agents;
                self.snapshot.needs_you = roster.needs_you;
                self.roster_generation = self.roster_generation.wrapping_add(1);
            }
            None => {
                self.snapshot.activity_known = false;
                self.roster_generation = self.roster_generation.wrapping_add(1);
                return DeferredRecheckOutcome::Abort;
            }
        }
        if fresh_proves_idle
            && self.consume_deferred_quit_if_matches(request_id, daemon_identity, live_identity)
        {
            DeferredRecheckOutcome::Stop
        } else {
            DeferredRecheckOutcome::Abort
        }
    }

    fn sync_derived(&mut self, include_quit: bool) -> (bool, bool, u32) {
        let next_icon = icon_name_for(self.snapshot.icon_state(), self.light_bar).to_string();
        let next_tooltip = self.snapshot.tooltip();
        let icon_changed = next_icon != self.last_icon_name || next_tooltip != self.last_tooltip;
        self.last_icon_name = next_icon;
        self.last_tooltip = next_tooltip;

        let next_tree = build_dbus_menu(&self.snapshot, include_quit);
        let menu_changed = next_tree.signature != self.menu_tree.signature;
        if menu_changed {
            self.menu_revision = self.menu_revision.wrapping_add(1).max(1);
            self.menu_tree = next_tree;
        }
        (icon_changed, menu_changed, self.menu_revision)
    }
}

struct StatusNotifierItemService {
    state: Arc<Mutex<SharedTrayState>>,
    events_tx: mpsc::UnboundedSender<TrayEvent>,
}

#[interface(name = "org.kde.StatusNotifierItem")]
impl StatusNotifierItemService {
    #[zbus(property)]
    fn category(&self) -> &'static str {
        "SystemServices"
    }

    #[zbus(property)]
    fn id(&self) -> &'static str {
        "nexus-tray"
    }

    #[zbus(property)]
    fn title(&self) -> String {
        self.state
            .lock()
            .map(|s| s.last_tooltip.clone())
            .unwrap_or_else(|_| "Nexus".into())
    }

    #[zbus(property)]
    fn status(&self) -> &'static str {
        "Active"
    }

    #[zbus(property)]
    fn window_id(&self) -> i32 {
        0
    }

    #[zbus(property)]
    fn icon_theme_path(&self) -> String {
        self.state
            .lock()
            .map(|s| s.icon_theme_dir.clone())
            .unwrap_or_default()
    }

    #[zbus(property)]
    fn menu(&self) -> OwnedObjectPath {
        OwnedObjectPath::try_from(MENU_OBJECT_PATH).expect("valid menu object path")
    }

    #[zbus(property)]
    fn item_is_menu(&self) -> bool {
        false
    }

    #[zbus(property)]
    fn icon_name(&self) -> String {
        self.state
            .lock()
            .map(|s| s.last_icon_name.clone())
            .unwrap_or_else(|_| icon_name_for(TrayIconState::Off, false).to_string())
    }

    #[zbus(property)]
    fn icon_pixmap(&self) -> Vec<(i32, i32, Vec<u8>)> {
        Vec::new()
    }

    #[zbus(property)]
    fn overlay_icon_name(&self) -> &'static str {
        ""
    }

    #[zbus(property)]
    fn overlay_icon_pixmap(&self) -> Vec<(i32, i32, Vec<u8>)> {
        Vec::new()
    }

    #[zbus(property)]
    fn attention_icon_name(&self) -> String {
        self.icon_name()
    }

    #[zbus(property)]
    fn attention_icon_pixmap(&self) -> Vec<(i32, i32, Vec<u8>)> {
        Vec::new()
    }

    #[zbus(property)]
    fn attention_movie_name(&self) -> &'static str {
        ""
    }

    #[zbus(property)]
    fn tool_tip(&self) -> (String, Vec<(i32, i32, Vec<u8>)>, String, String) {
        let title = self.title();
        (String::new(), Vec::new(), title, String::new())
    }

    fn context_menu(&self, _x: i32, _y: i32) {}

    fn activate(&self, _x: i32, _y: i32) {
        let _ = self
            .events_tx
            .send(TrayEvent::OpenLens(LensOpenTarget::Focus));
    }

    fn secondary_activate(&self, _x: i32, _y: i32) {}

    #[zbus(name = "XAyatanaSecondaryActivate")]
    fn x_ayatana_secondary_activate(&self, _timestamp: u32) {}

    fn scroll(&self, _delta: i32, _orientation: &str) {}

    #[zbus(signal)]
    async fn new_title(ctxt: &SignalContext<'_>) -> zbus::Result<()>;

    #[zbus(signal)]
    async fn new_icon(ctxt: &SignalContext<'_>) -> zbus::Result<()>;

    #[zbus(signal)]
    async fn new_attention_icon(ctxt: &SignalContext<'_>) -> zbus::Result<()>;

    #[zbus(signal)]
    async fn new_overlay_icon(ctxt: &SignalContext<'_>) -> zbus::Result<()>;

    #[zbus(signal)]
    async fn new_tool_tip(ctxt: &SignalContext<'_>) -> zbus::Result<()>;

    #[zbus(signal)]
    async fn new_status(ctxt: &SignalContext<'_>, status: &str) -> zbus::Result<()>;

    #[zbus(signal)]
    async fn new_icon_theme_path(
        ctxt: &SignalContext<'_>,
        icon_theme_path: &str,
    ) -> zbus::Result<()>;

    #[zbus(signal)]
    async fn new_menu(ctxt: &SignalContext<'_>) -> zbus::Result<()>;
}

struct DBusMenuService {
    state: Arc<Mutex<SharedTrayState>>,
    events_tx: mpsc::UnboundedSender<TrayEvent>,
}

#[interface(name = "com.canonical.dbusmenu")]
impl DBusMenuService {
    #[zbus(property)]
    fn version(&self) -> u32 {
        3
    }

    #[zbus(property)]
    fn text_direction(&self) -> &'static str {
        "ltr"
    }

    #[zbus(property)]
    fn status(&self) -> &'static str {
        "normal"
    }

    #[zbus(property)]
    fn icon_theme_path(&self) -> Vec<String> {
        self.state
            .lock()
            .map(|s| vec![s.icon_theme_dir.clone()])
            .unwrap_or_default()
    }

    fn get_layout(
        &self,
        parent_id: i32,
        recursion_depth: i32,
        property_names: Vec<String>,
    ) -> (u32, (i32, HashMap<String, OwnedValue>, Vec<OwnedValue>)) {
        let guard = match self.state.lock() {
            Ok(g) => g,
            Err(_) => {
                return (
                    1,
                    MenuTree::empty().layout_tuple(parent_id, recursion_depth, &property_names),
                );
            }
        };
        (
            guard.menu_revision,
            guard
                .menu_tree
                .layout_tuple(parent_id, recursion_depth, &property_names),
        )
    }

    fn get_group_properties(
        &self,
        ids: Vec<i32>,
        property_names: Vec<String>,
    ) -> Vec<(i32, HashMap<String, OwnedValue>)> {
        self.state
            .lock()
            .map(|g| g.menu_tree.group_properties(&ids, &property_names))
            .unwrap_or_default()
    }

    fn get_property(&self, id: i32, name: String) -> OwnedValue {
        self.state
            .lock()
            .map(|g| g.menu_tree.get_property(id, &name))
            .unwrap_or_else(|_| OwnedValue::from(Str::from_static("")))
    }

    fn event(&self, id: i32, event_id: String, _data: OwnedValue, _timestamp: u32) {
        if event_id != "clicked" {
            return;
        }
        let action = self
            .state
            .lock()
            .ok()
            .and_then(|g| g.menu_tree.actions.get(&id).cloned());
        if let Some(action) = action {
            match action {
                TrayAction::OpenLens(target) => {
                    let _ = self.events_tx.send(TrayEvent::OpenLens(target));
                }
                TrayAction::StartNexus => {
                    let _ = self.events_tx.send(TrayEvent::StartService);
                }
                TrayAction::RestartNexus => {
                    let _ = self.events_tx.send(TrayEvent::RequestRestart);
                }
                TrayAction::ShowLogs => {
                    let _ = self.events_tx.send(TrayEvent::ShowLogs);
                }
                TrayAction::RequestQuit => {
                    let _ = self.events_tx.send(TrayEvent::RequestQuit);
                }
                TrayAction::QuitNow => {
                    let _ = self.events_tx.send(TrayEvent::RequestQuitNow);
                }
                TrayAction::CancelDeferredQuit => {
                    // Cancel synchronously before notifying the event loop so an in-flight
                    // deferred recheck can never slip a stop past an immediate user cancel.
                    if let Ok(mut guard) = self.state.lock() {
                        guard.cancel_deferred_quit();
                    }
                    let _ = self.events_tx.send(TrayEvent::CancelDeferredQuit);
                }
            }
        }
    }

    fn event_group(&self, events: Vec<(i32, String, OwnedValue, u32)>) -> Vec<i32> {
        let mut errors = Vec::new();
        for (id, event_id, data, timestamp) in events {
            let known = self
                .state
                .lock()
                .ok()
                .is_some_and(|g| g.menu_tree.nodes_by_id.contains_key(&id));
            if !known {
                errors.push(id);
                continue;
            }
            self.event(id, event_id, data, timestamp);
        }
        errors
    }

    fn about_to_show(&self, _id: i32) -> bool {
        false
    }

    fn about_to_show_group(&self, _ids: Vec<i32>) -> (Vec<i32>, Vec<i32>) {
        (Vec::new(), Vec::new())
    }

    #[zbus(signal)]
    async fn layout_updated(
        ctxt: &SignalContext<'_>,
        revision: u32,
        parent: i32,
    ) -> zbus::Result<()>;

    #[zbus(signal)]
    async fn items_properties_updated(
        ctxt: &SignalContext<'_>,
        updated_props: Vec<(i32, HashMap<String, OwnedValue>)>,
        removed_props: Vec<(i32, Vec<String>)>,
    ) -> zbus::Result<()>;

    #[zbus(signal)]
    async fn item_activation_requested(
        ctxt: &SignalContext<'_>,
        id: i32,
        timestamp: u32,
    ) -> zbus::Result<()>;
}

pub fn icon_name_for(state: TrayIconState, light_bar: bool) -> &'static str {
    match (state, light_bar) {
        (TrayIconState::Rest, false) => "nexus-tray-rest-dark",
        (TrayIconState::Rest, true) => "nexus-tray-rest-light",
        (TrayIconState::Work, false) => "nexus-tray-work-dark",
        (TrayIconState::Work, true) => "nexus-tray-work-light",
        (TrayIconState::Need, false) => "nexus-tray-need-dark",
        (TrayIconState::Need, true) => "nexus-tray-need-light",
        (TrayIconState::Off, false) => "nexus-tray-off-dark",
        (TrayIconState::Off, true) => "nexus-tray-off-light",
    }
}

pub fn parse_portal_color_scheme(value: u32) -> bool {
    // org.freedesktop.appearance color-scheme:
    // 0 = no preference (default dark bar), 1 = prefer dark, 2 = prefer light.
    value == 2
}

pub fn map_systemd_active_state(active_state: &str) -> DaemonRunState {
    match active_state.trim().to_ascii_lowercase().as_str() {
        "active" => DaemonRunState::Running,
        "activating" => DaemonRunState::Starting,
        "reloading" => DaemonRunState::Restarting,
        "failed" => DaemonRunState::Failed,
        "deactivating" | "inactive" => DaemonRunState::Stopped,
        _ => DaemonRunState::Stopped,
    }
}

pub fn build_systemctl_args<'a>(action: &'a str, service_unit: &'a str) -> [&'a str; 3] {
    ["--user", action, service_unit]
}

fn default_nexus_home() -> PathBuf {
    if let Some(raw) = env::var_os("NEXUS_HOME") {
        if !raw.to_string_lossy().trim().is_empty() {
            return PathBuf::from(raw);
        }
    }
    env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".nexus")
}

fn linux_home_hash(nexus_home: &Path) -> String {
    let normalized = nexus_home
        .to_string_lossy()
        .trim()
        .trim_end_matches('/')
        .to_string();
    let digest = Sha256::digest(normalized.as_bytes());
    hex::encode(&digest[..8])
}

fn runtime_base_dir() -> PathBuf {
    if let Some(raw) = env::var_os("XDG_RUNTIME_DIR") {
        let p = PathBuf::from(raw);
        if p.is_dir() {
            return p;
        }
    }
    env::temp_dir()
}

pub fn parse_linux_args<I, S>(args: I) -> Result<LinuxTrayConfig, String>
where
    I: IntoIterator<Item = S>,
    S: Into<OsString>,
{
    let mut mode = LinuxTrayMode::Run;
    let mut nexus_home: Option<PathBuf> = None;
    let mut lens_bin: Option<PathBuf> = None;
    let mut service_unit = DEFAULT_SERVICE_UNIT.to_string();
    let mut use_systemd = true;
    let mut icon_theme_dir: Option<PathBuf> = None;
    let mut include_quit = true;
    let mut dialog_bin = PathBuf::from("zenity");

    let mut iter = args.into_iter().map(Into::into);
    while let Some(arg) = iter.next() {
        let text = arg.to_string_lossy();
        match text.as_ref() {
            "--nexus-home" => {
                let value = iter
                    .next()
                    .ok_or_else(|| "--nexus-home requires a path".to_string())?;
                nexus_home = Some(PathBuf::from(value));
            }
            "--daemon-bin" => {
                let _ = iter
                    .next()
                    .ok_or_else(|| "--daemon-bin requires a path".to_string())?;
            }
            "--lens-bin" => {
                let value = iter
                    .next()
                    .ok_or_else(|| "--lens-bin requires a path".to_string())?;
                lens_bin = Some(PathBuf::from(value));
            }
            "--service-unit" => {
                let value = iter
                    .next()
                    .ok_or_else(|| "--service-unit requires a unit name".to_string())?;
                let trimmed = value.to_string_lossy().trim().to_string();
                if trimmed.is_empty() {
                    return Err("--service-unit must not be empty".to_string());
                }
                service_unit = trimmed;
            }
            "--icon-theme-dir" => {
                let value = iter
                    .next()
                    .ok_or_else(|| "--icon-theme-dir requires a path".to_string())?;
                icon_theme_dir = Some(PathBuf::from(value));
            }
            "--no-systemd" => {
                use_systemd = false;
            }
            "--no-quit" => {
                include_quit = false;
            }
            "--dialog-bin" => {
                let value = iter
                    .next()
                    .ok_or_else(|| "--dialog-bin requires a path".to_string())?;
                dialog_bin = PathBuf::from(value);
            }
            "--restart" => {
                mode = LinuxTrayMode::RestartService;
            }
            "--stop" => {
                mode = LinuxTrayMode::StopUnsupported;
            }
            other => {
                return Err(format!("unrecognized nexus-tray argument: {other}"));
            }
        }
    }

    Ok(LinuxTrayConfig {
        mode,
        nexus_home: nexus_home.unwrap_or_else(default_nexus_home),
        lens_bin,
        service_unit,
        use_systemd,
        icon_theme_dir,
        include_quit,
        dialog_bin,
    })
}

/// Extract every approved embedded PNG frame into a private freedesktop icon theme directory.
pub fn write_icon_theme_dir(target_dir: &Path) -> io::Result<()> {
    let mut dir_builder = fs::DirBuilder::new();
    dir_builder.recursive(true).mode(0o700);
    dir_builder.create(target_dir)?;

    let mut dirs_meta = String::new();
    let mut dir_names = Vec::new();
    for &sz in ICON_SIZES {
        let rel = format!("{sz}x{sz}/status");
        dir_names.push(rel.clone());
        let subdir = target_dir.join(&rel);
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&subdir)?;
        dirs_meta.push_str(&format!(
            "\n[{rel}]\nSize={sz}\nContext=Status\nType=Fixed\n"
        ));
    }

    let index_theme = format!(
        "[Icon Theme]\nName=NexusTray\nComment=Nexus tray status icons\nInherits=hicolor\nDirectories={}\n{dirs_meta}",
        dir_names.join(",")
    );
    write_private_file(&target_dir.join("index.theme"), index_theme.as_bytes())?;

    for state in [
        TrayIconState::Rest,
        TrayIconState::Work,
        TrayIconState::Need,
        TrayIconState::Off,
    ] {
        for light_bar in [false, true] {
            let ico_bytes = embedded_ico_bytes(state, light_bar);
            let name = icon_name_for(state, light_bar);
            for &sz in ICON_SIZES {
                let frame = select_ico_frame(ico_bytes, sz).ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("missing icon frame {sz}px for {name}"),
                    )
                })?;
                if !frame.starts_with(b"\x89PNG") {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("icon frame {sz}px for {name} is not PNG"),
                    ));
                }
                let out_path = target_dir
                    .join(format!("{sz}x{sz}"))
                    .join("status")
                    .join(format!("{name}.png"));
                write_private_file(&out_path, frame)?;
                if sz == 32 {
                    // Direct top-level fallback for hosts that ignore index.theme.
                    write_private_file(&target_dir.join(format!("{name}.png")), frame)?;
                }
            }
        }
    }
    Ok(())
}

fn write_private_file(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .mode(0o600)
        .open(path)?;
    std::io::Write::write_all(&mut file, bytes)
}

struct InstanceLock {
    _file: File,
}

fn try_acquire_instance_lock(nexus_home: &Path) -> io::Result<Option<InstanceLock>> {
    let lock_path =
        runtime_base_dir().join(format!("nexus-tray-{}.lock", linux_home_hash(nexus_home)));
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .mode(0o600)
        .open(lock_path)?;
    let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if rc == 0 {
        return Ok(Some(InstanceLock { _file: file }));
    }
    let err = io::Error::last_os_error();
    if err.raw_os_error() == Some(libc::EWOULDBLOCK) {
        return Ok(None);
    }
    Err(err)
}

fn resolve_lens_launch(config: &LinuxTrayConfig) -> Option<LensLaunchSpec> {
    if let Some(explicit) = config.lens_bin.as_ref() {
        if explicit.is_file() {
            return Some(LensLaunchSpec {
                executable: explicit.clone(),
                user_data_dir: env::var_os("LENS_ELECTRON_USER_DATA_DIR").map(PathBuf::from),
                extra_args: Vec::new(),
            });
        }
    }
    if let Some(env_path) = env::var_os("LENS_EXE_PATH") {
        let candidate = PathBuf::from(env_path);
        if candidate.is_file() {
            return Some(LensLaunchSpec {
                executable: candidate,
                user_data_dir: env::var_os("LENS_ELECTRON_USER_DATA_DIR").map(PathBuf::from),
                extra_args: Vec::new(),
            });
        }
    }
    let meta_path = config.nexus_home.join("lens-install.json");
    if let Ok(raw) = fs::read_to_string(meta_path) {
        if let Ok(val) = serde_json::from_str::<Value>(&raw) {
            if let Some(exe) = val.get("executablePath").and_then(Value::as_str) {
                let candidate = PathBuf::from(exe.trim());
                if candidate.is_file() {
                    let user_data_dir = val
                        .get("userDataDir")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(PathBuf::from)
                        .or_else(|| env::var_os("LENS_ELECTRON_USER_DATA_DIR").map(PathBuf::from));
                    let extra_args = val
                        .get("args")
                        .and_then(Value::as_array)
                        .map(|arr| {
                            arr.iter()
                                .filter_map(Value::as_str)
                                .map(ToString::to_string)
                                .collect()
                        })
                        .unwrap_or_default();
                    return Some(LensLaunchSpec {
                        executable: candidate,
                        user_data_dir,
                        extra_args,
                    });
                }
            }
        }
    }
    None
}

fn open_lens_with_target(config: &LinuxTrayConfig, target: &LensOpenTarget) -> bool {
    let Some(spec) = resolve_lens_launch(config) else {
        return false;
    };
    let mut cmd = std::process::Command::new(&spec.executable);
    cmd.args(&spec.extra_args);
    if *target != LensOpenTarget::Focus {
        if let Ok(encoded) = serde_json::to_string(target) {
            cmd.arg("--open-target").arg(encoded);
        }
    }
    if let Some(user_data_dir) = spec.user_data_dir {
        cmd.env("LENS_ELECTRON_USER_DATA_DIR", user_data_dir);
    }
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    cmd.spawn().is_ok()
}

fn open_logs_fallback(nexus_home: &Path, service_unit: &str, use_systemd: bool) {
    let mut target_path = nexus_home.join("daemon.log");
    if use_systemd {
        let unit = service_unit.trim();
        if !unit.is_empty() {
            if let Ok(output) = std::process::Command::new("journalctl")
                .args(["--user", "-u", unit, "-n", "500", "--no-pager"])
                .stdin(Stdio::null())
                .stderr(Stdio::null())
                .output()
            {
                if output.status.success() && !output.stdout.is_empty() {
                    let snapshot_path = runtime_base_dir().join(format!(
                        "nexus-daemon-logs-{}.log",
                        linux_home_hash(nexus_home)
                    ));
                    if write_private_file(&snapshot_path, &output.stdout).is_ok() {
                        target_path = snapshot_path;
                    }
                }
            }
        }
    }
    let _ = std::process::Command::new("xdg-open")
        .arg(&target_path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn();
}

fn format_prompt_body(prompt: &QuitPrompt, body_override: Option<&str>) -> String {
    let mut text = String::new();
    text.push_str(&prompt.title);
    text.push_str("\n\n");
    text.push_str(body_override.unwrap_or(&prompt.body));
    if !prompt.agent_lines.is_empty() {
        text.push_str("\n\n");
        for line in &prompt.agent_lines {
            text.push_str("• ");
            text.push_str(line);
            text.push('\n');
        }
        if let Some(overflow) = prompt.overflow_line.as_ref() {
            text.push_str(overflow);
        }
    }
    text.trim_end().to_string()
}

fn has_dialog_helper(dialog_bin: &Path) -> bool {
    if dialog_bin.components().count() > 1 {
        return dialog_bin.is_file();
    }
    let Some(path_var) = env::var_os("PATH") else {
        return false;
    };
    env::split_paths(&path_var).any(|dir| dir.join(dialog_bin).is_file())
}

pub fn build_quit_zenity_args(prompt: &QuitPrompt) -> Vec<String> {
    vec![
        "--info".into(),
        "--no-markup".into(),
        "--icon-name=dialog-warning".into(),
        "--title=Quit Nexus".into(),
        format!("--text={}", format_prompt_body(prompt, None)),
        format!("--ok-label={}", prompt.keep_label),
        format!("--extra-button={}", prompt.wait_label),
        format!("--extra-button={}", prompt.quit_now_label),
    ]
}

pub fn build_quit_now_confirm_zenity_args(prompt: &QuitPrompt) -> Vec<String> {
    vec![
        "--info".into(),
        "--no-markup".into(),
        "--icon-name=dialog-warning".into(),
        "--title=Quit Nexus".into(),
        format!("--text={}", format_prompt_body(prompt, None)),
        format!("--ok-label={}", prompt.keep_label),
        format!("--extra-button={}", prompt.quit_now_label),
    ]
}

pub fn parse_quit_dialog_output(stdout: &str, prompt: &QuitPrompt) -> QuitChoice {
    let chosen = stdout.trim();
    if chosen == prompt.quit_now_label {
        QuitChoice::QuitNow
    } else if chosen == prompt.wait_label {
        QuitChoice::QuitWhenDone
    } else {
        QuitChoice::KeepRunning
    }
}

pub fn build_restart_zenity_args(prompt: &QuitPrompt) -> Vec<String> {
    let restart_body = if prompt.title == "Restart Nexus now?" {
        prompt.body.as_str()
    } else if prompt.agent_lines.is_empty() {
        "Nexus did not respond in time. If you restart it now, any running agents stop briefly while it restarts."
    } else if prompt.agent_lines.len() == 1 && prompt.overflow_line.is_none() {
        "Nexus runs it. If you restart it now, it stops briefly while Nexus restarts."
    } else {
        "Nexus runs them. If you restart it now, they stop briefly while Nexus restarts."
    };
    vec![
        "--info".into(),
        "--no-markup".into(),
        "--icon-name=dialog-warning".into(),
        "--title=Restart Nexus".into(),
        format!("--text={}", format_prompt_body(prompt, Some(restart_body))),
        "--ok-label=Keep Nexus running".into(),
        "--extra-button=Restart now".into(),
    ]
}

pub fn parse_restart_dialog_output(stdout: &str) -> RestartChoice {
    if stdout.trim() == "Restart now" {
        RestartChoice::RestartNow
    } else {
        RestartChoice::KeepRunning
    }
}

fn show_quit_dialog(dialog_bin: &Path, prompt: &QuitPrompt) -> QuitChoice {
    let args = build_quit_zenity_args(prompt);
    match std::process::Command::new(dialog_bin)
        .args(&args)
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
    {
        Ok(output) => {
            let stdout = String::from_utf8_lossy(&output.stdout);
            parse_quit_dialog_output(&stdout, prompt)
        }
        Err(err) => {
            eprintln!(
                "nexus-tray: quit dialog unavailable ({}): {err}",
                dialog_bin.display()
            );
            QuitChoice::KeepRunning
        }
    }
}

fn show_quit_now_confirm_dialog(dialog_bin: &Path, prompt: &QuitPrompt) -> QuitChoice {
    let args = build_quit_now_confirm_zenity_args(prompt);
    match std::process::Command::new(dialog_bin)
        .args(&args)
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
    {
        Ok(output) => {
            let stdout = String::from_utf8_lossy(&output.stdout);
            if stdout.trim() == prompt.quit_now_label {
                QuitChoice::QuitNow
            } else {
                QuitChoice::KeepRunning
            }
        }
        Err(err) => {
            eprintln!(
                "nexus-tray: quit-now dialog unavailable ({}): {err}",
                dialog_bin.display()
            );
            QuitChoice::KeepRunning
        }
    }
}

fn show_restart_dialog(dialog_bin: &Path, prompt: &QuitPrompt) -> RestartChoice {
    let args = build_restart_zenity_args(prompt);
    match std::process::Command::new(dialog_bin)
        .args(&args)
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
    {
        Ok(output) => {
            let stdout = String::from_utf8_lossy(&output.stdout);
            parse_restart_dialog_output(&stdout)
        }
        Err(err) => {
            eprintln!(
                "nexus-tray: restart dialog unavailable ({}): {err}",
                dialog_bin.display()
            );
            RestartChoice::KeepRunning
        }
    }
}

fn run_systemctl_action(action: &str, service_unit: &str) -> Result<(), String> {
    let args = build_systemctl_args(action, service_unit);
    match std::process::Command::new("systemctl")
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .output()
    {
        Ok(output) if output.status.success() => {
            eprintln!("nexus-tray: systemctl --user {action} {service_unit} -> ok");
            Ok(())
        }
        Ok(output) => {
            let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
            let detail = if stderr.is_empty() {
                format!("exit {}", output.status)
            } else {
                stderr
            };
            eprintln!("nexus-tray: systemctl --user {action} {service_unit} failed: {detail}");
            Err(detail)
        }
        Err(err) => {
            let detail = err.to_string();
            eprintln!("nexus-tray: systemctl --user {action} {service_unit} error: {detail}");
            Err(detail)
        }
    }
}

fn check_systemctl_active(service_unit: &str) -> bool {
    std::process::Command::new("systemctl")
        .args(["--user", "is-active", "--quiet", service_unit])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

fn execute_restart_with_recovery<Act, Probe>(
    mut run_action: Act,
    mut wait_active: Probe,
) -> RestartOutcome
where
    Act: FnMut(&str) -> Result<(), String>,
    Probe: FnMut() -> bool,
{
    let restart_res = run_action("restart");
    if restart_res.is_ok() && wait_active() {
        return RestartOutcome::Recovered;
    }
    let restart_err = restart_res
        .err()
        .unwrap_or_else(|| "service did not return to active state".to_string());
    let start_res = run_action("start");
    if start_res.is_ok() && wait_active() {
        return RestartOutcome::RecoveredAfterStart;
    }
    let start_err = start_res
        .err()
        .unwrap_or_else(|| "service did not become active".to_string());
    RestartOutcome::Failed(format!(
        "Restart failed ({restart_err}); fallback start failed ({start_err})."
    ))
}

fn wait_systemd_ipc_ready(
    service_unit: &str,
    nexus_home: &Path,
    previous_identity: Option<&str>,
) -> bool {
    let Ok(rt) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    else {
        return false;
    };
    let mut saw_replacement_ipc = false;
    for _ in 0..20 {
        if !check_systemctl_active(service_unit) {
            std::thread::sleep(Duration::from_millis(250));
            continue;
        }
        let live_id = current_daemon_identity(nexus_home);
        let identity_changed = match (previous_identity, live_id.as_deref()) {
            (Some(prev), Some(curr)) => prev != curr,
            (None, Some(_)) => true,
            (_, None) => false,
        };
        if identity_changed && rt.block_on(fetch_roster_once_checked(nexus_home)).is_some() {
            saw_replacement_ipc = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(250));
    }
    // Re-check unit state after IPC probe so Type=simple units that crash right after active
    // are caught as failures instead of reported recovered.
    saw_replacement_ipc && check_systemctl_active(service_unit)
}

fn restart_systemd_with_ipc_recovery(
    service_unit: &str,
    nexus_home: &Path,
    previous_identity: Option<&str>,
) -> RestartOutcome {
    execute_restart_with_recovery(
        |action| run_systemctl_action(action, service_unit),
        || wait_systemd_ipc_ready(service_unit, nexus_home, previous_identity),
    )
}

fn show_error_dialog(dialog_bin: &Path, title: &str, body: &str) {
    if !has_dialog_helper(dialog_bin) {
        eprintln!("nexus-tray: {title}: {body}");
        return;
    }
    let _ = std::process::Command::new(dialog_bin)
        .args([
            "--error",
            "--no-markup",
            &format!("--title={title}"),
            &format!("--text={body}"),
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
}

fn current_daemon_identity(nexus_home: &Path) -> Option<String> {
    let endpoint = read_daemon_ipc_endpoint(nexus_home)?;
    let pid = fs::read_to_string(nexus_home.join("daemon.pid"))
        .unwrap_or_default()
        .trim()
        .to_string();
    let mut hasher = Sha256::new();
    hasher.update(endpoint.path.to_string_lossy().as_bytes());
    hasher.update(b"\0");
    hasher.update(endpoint.token.as_bytes());
    hasher.update(b"\0");
    hasher.update(pid.as_bytes());
    Some(hex::encode(hasher.finalize()))
}

fn build_idle_quit_prompt() -> QuitPrompt {
    QuitPrompt {
        title: "Quit Nexus now?".into(),
        body: "No local agents appear to be working right now. Quitting stops the Nexus service."
            .into(),
        agent_lines: Vec::new(),
        overflow_line: None,
        keep_label: "Keep Nexus running",
        wait_label: "Quit when they are done",
        quit_now_label: "Quit now",
    }
}

fn build_idle_restart_prompt() -> QuitPrompt {
    QuitPrompt {
        title: "Restart Nexus now?".into(),
        body: "No local agents appear to be working right now. Restarting stops the Nexus service briefly."
            .into(),
        agent_lines: Vec::new(),
        overflow_line: None,
        keep_label: "Keep Nexus running",
        wait_label: "Quit when they are done",
        quit_now_label: "Quit now",
    }
}

async fn request_daemon_shutdown(nexus_home: &Path) -> bool {
    let req = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: String::new(),
        request_id: format!("tray-stop-{}", uuid::Uuid::new_v4()),
        caller: Some(local_operator_caller()),
        call: DaemonIpcCall::Query {
            method: "local.daemon.shutdown".into(),
            params: json!({}),
        },
    };
    match call_daemon_ipc(nexus_home, req, IPC_CALL_TIMEOUT).await {
        Ok(resp) => {
            let ok = resp.error.is_none();
            if !ok {
                eprintln!(
                    "nexus-tray: local.daemon.shutdown refused: {:?}",
                    resp.error
                );
            }
            ok
        }
        Err(err) => {
            eprintln!("nexus-tray: local.daemon.shutdown IPC failed: {err}");
            false
        }
    }
}

fn local_operator_caller() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("operator".into()),
        project: "default".into(),
        session_id: Some("local-operator".into()),
        runtime_id: Some("local-operator".into()),
        agent_id: None,
        client_key: None,
        kind: Kind::Human,
        locality: Locality::Local,
        access: None,
        principal_id: None,
        tier: Tier::Admin,
        device_authority: None,
    }
}

/// Returns `true` only when the raw `agents.roster` payload is complete, untruncated, has no
/// active local agents with unknown/missing presence, and parses to zero working agents.
pub fn is_complete_idle_roster(raw_result: &Value, parsed: &RosterSnapshot) -> bool {
    if !parsed.working_agents.is_empty() {
        return false;
    }
    if raw_result.get("truncated").and_then(Value::as_bool) == Some(true)
        || raw_result.get("partial").and_then(Value::as_bool) == Some(true)
        || raw_result.get("complete").and_then(Value::as_bool) == Some(false)
        || raw_result.get("error").is_some_and(|v| !v.is_null())
    {
        return false;
    }
    let Some(agents) = raw_result.get("agents").and_then(Value::as_array) else {
        return false;
    };
    for entry in agents {
        let Some(obj) = entry.as_object() else {
            return false;
        };
        let kind = obj
            .get("kind")
            .and_then(Value::as_str)
            .map(|s| s.trim().to_ascii_lowercase())
            .unwrap_or_default();
        if kind != "agent" {
            continue;
        }
        let computer = obj
            .get("computer")
            .and_then(Value::as_str)
            .map(|s| s.trim().to_ascii_lowercase())
            .unwrap_or_default();
        if !computer.is_empty() && computer != "local" {
            continue;
        }
        let has_remote_node = obj
            .get("computerName")
            .or_else(|| obj.get("node"))
            .and_then(Value::as_str)
            .is_some_and(|s| !s.trim().is_empty());
        if has_remote_node {
            continue;
        }
        if obj.get("active").and_then(Value::as_bool) == Some(false) {
            continue;
        }
        let presence = obj
            .get("presence")
            .and_then(Value::as_str)
            .map(|s| s.trim().to_ascii_lowercase())
            .unwrap_or_default();
        if !matches!(
            presence.as_str(),
            "idle" | "online" | "ready" | "waiting" | "offline" | "paused" | "busy" | "working"
        ) {
            return false;
        }
    }
    true
}

async fn fetch_roster_once_checked(nexus_home: &Path) -> Option<(RosterSnapshot, bool)> {
    let req = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: String::new(),
        request_id: format!("tray-roster-{}", uuid::Uuid::new_v4()),
        caller: Some(local_operator_caller()),
        call: DaemonIpcCall::Query {
            method: "agents.roster".into(),
            params: json!({}),
        },
    };
    let resp = match call_daemon_ipc(nexus_home, req, IPC_CALL_TIMEOUT).await {
        Ok(r) => r,
        Err(err) => {
            eprintln!("nexus-tray: agents.roster IPC call failed: {err}");
            return None;
        }
    };
    if let Some(err) = resp.error {
        eprintln!("nexus-tray: agents.roster returned error: {err:?}");
        return None;
    }
    let Some(result) = resp.result.as_ref() else {
        eprintln!("nexus-tray: agents.roster returned empty result");
        return None;
    };
    let Some(parsed) = parse_roster_snapshot(result) else {
        eprintln!("nexus-tray: agents.roster result missing agents array");
        return None;
    };
    let proves_idle = is_complete_idle_roster(result, &parsed);
    Some((parsed, proves_idle))
}

async fn write_frame<W: AsyncWrite + Unpin>(writer: &mut W, payload: &[u8]) -> io::Result<()> {
    let len = u32::try_from(payload.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "frame too large"))?;
    writer.write_all(&len.to_be_bytes()).await?;
    writer.write_all(payload).await?;
    writer.flush().await
}

async fn read_frame<R: AsyncRead + Unpin>(reader: &mut R) -> io::Result<Vec<u8>> {
    let mut head = [0u8; 4];
    reader.read_exact(&mut head).await?;
    let len = u32::from_be_bytes(head) as usize;
    if len == 0 || len > MAX_IPC_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid IPC frame length",
        ));
    }
    let mut body = vec![0u8; len];
    reader.read_exact(&mut body).await?;
    Ok(body)
}

async fn notify_dbus_changes(
    conn: &Connection,
    icon_changed: bool,
    menu_changed: bool,
    menu_revision: u32,
) {
    if icon_changed {
        if let Ok(iface) = conn
            .object_server()
            .interface::<_, StatusNotifierItemService>(SNI_OBJECT_PATH)
            .await
        {
            let ctxt = iface.signal_context();
            let _ = StatusNotifierItemService::new_icon(ctxt).await;
            let _ = StatusNotifierItemService::new_attention_icon(ctxt).await;
            let _ = StatusNotifierItemService::new_title(ctxt).await;
            let _ = StatusNotifierItemService::new_tool_tip(ctxt).await;
        }
    }
    if menu_changed {
        if let Ok(iface) = conn
            .object_server()
            .interface::<_, DBusMenuService>(MENU_OBJECT_PATH)
            .await
        {
            let ctxt = iface.signal_context();
            let _ = DBusMenuService::layout_updated(ctxt, menu_revision, 0).await;
        }
    }
}

async fn apply_state_update<F>(
    conn: &Connection,
    shared: &Arc<Mutex<SharedTrayState>>,
    include_quit: bool,
    mutate: F,
) where
    F: FnOnce(&mut TraySnapshot, &mut bool),
{
    let (icon_changed, menu_changed, rev) = {
        let mut guard = match shared.lock() {
            Ok(g) => g,
            Err(_) => return,
        };
        let state = &mut *guard;
        mutate(&mut state.snapshot, &mut state.light_bar);
        state.sync_derived(include_quit)
    };
    if icon_changed || menu_changed {
        notify_dbus_changes(conn, icon_changed, menu_changed, rev).await;
    }
}

async fn read_initial_light_bar(conn: &Connection) -> bool {
    let reply = conn
        .call_method(
            Some(PORTAL_BUS_NAME),
            PORTAL_OBJECT_PATH,
            Some(PORTAL_SETTINGS_INTERFACE),
            "Read",
            &("org.freedesktop.appearance", "color-scheme"),
        )
        .await;
    let Ok(msg) = reply else {
        return false;
    };
    let Ok(outer) = msg.body().deserialize::<OwnedValue>() else {
        return false;
    };
    extract_portal_u32(&outer)
        .map(parse_portal_color_scheme)
        .unwrap_or(false)
}

fn extract_portal_u32(val: &OwnedValue) -> Option<u32> {
    fn from_value(v: &ZValue<'_>) -> Option<u32> {
        match v {
            ZValue::U32(n) => Some(*n),
            ZValue::Value(inner) => from_value(inner.as_ref()),
            _ => None,
        }
    }
    from_value(&*val)
}

fn extract_owned_value_string(val: &OwnedValue) -> Option<String> {
    match &**val {
        ZValue::Str(s) => Some(s.as_str().to_string()),
        ZValue::Value(inner) => match inner.as_ref() {
            ZValue::Str(s) => Some(s.as_str().to_string()),
            _ => None,
        },
        _ => None,
    }
}

async fn register_with_watcher(conn: &Connection, bus_name: &str) {
    let _ = conn
        .call_method(
            Some(WATCHER_BUS_NAME),
            WATCHER_OBJECT_PATH,
            Some(WATCHER_INTERFACE),
            "RegisterStatusNotifierItem",
            &(bus_name,),
        )
        .await;
}

async fn watch_watcher_restarts(conn: Connection, bus_name: String) {
    let Ok(rule) = MatchRule::builder()
        .msg_type(MessageType::Signal)
        .sender("org.freedesktop.DBus")
        .and_then(|b| b.interface("org.freedesktop.DBus"))
        .and_then(|b| b.member("NameOwnerChanged"))
    else {
        return;
    };
    let Ok(mut stream) = MessageStream::for_match_rule(rule.build(), &conn, None).await else {
        return;
    };
    while let Some(Ok(msg)) = stream.next().await {
        if let Ok((name, _old_owner, new_owner)) =
            msg.body().deserialize::<(String, String, String)>()
        {
            if name == WATCHER_BUS_NAME && !new_owner.is_empty() {
                register_with_watcher(&conn, &bus_name).await;
            }
        }
    }
}

async fn watch_portal_theme_changes(
    conn: Connection,
    shared: Arc<Mutex<SharedTrayState>>,
    include_quit: bool,
) {
    let Ok(rule) = MatchRule::builder()
        .msg_type(MessageType::Signal)
        .interface(PORTAL_SETTINGS_INTERFACE)
        .and_then(|b| b.member("SettingChanged"))
    else {
        return;
    };
    let Ok(mut stream) = MessageStream::for_match_rule(rule.build(), &conn, None).await else {
        return;
    };
    while let Some(Ok(msg)) = stream.next().await {
        if let Ok((ns, key, value)) = msg.body().deserialize::<(String, String, OwnedValue)>() {
            if ns == "org.freedesktop.appearance" && key == "color-scheme" {
                if let Some(code) = extract_portal_u32(&value) {
                    let light = parse_portal_color_scheme(code);
                    apply_state_update(&conn, &shared, include_quit, |_, light_bar| {
                        *light_bar = light;
                    })
                    .await;
                }
            }
        }
    }
}

async fn query_systemd_unit_path(conn: &Connection, unit: &str) -> Option<OwnedObjectPath> {
    let msg = conn
        .call_method(
            Some(SYSTEMD_BUS_NAME),
            SYSTEMD_OBJECT_PATH,
            Some(SYSTEMD_MANAGER_INTERFACE),
            "GetUnit",
            &(unit,),
        )
        .await
        .ok()?;
    msg.body().deserialize::<OwnedObjectPath>().ok()
}

async fn query_systemd_active_state(
    conn: &Connection,
    unit_path: &OwnedObjectPath,
) -> Option<String> {
    let msg = conn
        .call_method(
            Some(SYSTEMD_BUS_NAME),
            unit_path.as_str(),
            Some(DBUS_PROPERTIES_INTERFACE),
            "Get",
            &(SYSTEMD_UNIT_INTERFACE, "ActiveState"),
        )
        .await
        .ok()?;
    let val = msg.body().deserialize::<OwnedValue>().ok()?;
    extract_owned_value_string(&val)
}

async fn watch_systemd_unit(
    conn: Connection,
    service_unit: String,
    shared: Arc<Mutex<SharedTrayState>>,
    daemon_woke: Arc<Notify>,
    include_quit: bool,
) {
    let _ = conn
        .call_method(
            Some(SYSTEMD_BUS_NAME),
            SYSTEMD_OBJECT_PATH,
            Some(SYSTEMD_MANAGER_INTERFACE),
            "Subscribe",
            &(),
        )
        .await;

    let mut current_path = query_systemd_unit_path(&conn, &service_unit).await;
    if let Some(ref path) = current_path {
        if let Some(active) = query_systemd_active_state(&conn, path).await {
            let next_state = map_systemd_active_state(&active);
            if !next_state.is_running() {
                let update = shared.lock().ok().map(|mut guard| {
                    guard.snapshot.daemon_state = next_state;
                    guard.snapshot.activity_known = false;
                    guard.snapshot.working_agents.clear();
                    guard.snapshot.needs_you.clear();
                    guard.reconcile_daemon_identity(None);
                    guard.sync_derived(include_quit)
                });
                if let Some((icon_changed, menu_changed, rev)) = update {
                    if icon_changed || menu_changed {
                        notify_dbus_changes(&conn, icon_changed, menu_changed, rev).await;
                    }
                }
            } else {
                apply_state_update(&conn, &shared, include_quit, |snap, _| {
                    snap.daemon_state = next_state;
                })
                .await;
                daemon_woke.notify_waiters();
            }
        }
    }

    let Ok(props_rule) = MatchRule::builder()
        .msg_type(MessageType::Signal)
        .interface(DBUS_PROPERTIES_INTERFACE)
        .and_then(|b| b.member("PropertiesChanged"))
        .and_then(|b| b.path_namespace("/org/freedesktop/systemd1/unit"))
    else {
        return;
    };
    let Ok(mut stream) = MessageStream::for_match_rule(props_rule.build(), &conn, None).await
    else {
        return;
    };

    while let Some(Ok(msg)) = stream.next().await {
        if current_path.is_none() {
            current_path = query_systemd_unit_path(&conn, &service_unit).await;
        }
        let Some(ref unit_path) = current_path else {
            continue;
        };
        if msg.header().path().map(|p| p.as_str()) != Some(unit_path.as_str()) {
            continue;
        }
        let Ok((iface_name, changed, _invalidated)) =
            msg.body()
                .deserialize::<(String, HashMap<String, OwnedValue>, Vec<String>)>()
        else {
            continue;
        };
        if iface_name != SYSTEMD_UNIT_INTERFACE {
            continue;
        }
        let Some(active_val) = changed.get("ActiveState") else {
            continue;
        };
        let Some(active_str) = extract_owned_value_string(active_val) else {
            continue;
        };
        let next_state = map_systemd_active_state(&active_str);
        if !next_state.is_running() {
            let (icon_changed, menu_changed, rev) = {
                let mut guard = match shared.lock() {
                    Ok(g) => g,
                    Err(_) => continue,
                };
                guard.snapshot.daemon_state = next_state;
                guard.snapshot.activity_known = false;
                guard.snapshot.working_agents.clear();
                guard.snapshot.needs_you.clear();
                guard.reconcile_daemon_identity(None);
                guard.sync_derived(include_quit)
            };
            if icon_changed || menu_changed {
                notify_dbus_changes(&conn, icon_changed, menu_changed, rev).await;
            }
        } else {
            apply_state_update(&conn, &shared, include_quit, |snap, _| {
                snap.daemon_state = next_state;
            })
            .await;
            daemon_woke.notify_waiters();
        }
    }
}

fn should_trigger_deferred_quit(snap: &TraySnapshot, roster_proves_idle: bool) -> bool {
    roster_proves_idle
        && snap.daemon_state.is_running()
        && snap.activity_known
        && should_complete_deferred_quit(snap)
}

async fn refresh_roster(
    conn: &Connection,
    nexus_home: &Path,
    shared: &Arc<Mutex<SharedTrayState>>,
    include_quit: bool,
    events_tx: &mpsc::UnboundedSender<TrayEvent>,
    trigger_deferred: bool,
) -> (Option<(RosterSnapshot, bool)>, Option<String>) {
    let live_identity = current_daemon_identity(nexus_home);
    let maybe_checked = fetch_roster_once_checked(nexus_home).await;
    let post_identity = current_daemon_identity(nexus_home);
    let identity_stable = live_identity.is_some() && live_identity == post_identity;
    let effective_identity = if identity_stable { post_identity } else { None };
    if let Some((ref roster, proves_idle)) = maybe_checked {
        eprintln!(
            "nexus-tray: roster updated (online={}, working={}, needs_you={}, proves_idle={})",
            roster.online_agents,
            roster.working_agents.len(),
            roster.needs_you.len(),
            proves_idle
        );
    }
    let proves_idle = identity_stable && maybe_checked.as_ref().is_some_and(|(_, idle)| *idle);
    let roster_for_state = if identity_stable {
        maybe_checked.as_ref().map(|(r, _)| r.clone())
    } else {
        None
    };
    let mut deferred_event: Option<DeferredQuitRequest> = None;
    let (icon_changed, menu_changed, rev) = {
        let mut guard = match shared.lock() {
            Ok(g) => g,
            Err(_) => return (maybe_checked, effective_identity),
        };
        guard.reconcile_daemon_identity(effective_identity.clone());
        match roster_for_state {
            Some(roster) => {
                guard.snapshot.daemon_state = DaemonRunState::Running;
                guard.snapshot.activity_known = true;
                guard.snapshot.working_agents = roster.working_agents;
                guard.snapshot.needs_you = roster.needs_you;
            }
            None => {
                guard.snapshot.activity_known = false;
            }
        }
        guard.roster_generation = guard.roster_generation.wrapping_add(1);
        if trigger_deferred && should_trigger_deferred_quit(&guard.snapshot, proves_idle) {
            if let Some(ref req) = guard.deferred_quit {
                if effective_identity.as_deref() == Some(req.daemon_identity.as_str()) {
                    deferred_event = Some(req.clone());
                }
            }
        }
        guard.sync_derived(include_quit)
    };
    if icon_changed || menu_changed {
        notify_dbus_changes(conn, icon_changed, menu_changed, rev).await;
    }
    if let Some(req) = deferred_event {
        eprintln!("nexus-tray: queueing deferred quit check (req={})", req.id);
        let _ = events_tx.send(TrayEvent::ExecuteDeferredStop {
            request_id: req.id,
            daemon_identity: req.daemon_identity,
        });
    }
    (maybe_checked, effective_identity)
}

async fn run_live_subscriber(
    conn: Connection,
    config: LinuxTrayConfig,
    shared: Arc<Mutex<SharedTrayState>>,
    daemon_woke: Arc<Notify>,
    events_tx: mpsc::UnboundedSender<TrayEvent>,
) {
    loop {
        let Some(endpoint) = read_daemon_ipc_endpoint(&config.nexus_home) else {
            if config.use_systemd {
                daemon_woke.notified().await;
            } else {
                tokio::select! {
                    _ = daemon_woke.notified() => {}
                    _ = tokio::time::sleep(STANDALONE_RECONNECT_DELAY) => {}
                }
            }
            continue;
        };

        let mut stream = match UnixStream::connect(&endpoint.path).await {
            Ok(s) => s,
            Err(err) => {
                eprintln!(
                    "nexus-tray: failed to connect to daemon socket {}: {err}",
                    endpoint.path.display()
                );
                if config.use_systemd {
                    tokio::select! {
                        _ = daemon_woke.notified() => {}
                        _ = tokio::time::sleep(Duration::from_secs(5)) => {}
                    }
                } else {
                    tokio::select! {
                        _ = daemon_woke.notified() => {}
                        _ = tokio::time::sleep(STANDALONE_RECONNECT_DELAY) => {}
                    }
                }
                continue;
            }
        };

        let sub_req = DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: endpoint.token,
            request_id: format!("tray-live-{}", uuid::Uuid::new_v4()),
            caller: Some(local_operator_caller()),
            call: DaemonIpcCall::Query {
                method: "live.subscribe".into(),
                params: json!({
                    "events": ["live.agent_status", "live.question", "live.settled"]
                }),
            },
        };
        let Ok(wire) = serde_json::to_vec(&sub_req) else {
            eprintln!("nexus-tray: failed to serialize live.subscribe request");
            break;
        };
        if let Err(err) = write_frame(&mut stream, &wire).await {
            eprintln!("nexus-tray: failed to send live.subscribe: {err}");
            tokio::select! {
                _ = daemon_woke.notified() => {}
                _ = tokio::time::sleep(Duration::from_secs(5)) => {}
            }
            continue;
        }
        let ack = match read_frame(&mut stream).await {
            Ok(frame) => frame,
            Err(err) => {
                eprintln!("nexus-tray: failed to read live.subscribe ack: {err}");
                tokio::select! {
                    _ = daemon_woke.notified() => {}
                    _ = tokio::time::sleep(Duration::from_secs(5)) => {}
                }
                continue;
            }
        };
        if let Ok(ack_json) = serde_json::from_slice::<Value>(&ack) {
            if let Some(err) = ack_json.get("error") {
                eprintln!("nexus-tray: live.subscribe refused: {err}");
                tokio::select! {
                    _ = daemon_woke.notified() => {}
                    _ = tokio::time::sleep(Duration::from_secs(5)) => {}
                }
                continue;
            }
        }
        // Drain initial live.snapshot frame.
        if let Err(err) = read_frame(&mut stream).await {
            eprintln!("nexus-tray: failed to read initial live.snapshot: {err}");
        } else {
            eprintln!("nexus-tray: subscribed to live.subscribe");
        }

        refresh_roster(
            &conn,
            &config.nexus_home,
            &shared,
            config.include_quit,
            &events_tx,
            true,
        )
        .await;

        // Pure event-driven loop: react strictly to incoming live frames.
        loop {
            let frame = match read_frame(&mut stream).await {
                Ok(frame) => frame,
                Err(err) => {
                    eprintln!("nexus-tray: live.subscribe stream ended: {err}");
                    break;
                }
            };
            let is_relevant = serde_json::from_slice::<Value>(&frame)
                .ok()
                .and_then(|v| {
                    v.get("event")
                        .and_then(Value::as_str)
                        .map(ToString::to_string)
                })
                .is_some_and(|ev| {
                    matches!(
                        ev.as_str(),
                        "live.agent_status"
                            | "live.question"
                            | "live.settled"
                            | "live.gap"
                            | "live.snapshot"
                    )
                });
            if is_relevant {
                tokio::time::sleep(EVENT_COALESCE_DELAY).await;
                refresh_roster(
                    &conn,
                    &config.nexus_home,
                    &shared,
                    config.include_quit,
                    &events_tx,
                    true,
                )
                .await;
            }
        }

        // Stream disconnected: clear live state and invalidate any armed deferred quit so a
        // replacement daemon cannot inherit it on reconnect.
        let use_systemd = config.use_systemd;
        let (icon_changed, menu_changed, rev) = {
            let mut guard = match shared.lock() {
                Ok(g) => g,
                Err(_) => break,
            };
            guard.snapshot.activity_known = false;
            guard.snapshot.working_agents.clear();
            guard.snapshot.needs_you.clear();
            guard.reconcile_daemon_identity(None);
            if !use_systemd {
                guard.snapshot.daemon_state = DaemonRunState::Stopped;
            }
            guard.sync_derived(config.include_quit)
        };
        if icon_changed || menu_changed {
            notify_dbus_changes(&conn, icon_changed, menu_changed, rev).await;
        }

        if config.use_systemd {
            daemon_woke.notified().await;
        } else {
            tokio::select! {
                _ = daemon_woke.notified() => {}
                _ = tokio::time::sleep(STANDALONE_RECONNECT_DELAY) => {}
            }
        }
    }
}

async fn run_linux_tray_async(mut config: LinuxTrayConfig) -> ExitCode {
    if config.include_quit && !has_dialog_helper(&config.dialog_bin) {
        eprintln!(
            "nexus-tray: dialog helper {} not found; hiding Quit and Restart actions",
            config.dialog_bin.display()
        );
        config.include_quit = false;
    }
    let icon_dir = config.icon_theme_dir.clone().unwrap_or_else(|| {
        runtime_base_dir().join(format!(
            "nexus-tray-icons-{}",
            linux_home_hash(&config.nexus_home)
        ))
    });
    if let Err(err) = write_icon_theme_dir(&icon_dir) {
        eprintln!("nexus-tray: failed to prepare tray icons: {err}");
        return ExitCode::from(1);
    }

    let conn = match Connection::session().await {
        Ok(c) => c,
        Err(err) => {
            eprintln!("nexus-tray: failed to connect to session D-Bus: {err}");
            return ExitCode::from(1);
        }
    };

    let light_bar = read_initial_light_bar(&conn).await;
    let shared = Arc::new(Mutex::new(SharedTrayState::new(
        icon_dir.to_string_lossy().to_string(),
        config.include_quit,
        light_bar,
    )));
    let (events_tx, mut events_rx) = mpsc::unbounded_channel::<TrayEvent>();

    let sni_svc = StatusNotifierItemService {
        state: shared.clone(),
        events_tx: events_tx.clone(),
    };
    let menu_svc = DBusMenuService {
        state: shared.clone(),
        events_tx: events_tx.clone(),
    };

    if let Err(err) = conn.object_server().at(SNI_OBJECT_PATH, sni_svc).await {
        eprintln!("nexus-tray: failed to export StatusNotifierItem: {err}");
        return ExitCode::from(1);
    }
    if let Err(err) = conn.object_server().at(MENU_OBJECT_PATH, menu_svc).await {
        eprintln!("nexus-tray: failed to export DBusMenu: {err}");
        return ExitCode::from(1);
    }

    let bus_name = format!("org.kde.StatusNotifierItem-{}-1", std::process::id());
    if let Err(err) = conn.request_name(bus_name.as_str()).await {
        eprintln!("nexus-tray: failed to acquire D-Bus name {bus_name}: {err}");
        return ExitCode::from(1);
    }
    register_with_watcher(&conn, &bus_name).await;

    let daemon_woke = Arc::new(Notify::new());
    let watcher_task = tokio::spawn(watch_watcher_restarts(conn.clone(), bus_name));
    let theme_task = tokio::spawn(watch_portal_theme_changes(
        conn.clone(),
        shared.clone(),
        config.include_quit,
    ));
    let systemd_task = if config.use_systemd {
        Some(tokio::spawn(watch_systemd_unit(
            conn.clone(),
            config.service_unit.clone(),
            shared.clone(),
            daemon_woke.clone(),
            config.include_quit,
        )))
    } else {
        None
    };
    let sub_task = tokio::spawn(run_live_subscriber(
        conn.clone(),
        config.clone(),
        shared.clone(),
        daemon_woke.clone(),
        events_tx.clone(),
    ));
    let dialog_open = Arc::new(AtomicBool::new(false));
    let restart_in_progress = Arc::new(AtomicBool::new(false));

    let sig_tx = events_tx.clone();
    tokio::spawn(async move {
        let mut sigterm =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = async {
                if let Some(ref mut s) = sigterm {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
        let _ = sig_tx.send(TrayEvent::QuitTrayOnly);
    });

    while let Some(event) = events_rx.recv().await {
        match event {
            TrayEvent::OpenLens(target) => {
                let cfg = config.clone();
                tokio::task::spawn_blocking(move || {
                    let _ = open_lens_with_target(&cfg, &target);
                });
            }
            TrayEvent::ShowLogs => {
                let cfg = config.clone();
                tokio::task::spawn_blocking(move || {
                    if !open_lens_with_target(&cfg, &LensOpenTarget::Logs) {
                        open_logs_fallback(&cfg.nexus_home, &cfg.service_unit, cfg.use_systemd);
                    }
                });
            }
            TrayEvent::StartService => {
                if config.use_systemd {
                    let unit = config.service_unit.clone();
                    let woke = daemon_woke.clone();
                    tokio::task::spawn_blocking(move || {
                        let _ = run_systemctl_action("start", &unit);
                        woke.notify_waiters();
                    });
                } else {
                    daemon_woke.notify_waiters();
                }
            }
            TrayEvent::RequestRestart => {
                if restart_in_progress.load(Ordering::Acquire) {
                    eprintln!(
                        "nexus-tray: restart already in progress; ignoring duplicate request"
                    );
                    continue;
                }
                if dialog_open
                    .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
                    .is_err()
                {
                    continue;
                }
                let cfg = config.clone();
                let conn_clone = conn.clone();
                let shared_clone = shared.clone();
                let events_clone = events_tx.clone();
                let woke = daemon_woke.clone();
                let flag = dialog_open.clone();
                let restart_flag = restart_in_progress.clone();
                tokio::spawn(async move {
                    // Always re-verify live roster and always require explicit confirmation, even
                    // when the daemon appears idle.
                    let (checked, pre_restart_identity) = refresh_roster(
                        &conn_clone,
                        &cfg.nexus_home,
                        &shared_clone,
                        cfg.include_quit,
                        &events_clone,
                        false,
                    )
                    .await;
                    let proves_idle = checked.as_ref().is_some_and(|(_, idle)| *idle);
                    let snap = shared_clone
                        .lock()
                        .map(|s| s.snapshot.clone())
                        .unwrap_or_default();
                    let prompt = match evaluate_quit_request(&snap) {
                        QuitDecision::Prompt(p) => p,
                        QuitDecision::QuitImmediately if proves_idle => build_idle_restart_prompt(),
                        QuitDecision::QuitImmediately => QuitPrompt {
                            title: "Restart Nexus now?".into(),
                            body: "Nexus could not confirm whether agents are working. Restarting stops any running work briefly.".into(),
                            agent_lines: Vec::new(),
                            overflow_line: None,
                            keep_label: "Keep Nexus running",
                            wait_label: "Quit when they are done",
                            quit_now_label: "Quit now",
                        },
                    };
                    let dbin = cfg.dialog_bin.clone();
                    let proceed = tokio::task::spawn_blocking(move || {
                        show_restart_dialog(&dbin, &prompt) == RestartChoice::RestartNow
                    })
                    .await
                    .unwrap_or(false);
                    if !proceed || !cfg.use_systemd {
                        flag.store(false, Ordering::Release);
                        return;
                    }
                    let Some(lifecycle_guard) = LifecycleGuard::try_acquire(&restart_flag) else {
                        flag.store(false, Ordering::Release);
                        eprintln!(
                            "nexus-tray: lifecycle operation already in progress; ignoring Restart"
                        );
                        return;
                    };
                    // Cancel any armed deferred quit before restarting and hold lifecycle_guard
                    // until replacement IPC readiness is verified (serialized with Stop/Quit).
                    let (icon_changed, menu_changed, rev) = shared_clone
                        .lock()
                        .map(|mut g| {
                            g.cancel_deferred_quit();
                            g.snapshot.daemon_state = DaemonRunState::Restarting;
                            g.snapshot.activity_known = false;
                            g.roster_generation = g.roster_generation.wrapping_add(1);
                            g.sync_derived(cfg.include_quit)
                        })
                        .unwrap_or((false, false, 0));
                    if icon_changed || menu_changed {
                        notify_dbus_changes(&conn_clone, icon_changed, menu_changed, rev).await;
                    }
                    flag.store(false, Ordering::Release);

                    let unit = cfg.service_unit.clone();
                    let home = cfg.nexus_home.clone();
                    let dbin_err = cfg.dialog_bin.clone();
                    let prev_id = pre_restart_identity.clone();
                    let outcome = tokio::task::spawn_blocking(move || {
                        restart_systemd_with_ipc_recovery(&unit, &home, prev_id.as_deref())
                    })
                    .await
                    .unwrap_or_else(|e| RestartOutcome::Failed(e.to_string()));
                    match outcome {
                        RestartOutcome::Recovered => {}
                        RestartOutcome::RecoveredAfterStart => {
                            eprintln!(
                                "nexus-tray: restart needed fallback start; replacement IPC is ready"
                            );
                        }
                        RestartOutcome::Failed(detail) => {
                            eprintln!(
                                "nexus-tray: persistent restart failure for {}: {detail}",
                                cfg.service_unit
                            );
                            apply_state_update(
                                &conn_clone,
                                &shared_clone,
                                cfg.include_quit,
                                |s, _| {
                                    s.daemon_state = DaemonRunState::Failed;
                                    s.activity_known = false;
                                    s.working_agents.clear();
                                    s.needs_you.clear();
                                },
                            )
                            .await;
                            tokio::task::spawn_blocking(move || {
                                show_error_dialog(
                                    &dbin_err,
                                    "Could not restart Nexus",
                                    &format!(
                                        "{detail}\n\nOpen \"Show the logs\" to inspect the service status."
                                    ),
                                );
                            });
                        }
                    }
                    drop(lifecycle_guard);
                    woke.notify_waiters();
                });
            }
            TrayEvent::RequestQuit => {
                if restart_in_progress.load(Ordering::Acquire) {
                    eprintln!("nexus-tray: ignoring Quit while restart recovery is in progress");
                    continue;
                }
                if dialog_open
                    .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
                    .is_err()
                {
                    continue;
                }
                let cfg = config.clone();
                let conn_clone = conn.clone();
                let shared_clone = shared.clone();
                let events_clone = events_tx.clone();
                let flag = dialog_open.clone();
                let restart_flag = restart_in_progress.clone();
                tokio::spawn(async move {
                    // Always re-verify live roster and always require explicit confirmation, even
                    // when the daemon appears idle.
                    let (checked, pre_dialog_identity) = refresh_roster(
                        &conn_clone,
                        &cfg.nexus_home,
                        &shared_clone,
                        cfg.include_quit,
                        &events_clone,
                        false,
                    )
                    .await;
                    let proves_idle = checked.as_ref().is_some_and(|(_, idle)| *idle);
                    let snap = shared_clone
                        .lock()
                        .map(|s| s.snapshot.clone())
                        .unwrap_or_default();
                    let choice = if proves_idle && snap.daemon_state.is_running() {
                        let prompt = build_idle_quit_prompt();
                        let dbin = cfg.dialog_bin.clone();
                        tokio::task::spawn_blocking(move || {
                            show_quit_now_confirm_dialog(&dbin, &prompt)
                        })
                        .await
                        .unwrap_or(QuitChoice::KeepRunning)
                    } else {
                        let prompt = match evaluate_quit_request(&snap) {
                            QuitDecision::Prompt(p) => p,
                            QuitDecision::QuitImmediately => QuitPrompt {
                                title: "Could not verify whether agents are still working".into(),
                                body: "Nexus did not respond in time. If you quit it now, any running agents stop in the middle of their work.".into(),
                                agent_lines: Vec::new(),
                                overflow_line: None,
                                keep_label: "Keep Nexus running",
                                wait_label: "Quit when they are done",
                                quit_now_label: "Quit now",
                            },
                        };
                        let dbin = cfg.dialog_bin.clone();
                        tokio::task::spawn_blocking(move || show_quit_dialog(&dbin, &prompt))
                            .await
                            .unwrap_or(QuitChoice::KeepRunning)
                    };
                    flag.store(false, Ordering::Release);
                    if restart_flag.load(Ordering::Acquire) {
                        eprintln!(
                            "nexus-tray: ignoring Quit choice because restart is in progress"
                        );
                        return;
                    }
                    match choice {
                        QuitChoice::KeepRunning => {}
                        QuitChoice::QuitNow => {
                            let _ = events_clone.send(TrayEvent::ExecuteConfirmedStop);
                        }
                        QuitChoice::QuitWhenDone => {
                            let live_identity = current_daemon_identity(&cfg.nexus_home);
                            let Some(identity) = SharedTrayState::can_arm_deferred_quit(
                                pre_dialog_identity.as_deref(),
                                live_identity.as_deref(),
                            ) else {
                                eprintln!(
                                    "nexus-tray: refusing to arm deferred quit because daemon changed during dialog"
                                );
                                return;
                            };
                            let (icon_changed, menu_changed, rev) = {
                                let mut guard = match shared_clone.lock() {
                                    Ok(g) => g,
                                    Err(_) => return,
                                };
                                guard.arm_deferred_quit(identity);
                                guard.sync_derived(cfg.include_quit)
                            };
                            if icon_changed || menu_changed {
                                notify_dbus_changes(&conn_clone, icon_changed, menu_changed, rev)
                                    .await;
                            }
                            // Recheck immediately after arming in case work ended while the dialog
                            // was open.
                            refresh_roster(
                                &conn_clone,
                                &cfg.nexus_home,
                                &shared_clone,
                                cfg.include_quit,
                                &events_clone,
                                true,
                            )
                            .await;
                        }
                    }
                });
            }
            TrayEvent::RequestQuitNow => {
                if restart_in_progress.load(Ordering::Acquire) {
                    eprintln!(
                        "nexus-tray: ignoring Quit now while restart recovery is in progress"
                    );
                    continue;
                }
                if dialog_open
                    .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
                    .is_err()
                {
                    continue;
                }
                let cfg = config.clone();
                let conn_clone = conn.clone();
                let shared_clone = shared.clone();
                let events_clone = events_tx.clone();
                let flag = dialog_open.clone();
                let restart_flag = restart_in_progress.clone();
                tokio::spawn(async move {
                    // Explicit "Quit now" always asks again, even when the last known state was idle.
                    let (checked, _) = refresh_roster(
                        &conn_clone,
                        &cfg.nexus_home,
                        &shared_clone,
                        cfg.include_quit,
                        &events_clone,
                        false,
                    )
                    .await;
                    let proves_idle = checked.as_ref().is_some_and(|(_, idle)| *idle);
                    let snap = shared_clone
                        .lock()
                        .map(|s| s.snapshot.clone())
                        .unwrap_or_default();
                    let prompt = match evaluate_quit_request(&snap) {
                        QuitDecision::Prompt(p) => p,
                        QuitDecision::QuitImmediately if proves_idle => build_idle_quit_prompt(),
                        QuitDecision::QuitImmediately => QuitPrompt {
                            title: "Could not verify whether agents are still working".into(),
                            body: "Nexus did not confirm agent activity. If you quit it now, any running agents stop in the middle of their work.".into(),
                            agent_lines: Vec::new(),
                            overflow_line: None,
                            keep_label: "Keep Nexus running",
                            wait_label: "Quit when they are done",
                            quit_now_label: "Quit now",
                        },
                    };
                    let dbin = cfg.dialog_bin.clone();
                    let choice = tokio::task::spawn_blocking(move || {
                        show_quit_now_confirm_dialog(&dbin, &prompt)
                    })
                    .await
                    .unwrap_or(QuitChoice::KeepRunning);
                    flag.store(false, Ordering::Release);
                    if choice == QuitChoice::QuitNow && !restart_flag.load(Ordering::Acquire) {
                        let _ = events_clone.send(TrayEvent::ExecuteConfirmedStop);
                    }
                });
            }
            TrayEvent::CancelDeferredQuit => {
                let (icon_changed, menu_changed, rev) = {
                    let mut guard = match shared.lock() {
                        Ok(g) => g,
                        Err(_) => continue,
                    };
                    guard.cancel_deferred_quit();
                    guard.sync_derived(config.include_quit)
                };
                if icon_changed || menu_changed {
                    notify_dbus_changes(&conn, icon_changed, menu_changed, rev).await;
                }
            }
            TrayEvent::ExecuteDeferredStop {
                request_id,
                daemon_identity,
            } => {
                if restart_in_progress.load(Ordering::Acquire) {
                    eprintln!(
                        "nexus-tray: deferring stop check while restart recovery is in progress"
                    );
                    continue;
                }
                let pre_identity = current_daemon_identity(&config.nexus_home);
                let maybe_gen = shared.lock().ok().and_then(|mut g| {
                    if !g.deferred_quit_matches(
                        request_id,
                        &daemon_identity,
                        pre_identity.as_deref(),
                    ) {
                        return None;
                    }
                    if g.deferred_recheck_in_flight == Some(request_id) {
                        // Coalesce concurrent idle events so a fresh recheck runs after the
                        // in-flight reply is rejected on the bumped roster_generation.
                        g.deferred_recheck_dirty = true;
                        return None;
                    }
                    g.deferred_recheck_in_flight = Some(request_id);
                    g.deferred_recheck_dirty = false;
                    Some(g.roster_generation)
                });
                let Some(roster_generation) = maybe_gen else {
                    eprintln!(
                        "nexus-tray: coalesced, cancelled, or stale deferred quit check (req={request_id})"
                    );
                    continue;
                };
                // Never block the sole event loop awaiting the final roster; spawn the recheck and
                // send the result back so CancelDeferredQuit stays responsive immediately.
                let home = config.nexus_home.clone();
                let events_clone = events_tx.clone();
                tokio::spawn(async move {
                    let checked = fetch_roster_once_checked(&home).await;
                    let live_identity = current_daemon_identity(&home);
                    let _ = events_clone.send(TrayEvent::DeferredStopRechecked {
                        request_id,
                        daemon_identity,
                        roster_generation,
                        checked,
                        live_identity,
                    });
                });
            }
            TrayEvent::DeferredStopRechecked {
                request_id,
                daemon_identity,
                roster_generation,
                checked,
                live_identity,
            } => {
                // Re-read live identity at dispatch time and reserve the shared lifecycle lock
                // BEFORE repainting D-Bus so an already-open Restart cannot interleave between
                // consuming deferred_quit and actually dispatching stop.
                let dispatch_identity = live_identity.filter(|id| {
                    current_daemon_identity(&config.nexus_home).as_deref() == Some(id.as_str())
                });
                let mut lifecycle_guard = LifecycleGuard::try_acquire(&restart_in_progress);
                let lifecycle_busy = lifecycle_guard.is_none();
                let (outcome, icon_changed, menu_changed, rev) = {
                    let mut guard = match shared.lock() {
                        Ok(g) => g,
                        Err(_) => continue,
                    };
                    let outcome = guard.apply_deferred_recheck(
                        request_id,
                        &daemon_identity,
                        roster_generation,
                        checked,
                        dispatch_identity.as_deref(),
                        lifecycle_busy,
                    );
                    let (ic, mc, r) = guard.sync_derived(config.include_quit);
                    (outcome, ic, mc, r)
                };
                match outcome {
                    DeferredRecheckOutcome::Stop => {
                        let guard = lifecycle_guard.take();
                        if config.use_systemd {
                            let unit = config.service_unit.clone();
                            tokio::task::spawn_blocking(move || {
                                let _guard = guard;
                                let _ = run_systemctl_action("stop", &unit);
                            });
                        } else {
                            let home = config.nexus_home.clone();
                            tokio::spawn(async move {
                                let _guard = guard;
                                let _ = request_daemon_shutdown(&home).await;
                            });
                        }
                    }
                    DeferredRecheckOutcome::Retry(req) => {
                        drop(lifecycle_guard);
                        eprintln!(
                            "nexus-tray: coalesced idle event triggered fresh deferred recheck (req={})",
                            req.id
                        );
                        let _ = events_tx.send(TrayEvent::ExecuteDeferredStop {
                            request_id: req.id,
                            daemon_identity: req.daemon_identity,
                        });
                    }
                    DeferredRecheckOutcome::Abort => {
                        drop(lifecycle_guard);
                        eprintln!(
                            "nexus-tray: deferred quit aborted after recheck (req={request_id}, lifecycle_busy={lifecycle_busy})"
                        );
                    }
                }
                if icon_changed || menu_changed {
                    notify_dbus_changes(&conn, icon_changed, menu_changed, rev).await;
                }
            }
            TrayEvent::ExecuteConfirmedStop => {
                let Some(lifecycle_guard) = LifecycleGuard::try_acquire(&restart_in_progress)
                else {
                    eprintln!(
                        "nexus-tray: ignoring confirmed stop while lifecycle op is in progress"
                    );
                    continue;
                };
                let (icon_changed, menu_changed, rev) = {
                    let mut guard = match shared.lock() {
                        Ok(g) => g,
                        Err(_) => continue,
                    };
                    guard.cancel_deferred_quit();
                    guard.sync_derived(config.include_quit)
                };
                if config.use_systemd {
                    let unit = config.service_unit.clone();
                    tokio::task::spawn_blocking(move || {
                        let _guard = lifecycle_guard;
                        let _ = run_systemctl_action("stop", &unit);
                    });
                } else {
                    let home = config.nexus_home.clone();
                    tokio::spawn(async move {
                        let _guard = lifecycle_guard;
                        let _ = request_daemon_shutdown(&home).await;
                    });
                }
                if icon_changed || menu_changed {
                    notify_dbus_changes(&conn, icon_changed, menu_changed, rev).await;
                }
            }
            TrayEvent::QuitTrayOnly => {
                // Exiting the tray leaves the Nexus daemon running untouched.
                break;
            }
        }
    }

    sub_task.abort();
    if let Some(task) = systemd_task {
        task.abort();
    }
    theme_task.abort();
    watcher_task.abort();
    ExitCode::SUCCESS
}

pub fn run_from_args<I, S>(args: I) -> ExitCode
where
    I: IntoIterator<Item = S>,
    S: Into<OsString>,
{
    let config = match parse_linux_args(args) {
        Ok(cfg) => cfg,
        Err(err) => {
            eprintln!("nexus-tray: {err}");
            return ExitCode::from(2);
        }
    };

    match config.mode {
        LinuxTrayMode::RestartService => {
            if !config.use_systemd {
                return ExitCode::from(2);
            }
            let pre_id = current_daemon_identity(&config.nexus_home);
            match restart_systemd_with_ipc_recovery(
                &config.service_unit,
                &config.nexus_home,
                pre_id.as_deref(),
            ) {
                RestartOutcome::Recovered | RestartOutcome::RecoveredAfterStart => {
                    ExitCode::SUCCESS
                }
                RestartOutcome::Failed(detail) => {
                    eprintln!("nexus-tray: restart failed: {detail}");
                    ExitCode::from(1)
                }
            }
        }
        LinuxTrayMode::StopUnsupported => {
            eprintln!("nexus-tray: --stop is unavailable on Linux while tray omits quit");
            ExitCode::from(2)
        }
        LinuxTrayMode::Run => {
            let _lock = match try_acquire_instance_lock(&config.nexus_home) {
                Ok(Some(lock)) => lock,
                Ok(None) => return ExitCode::SUCCESS,
                Err(err) => {
                    eprintln!("nexus-tray: failed to acquire instance lock: {err}");
                    return ExitCode::from(1);
                }
            };
            let rt = match tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(err) => {
                    eprintln!("nexus-tray: failed to start runtime: {err}");
                    return ExitCode::from(1);
                }
            };
            rt.block_on(run_linux_tray_async(config))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tray_model::{NeedsYouItem, WorkingAgent};

    fn collect_labels(node: &MenuNode, out: &mut Vec<String>) {
        if let Some(MenuProp::Str(label)) = node.props.get("label") {
            out.push(label.clone());
        }
        for child in &node.children {
            collect_labels(child, out);
        }
    }

    #[test]
    fn dbus_menu_omits_quit_items_and_keeps_open_needs_working_restart_logs() {
        let snap = TraySnapshot {
            daemon_state: DaemonRunState::Running,
            activity_known: true,
            working_agents: vec![WorkingAgent {
                agent_id: "a1".into(),
                session_id: Some("s1".into()),
                name: "builder".into(),
                current_work: Some("compiling".into()),
            }],
            needs_you: vec![NeedsYouItem {
                agent_id: "a2".into(),
                session_id: Some("s2".into()),
                name: "reviewer".into(),
                decision_id: Some("d1".into()),
                title: Some("Approve step".into()),
                kind: Some("permission".into()),
            }],
            quit_when_done: false,
        };

        let tree = build_dbus_menu(&snap, false);
        let mut labels = Vec::new();
        collect_labels(&tree.root, &mut labels);
        assert!(labels.contains(&"Open Lens".to_string()));
        assert!(labels.contains(&"Needs you".to_string()));
        assert!(labels.contains(&"1 agent working".to_string()));
        assert!(labels.contains(&"Nexus is running".to_string()));
        assert!(!labels.iter().any(|l| l.contains("Restart")));
        assert!(labels.contains(&"Show the logs".to_string()));
        assert!(!labels.iter().any(|l| l.contains("Quit")));
        assert!(!matches!(
            tree.root
                .children
                .last()
                .and_then(|n| n.props.get("type")),
            Some(MenuProp::Str(t)) if t == "separator"
        ));
        assert!(!tree.actions.values().any(|a| matches!(
            a,
            TrayAction::RequestQuit | TrayAction::QuitNow | TrayAction::RestartNexus
        )));
    }

    #[test]
    fn dbus_menu_stopped_state_offers_start_and_logs() {
        let snap = TraySnapshot::default();
        let tree = build_dbus_menu(&snap, false);
        let mut labels = Vec::new();
        collect_labels(&tree.root, &mut labels);
        assert_eq!(
            labels,
            vec![
                "Open Lens",
                "Nexus is not running",
                "Start Nexus",
                "Show the logs"
            ]
        );
    }

    #[test]
    fn dbus_menu_respects_recursion_depth_and_property_filters() {
        let snap = TraySnapshot::default();
        let tree = build_dbus_menu(&snap, false);
        let (_, _, depth0_children) = tree.layout_tuple(0, 0, &[]);
        assert!(depth0_children.is_empty());

        let (_, _, depth1_children) = tree.layout_tuple(0, 1, &["label".into()]);
        assert!(!depth1_children.is_empty());

        let group = tree.group_properties(&[1], &["label".into()]);
        assert_eq!(group.len(), 1);
        assert!(group[0].1.contains_key("label"));
        assert!(!group[0].1.contains_key("enabled"));
    }

    #[test]
    fn icon_theme_writer_extracts_all_png_variants_and_sizes() {
        let tmp = tempfile::tempdir().unwrap();
        write_icon_theme_dir(tmp.path()).unwrap();
        let index = fs::read_to_string(tmp.path().join("index.theme")).unwrap();
        assert!(index.contains("Directories=16x16/status"));
        for state in [
            TrayIconState::Rest,
            TrayIconState::Work,
            TrayIconState::Need,
            TrayIconState::Off,
        ] {
            for light in [false, true] {
                let name = icon_name_for(state, light);
                let direct = fs::read(tmp.path().join(format!("{name}.png"))).unwrap();
                assert!(direct.starts_with(b"\x89PNG"));
                for &sz in ICON_SIZES {
                    let path = tmp
                        .path()
                        .join(format!("{sz}x{sz}"))
                        .join("status")
                        .join(format!("{name}.png"));
                    let bytes = fs::read(path).unwrap();
                    assert!(bytes.starts_with(b"\x89PNG"));
                }
            }
        }
    }

    #[test]
    fn parses_linux_flags_systemd_states_theme_and_systemctl_args() {
        let cfg = parse_linux_args([
            "--nexus-home",
            "/tmp/sealed-home",
            "--service-unit",
            "custom-nexus.service",
            "--no-systemd",
        ])
        .unwrap();
        assert_eq!(cfg.nexus_home, PathBuf::from("/tmp/sealed-home"));
        assert_eq!(cfg.service_unit, "custom-nexus.service");
        assert!(!cfg.use_systemd);
        assert!(cfg.include_quit);

        let no_quit = parse_linux_args(["--no-quit"]).unwrap();
        assert!(!no_quit.include_quit);

        assert_eq!(map_systemd_active_state("active"), DaemonRunState::Running);
        assert_eq!(
            map_systemd_active_state("activating"),
            DaemonRunState::Starting
        );
        assert_eq!(
            map_systemd_active_state("reloading"),
            DaemonRunState::Restarting
        );
        assert_eq!(
            map_systemd_active_state("inactive"),
            DaemonRunState::Stopped
        );
        assert_eq!(map_systemd_active_state("failed"), DaemonRunState::Failed);

        assert!(!parse_portal_color_scheme(0));
        assert!(!parse_portal_color_scheme(1));
        assert!(parse_portal_color_scheme(2));

        assert_eq!(
            build_systemctl_args("restart", "nexus-daemon.service"),
            ["--user", "restart", "nexus-daemon.service"]
        );
        assert_eq!(
            build_systemctl_args("stop", "nexus-daemon.service"),
            ["--user", "stop", "nexus-daemon.service"]
        );
    }

    #[test]
    fn dbus_menu_with_quit_includes_restart_quit_and_deferred_cancel() {
        let mut snap = TraySnapshot {
            daemon_state: DaemonRunState::Running,
            activity_known: true,
            working_agents: vec![WorkingAgent {
                agent_id: "a1".into(),
                session_id: Some("s1".into()),
                name: "builder".into(),
                current_work: Some("compiling".into()),
            }],
            needs_you: Vec::new(),
            quit_when_done: false,
        };
        let tree = build_dbus_menu(&snap, true);
        let mut labels = Vec::new();
        collect_labels(&tree.root, &mut labels);
        assert!(labels.contains(&"Restart Nexus\u{2026}".to_string()));
        assert!(labels.contains(&"Quit Nexus".to_string()));
        assert!(tree
            .actions
            .values()
            .any(|a| matches!(a, TrayAction::RequestQuit)));
        assert!(tree
            .actions
            .values()
            .any(|a| matches!(a, TrayAction::RestartNexus)));

        snap.quit_when_done = true;
        let deferred = build_dbus_menu(&snap, true);
        let mut def_labels = Vec::new();
        collect_labels(&deferred.root, &mut def_labels);
        assert!(def_labels.contains(&"Quitting when agents finish\u{2026}".to_string()));
        assert!(def_labels.contains(&"Cancel quit".to_string()));
        assert!(def_labels.contains(&"Quit now".to_string()));
    }

    #[test]
    fn quit_and_restart_dialog_parsers_fail_closed_and_build_switch_args() {
        let prompt = match evaluate_quit_request(&TraySnapshot {
            daemon_state: DaemonRunState::Running,
            activity_known: true,
            working_agents: (1..=4)
                .map(|i| WorkingAgent {
                    agent_id: format!("a{i}"),
                    session_id: None,
                    name: format!("agent-{i}"),
                    current_work: Some("working".into()),
                })
                .collect(),
            needs_you: Vec::new(),
            quit_when_done: false,
        }) {
            QuitDecision::Prompt(p) => p,
            QuitDecision::QuitImmediately => panic!("expected prompt"),
        };

        let q_args = build_quit_zenity_args(&prompt);
        assert!(q_args.contains(&"--info".to_string()));
        assert!(q_args.contains(&"--no-markup".to_string()));
        assert!(q_args.iter().any(|a| a.contains("and 1 more")));
        assert!(q_args.contains(&"--ok-label=Keep Nexus running".to_string()));
        assert!(q_args.contains(&"--extra-button=Quit when they are done".to_string()));
        assert!(q_args.contains(&"--extra-button=Quit now".to_string()));

        assert_eq!(
            parse_quit_dialog_output("Quit now\n", &prompt),
            QuitChoice::QuitNow
        );
        assert_eq!(
            parse_quit_dialog_output("Quit when they are done\n", &prompt),
            QuitChoice::QuitWhenDone
        );
        assert_eq!(
            parse_quit_dialog_output("Keep Nexus running\n", &prompt),
            QuitChoice::KeepRunning
        );
        assert_eq!(
            parse_quit_dialog_output("", &prompt),
            QuitChoice::KeepRunning
        );
        assert_eq!(
            parse_quit_dialog_output("unexpected output", &prompt),
            QuitChoice::KeepRunning
        );

        let r_args = build_restart_zenity_args(&prompt);
        assert!(r_args.contains(&"--title=Restart Nexus".to_string()));
        assert!(r_args.contains(&"--info".to_string()));
        assert!(r_args.contains(&"--ok-label=Keep Nexus running".to_string()));
        assert!(r_args.contains(&"--extra-button=Restart now".to_string()));
        assert_eq!(
            parse_restart_dialog_output("Restart now\n"),
            RestartChoice::RestartNow
        );
        assert_eq!(
            parse_restart_dialog_output("Keep Nexus running\n"),
            RestartChoice::KeepRunning
        );
        assert_eq!(parse_restart_dialog_output(""), RestartChoice::KeepRunning);
    }

    #[test]
    fn static_menu_ids_stay_fixed_when_working_agents_shrink() {
        let make_worker = |n: usize| WorkingAgent {
            agent_id: format!("a{n}"),
            session_id: Some(format!("s{n}")),
            name: format!("worker-{n}"),
            current_work: Some("running".into()),
        };
        let two = TraySnapshot {
            daemon_state: DaemonRunState::Running,
            activity_known: true,
            working_agents: vec![make_worker(1), make_worker(2)],
            needs_you: Vec::new(),
            quit_when_done: true,
        };
        let one = TraySnapshot {
            working_agents: vec![make_worker(1)],
            ..two.clone()
        };
        let tree_two = build_dbus_menu(&two, true);
        let tree_one = build_dbus_menu(&one, true);

        assert_eq!(
            tree_two.actions.get(&MENU_ID_CANCEL_DEFERRED_QUIT),
            Some(&TrayAction::CancelDeferredQuit)
        );
        assert_eq!(
            tree_one.actions.get(&MENU_ID_CANCEL_DEFERRED_QUIT),
            Some(&TrayAction::CancelDeferredQuit)
        );
        assert_eq!(
            tree_two.actions.get(&MENU_ID_QUIT_NOW),
            Some(&TrayAction::QuitNow)
        );
        assert_eq!(
            tree_one.actions.get(&MENU_ID_QUIT_NOW),
            Some(&TrayAction::QuitNow)
        );
        assert_ne!(MENU_ID_CANCEL_DEFERRED_QUIT, MENU_ID_QUIT_NOW);
    }

    #[test]
    fn complete_idle_roster_rejects_truncated_partial_error_and_unknown_presence() {
        let idle = json!({
            "agents": [
                { "agentId": "a1", "kind": "agent", "computer": "local", "active": true, "presence": "online", "openQuestions": [] }
            ]
        });
        let parsed = parse_roster_snapshot(&idle).unwrap();
        assert!(is_complete_idle_roster(&idle, &parsed));

        for bad in [
            json!({ "truncated": true, "agents": [] }),
            json!({ "partial": true, "agents": [] }),
            json!({ "complete": false, "agents": [] }),
            json!({ "error": "busy", "agents": [] }),
            json!({ "agents": [{ "agentId": "a1", "kind": "agent", "computer": "local", "active": true, "presence": "starting" }] }),
            json!({ "agents": [{ "agentId": "a1", "kind": "agent", "computer": "local", "active": true }] }),
        ] {
            let p = parse_roster_snapshot(&bad).unwrap();
            assert!(!is_complete_idle_roster(&bad, &p), "should reject {bad}");
        }
    }

    #[test]
    fn disconnect_or_unverified_roster_never_triggers_deferred_quit() {
        // After a disconnect, working_agents is cleared and activity_known is false.
        let mut snap = TraySnapshot {
            daemon_state: DaemonRunState::Running,
            activity_known: false,
            working_agents: Vec::new(),
            needs_you: Vec::new(),
            quit_when_done: true,
        };
        assert!(!should_trigger_deferred_quit(&snap, false));
        assert!(!should_trigger_deferred_quit(&snap, true));

        // Even if daemon_state flipped Stopped/Failed, an unverified roster must not fire quit.
        snap.daemon_state = DaemonRunState::Stopped;
        assert!(!should_trigger_deferred_quit(&snap, false));
        snap.daemon_state = DaemonRunState::Failed;
        assert!(!should_trigger_deferred_quit(&snap, false));

        // Only a live, verified empty roster triggers deferred quit.
        snap.daemon_state = DaemonRunState::Running;
        snap.activity_known = true;
        assert!(should_trigger_deferred_quit(&snap, true));
        assert!(!should_trigger_deferred_quit(&snap, false));
    }

    #[test]
    fn instance_lock_prevents_second_holder_until_dropped() {
        let tmp = tempfile::tempdir().unwrap();
        let first = try_acquire_instance_lock(tmp.path()).unwrap();
        assert!(first.is_some());
        let second = try_acquire_instance_lock(tmp.path()).unwrap();
        assert!(second.is_none());
        drop(first);
        let third = try_acquire_instance_lock(tmp.path()).unwrap();
        assert!(third.is_some());
    }

    #[test]
    fn idle_quit_and_restart_prompts_require_explicit_confirm_and_fail_closed() {
        let idle_quit = build_idle_quit_prompt();
        assert_eq!(idle_quit.title, "Quit Nexus now?");
        let quit_args = build_quit_now_confirm_zenity_args(&idle_quit);
        assert!(quit_args.contains(&"--ok-label=Keep Nexus running".to_string()));
        assert!(quit_args.contains(&"--extra-button=Quit now".to_string()));
        assert_eq!(
            parse_quit_dialog_output("", &idle_quit),
            QuitChoice::KeepRunning
        );
        assert_eq!(
            parse_quit_dialog_output("Keep Nexus running\n", &idle_quit),
            QuitChoice::KeepRunning
        );
        assert_eq!(
            parse_quit_dialog_output("Quit now\n", &idle_quit),
            QuitChoice::QuitNow
        );

        let idle_restart = build_idle_restart_prompt();
        assert_eq!(idle_restart.title, "Restart Nexus now?");
        let restart_args = build_restart_zenity_args(&idle_restart);
        assert!(restart_args.contains(&"--ok-label=Keep Nexus running".to_string()));
        assert!(restart_args.contains(&"--extra-button=Restart now".to_string()));
        assert_eq!(parse_restart_dialog_output(""), RestartChoice::KeepRunning);
        assert_eq!(
            parse_restart_dialog_output("Restart now\n"),
            RestartChoice::RestartNow
        );
    }

    #[test]
    fn deferred_quit_cancel_and_replacement_daemon_invalidate_queued_stop() {
        let mut st = SharedTrayState::new("/tmp/icons".into(), true, false);
        st.snapshot.daemon_state = DaemonRunState::Running;
        st.snapshot.activity_known = true;
        let req = st.arm_deferred_quit("daemon-boot-1".into());
        assert!(st.deferred_quit_matches(req.id, "daemon-boot-1", Some("daemon-boot-1")));

        // Cancelling before a queued ExecuteDeferredStop runs drops the stop.
        assert!(st.cancel_deferred_quit());
        assert!(!st.snapshot.quit_when_done);
        assert!(!st.consume_deferred_quit_if_matches(
            req.id,
            "daemon-boot-1",
            Some("daemon-boot-1")
        ));

        // Re-arming and replacing the daemon invalidates the old request even if ID matches.
        let req2 = st.arm_deferred_quit("daemon-boot-1".into());
        assert!(st.reconcile_daemon_identity(None));
        assert!(!st.snapshot.quit_when_done);
        assert!(st.reconcile_daemon_identity(Some("daemon-boot-2".into())));
        assert!(!st.consume_deferred_quit_if_matches(
            req2.id,
            "daemon-boot-1",
            Some("daemon-boot-2")
        ));
        assert!(!st.consume_deferred_quit_if_matches(
            req2.id,
            "daemon-boot-1",
            Some("daemon-boot-1")
        ));

        // Fresh match consumes atomically once.
        let req3 = st.arm_deferred_quit("daemon-boot-2".into());
        assert!(st.consume_deferred_quit_if_matches(
            req3.id,
            "daemon-boot-2",
            Some("daemon-boot-2")
        ));
        assert!(!st.snapshot.quit_when_done);
        assert!(!st.consume_deferred_quit_if_matches(
            req3.id,
            "daemon-boot-2",
            Some("daemon-boot-2")
        ));
    }

    #[test]
    fn restart_recovery_retries_start_and_surfaces_persistent_failure() {
        let mut actions = Vec::new();
        let ok = execute_restart_with_recovery(
            |act| {
                actions.push(act.to_string());
                Ok(())
            },
            || true,
        );
        assert_eq!(ok, RestartOutcome::Recovered);
        assert_eq!(actions, vec!["restart"]);

        let mut actions = Vec::new();
        let mut checks = 0;
        let recovered = execute_restart_with_recovery(
            |act| {
                actions.push(act.to_string());
                if act == "restart" {
                    Err("transient exit".into())
                } else {
                    Ok(())
                }
            },
            || {
                checks += 1;
                checks >= 1
            },
        );
        assert_eq!(recovered, RestartOutcome::RecoveredAfterStart);
        assert_eq!(actions, vec!["restart", "start"]);

        let mut actions = Vec::new();
        let mut checks = 0;
        let recovered_inactive = execute_restart_with_recovery(
            |act| {
                actions.push(act.to_string());
                Ok(())
            },
            || {
                checks += 1;
                checks >= 2
            },
        );
        assert_eq!(recovered_inactive, RestartOutcome::RecoveredAfterStart);
        assert_eq!(actions, vec!["restart", "start"]);

        let mut actions = Vec::new();
        let failed = execute_restart_with_recovery(
            |act| {
                actions.push(act.to_string());
                Err(format!("{act} boom"))
            },
            || false,
        );
        assert_eq!(
            failed,
            RestartOutcome::Failed(
                "Restart failed (restart boom); fallback start failed (start boom).".into()
            )
        );
        assert_eq!(actions, vec!["restart", "start"]);
    }

    #[test]
    fn deferred_recheck_rejects_stale_roster_gen_cancel_and_restart_busy() {
        let mut st = SharedTrayState::new("/tmp/icons".into(), true, false);
        st.snapshot.daemon_state = DaemonRunState::Running;
        st.snapshot.activity_known = true;
        st.roster_generation = 4;
        let req = st.arm_deferred_quit("boot-1".into());
        st.deferred_recheck_in_flight = Some(req.id);

        // Newer busy roster arrives while the final idle recheck is in flight.
        st.snapshot.working_agents.push(WorkingAgent {
            agent_id: "a1".into(),
            session_id: Some("s1".into()),
            name: "builder".into(),
            current_work: Some("running".into()),
        });
        st.roster_generation = 5;
        let idle = (RosterSnapshot::default(), true);
        assert_eq!(
            st.apply_deferred_recheck(
                req.id,
                "boot-1",
                4,
                Some(idle.clone()),
                Some("boot-1"),
                false
            ),
            DeferredRecheckOutcome::Abort
        );
        assert_eq!(st.snapshot.working_agents.len(), 1);
        assert!(st.snapshot.quit_when_done);

        // Cancel beats an in-flight matching idle recheck.
        st.cancel_deferred_quit();
        assert_eq!(
            st.apply_deferred_recheck(
                req.id,
                "boot-1",
                5,
                Some(idle.clone()),
                Some("boot-1"),
                false
            ),
            DeferredRecheckOutcome::Abort
        );

        // Restart recovery blocks deferred stop.
        let req2 = st.arm_deferred_quit("boot-1".into());
        assert_eq!(
            st.apply_deferred_recheck(
                req2.id,
                "boot-1",
                5,
                Some(idle.clone()),
                Some("boot-1"),
                true
            ),
            DeferredRecheckOutcome::Abort
        );
        assert!(st.snapshot.quit_when_done);

        // Refuses to arm deferred quit if daemon identity changed during dialog.
        assert_eq!(
            SharedTrayState::can_arm_deferred_quit(Some("boot-1"), Some("boot-2")),
            None
        );
        assert_eq!(
            SharedTrayState::can_arm_deferred_quit(Some("boot-1"), Some("boot-1")),
            Some("boot-1".into())
        );

        // Two idle events while first recheck is held coalesce a fresh retry at latest gen.
        st.snapshot.working_agents.clear();
        st.snapshot.activity_known = true;
        st.deferred_recheck_in_flight = Some(req2.id);
        st.deferred_recheck_dirty = true;
        st.roster_generation = 6;
        assert_eq!(
            st.apply_deferred_recheck(
                req2.id,
                "boot-1",
                5,
                Some(idle.clone()),
                Some("boot-1"),
                false
            ),
            DeferredRecheckOutcome::Retry(req2.clone())
        );
        assert!(st.snapshot.quit_when_done);

        // Matching gen + identity + idle + no restart consumes and stops cleanly.
        assert_eq!(
            st.apply_deferred_recheck(req2.id, "boot-1", 6, Some(idle), Some("boot-1"), false),
            DeferredRecheckOutcome::Stop
        );
        assert!(!st.snapshot.quit_when_done);
    }

    #[test]
    fn shared_lifecycle_guard_serializes_stop_and_restart_until_drop() {
        let busy = Arc::new(AtomicBool::new(false));
        let g1 = LifecycleGuard::try_acquire(&busy);
        assert!(g1.is_some());
        assert!(LifecycleGuard::try_acquire(&busy).is_none());
        drop(g1);
        let g2 = LifecycleGuard::try_acquire(&busy);
        assert!(g2.is_some());
    }
}
