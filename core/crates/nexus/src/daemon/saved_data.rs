//! Tells those who listen that a plugin has saved something: in published tables of the database of
//! Nexus, or in a store of its own, by the position the plugin gives in its answers. What was saved
//! is not told. A listener reads for itself, from the position it has.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex, Weak};

use nexus_store::PublishedDataWatch;
use serde_json::{json, Value};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::cli::plugin_registry::ExtensionPointKind;
use crate::daemon::plugin_hooks::{lock, wait_after_failure};
use crate::daemon::plugin_manager::{PluginManager, ResolvedExtensionBinding};
use crate::daemon::plugin_runtime::PluginRuntime;

/// The name of the hook, also for programs that subscribe to it.
pub(crate) const DATA_SAVED: &str = "data.saved";

/// Up to where a plugin has saved. `None` when an answer got lost, so that nobody knows.
type Position = Option<u64>;

#[derive(Clone, Default, Debug, PartialEq, Eq)]
struct Change {
    /// Published tables and views.
    names: BTreeSet<String>,
    position: Option<Position>,
}

type Changes = BTreeMap<String, Change>;

/// Of which plugins a listener may hear.
#[derive(Clone, PartialEq, Eq)]
pub(crate) enum MayHear {
    /// The person at this computer hears of all of them.
    Everything,
    /// A plugin hears of those it reads or depends on, and of the tables it reads.
    Of(BTreeMap<String, BTreeSet<String>>),
}

impl MayHear {
    pub fn of_plugin(manager: &PluginManager, listener: &str) -> Self {
        let mut plugins: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for plugin in manager.dependencies_of(listener) {
            plugins.entry(plugin).or_default();
        }
        for grant in manager.derived_grants() {
            if grant.consumer_plugin == listener && grant.producer_plugin != "core" {
                let names = plugins.entry(grant.producer_plugin).or_default();
                names.insert(grant.name);
            }
        }
        plugins.remove(listener);
        Self::Of(plugins)
    }

    /// What of a change this listener is told, if anything.
    fn part(&self, plugin: &str, change: &Change) -> Option<Change> {
        let names = match self {
            Self::Everything => change.names.clone(),
            Self::Of(plugins) => {
                let may_hear = plugins.get(plugin)?;
                change.names.intersection(may_hear).cloned().collect()
            }
        };
        let part = Change {
            names,
            position: change.position,
        };
        (!part.names.is_empty() || part.position.is_some()).then_some(part)
    }
}

/// Somebody who listens. While a notice is under way everything new gathers here and goes out
/// together with the next one, so a slow listener holds up nobody and is not told one by one.
pub(crate) struct Listener {
    may_hear: MayHear,
    pending: Mutex<Changes>,
    wake: Notify,
}

impl Listener {
    fn add(&self, plugin: &str, change: Change) {
        let mut pending = lock(&self.pending);
        let known = pending.entry(plugin.to_string()).or_default();
        known.names.extend(change.names);
        if change.position.is_some() {
            known.position = change.position;
        }
        drop(pending);
        self.wake.notify_one();
    }

    /// Waits until there is something, and takes all of it.
    async fn next(&self) -> Changes {
        loop {
            self.wake.notified().await;
            let changes = std::mem::take(&mut *lock(&self.pending));
            if !changes.is_empty() {
                return changes;
            }
        }
    }

    /// For a notice that has not arrived. What came later is newer.
    fn put_back(&self, changes: Changes) {
        let mut pending = lock(&self.pending);
        for (plugin, change) in changes {
            let newer = pending.entry(plugin).or_default();
            newer.names.extend(change.names);
            newer.position = newer.position.or(change.position);
        }
    }

    /// Waits for the next notice.
    pub async fn next_notice(&self) -> Value {
        notice(&self.next().await)
    }
}

fn notice(changes: &Changes) -> Value {
    let changed: Vec<Value> = changes
        .iter()
        .map(|(plugin, change)| {
            let mut told = json!({ "plugin": plugin, "names": change.names });
            if let Some(position) = change.position {
                told["savedPosition"] = json!(position);
            }
            told
        })
        .collect();
    json!({ "changed": changed })
}

#[derive(Default)]
struct Known {
    position: Position,
    /// An answer got lost since, and the listeners have been told.
    lost: bool,
}

/// Everybody who listens, and up to where each plugin has saved.
#[derive(Default)]
pub(crate) struct SavedData {
    listeners: Mutex<Vec<Weak<Listener>>>,
    known: Mutex<HashMap<String, Known>>,
    /// Held while the list of watched tables is made and handed over.
    watching: Mutex<()>,
}

impl SavedData {
    /// A new listener is first told of all published data it may hear of and of all positions that
    /// are known, as nobody knows what it has.
    pub fn listen(self: &Arc<Self>, manager: &PluginManager, may_hear: MayHear) -> Arc<Listener> {
        let listener = Arc::new(Listener {
            may_hear,
            pending: Mutex::default(),
            wake: Notify::new(),
        });
        lock(&self.listeners).push(Arc::downgrade(&listener));
        self.watch_tables(manager);
        let known = lock(&self.known);
        for (plugin, names) in manager.exports() {
            let position = known.get(&plugin).and_then(|known| known.position);
            let change = Change {
                names,
                position: position.map(Some),
            };
            if let Some(part) = listener.may_hear.part(&plugin, &change) {
                listener.add(&plugin, part);
            }
        }
        drop(known);
        listener
    }

    /// Asks the database of Nexus to report the published tables somebody listens to.
    fn watch_tables(self: &Arc<Self>, manager: &PluginManager) {
        let Some(database) = manager.plugin_db() else {
            return;
        };
        let _watching = lock(&self.watching);
        let listeners = self.listening();
        let names = manager
            .exports()
            .into_iter()
            .filter_map(|(plugin, names)| {
                let change = Change {
                    names,
                    position: None,
                };
                let heard: BTreeSet<String> = listeners
                    .iter()
                    .filter_map(|listener| listener.may_hear.part(&plugin, &change))
                    .flat_map(|part| part.names)
                    .collect();
                (!heard.is_empty()).then_some((plugin, heard))
            })
            .collect();
        let saved = Arc::downgrade(self);
        database.watch_published_data(PublishedDataWatch {
            names,
            changed: Box::new(move |plugin, names| {
                if let Some(saved) = saved.upgrade() {
                    let position = None;
                    saved.tell(plugin, &Change { names, position });
                }
            }),
        });
    }

    fn listening(&self) -> Vec<Arc<Listener>> {
        let mut listeners = lock(&self.listeners);
        listeners.retain(|listener| listener.strong_count() > 0);
        listeners.iter().filter_map(Weak::upgrade).collect()
    }

    fn tell(&self, plugin: &str, change: &Change) {
        for listener in self.listening() {
            if let Some(part) = listener.may_hear.part(plugin, change) {
                listener.add(plugin, part);
            }
        }
    }

    /// Somebody asks this plugin. It is only known what it has saved when it has answered.
    pub fn asked(self: &Arc<Self>, plugin: &str) -> Asked {
        Asked {
            saved: Arc::clone(self),
            plugin: plugin.to_string(),
            answered: false,
        }
    }

    fn answered(&self, plugin: &str, position: Position) {
        let mut known = lock(&self.known);
        let known = known.entry(plugin.to_string()).or_default();
        known.lost = false;
        // Answers can overtake each other, and a repeated request has saved nothing new.
        if position > known.position {
            known.position = position;
            let names = BTreeSet::new();
            let position = Some(position);
            self.tell(plugin, &Change { names, position });
        }
    }

    fn lost(&self, plugin: &str) {
        let mut known = lock(&self.known);
        let known = known.entry(plugin.to_string()).or_default();
        // Once, until it answers again. Otherwise a plugin that dies whenever somebody reads would
        // be asked for ever.
        if !std::mem::replace(&mut known.lost, true) {
            let names = BTreeSet::new();
            let position = Some(None);
            self.tell(plugin, &Change { names, position });
        }
    }

    /// Follows which plugins are switched on.
    fn plugins_changed(self: &Arc<Self>, manager: &PluginManager) {
        lock(&self.known).retain(|plugin, _| manager.is_enabled(plugin));
        self.watch_tables(manager);
    }
}

/// A question to a plugin that is under way. Dropped without an answer, the plugin may have saved
/// something that nobody has heard of.
pub(crate) struct Asked {
    saved: Arc<SavedData>,
    plugin: String,
    answered: bool,
}

impl Asked {
    /// It has answered, and that worked. `savedPosition` in the answer says up to where it has saved.
    pub fn answered(mut self, answer: &Value) {
        self.answered = true;
        let position = answer.get("savedPosition").and_then(Value::as_u64);
        self.saved.answered(&self.plugin, position);
    }

    /// The question has not reached it, or it has refused.
    pub fn nothing_saved(mut self) {
        self.answered = true;
    }
}

impl Drop for Asked {
    fn drop(&mut self) {
        if !self.answered {
            self.saved.lost(&self.plugin);
        }
    }
}

/// A plugin that names the hook in its manifest.
pub(crate) struct PluginListener {
    binding: ResolvedExtensionBinding,
    listener: Arc<Listener>,
    task: JoinHandle<()>,
}

impl Drop for PluginListener {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(crate) fn follow_plugins(
    runtime: &Arc<PluginRuntime>,
    listeners: &mut HashMap<String, PluginListener>,
) {
    let manager = runtime.manager();
    let mut current = HashMap::new();
    for binding in manager.bindings_for(ExtensionPointKind::DataSaved) {
        let id = binding.plugin_id.clone();
        let may_hear = MayHear::of_plugin(manager, &id);
        let listener = match listeners.remove(&id) {
            Some(known) if known.binding == binding && known.listener.may_hear == may_hear => known,
            _ => {
                let listener = runtime.saved().listen(manager, may_hear);
                let telling =
                    tell_plugin(Arc::clone(runtime), binding.clone(), Arc::clone(&listener));
                PluginListener {
                    binding,
                    listener,
                    task: tokio::spawn(telling),
                }
            }
        };
        current.insert(id, listener);
    }
    *listeners = current;
    runtime.saved().plugins_changed(manager);
}

async fn tell_plugin(
    runtime: Arc<PluginRuntime>,
    binding: ResolvedExtensionBinding,
    listener: Arc<Listener>,
) {
    let mut failures = 0;
    loop {
        let changes = listener.next().await;
        let told = runtime
            .call_hook(&binding, &notice(&changes), String::new(), failures + 1)
            .await;
        match told {
            Ok(()) => failures = 0,
            Err(_) => {
                listener.put_back(changes);
                if wait_after_failure(&binding, &mut failures).await {
                    listener.wake.notify_one();
                }
            }
        }
    }
}
