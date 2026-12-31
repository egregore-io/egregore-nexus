//! Daemon auto-reply wiring and test-support overrides (`T-954`).

use std::path::{Path, PathBuf};
use std::sync::Arc;

use nexus_contracts::{AutoReplyHookPort, ExplicitSendObserver};

use super::AppState;
use crate::daemon::auto_reply::{AutoReplyEngine, AutoReplyRateLimitConfig};

impl AppState {
    pub(super) fn wire_auto_reply(
        &mut self,
        bus_svc: &nexus_bus::Bus,
        agent_concrete: Option<&Arc<nexus_agent::Agent>>,
        auto_reply_hook: Arc<dyn AutoReplyHookPort>,
    ) {
        let auto_reply = Arc::new(AutoReplyEngine::new(
            self.store.clone(),
            self.bus.clone(),
            PathBuf::from(&self.nexus_home),
            Some(auto_reply_hook),
        ));
        bus_svc.set_explicit_send_observer(auto_reply.clone());
        if let Some(agent_svc) = agent_concrete {
            agent_svc.set_bus_turn_observer(auto_reply.clone());
        }
        self.auto_reply = Some(auto_reply);
    }

    #[doc(hidden)]
    pub fn with_nexus_home(mut self, nexus_home: impl Into<String>) -> Self {
        self.nexus_home = nexus_home.into();
        if let Some(auto_reply) = &self.auto_reply {
            auto_reply.set_nexus_home(PathBuf::from(&self.nexus_home));
        }
        self.plugin_manager = crate::daemon::plugin_manager::PluginManager::new(
            PathBuf::from(&self.nexus_home),
            self.plugin_db.clone(),
            self.retention_registry.clone(),
        );
        self.plugin_manager
            .set_gateway_stream(self.ws.gateway_stream_publisher());
        self.plugin_runtime = crate::daemon::plugin_runtime::PluginRuntime::new(
            self.plugin_manager.clone(),
            self.plugin_manager.worker_pool().clone(),
        );
        if let Ok(mut guard) = self.shared_plugin_runtime.write() {
            *guard = Some(self.plugin_runtime.clone());
        }
        if let Some(pty) = &self.pty {
            pty.attach_plugin_runtime(self.plugin_runtime.clone());
        }
        self.start_plugin_hooks();
        self
    }

    /// Override the daemon `before_auto_reply` hook port (used in integration tests).
    #[doc(hidden)]
    pub fn with_auto_reply_hook(self, hook: Arc<dyn AutoReplyHookPort>) -> Self {
        if let Some(auto_reply) = &self.auto_reply {
            auto_reply.set_hook(Some(hook));
        }
        self
    }

    /// Return the active running daemon PACT recorder's `(hooks_root, ReadGrantIssuer)` so
    /// history reads stay bound to the running recorder's root and off-disk HMAC grant secret
    /// until restart, even if `nexus.toml` changes while Nexus is running.
    pub(crate) fn active_pact_read_binding(
        &self,
    ) -> Option<(Option<PathBuf>, crate::daemon::pact_recorder::ReadGrantIssuer)> {
        if let Some(feeder) = self
            .ws
            .gateway_stream_publisher()
            .and_then(|gw| gw.daemon_pact_feeder())
        {
            if let Some(issuer) = feeder.read_grant_issuer() {
                return Some((Some(feeder.active_hooks_root()), issuer));
            }
        }
        self.test_pact_read_binding
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Return the active running daemon PACT recorder's `hooks_root` even before `read_auth`
    /// completes (so reads stay pinned to the active root until restart).
    pub(crate) fn active_pact_hooks_root(&self) -> Option<PathBuf> {
        if let Some(feeder) = self
            .ws
            .gateway_stream_publisher()
            .and_then(|gw| gw.daemon_pact_feeder())
        {
            return Some(feeder.active_hooks_root());
        }
        self.test_pact_read_binding
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .and_then(|(root, _)| root.clone())
    }

    /// Attach an off-disk PACT read grant issuer (used by integration tests running an in-process
    /// read server without spawning a `PactRecorderFeeder` child).
    #[doc(hidden)]
    pub fn with_pact_read_grant_issuer(
        self,
        hooks_root: Option<PathBuf>,
        issuer: crate::daemon::pact_recorder::ReadGrantIssuer,
    ) -> Self {
        *self
            .test_pact_read_binding
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some((hooks_root, issuer));
        self
    }

    /// Override the per-agent auto-reply sliding-window rate cap (used in integration tests).
    #[doc(hidden)]
    pub fn with_auto_reply_rate_limit(self, max_replies: usize, window_ms: i64) -> Self {
        if let Some(auto_reply) = &self.auto_reply {
            auto_reply.set_rate_limit(AutoReplyRateLimitConfig {
                max_replies,
                window_ms,
            });
        }
        self
    }

    pub fn nexus_home_path(&self) -> &Path {
        Path::new(&self.nexus_home)
    }

    /// Expose the daemon's explicit-send observer for integration tests wiring custom `Bus` instances.
    #[doc(hidden)]
    pub fn explicit_send_observer(&self) -> Option<Arc<dyn ExplicitSendObserver>> {
        self.auto_reply
            .as_ref()
            .map(|engine| engine.clone() as Arc<dyn ExplicitSendObserver>)
    }
}
