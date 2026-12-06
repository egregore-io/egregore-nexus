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
