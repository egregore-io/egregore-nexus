use async_trait::async_trait;
use nexus::service_upgrade::{repair_with, Services, UpgradeBackend};

struct Fixture {
    services: Services,
    daemon_changed: bool,
    gateway_changed: bool,
    retained: Option<(bool, bool)>,
    completed: bool,
    events: Vec<&'static str>,
    fail: Option<&'static str>,
}
impl Fixture {
    fn new() -> Self {
        Self {
            services: Services {
                daemon: true,
                gateway: true,
                daemon_running: true,
                gateway_running: true,
            },
            daemon_changed: true,
            gateway_changed: true,
            retained: None,
            completed: false,
            events: vec![],
            fail: None,
        }
    }
    fn step(&mut self, event: &'static str) -> Result<(), String> {
        self.events.push(event);
        if self.fail == Some(event) {
            Err("fixture failure".into())
        } else {
            Ok(())
        }
    }
}
#[async_trait(?Send)]
impl UpgradeBackend for Fixture {
    fn services(&mut self) -> Result<Services, String> {
        let mut services = self.services;
        if let Some((daemon, gateway)) = self.retained {
            services.daemon_running |= daemon;
            services.gateway_running |= gateway;
        }
        Ok(services)
    }
    fn daemon_needs_repair(&mut self, _: bool) -> Result<bool, String> {
        self.step("daemon plan")?;
        Ok(self.daemon_changed)
    }
    fn gateway_needs_repair(&mut self) -> Result<bool, String> {
        self.step("gateway plan")?;
        Ok(self.gateway_changed)
    }
    fn rewrite_daemon(&mut self, _: bool) -> Result<bool, String> {
        let changed = self.daemon_changed;
        self.daemon_changed = false; // Disk mutation precedes a possible manager reload error.
        self.step("daemon definition")?;
        Ok(changed)
    }
    fn rewrite_gateway(&mut self) -> Result<bool, String> {
        let changed = self.gateway_changed;
        self.gateway_changed = false;
        self.step("gateway definition")?;
        Ok(changed)
    }
    fn pending(&mut self, daemon: bool, gateway: bool) -> Result<(), String> {
        self.step("durable pending")?;
        self.retained = Some((daemon, gateway));
        Ok(())
    }
    fn prepare_daemon_restart(&mut self) -> Result<(), String> {
        self.step("daemon stop safety")
    }
    fn stop_gateway(&mut self) -> Result<(), String> {
        self.step("gateway stop")
    }
    async fn restart_daemon(&mut self) -> Result<(), String> {
        self.step("daemon ready")
    }
    async fn restart_gateway(&mut self) -> Result<(), String> {
        self.step("gateway ready")
    }
    fn complete(&mut self) -> Result<(), String> {
        self.step("durable complete")?;
        self.completed = true;
        self.retained = None;
        Ok(())
    }
}
#[tokio::test]
async fn replacement_orders_dependents_and_persists_before_consuming_definition_changes() {
    let mut f = Fixture::new();
    assert!(repair_with(&mut f, true).await.unwrap());
    assert_eq!(
        f.events,
        [
            "daemon plan",
            "gateway plan",
            "durable pending",
            "daemon definition",
            "gateway definition",
            "daemon stop safety",
            "gateway stop",
            "daemon ready",
            "gateway ready",
            "durable complete"
        ]
    );
}
#[tokio::test]
async fn readiness_and_definition_failures_never_record_completion_or_start_next_facet() {
    for failure in [
        "daemon plan",
        "gateway plan",
        "durable pending",
        "daemon definition",
        "gateway definition",
        "daemon stop safety",
        "gateway stop",
        "daemon ready",
        "gateway ready",
    ] {
        let mut f = Fixture::new();
        f.fail = Some(failure);
        assert!(repair_with(&mut f, true).await.is_err());
        assert_eq!(f.events.last(), Some(&failure));
        assert!(!f.completed);
    }
}
#[tokio::test]
async fn lost_disk_change_after_failed_reload_still_restarts_and_checks_gateway_on_retry() {
    let mut f = Fixture::new();
    f.services.daemon_running = false;
    f.services.gateway_running = false;
    f.daemon_changed = false;
    f.fail = Some("gateway definition");
    assert!(repair_with(&mut f, true).await.is_err());
    assert!(!f.gateway_changed);
    assert_eq!(f.retained, Some((false, true)));
    assert!(!f.completed);
    // Equivalent to reopening the private pending record: disk now looks current and no live PID
    // proves the failed service ever restarted. Only the durable obligation survives the retry.
    f.events.clear();
    f.fail = None;
    assert!(repair_with(&mut f, true).await.unwrap());
    assert!(f.events.contains(&"gateway ready"));
    assert!(f.completed);
    assert_eq!(f.retained, None);
    // Retained Gateway restoration also needs its installed daemon dependency ready.
    assert!(
        f.events.iter().position(|e| *e == "daemon ready").unwrap()
            < f.events.iter().position(|e| *e == "gateway ready").unwrap()
    );
}
#[tokio::test]
async fn failed_pending_write_has_zero_definition_mutations_and_retry_retains_original_plan() {
    let mut f = Fixture::new();
    f.services.daemon_running = false;
    f.services.gateway_running = false;
    f.fail = Some("durable pending");
    assert!(repair_with(&mut f, true).await.is_err());
    assert!(f.daemon_changed && f.gateway_changed);
    assert_eq!(f.retained, None);
    assert!(!f.events.contains(&"daemon definition"));
    assert!(!f.events.contains(&"gateway definition"));
    f.events.clear();
    f.fail = None;
    assert!(repair_with(&mut f, true).await.unwrap());
    assert!(f.events.contains(&"gateway ready"));
}
#[tokio::test]
async fn interruption_after_definition_write_retains_restart_obligation_for_a_second_attempt() {
    let mut f = Fixture::new();
    f.fail = Some("gateway stop");
    assert!(repair_with(&mut f, true).await.is_err());
    assert_eq!(f.retained, Some((true, true)));
    assert!(!f.daemon_changed && !f.gateway_changed);
    f.services.daemon_running = false;
    f.services.gateway_running = false;
    f.fail = None;
    f.events.clear();
    assert!(repair_with(&mut f, true).await.unwrap());
    assert!(
        f.events.contains(&"daemon ready") && f.events.contains(&"gateway ready") && f.completed
    );
}
#[tokio::test]
async fn absent_services_are_never_created_and_current_upgrade_is_idempotent() {
    let mut f = Fixture::new();
    f.services = Services::default();
    assert!(!repair_with(&mut f, true).await.unwrap());
    assert!(f.events.is_empty());
    let mut f = Fixture::new();
    f.daemon_changed = false;
    f.gateway_changed = false;
    assert!(!repair_with(&mut f, false).await.unwrap());
    assert_eq!(f.events, ["daemon plan", "gateway plan"]);
}
#[tokio::test]
async fn current_stopped_services_stay_stopped_but_broken_stale_gateway_is_reloaded() {
    let mut f = Fixture::new();
    f.services.daemon_running = false;
    f.services.gateway_running = false;
    f.daemon_changed = false;
    f.gateway_changed = false;
    assert!(repair_with(&mut f, true).await.unwrap());
    assert!(!f.events.contains(&"daemon ready") && !f.events.contains(&"gateway ready"));
    f.events.clear();
    f.gateway_changed = true;
    assert!(repair_with(&mut f, false).await.unwrap());
    assert!(f.events.contains(&"gateway ready"));
    assert!(!f.events.contains(&"daemon ready"));
}
#[tokio::test]
async fn gateway_only_repair_does_not_restart_healthy_daemon() {
    let mut f = Fixture::new();
    f.daemon_changed = false;
    assert!(repair_with(&mut f, false).await.unwrap());
    assert!(!f.events.contains(&"daemon ready"));
    assert!(f.events.contains(&"gateway ready") && f.completed);
}

#[tokio::test]
async fn unsafe_daemon_stop_state_refuses_before_either_service_stops_and_retains_plan() {
    let mut f = Fixture::new();
    f.fail = Some("daemon stop safety");
    assert!(repair_with(&mut f, true).await.is_err());
    assert_eq!(f.retained, Some((true, true)));
    assert!(!f.events.contains(&"gateway stop"));
    assert!(!f.events.contains(&"daemon ready"));
    assert!(!f.events.contains(&"gateway ready"));
    assert!(!f.completed);
}
