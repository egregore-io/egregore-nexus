use async_trait::async_trait;
use nexus::service_upgrade::{repair_with, Services, UpgradeBackend};

struct Fixture {
    services: Services,
    daemon_changed: bool,
    gateway_changed: bool,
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
        Ok(self.services)
    }
    fn rewrite_daemon(&mut self, _: bool) -> Result<bool, String> {
        self.step("daemon definition")?;
        Ok(self.daemon_changed)
    }
    fn rewrite_gateway(&mut self) -> Result<bool, String> {
        self.step("gateway definition")?;
        Ok(self.gateway_changed)
    }
    fn pending(&mut self, _: bool, _: bool) -> Result<(), String> {
        self.step("durable pending")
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
        self.step("durable complete")
    }
}
#[tokio::test]
async fn replacement_orders_dependents_and_persists_only_after_both_ready() {
    let mut f = Fixture::new();
    assert!(repair_with(&mut f, true).await.unwrap());
    assert_eq!(
        f.events,
        [
            "daemon definition",
            "gateway definition",
            "durable pending",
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
        "daemon definition",
        "gateway definition",
        "durable pending",
        "gateway stop",
        "daemon ready",
        "gateway ready",
    ] {
        let mut f = Fixture::new();
        f.fail = Some(failure);
        assert!(repair_with(&mut f, true).await.is_err());
        assert_eq!(f.events.last(), Some(&failure));
        assert!(!f.events.contains(&"durable complete"));
    }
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
    assert_eq!(f.events, ["daemon definition", "gateway definition"]);
}
#[tokio::test]
async fn current_stopped_services_stay_stopped_but_broken_stale_gateway_is_reloaded() {
    let mut f = Fixture::new();
    f.services.daemon_running = false;
    f.services.gateway_running = false;
    f.daemon_changed = false;
    f.gateway_changed = false;
    assert!(repair_with(&mut f, true).await.unwrap());
    assert_eq!(
        f.events,
        [
            "daemon definition",
            "gateway definition",
            "durable pending",
            "durable complete"
        ]
    );
    f.events.clear();
    f.gateway_changed = true;
    assert!(repair_with(&mut f, false).await.unwrap());
    assert_eq!(
        f.events,
        [
            "daemon definition",
            "gateway definition",
            "durable pending",
            "gateway ready",
            "durable complete"
        ]
    );
}
#[tokio::test]
async fn gateway_only_repair_does_not_restart_healthy_daemon() {
    let mut f = Fixture::new();
    f.daemon_changed = false;
    assert!(repair_with(&mut f, false).await.unwrap());
    assert_eq!(
        f.events,
        [
            "daemon definition",
            "gateway definition",
            "durable pending",
            "gateway ready",
            "durable complete"
        ]
    );
}
