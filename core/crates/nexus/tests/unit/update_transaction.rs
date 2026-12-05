use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use async_trait::async_trait;

use nexus::update::transaction::{
    execute_transaction, failure_lines, InstallContext, InstallMethod, InstalledFacet,
    ServiceFacet, ServiceSnapshot, UpdateFailure, UpdatePort, UpdateStage, UpdateStatus,
};

#[derive(Default)]
struct FakePort {
    calls: Vec<String>,
    current: String,
    target: String,
    running: BTreeSet<ServiceFacet>,
    fail: BTreeMap<String, String>,
    receipts: Vec<String>,
}

impl FakePort {
    fn ready(current: &str, target: &str, running: &[ServiceFacet]) -> Self {
        Self {
            current: current.into(),
            target: target.into(),
            running: running.iter().copied().collect(),
            ..Self::default()
        }
    }

    fn fail_at(mut self, operation: &str, message: &str) -> Self {
        self.fail.insert(operation.into(), message.into());
        self
    }

    fn operation(&mut self, name: &str) -> Result<(), String> {
        self.calls.push(name.into());
        self.fail.remove(name).map_or(Ok(()), Err)
    }
}

#[async_trait(?Send)]
impl UpdatePort for FakePort {
    fn acquire_lock(&mut self, target: Option<&str>) -> Result<(), String> {
        self.operation(&format!("lock:{}", target.unwrap_or("unknown")))
    }

    fn current_version(&mut self) -> Result<String, String> {
        self.calls.push("current".into());
        Ok(self.current.clone())
    }

    fn target_version(&mut self) -> Result<String, String> {
        self.calls.push("target".into());
        Ok(self.target.clone())
    }

    fn capture_services(&mut self) -> Result<ServiceSnapshot, String> {
        self.calls.push("snapshot".into());
        Ok(ServiceSnapshot::from_running(self.running.iter().copied()))
    }

    fn install_exact(&mut self, version: &str) -> Result<(), String> {
        self.operation(&format!("install:{version}"))
    }

    fn verify_installation(&mut self, version: &str) -> Result<(), String> {
        self.operation(&format!("verify:{version}"))
    }

    fn rewrite_services(&mut self) -> Result<(), String> {
        self.operation("rewrite")
    }

    async fn restore_service(&mut self, service: ServiceFacet) -> Result<(), String> {
        self.operation(&format!("restore:{service}"))
    }

    async fn verify_service(&mut self, service: ServiceFacet) -> Result<(), String> {
        self.operation(&format!("health:{service}"))
    }

    fn rollback_exact(&mut self, version: &str) -> Result<(), String> {
        self.operation(&format!("rollback:{version}"))
    }

    fn recovery_command(&self, version: &str) -> String {
        format!("recover {version}")
    }

    fn write_receipt(&mut self, report_json: &str) -> Result<(), String> {
        self.calls.push("receipt".into());
        self.receipts.push(report_json.into());
        Ok(())
    }
}

fn context() -> InstallContext {
    InstallContext {
        method: InstallMethod::Npm,
        managed_package: Some("@egregore/nexus".into()),
        managed_root: Some(PathBuf::from("/managed/nexus")),
        launcher_path: Some(PathBuf::from("/managed/nexus/bin/nexus.mjs")),
        executable: PathBuf::from("/managed/nexus/bin/nexus"),
        facets: [
            InstalledFacet::Cli,
            InstalledFacet::Daemon,
            InstalledFacet::Gateway,
            InstalledFacet::Webconsole,
        ]
        .into_iter()
        .collect(),
        wsl: false,
    }
}

#[tokio::test]
async fn current_version_is_a_locked_noop() {
    let mut port = FakePort::ready("0.1.2", "0.1.2", &[ServiceFacet::Daemon]);
    let result = execute_transaction(&context(), &mut port, false).await;

    assert_eq!(result.report.status, UpdateStatus::Current);
    assert_eq!(result.exit_code, 0);
    assert_eq!(port.calls, ["current", "lock:unknown", "target", "receipt"]);
}

#[tokio::test]
async fn check_reports_available_without_mutating() {
    let mut port = FakePort::ready("0.1.2", "0.1.3", &[ServiceFacet::Daemon]);
    let result = execute_transaction(&context(), &mut port, true).await;

    assert_eq!(result.report.status, UpdateStatus::Available);
    assert_eq!(result.exit_code, 10);
    assert!(!port.calls.iter().any(|call| call.starts_with("install:")));
}

#[tokio::test]
async fn success_restores_only_running_services_in_dependency_order() {
    let mut port = FakePort::ready(
        "0.1.2",
        "0.1.3",
        &[ServiceFacet::Webconsole, ServiceFacet::Daemon],
    );
    let result = execute_transaction(&context(), &mut port, false).await;

    assert_eq!(result.report.status, UpdateStatus::Updated);
    assert_eq!(result.exit_code, 0);
    let restores = port
        .calls
        .iter()
        .filter(|call| call.starts_with("restore:"))
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(restores, ["restore:daemon", "restore:webconsole"]);
    assert!(!port.calls.contains(&"restore:gateway".into()));
}

#[tokio::test]
async fn health_failure_rolls_back_exactly_and_restores_prior_state() {
    let mut port = FakePort::ready(
        "0.1.2",
        "0.1.3",
        &[ServiceFacet::Daemon, ServiceFacet::Gateway],
    )
    .fail_at("health:gateway", "gateway unhealthy");
    let result = execute_transaction(&context(), &mut port, false).await;

    assert_eq!(result.report.status, UpdateStatus::RolledBack);
    assert_eq!(result.exit_code, 1);
    assert!(result.report.rollback.attempted);
    assert!(result.report.rollback.succeeded);
    assert!(port.calls.contains(&"rollback:0.1.2".into()));
    assert_eq!(
        port.calls
            .iter()
            .filter(|call| call.as_str() == "restore:daemon")
            .count(),
        2
    );
}

#[tokio::test]
async fn rollback_failure_is_actionable_and_receipt_is_redacted() {
    let mut port = FakePort::ready("0.1.2", "0.1.3", &[ServiceFacet::Daemon])
        .fail_at("verify:0.1.3", "token=npm_secret")
        .fail_at("rollback:0.1.2", "registry password leaked");
    let result = execute_transaction(&context(), &mut port, false).await;

    assert_eq!(result.report.status, UpdateStatus::Failed);
    assert_eq!(result.exit_code, 1);
    let error = result.report.error.expect("actionable error");
    assert_eq!(error.recovery_command.as_deref(), Some("recover 0.1.2"));
    let receipt = port.receipts.last().expect("settled receipt");
    assert!(!receipt.contains("npm_secret"));
    assert!(!receipt.contains("password leaked"));
}

const SENTINEL: &str = "nxsentinel_7f3c9a";

/// Port error text in shapes a real port can produce: bare token, key=value, URL userinfo,
/// bearer header, and multi-line npm output.
fn hostile(context: &str) -> String {
    format!(
        "{context} {SENTINEL} token={SENTINEL} https://user:{SENTINEL}@registry.example/ \
         Authorization: Bearer {SENTINEL}\nnpm ERR! {SENTINEL}"
    )
}

fn assert_no_sentinel(port: &FakePort, result: &nexus::update::transaction::UpdateOutcome) {
    let json = serde_json::to_string(&result.report).expect("report JSON");
    let text = failure_lines(&result.report).join("\n");
    assert!(!json.contains(SENTINEL), "{json}");
    assert!(!text.contains(SENTINEL), "{text}");
    for receipt in &port.receipts {
        assert!(!receipt.contains(SENTINEL), "{receipt}");
    }
}

fn cause_of(result: &nexus::update::transaction::UpdateOutcome) -> UpdateFailure {
    result
        .report
        .error
        .as_ref()
        .and_then(|error| error.cause.clone())
        .expect("first cause")
}

#[tokio::test]
async fn install_failure_keeps_a_typed_first_cause() {
    let mut port = FakePort::ready("0.1.2", "0.1.3", &[ServiceFacet::Daemon])
        .fail_at("install:0.1.3", &hostile("npm install failed"));
    let result = execute_transaction(&context(), &mut port, false).await;

    assert_eq!(result.report.status, UpdateStatus::Failed);
    assert_eq!(result.exit_code, 1);
    let error = result.report.error.clone().expect("error");
    assert_eq!(error.code, "INSTALL_FAILED");
    assert_eq!(error.recovery_command.as_deref(), Some("recover 0.1.2"));
    assert_eq!(
        cause_of(&result),
        UpdateFailure::new(UpdateStage::Install, None)
    );
    assert!(!result.report.rollback.attempted);
    assert_no_sentinel(&port, &result);
}

#[tokio::test]
async fn each_forward_stage_survives_a_successful_rollback() {
    let cases = [
        ("verify:0.1.3", UpdateStage::VerifyInstallation, None),
        ("rewrite", UpdateStage::RewriteServices, None),
        (
            "restore:daemon",
            UpdateStage::RestoreService,
            Some(ServiceFacet::Daemon),
        ),
        (
            "health:daemon",
            UpdateStage::VerifyService,
            Some(ServiceFacet::Daemon),
        ),
        (
            "restore:gateway",
            UpdateStage::RestoreService,
            Some(ServiceFacet::Gateway),
        ),
        (
            "health:gateway",
            UpdateStage::VerifyService,
            Some(ServiceFacet::Gateway),
        ),
    ];
    for (operation, stage, service) in cases {
        let mut port = FakePort::ready(
            "0.1.2",
            "0.1.3",
            &[ServiceFacet::Daemon, ServiceFacet::Gateway],
        )
        .fail_at(operation, &hostile(operation));
        let result = execute_transaction(&context(), &mut port, false).await;

        assert_eq!(
            result.report.status,
            UpdateStatus::RolledBack,
            "{operation}"
        );
        assert_eq!(result.exit_code, 1, "{operation}");
        let error = result.report.error.clone().expect("error");
        assert_eq!(error.code, "POST_INSTALL_HEALTH_FAILED", "{operation}");
        assert_eq!(error.failed_facet, service, "{operation}");
        assert_eq!(error.recovery_command.as_deref(), Some("recover 0.1.2"));
        assert_eq!(
            cause_of(&result),
            UpdateFailure::new(stage, service),
            "{operation}"
        );
        assert!(result.report.rollback.succeeded, "{operation}");
        assert_eq!(result.report.rollback.failure, None, "{operation}");

        let lines = failure_lines(&result.report);
        assert!(lines
            .iter()
            .any(|line| line.starts_with(&format!("cause: {stage}"))));
        assert!(lines.contains(&"rollback: succeeded; restored 0.1.2".to_owned()));
        assert_no_sentinel(&port, &result);
    }
}

#[tokio::test]
async fn failed_rollback_never_replaces_the_first_cause() {
    let mut port = FakePort::ready(
        "0.1.2",
        "0.1.3",
        &[ServiceFacet::Daemon, ServiceFacet::Gateway],
    )
    .fail_at("health:gateway", &hostile("gateway unhealthy"))
    .fail_at("rollback:0.1.2", &hostile("rollback install"));
    let result = execute_transaction(&context(), &mut port, false).await;

    assert_eq!(result.report.status, UpdateStatus::Failed);
    assert_eq!(result.exit_code, 1);
    let error = result.report.error.clone().expect("error");
    assert_eq!(error.code, "ROLLBACK_FAILED");
    assert_eq!(error.failed_facet, Some(ServiceFacet::Gateway));
    assert_eq!(error.recovery_command.as_deref(), Some("recover 0.1.2"));
    assert_eq!(
        cause_of(&result),
        UpdateFailure::new(UpdateStage::VerifyService, Some(ServiceFacet::Gateway))
    );
    assert!(result.report.rollback.attempted);
    assert!(!result.report.rollback.succeeded);
    assert_eq!(
        result.report.rollback.failure,
        Some(UpdateFailure::new(UpdateStage::Install, None))
    );
    let lines = failure_lines(&result.report);
    assert_eq!(
        lines,
        [
            "error: the update and automatic rollback failed; run the recovery command",
            "cause: verify_service (gateway): gateway did not report healthy after restart",
            "rollback: failed at install: the package manager did not install the requested version",
            "recovery: recover 0.1.2",
        ]
    );
    let receipt: serde_json::Value =
        serde_json::from_str(port.receipts.last().expect("receipt")).expect("receipt JSON");
    assert_eq!(receipt["error"]["cause"]["stage"], "verify_service");
    assert_eq!(receipt["error"]["cause"]["service"], "gateway");
    assert_eq!(receipt["rollback"]["failure"]["stage"], "install");
    assert_no_sentinel(&port, &result);
}

#[tokio::test]
async fn rollback_service_failure_is_reported_separately() {
    let mut port = FakePort::ready("0.1.2", "0.1.3", &[ServiceFacet::Daemon])
        .fail_at("verify:0.1.3", &hostile("verify"));
    // First restore:daemon happens only during rollback because verification fails first.
    port = port.fail_at("restore:daemon", &hostile("rollback restore"));
    let result = execute_transaction(&context(), &mut port, false).await;

    assert_eq!(result.report.status, UpdateStatus::Failed);
    assert_eq!(
        cause_of(&result),
        UpdateFailure::new(UpdateStage::VerifyInstallation, None)
    );
    assert_eq!(result.report.error.as_ref().unwrap().failed_facet, None);
    assert_eq!(
        result.report.rollback.failure,
        Some(UpdateFailure::new(
            UpdateStage::RestoreService,
            Some(ServiceFacet::Daemon)
        ))
    );
    assert_no_sentinel(&port, &result);
}

#[tokio::test]
async fn success_and_check_reports_do_not_gain_failure_fields() {
    let mut port = FakePort::ready("0.1.2", "0.1.3", &[ServiceFacet::Daemon]);
    let result = execute_transaction(&context(), &mut port, false).await;
    let json: serde_json::Value =
        serde_json::from_str(port.receipts.last().expect("receipt")).expect("receipt JSON");
    assert_eq!(result.report.status, UpdateStatus::Updated);
    assert!(json.get("error").is_none());
    assert_eq!(
        json["rollback"],
        serde_json::json!({"attempted": false, "succeeded": false})
    );
    assert!(failure_lines(&result.report).is_empty());

    let mut port = FakePort::ready("0.1.2", "0.1.3", &[ServiceFacet::Daemon]);
    let result = execute_transaction(&context(), &mut port, true).await;
    assert_eq!(result.report.status, UpdateStatus::Available);
    let json: serde_json::Value =
        serde_json::from_str(port.receipts.last().expect("receipt")).expect("receipt JSON");
    assert!(json.get("error").is_none());
    assert_eq!(
        json["rollback"],
        serde_json::json!({"attempted": false, "succeeded": false})
    );
}
