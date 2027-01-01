//! Installation-aware Nexus update command.

use std::process::ExitCode;

use clap::Args;

use crate::update::install_context::{detect_install_context, InstallMethod};
use crate::update::system::execute_system_update;
use crate::update::transaction::{failure_lines, UpdateErrorReport, UpdateReport, UpdateStatus};

#[derive(Args, Debug, Clone, PartialEq, Eq)]
pub struct UpdateArgs {
    /// Check for an update without changing the installation.
    #[arg(long)]
    pub check: bool,
}

pub async fn run(args: UpdateArgs, json: bool) -> ExitCode {
    if let Err(error) = crate::daemon::lifecycle::ensure_operator_supervision() {
        return render_initial_error("OPERATOR_ONLY", &error.to_string(), json);
    }
    let context = match detect_install_context() {
        Ok(context) => context,
        Err(error) => {
            return render_initial_error("INSTALL_CONTEXT_INVALID", &error.to_string(), json)
        }
    };
    if context.method == InstallMethod::Application {
        let Some(app) = context.launcher_path else {
            return render_initial_error(
                "INSTALL_CONTEXT_INVALID",
                "missing application updater",
                json,
            );
        };
        let flag = if args.check {
            "--nexus-update-check"
        } else {
            "--nexus-update"
        };
        let launched = std::process::Command::new(&app)
            .current_dir(app.parent().expect("verified application directory"))
            .arg(flag)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn();
        if let Err(error) = launched {
            return render_initial_error("UPDATER_START_FAILED", &error.to_string(), json);
        }
        if json {
            println!(
                "{}",
                serde_json::json!({"status":"delegated", "checkOnly":args.check})
            );
        } else {
            println!("Check the application window for updates to the app and Nexus.");
        }
        return ExitCode::SUCCESS;
    }
    if matches!(
        context.method,
        InstallMethod::Manual | InstallMethod::Development
    ) {
        return render_initial_error(
            "UNMANAGED_INSTALL",
            "automatic update requires an npm or Cargo installation; use the package manager that installed Nexus",
            json,
        );
    }

    let started = std::time::Instant::now();
    let nexus_home = nexus_common::resolve_nexus_home();
    let node = std::env::var("HOSTNAME").unwrap_or_else(|_| "local".into());
    let trace_id = nexus_common::new_trace_id();
    let mut start_rec = nexus_common::StructuredLogRecord::new(
        nexus_common::LogLevel::Info,
        "installer",
        "install.step.start",
        format!("starting nexus update (check={})", args.check),
        &node,
    );
    start_rec.trace_id = Some(trace_id.clone());
    start_rec.data = Some(serde_json::json!({
        "check_only": args.check,
        "method": format!("{:?}", context.method),
    }));
    let _ = nexus_store::logs_db::append_emergency_spool(&nexus_home, "installer", &[start_rec]);

    let result = execute_system_update(&context, args.check).await;
    let is_ok = matches!(
        result.report.status,
        UpdateStatus::Current | UpdateStatus::Available | UpdateStatus::Updated
    );
    let mut done_rec = nexus_common::StructuredLogRecord::new(
        if is_ok {
            nexus_common::LogLevel::Info
        } else {
            nexus_common::LogLevel::Error
        },
        "installer",
        if is_ok {
            "install.step.ok"
        } else {
            "install.step.fail"
        },
        format!(
            "nexus update finished with status {:?} (current={} target={})",
            result.report.status,
            result.report.current_version,
            result.report.target_version.as_deref().unwrap_or("none")
        ),
        &node,
    );
    done_rec.trace_id = Some(trace_id);
    done_rec.duration_ms = Some(started.elapsed().as_millis() as i64);
    done_rec.outcome = Some(if is_ok {
        nexus_common::LogOutcome::Ok
    } else {
        nexus_common::LogOutcome::Fail
    });
    if let Some(err) = result.report.error.as_ref() {
        done_rec.error = Some(nexus_common::LogErrorDetail {
            kind: "update_error".into(),
            code: Some(err.code.clone()),
            message: err.message.clone(),
            exit_code: Some(i32::from(result.exit_code)),
            signal: None,
            http_status: None,
            stderr_tail: None,
            cause: err.cause.as_ref().map(|c| format!("{c:?}")),
        });
    }
    let _ = nexus_store::logs_db::append_emergency_spool(&nexus_home, "installer", &[done_rec]);
    render_report(&result.report, result.exit_code, json)
}

fn render_report(report: &UpdateReport, exit_code: u8, json: bool) -> ExitCode {
    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(report).unwrap_or_else(|_| "{}".into())
        );
    } else {
        match report.status {
            UpdateStatus::Current => println!("Nexus {} is current", report.current_version),
            UpdateStatus::Available => println!(
                "Nexus update available: {} -> {}",
                report.current_version,
                report.target_version.as_deref().unwrap_or("unknown")
            ),
            UpdateStatus::Updated => println!(
                "Nexus updated: {} -> {}",
                report.current_version,
                report.target_version.as_deref().unwrap_or("unknown")
            ),
            UpdateStatus::RolledBack | UpdateStatus::Failed => {
                for line in failure_lines(report) {
                    eprintln!("{line}");
                }
            }
        }
    }
    ExitCode::from(exit_code)
}

fn render_initial_error(code: &str, message: &str, json: bool) -> ExitCode {
    if json {
        println!(
            "{}",
            serde_json::json!({
                "version": 1,
                "status": "failed",
                "error": UpdateErrorReport {
                    code: code.into(),
                    message: message.into(),
                    failed_facet: None,
                    log_path: None,
                    recovery_command: None,
                    cause: None,
                }
            })
        );
    } else {
        eprintln!("error: {message}");
    }
    ExitCode::from(1)
}
