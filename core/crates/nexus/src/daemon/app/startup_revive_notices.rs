//! Startup-revive status reporting and candidate merge helpers (strictly harness-name-free).

use std::collections::{HashMap, HashSet};

use nexus_contracts::{
    RuntimeSupervisionState as Health, StartupReviveCandidateSummary, StartupReviveStatus,
};
use nexus_store::repos::{
    StartupReviveCandidate, StartupReviveCandidateState as CState,
    StartupReviveNoticeStatus as NStatus, StartupReviveOperatorStopped, StartupReviveState,
};

use super::startup_revive::STARTUP_REVIVE_DEGRADED_PLAN_CAPTURE_FAILED;
use super::*;

impl AppState {
    pub async fn startup_revive_status(&self) -> Option<StartupReviveStatus> {
        if self.is_startup_revive_degraded() {
            let boot_epoch = self
                .startup_revive
                .inner
                .lock()
                .unwrap()
                .degraded_boot_epoch
                .clone()
                .unwrap_or_default();
            return Some(StartupReviveStatus {
                boot_epoch,
                enabled: self.startup_revive.enabled,
                degraded_reason: Some(STARTUP_REVIVE_DEGRADED_PLAN_CAPTURE_FAILED.into()),
                pending: 0,
                in_progress: 0,
                respawned: 0,
                adopted: 0,
                skipped: 0,
                failed: 0,
                notice_pending: 0,
                candidates: Vec::new(),
            });
        }
        let plan = self.ds().startup_revive_state().await.ok()??;
        let mut s = StartupReviveStatus {
            boot_epoch: plan.boot_epoch,
            enabled: self.startup_revive.enabled,
            degraded_reason: None,
            pending: 0,
            in_progress: 0,
            respawned: 0,
            adopted: 0,
            skipped: 0,
            failed: 0,
            notice_pending: 0,
            candidates: Vec::with_capacity(plan.candidates.len()),
        };
        for c in plan.candidates {
            *match c.state {
                CState::Pending => &mut s.pending,
                CState::InProgress => &mut s.in_progress,
                CState::Respawned => &mut s.respawned,
                CState::Adopted => &mut s.adopted,
                CState::Skipped => &mut s.skipped,
                CState::Failed => &mut s.failed,
            } += 1;
            s.notice_pending += u32::from(c.notice_status == NStatus::Pending);
            s.candidates.push(StartupReviveCandidateSummary {
                runtime_id: c.runtime_id,
                agent_id: c.agent_id,
                state: c.state.as_str().into(),
                attempts: c.attempts,
                notice_status: c.notice_status.as_str().into(),
                reason_code: c.reason_code,
            });
        }
        Some(s)
    }
}

pub(super) fn merge_candidates(
    existing: Option<&StartupReviveState>,
    live_runtimes: &[AgentRuntimeRow],
    stopped: &StartupReviveOperatorStopped,
    eligible: &HashMap<String, bool>,
    is_boot: bool,
    enabled: bool,
    now_ms: i64,
    crash_loop_window_ms: u64,
) -> Vec<StartupReviveCandidate> {
    let (mut out, mut seen_rt, mut seen_ag) = (Vec::new(), HashSet::new(), HashSet::new());
    // The inventory is newest-first. A replacement invalidates old supervision without
    // allowing its historical cap/report to claim the new runtime's owner slot.
    let mut selected = HashMap::new();
    for r in live_runtimes {
        if !r.agent_id.is_empty() {
            selected
                .entry(r.agent_id.as_str())
                .or_insert(r.runtime_id.as_str());
        }
    }
    for e in existing.into_iter().flat_map(|p| &p.candidates) {
        if e.state == CState::Skipped
            && e.supervision.is_none()
            && !matches!(
                e.reason_code.as_deref(),
                Some("operator_stopped" | "disabled_by_config")
            )
        {
            continue;
        }
        if !seen_rt.insert(e.runtime_id.clone()) {
            continue;
        }
        let mut c = e.clone();
        let replaced = c.reason_code.as_deref() == Some("replaced")
            || selected
                .get(c.agent_id.as_str())
                .is_some_and(|rid| *rid != c.runtime_id);
        let stopped_now = stopped.contains(&c.runtime_id, &c.agent_id);
        let eligible_now =
            c.agent_id.is_empty() || eligible.get(&c.agent_id).copied().unwrap_or(false);
        if replaced {
            c.state = CState::Skipped;
            c.reason_code = Some("replaced".into());
        } else {
            if !c.agent_id.is_empty() && !seen_ag.insert(c.agent_id.clone()) {
                continue;
            }
            if stopped_now {
                c.state = CState::Skipped;
                c.reason_code = Some("operator_stopped".into());
            } else if !eligible_now {
                c.state = CState::Skipped;
                c.reason_code = Some("agent_disabled_or_dead".into());
            } else if is_boot && c.state != CState::Failed {
                let eligible_skip = c.state != CState::Skipped
                    || c.reason_code.as_deref() == Some("disabled_by_config");
                if eligible_skip && enabled {
                    // Respawned certifies the supervisor's native stability interval.
                    // Adopted certifies stability once it has stayed Watching across the
                    // crash-loop window; freshly-adopted runtimes still preserve prior
                    // failures across reboot instead of granting a fresh crash-loop budget.
                    let adopted_stable = c.state == CState::Adopted
                        && c.supervision.as_ref().is_some_and(|s| {
                            s.report.state == Health::Watching
                                && now_ms.saturating_sub(s.report.updated_at_ms)
                                    >= i64::try_from(crash_loop_window_ms).unwrap_or(i64::MAX)
                        });
                    if c.state == CState::Respawned || adopted_stable {
                        c.attempts = 0;
                    }
                    c.state = CState::Pending;
                    c.notice_status = NStatus::None;
                } else if eligible_skip && !enabled {
                    c.state = CState::Skipped;
                    c.notice_status = NStatus::None;
                    c.reason_code = Some("disabled_by_config".into());
                }
            }
        }
        // Failed caps, deadlines and identity survive config toggles and boot capture.
        out.push(c);
    }
    for rt in live_runtimes {
        let Some(transport) = rt.transport.as_deref() else {
            continue;
        };
        if stopped.contains(&rt.runtime_id, &rt.agent_id)
            || (!rt.agent_id.is_empty() && !eligible.get(&rt.agent_id).copied().unwrap_or(false))
            || !seen_rt.insert(rt.runtime_id.clone())
            || (!rt.agent_id.is_empty() && !seen_ag.insert(rt.agent_id.clone()))
        {
            continue;
        }
        out.push(StartupReviveCandidate {
            runtime_id: rt.runtime_id.clone(),
            agent_id: rt.agent_id.clone(),
            session_id: rt.runtime_id.clone(),
            harness: rt.harness.clone(),
            transport: transport.into(),
            state: if is_boot && !enabled {
                CState::Skipped
            } else {
                CState::Pending
            },
            attempts: 0,
            notice_status: NStatus::None,
            reason_code: if is_boot && !enabled {
                Some("disabled_by_config".into())
            } else {
                None
            },
            supervision: None,
        });
    }
    out
}
