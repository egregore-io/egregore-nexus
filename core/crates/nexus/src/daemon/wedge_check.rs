//! Separate, evidence-backed wedge check (T-1147).
//!
//! A silence threshold NEVER diagnoses an agent as "wedged" on its own. Instead, passing the
//! threshold triggers an evidence-gathering check:
//! - is the process alive
//! - is the harness accepting input
//! - is the transcript or proxy showing progress
//! - is a background task or subagent still running
//!
//! Only when that evidence positively confirms a wedge do we report `ConfirmedWedged` (with the
//! evidence attached). Until then, we report only the plain fact (`"no activity for N min"`),
//! with no diagnosis.

use serde::{Deserialize, Serialize};

/// Default silence threshold (5 minutes) that triggers evidence gathering while busy/pending.
pub const DEFAULT_WEDGE_CHECK_THRESHOLD_SECS: u64 = 300;

/// Evidence gathered when an agent sits busy (or with pending work) past the silence threshold.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WedgeEvidence {
    /// Seconds elapsed since the last observed activity.
    pub no_activity_secs: u64,
    /// Silence threshold in seconds that triggered this check.
    pub threshold_secs: u64,
    /// Whether the underlying harness OS process is alive.
    pub process_alive: bool,
    /// Whether the harness input transport is healthy (`Some(true)`), dead (`Some(false)`),
    /// or not directly probeable (`None`).
    pub accepting_input: Option<bool>,
    /// Whether recent transcript or proxy progress was observed.
    pub transcript_or_proxy_progressing: bool,
    /// Whether a background task/process is currently running.
    pub background_task_running: bool,
    /// Whether a subagent is currently running.
    pub subagent_running: bool,
}

/// Outcome of an evidence-backed wedge check.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WedgeCheckOutcome {
    /// Below threshold, or evidence shows active progress / background / subagent work.
    Active,
    /// Past threshold with no confirming failure evidence: report plain fact only, no diagnosis.
    NoActivityObserved {
        elapsed_secs: u64,
        summary: String,
        evidence: WedgeEvidence,
    },
    /// Evidence positively confirms the session is wedged (process dead or input transport dead
    /// with zero progress/background/subagent activity).
    ConfirmedWedged {
        elapsed_secs: u64,
        summary: String,
        evidence: WedgeEvidence,
    },
}

/// Format elapsed silence as a plain, non-diagnostic fact (e.g. `"no activity for 12 min"`).
pub fn format_no_activity_fact(elapsed_secs: u64) -> String {
    if elapsed_secs >= 60 {
        let mins = elapsed_secs / 60;
        format!("no activity for {mins} min")
    } else {
        format!("no activity for {elapsed_secs} s")
    }
}

/// Evaluate collected [`WedgeEvidence`] without diagnosing on threshold alone.
pub fn evaluate_wedge_check(evidence: WedgeEvidence) -> WedgeCheckOutcome {
    if evidence.no_activity_secs < evidence.threshold_secs {
        return WedgeCheckOutcome::Active;
    }
    if evidence.transcript_or_proxy_progressing
        || evidence.background_task_running
        || evidence.subagent_running
    {
        return WedgeCheckOutcome::Active;
    }
    let elapsed_secs = evidence.no_activity_secs;
    let fact = format_no_activity_fact(elapsed_secs);
    let confirmed_failure =
        !evidence.process_alive || matches!(evidence.accepting_input, Some(false));
    if confirmed_failure {
        let detail = if !evidence.process_alive {
            "process not alive"
        } else {
            "harness not accepting input"
        };
        WedgeCheckOutcome::ConfirmedWedged {
            elapsed_secs,
            summary: format!("wedged ({detail}; {fact})"),
            evidence,
        }
    } else {
        WedgeCheckOutcome::NoActivityObserved {
            elapsed_secs,
            summary: fact,
            evidence,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn threshold_alone_never_diagnoses_wedged() {
        let ev = WedgeEvidence {
            no_activity_secs: 720,
            threshold_secs: DEFAULT_WEDGE_CHECK_THRESHOLD_SECS,
            process_alive: true,
            accepting_input: Some(true),
            transcript_or_proxy_progressing: false,
            background_task_running: false,
            subagent_running: false,
        };
        match evaluate_wedge_check(ev.clone()) {
            WedgeCheckOutcome::NoActivityObserved {
                elapsed_secs,
                summary,
                evidence,
            } => {
                assert_eq!(elapsed_secs, 720);
                assert_eq!(summary, "no activity for 12 min");
                assert_eq!(evidence, ev);
            }
            other => panic!("expected NoActivityObserved, got {other:?}"),
        }
    }

    #[test]
    fn background_or_subagent_or_progress_keeps_active() {
        for (prog, bg, sub) in [
            (true, false, false),
            (false, true, false),
            (false, false, true),
        ] {
            let ev = WedgeEvidence {
                no_activity_secs: 900,
                threshold_secs: 300,
                process_alive: true,
                accepting_input: Some(true),
                transcript_or_proxy_progressing: prog,
                background_task_running: bg,
                subagent_running: sub,
            };
            assert_eq!(evaluate_wedge_check(ev), WedgeCheckOutcome::Active);
        }
    }

    #[test]
    fn confirms_wedged_only_when_evidence_proves_failure() {
        let dead_proc = WedgeEvidence {
            no_activity_secs: 600,
            threshold_secs: 300,
            process_alive: false,
            accepting_input: None,
            transcript_or_proxy_progressing: false,
            background_task_running: false,
            subagent_running: false,
        };
        match evaluate_wedge_check(dead_proc) {
            WedgeCheckOutcome::ConfirmedWedged {
                summary, evidence, ..
            } => {
                assert!(summary.contains("process not alive"));
                assert!(summary.contains("no activity for 10 min"));
                assert!(!evidence.process_alive);
            }
            other => panic!("expected ConfirmedWedged, got {other:?}"),
        }

        let dead_input = WedgeEvidence {
            no_activity_secs: 420,
            threshold_secs: 300,
            process_alive: true,
            accepting_input: Some(false),
            transcript_or_proxy_progressing: false,
            background_task_running: false,
            subagent_running: false,
        };
        match evaluate_wedge_check(dead_input) {
            WedgeCheckOutcome::ConfirmedWedged {
                summary, evidence, ..
            } => {
                assert!(summary.contains("harness not accepting input"));
                assert!(summary.contains("no activity for 7 min"));
                assert_eq!(evidence.accepting_input, Some(false));
            }
            other => panic!("expected ConfirmedWedged, got {other:?}"),
        }
    }
}
