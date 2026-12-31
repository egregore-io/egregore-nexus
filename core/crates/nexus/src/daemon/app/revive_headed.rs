//! Headed revive helpers and concrete two-stage transport split (Phase 1 plan -> Phase 2
//! unpublished spawn outside `LifecycleGate` -> Phase 3 fenced bind under `LifecycleGate`).

use super::observed_adapter::AdapterObservation;
use super::observed_native::NativeObservation;
use super::*;
use crate::daemon::harness_launch::harness_launch_spec;
use crate::daemon::pty_supervisor::{
    SpawnTarget, StaleCodexUpstreamProof, UnpublishedAdoptedMux, UnpublishedCodexAppServer,
    UnpublishedMux, UnpublishedOpenCodePlugin,
};
use crate::daemon::runtime_revive_gate::LifecycleLease;
use nexus_agent::service::{AcpResumeFallback, UnpublishedAcpSession};

/// One selected root is used for BOTH hint capture and actual native load.
/// A positive unsplit row is allowed; conflicting roots are not guessed. An
/// absent root is separately admitted only by the existing cold/no-history path.
fn selected_acp_resume_root(
    row: &SessionRow,
    capsule_root: Option<&str>,
) -> Result<Option<String>, ContractError> {
    let valid = |root: &str| {
        !root.is_empty()
            && root.len() <= 1024
            && !root.chars().any(|c| c.is_whitespace() || c.is_control())
    };
    let legacy = row
        .harness_session_id
        .as_deref()
        .filter(|root| !root.is_empty());
    let capsule = capsule_root.filter(|root| !root.is_empty());
    if legacy.is_some_and(|root| !valid(root))
        || capsule.is_some_and(|root| !valid(root))
        || matches!((legacy, capsule), (Some(left),Some(right)) if left != right)
    {
        return Err(pty_err(
            "ACP resume has conflicting or invalid native roots",
        ));
    }
    Ok(capsule.or(legacy).map(str::to_owned))
}

/// Preserve the existing NULL/legacy-transport self-registration -> ACP fresh
/// open route. Missing native identity grants no right to discard actual or
/// inconclusive model history; it is fresh only with positive no-history proof.
fn rootless_acp_open_allowed(
    row: &SessionRow,
    stored: Option<&nexus_store::types::AgentRuntimeRow>,
    profile: Option<&nexus_agent::adapter::AdapterModelReportingProfile>,
) -> bool {
    use nexus_contracts::{ModelEvidenceSlot, ModelUnknownReason};
    if !row.is_agent() || revive_route(row.transport.as_deref()) != ReviveRoute::Acp {
        return false;
    }
    let Some(stored) = stored else {
        return true;
    };
    if stored.runtime_id != row.session_id.0
        || row.agent_id.as_deref() != Some(stored.agent_id.as_str())
        || stored.harness != harness_from_token(row.agent.as_deref()).as_str()
        || stored.cwd != row.cwd
        || stored.transport != row.transport
    {
        return false;
    }
    if stored.model_report_revision == 0
        && stored.model_report.is_none()
        && stored.model_observer_token.is_none()
        && stored.model_observer_sequence == 0
    {
        return true;
    }
    let (Some(report), Some(profile)) = (stored.model_report.as_ref(), profile) else {
        return false;
    };
    if report.validate().is_err()
        || &report.backend != profile.backend()
        || stored.model_report_revision <= 0
        || report.report_revision != stored.model_report_revision as u64
        || report.observer_active != stored.model_observer_token.is_some()
        || (report.observer_active && stored.model_observer_sequence <= 0)
        || (!report.observer_active && stored.model_observer_sequence != 0)
        || report
            .telemetry
            .as_ref()
            .is_some_and(|telemetry| telemetry.has_observations())
    {
        return false;
    }
    [
        &report.configured,
        &report.turn_selected,
        &report.response_reported,
    ]
    .iter()
    .all(|slot| {
        matches!(
            slot,
            ModelEvidenceSlot::Unknown {
                reason: Some(ModelUnknownReason::AwaitingNativeMetadata),
                ..
            }
        )
    })
}

/// Build an ACP resume model hint ONLY from an explicit user-picked model (T-536).
/// Passively observed `model_report.configured` values and native rollout `turn_context`
/// models are never turned into `CODEX_CONFIG.model` overrides, and a missing/mismatched
/// observed model never refuses resume: the harness's own default applies instead.
fn explicit_acp_resume_model(
    native_root: &str,
    profile: &nexus_agent::adapter::AdapterModelReportingProfile,
    explicit_model: Option<&str>,
) -> Result<Option<nexus_agent::adapter::ResumeConfiguredModel>, ContractError> {
    if !profile.restores_configured_model() {
        return Ok(None);
    }
    let Some(model_id) = explicit_model.map(str::trim).filter(|m| !m.is_empty()) else {
        return Ok(None);
    };
    nexus_agent::adapter::ResumeConfiguredModel::new(native_root.into(), model_id.into())
        .map(Some)
        .map_err(|e| pty_err(&e.to_string()))
}

pub(crate) enum PlanRejection {
    ReadinessHold(&'static str),
    MissingNativeSessionId(ContractError),
    AmbiguousBackendProvenance(String),
    LiveMuxOwnerMissingUpstream(String),
    LiveMuxOwnerUnresponsive(String),
    LiveMuxOwnerUnverified(String),
    Ineligible(ContractError),
}

impl PlanRejection {
    pub(crate) fn reason_code(&self) -> &'static str {
        match self {
            Self::ReadinessHold(reason) => reason,
            Self::MissingNativeSessionId(_) => "missing_native_session_id",
            Self::AmbiguousBackendProvenance(_) => "ambiguous_backend_provenance",
            Self::LiveMuxOwnerMissingUpstream(_) => "mux_owner_missing_upstream",
            Self::LiveMuxOwnerUnresponsive(_) => "mux_owner_unresponsive",
            Self::LiveMuxOwnerUnverified(_) => "mux_owner_unverified",
            Self::Ineligible(_) => "ineligible",
        }
    }
    pub(crate) fn into_contract_error(self) -> ContractError {
        match self {
            Self::ReadinessHold(reason) => pty_err(format!("runtime readiness hold: {reason}")),
            Self::MissingNativeSessionId(e) | Self::Ineligible(e) => e,
            Self::AmbiguousBackendProvenance(message)
            | Self::LiveMuxOwnerMissingUpstream(message)
            | Self::LiveMuxOwnerUnresponsive(message)
            | Self::LiveMuxOwnerUnverified(message) => ContractError {
                code: -32004,
                message,
            },
        }
    }
}

fn format_unresponsive_mux_owner(
    sid: &SessionId,
    socket_path: &str,
    manifest: &nexus_mux::MuxManifest,
    peer_pid: Option<u32>,
    reason: &str,
) -> String {
    let child_pid = manifest
        .child_pid
        .map(|p| p.to_string())
        .unwrap_or_else(|| "<none>".to_owned());
    let scope_unit = manifest.scope_unit.as_deref().unwrap_or("<none>");
    let peer_pid = peer_pid
        .map(|p| p.to_string())
        .unwrap_or_else(|| "<unknown>".to_owned());
    format!(
        "canonical mux socket for session {} has unresponsive live owner (socket_path={}, pid={}, child_pid={}, scope_unit={}, peer_pid={}): {}",
        sid, socket_path, manifest.pid, child_pid, scope_unit, peer_pid, reason
    )
}

fn format_unverified_mux_owner(
    sid: &SessionId,
    socket_path: &str,
    manifest: Option<&nexus_mux::MuxManifest>,
    reason: &str,
) -> String {
    let pid_detail = manifest
        .map(|m| m.pid.to_string())
        .unwrap_or_else(|| "<unknown>".to_owned());
    let scope_detail = manifest
        .and_then(|m| m.scope_unit.as_deref())
        .unwrap_or("<none>");
    format!(
        "canonical mux socket for session {} has unverified live owner (socket_path={}, pid={}, scope_unit={}): {}",
        sid, socket_path, pid_detail, scope_detail, reason
    )
}

#[derive(Debug)]
pub(super) enum SpawnRuntimeError {
    /// Exact unpublished ACP owner was cleaned up and confirmed absent.
    NativeAbsent(ContractError),
    HostConflict(ContractError),
    Other(ContractError),
}

impl SpawnRuntimeError {
    pub(super) fn into_contract_error(self) -> ContractError {
        match self {
            Self::NativeAbsent(err) | Self::HostConflict(err) | Self::Other(err) => err,
        }
    }
}

fn map_pty_spawn_error(err: nexus_pty::PtyError) -> SpawnRuntimeError {
    match err {
        nexus_pty::PtyError::HostAlreadyRunning(msg) => {
            SpawnRuntimeError::HostConflict(pty_err(msg))
        }
        other => SpawnRuntimeError::Other(pty_err(other)),
    }
}

pub(crate) enum EnsureOutcome {
    AlreadyLive,
    Adopted,
    Respawned {
        fallback_reason: Option<&'static str>,
    },
}

struct AcpPublicationIdentity {
    compatibility: SessionRow,
    capsule: Option<nexus_store::repos::IdentitySessionRow>,
    expected_key: Option<String>,
}

pub(crate) struct PlanMeta {
    pub(crate) row: SessionRow,
    pub(crate) kind: HarnessId,
    pub(crate) cwd: String,
    pub(crate) fallback: Option<&'static str>,
    acp_identity: Option<AcpPublicationIdentity>,
    #[cfg(target_os = "linux")]
    pub(super) codex_generation: Option<(u32, u64)>,
    pub(super) mcp_hub: Option<nexus_common::McpHubLaunchConfig>,
    mcp_hub_guard: Option<crate::daemon::mcp_hub_client::IssuedHubTokenGuard>,
}

impl PlanMeta {
    pub(super) fn new(
        row: SessionRow,
        kind: HarnessId,
        cwd: String,
        fallback: Option<&'static str>,
    ) -> Self {
        Self {
            row,
            kind,
            cwd,
            fallback,
            acp_identity: None,
            #[cfg(target_os = "linux")]
            codex_generation: None,
            mcp_hub: None,
            mcp_hub_guard: None,
        }
    }

    pub(super) fn disarm_mcp_hub_guard(&mut self) {
        if let Some(guard) = self.mcp_hub_guard.as_mut() {
            guard.disarm();
        }
    }

    pub(super) async fn revoke_mcp_hub_now(&mut self) {
        if let Some(guard) = self.mcp_hub_guard.as_mut() {
            guard.revoke_now().await;
        }
    }

    fn name(&self) -> &str {
        self.row.name.as_deref().unwrap_or(&self.row.session_id.0)
    }
    fn client_key(&self) -> &str {
        self.row
            .client_key
            .as_deref()
            .unwrap_or(&self.row.session_id.0)
    }
    pub(super) fn agent_id(&self) -> &str {
        self.row.agent_id.as_deref().unwrap_or(self.name())
    }
    pub(super) fn target<'a>(
        &'a self,
        agent_id: &'a str,
        size: portable_pty::PtySize,
    ) -> SpawnTarget<'a> {
        SpawnTarget {
            session: &self.row.session_id,
            agent_id,
            name: Some(self.name()),
            project: &self.row.project,
            client_key: self.client_key(),
            cwd: &self.cwd,
            size,
        }
    }
}

pub(super) enum RevivePlan {
    AlreadyLive,
    Acp(
        PlanMeta,
        nexus_agent::registry::PreparedAdapterFactory,
        Option<AdapterObservation>,
        Option<String>,
        Vec<(String, String)>,
        Option<nexus_agent::adapter::ResumeConfiguredModel>,
        AcpResumeFallback,
        Vec<String>,
        Option<String>,
    ),
    CodexAppServer(
        PlanMeta,
        String,
        String,
        String,
        Vec<std::path::PathBuf>,
        NativeObservation,
        bool,
        Option<std::path::PathBuf>,
        Option<(
            nexus_mux::MuxManifest,
            std::path::PathBuf,
            StaleCodexUpstreamProof,
        )>,
    ),
    OpenCodePlugin(
        PlanMeta,
        String,
        Vec<String>,
        String,
        bool,
        NativeObservation,
    ),
    HeadedPty(PlanMeta, Vec<String>, Option<NativeObservation>),
    AdoptMux(PlanMeta),
}

pub(super) enum UnpublishedRuntime {
    Acp(PlanMeta, UnpublishedAcpSession, Option<AdapterObservation>),
    CodexAppServer(PlanMeta, UnpublishedCodexAppServer, NativeObservation),
    OpenCodePlugin(PlanMeta, UnpublishedOpenCodePlugin, NativeObservation),
    HeadedPty(PlanMeta, UnpublishedMux, Option<NativeObservation>),
    AdoptedMux(PlanMeta, UnpublishedAdoptedMux),
}

pub(crate) const OPERATOR_STOPPED_REVIVE_MESSAGE: &str = "runtime was stopped by operator";
pub(crate) const SUPERVISION_OWNED_REVIVE_MESSAGE: &str =
    "runtime recovery is owned by the durable supervisor";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum EnsureAuthority {
    AutomaticWake,
    ExplicitOperatorResume,
    ExplicitOperatorTakeover,
    /// Exact durable intent revision, consumed by one conditional recovery claim.
    ConditionalRecovery(u64),
}

impl EnsureAuthority {
    pub(crate) fn is_explicit_operator(self) -> bool {
        matches!(
            self,
            Self::ExplicitOperatorResume | Self::ExplicitOperatorTakeover
        )
    }

    pub(crate) fn initial_mint_reason(self) -> nexus_store::repos::MintReason {
        match self {
            Self::ExplicitOperatorTakeover => nexus_store::repos::MintReason::Takeover,
            Self::AutomaticWake | Self::ExplicitOperatorResume | Self::ConditionalRecovery(_) => {
                nexus_store::repos::MintReason::Resume
            }
        }
    }
}

pub(super) enum PublicationFence {
    OrdinaryEnsure {
        revocation_epoch: u64,
        authority: EnsureAuthority,
    },
    Coordinator {
        still_owner: bool,
    },
}

pub(super) enum BindLoss {
    AlreadyLive,
    Ineligible(&'static str),
    LostRace(&'static str),
}

pub(super) enum BindFailure {
    Loser(UnpublishedRuntime, BindLoss),
    Error(Option<UnpublishedRuntime>, ContractError),
}

impl UnpublishedRuntime {
    fn meta(&self) -> &PlanMeta {
        match self {
            Self::Acp(m, _, _)
            | Self::CodexAppServer(m, _, _)
            | Self::OpenCodePlugin(m, _, _)
            | Self::HeadedPty(m, _, _)
            | Self::AdoptedMux(m, _) => m,
        }
    }

    pub(super) async fn dispose_loser(self) {
        match self {
            Self::Acp(mut m, u, _) => {
                u.dispose_loser().await;
                m.revoke_mcp_hub_now().await;
            }
            Self::CodexAppServer(mut m, u, _) => {
                u.dispose_loser().await;
                m.revoke_mcp_hub_now().await;
            }
            Self::OpenCodePlugin(mut m, u, _) => {
                u.dispose_loser();
                m.revoke_mcp_hub_now().await;
            }
            Self::HeadedPty(mut m, u, _) => {
                u.dispose_loser();
                m.revoke_mcp_hub_now().await;
            }
            Self::AdoptedMux(mut m, u) => {
                u.dispose_loser();
                m.revoke_mcp_hub_now().await;
            }
        }
    }
}

fn pty_err(e: impl std::fmt::Display) -> ContractError {
    ContractError {
        code: -32004,
        message: e.to_string(),
    }
}

pub(super) fn derive_codex_state_dir_from_socket<'a>(
    codex_sock: &'a std::path::Path,
    sid: &SessionId,
) -> Option<&'a std::path::Path> {
    let parent = codex_sock.parent()?;
    if nexus_harness_codex::is_shared_app_server_dir(parent) {
        return parent.parent();
    }
    if parent.file_name() == Some(std::ffi::OsStr::new(sid.0.as_str())) {
        let sessions_dir = parent.parent()?;
        if sessions_dir.file_name() == Some(std::ffi::OsStr::new("codex-sessions")) {
            return sessions_dir.parent();
        }
    }
    None
}

impl AppState {
    /// Inspect native ownership without creating a model turn, opening a native session, or
    /// preparing a launch plan. Missing managers and uncertain external owners remain unverified.
    pub(super) async fn recovery_native_status(
        &self,
        row: &SessionRow,
        confirmed_absent: bool,
    ) -> Result<nexus_contracts::RecoveryStatus, ContractError> {
        let sid = &row.session_id;
        if row.transport.as_deref() == Some("acp") {
            return Ok(
                match self
                    .agent_concrete
                    .as_ref()
                    .map(|agent| agent.native_owner_alive(sid))
                {
                    Some(Some(true)) => nexus_contracts::RecoveryStatus::Running,
                    Some(Some(false)) => nexus_contracts::RecoveryStatus::Exited,
                    Some(None)
                        if confirmed_absent
                            && self.agent_concrete.as_ref().is_some_and(|agent| !agent.has_session(sid)) =>
                    {
                        nexus_contracts::RecoveryStatus::Exited
                    }
                    _ => nexus_contracts::RecoveryStatus::Unverified,
                },
            );
        }
        if !matches!(
            revive_route(row.transport.as_deref()),
            ReviveRoute::Pty | ReviveRoute::CodexAppServer | ReviveRoute::OpenCodePlugin
        ) {
            return Ok(nexus_contracts::RecoveryStatus::Unverified);
        }
        let Some(supervisor) = &self.pty else {
            return Ok(nexus_contracts::RecoveryStatus::Unverified);
        };
        if supervisor.bound_harness_alive(sid) == Some(true) {
            return Ok(nexus_contracts::RecoveryStatus::Running);
        }
        match supervisor.probe_mux_owner(sid).await {
            nexus_mux::MuxOwnerProbe::LiveVerified { .. } => {
                return Ok(nexus_contracts::RecoveryStatus::Running)
            }
            nexus_mux::MuxOwnerProbe::LiveUnresponsive { .. }
            | nexus_mux::MuxOwnerProbe::LiveUnverified { .. } => {
                return Ok(nexus_contracts::RecoveryStatus::Unverified)
            }
            nexus_mux::MuxOwnerProbe::NoOwner { .. } => {}
        }
        // An upstream owner may outlive its mux viewer. A failed probe is not native absence.
        if revive_route(row.transport.as_deref()) == ReviveRoute::CodexAppServer {
            let (socket, _) = self.codex_upstream_socket_and_pid(sid).await?;
            match nexus_harness_codex::CodexAppServer::probe_socket_state_with_peer_pid(&socket)
                .await
                .0
            {
                nexus_harness_codex::SocketProbeState::Live => {
                    return Ok(nexus_contracts::RecoveryStatus::Running)
                }
                nexus_harness_codex::SocketProbeState::AbsentOrRefused => {}
                _ => return Ok(nexus_contracts::RecoveryStatus::Unverified),
            }
        }
        Ok(nexus_contracts::RecoveryStatus::Exited)
    }

    pub(super) async fn find_identity_capsule(
        &self,
        sid: &SessionId,
    ) -> Result<Option<nexus_store::repos::IdentitySessionRow>, ContractError> {
        if !self.store.has_split_authority() {
            return Ok(None);
        }
        IdentitySessions::new(&self.store)
            .find(&sid.0)
            .await
            .map_err(|e| e.to_contract_error())
    }

    pub(crate) async fn is_operator_stopped_revive_error(
        &self,
        err: &ContractError,
        rid: &str,
        aid: Option<&str>,
    ) -> bool {
        err.message == OPERATOR_STOPPED_REVIVE_MESSAGE
            || err.message == "runtime was stopped by operator during revive"
            || self.is_stopped(rid, aid.unwrap_or_default()).await
    }

    /// True when an automatic wake refusal must preserve pending mail without counting a revive
    /// failure or tombstoning the delivery (operator stop or continuous-supervision ownership).
    pub(crate) async fn is_non_terminal_revive_hold_error(
        &self,
        err: &ContractError,
        rid: &str,
        aid: Option<&str>,
    ) -> bool {
        err.message == SUPERVISION_OWNED_REVIVE_MESSAGE
            || err.message.starts_with(
                crate::daemon::external_holder::EXTERNAL_HOLDER_INTERACTIVE_HOLD_MESSAGE,
            )
            || self.is_operator_stopped_revive_error(err, rid, aid).await
    }

    /// Explicit operator takeover (T-1864): safely stop any non-Nexus process holding this
    /// session's native conversation, clear active holder state, and revive inside Nexus.
    pub async fn takeover_and_revive_session(
        &self,
        session_id: &SessionId,
    ) -> Result<nexus_contracts::SpawnResponse, ContractError> {
        let row = Sessions::new(&self.store)
            .find_by_session_id(session_id)
            .await
            .map_err(|e| e.to_contract_error())?
            .ok_or_else(|| ContractError {
                code: -32004,
                message: format!("session {} not found for takeover", session_id),
            })?;
        let harness = row.agent.as_deref().unwrap_or("claude");
        crate::daemon::external_holder::resolve_external_holders_before_revive(
            self, &row, harness, true,
        )
        .await?;
        let signing_handled = std::sync::atomic::AtomicBool::new(false);
        let spawned = self
            .resume_registered_session_with_authority_tracked(
                session_id,
                None,
                EnsureAuthority::ExplicitOperatorTakeover,
                Some(&signing_handled),
            )
            .await?;
        // Published replacements already signed their actual launch key. For
        // unhandled paths such as AlreadyLive, delegate directly to
        // `ensure_signed_session_mint` so ticket checks and lookup-error policy match.
        if !signing_handled.load(std::sync::atomic::Ordering::SeqCst) {
            if let Some(agent_id) = row.agent_id.as_deref().filter(|s| !s.trim().is_empty()) {
                let mint_client_key = row
                    .client_key
                    .as_deref()
                    .filter(|k| !k.starts_with("sha256:"))
                    .unwrap_or("");
                self.ensure_signed_session_mint(
                    &session_id.0,
                    agent_id,
                    harness,
                    mint_client_key,
                    Some(nexus_store::repos::MintReason::Takeover),
                )
                .await
                .map_err(|e| e.to_contract_error())?;
            }
        }
        Ok(spawned)
    }

    /// Mirror `respawn_pending_agents`: preserve mail for degraded sessions (`not_responding` /
    /// `needs_setup`) and route daemon-owned continuous-supervision transports exclusively through
    /// the durable supervisor so incoming wakes never accumulate secondary `pending_respawn_backoff`
    /// failures or tombstone pending deliveries.
    pub(crate) async fn handle_supervision_owned_wake(&self, row: &SessionRow) -> bool {
        if matches!(
            row.presence.as_deref(),
            Some("not_responding") | Some("needs_setup")
        ) {
            tracing::debug!(
                target: "nexus::revive",
                session = %row.session_id,
                presence = ?row.presence,
                "preserving pending mail on degraded session until operator or supervision recovery"
            );
            return true;
        }
        if row.presence.as_deref() == Some("quota_exhausted") {
            if crate::daemon::quota_exhausted::has_active_timed_reset(&row.session_id)
                || crate::daemon::quota_exhausted::is_externally_owned(&row.session_id)
            {
                tracing::debug!(
                    target: "nexus::revive",
                    session = %row.session_id,
                    "preserving pending mail while quota_exhausted reset or external recovery owns hold"
                );
                return true;
            }
            // No known reset time (untimed error or legacy row from an older version):
            // try the agent again on the next message instead of holding it forever.
            // If clear_for_next_message_retry refuses to lift (for example, an overdue
            // external hold before boot reconciliation runs), preserve pending mail.
            let cleared =
                crate::daemon::quota_exhausted::clear_for_next_message_retry(self, &row.session_id)
                    .await;
            return !cleared;
        }
        false
    }

    pub(crate) async fn ensure_via_two_stage(
        &self,
        row: SessionRow,
        requested_key: Option<&str>,
        authority: EnsureAuthority,
    ) -> Result<(SessionId, EnsureOutcome), ContractError> {
        self.ensure_via_two_stage_with_queue_wait_tracked(row, requested_key, authority, None, None)
            .await
    }

    pub(crate) async fn ensure_via_two_stage_tracked(
        &self,
        row: SessionRow,
        requested_key: Option<&str>,
        authority: EnsureAuthority,
        signing_handled: Option<&std::sync::atomic::AtomicBool>,
    ) -> Result<(SessionId, EnsureOutcome), ContractError> {
        self.ensure_via_two_stage_with_queue_wait_tracked(
            row,
            requested_key,
            authority,
            None,
            signing_handled,
        )
        .await
    }

    pub(crate) async fn ensure_via_two_stage_with_queue_wait(
        &self,
        row: SessionRow,
        requested_key: Option<&str>,
        authority: EnsureAuthority,
        queue_wait_ms: Option<std::sync::Arc<std::sync::atomic::AtomicU64>>,
    ) -> Result<(SessionId, EnsureOutcome), ContractError> {
        self.ensure_via_two_stage_with_queue_wait_tracked(
            row,
            requested_key,
            authority,
            queue_wait_ms,
            None,
        )
        .await
    }

    pub(crate) async fn ensure_via_two_stage_with_queue_wait_tracked(
        &self,
        row: SessionRow,
        requested_key: Option<&str>,
        authority: EnsureAuthority,
        queue_wait_ms: Option<std::sync::Arc<std::sync::atomic::AtomicU64>>,
        signing_handled: Option<&std::sync::atomic::AtomicBool>,
    ) -> Result<(SessionId, EnsureOutcome), ContractError> {
        self.plugin_manager
            .ensure_boot_migrations_ready(std::time::Duration::from_secs(30))
            .await?;
        if authority == EnsureAuthority::AutomaticWake
            && self.hold_automatic_supervision(&row).await?
        {
            return Err(pty_err(SUPERVISION_OWNED_REVIVE_MESSAGE));
        }
        let sid = row.session_id.clone();
        let key = crate::daemon::runtime_revive_gate::LifecycleKey::for_runtime(
            row.agent_id.as_deref(),
            &sid,
        );
        // Capture intent before waiting behind another resurrection. A newer operator stop
        // must invalidate an older explicit-resume request, even if it was queued here.
        let gate_started = std::time::Instant::now();
        let lease = self.acquire_revive_gate(&row).await;
        let revocation_epoch = lease.revocation_epoch();
        drop(lease);
        let _spawn = self
            .runtime_revive_gate
            .acquire_spawn(&key, &self.startup_revive.shutdown)
            .await
            .ok_or_else(|| pty_err(OPERATOR_STOPPED_REVIVE_MESSAGE))?;
        if let Some(counter) = &queue_wait_ms {
            counter.fetch_add(
                gate_started.elapsed().as_millis() as u64,
                std::sync::atomic::Ordering::Relaxed,
            );
        }
        Box::pin(self.ensure_via_two_stage_holding_spawn_timed(
            row,
            requested_key,
            authority,
            revocation_epoch,
            queue_wait_ms,
            signing_handled,
        ))
        .await
    }

    pub(super) async fn ensure_via_two_stage_holding_spawn(
        &self,
        row: SessionRow,
        requested_key: Option<&str>,
        authority: EnsureAuthority,
        revocation_epoch: u64,
    ) -> Result<(SessionId, EnsureOutcome), ContractError> {
        self.ensure_via_two_stage_holding_spawn_timed(
            row,
            requested_key,
            authority,
            revocation_epoch,
            None,
            None,
        )
        .await
    }

    async fn ensure_via_two_stage_holding_spawn_timed(
        &self,
        row: SessionRow,
        requested_key: Option<&str>,
        authority: EnsureAuthority,
        mut revocation_epoch: u64,
        queue_wait_ms: Option<std::sync::Arc<std::sync::atomic::AtomicU64>>,
        signing_handled: Option<&std::sync::atomic::AtomicBool>,
    ) -> Result<(SessionId, EnsureOutcome), ContractError> {
        self.plugin_manager
            .ensure_boot_migrations_ready(std::time::Duration::from_secs(30))
            .await?;
        let sid = row.session_id.clone();
        let mut lease = self.acquire_revive_gate(&row).await;
        let mut hold_logged = false;
        let (mut plan, _permit, deferred_stop_clear) = loop {
            self.check_revive_wait(&lease, &row, revocation_epoch, authority)
                .await?;
            // The original planner owns live/thread identity proof. It probes a cold branch
            // before reserving observers or preparing sidecars and returns Hold separately.
            drop(lease);
            let permit_wait_started = std::time::Instant::now();
            let permit = tokio::select! {
                biased;
                _ = self.startup_revive.shutdown.cancelled() => return Err(pty_err(OPERATOR_STOPPED_REVIVE_MESSAGE)),
                p = self.startup_revive.concurrency.clone().acquire_owned() => p.map_err(pty_err)?,
            };
            lease = self.acquire_revive_gate(&row).await;
            if let Some(counter) = &queue_wait_ms {
                counter.fetch_add(
                    permit_wait_started.elapsed().as_millis() as u64,
                    std::sync::atomic::Ordering::Relaxed,
                );
            }
            self.check_revive_wait(&lease, &row, revocation_epoch, authority)
                .await?;
            // On explicit operator resume, never let a dead or wedged/unresponsive backend
            // short-circuit to `RevivePlan::AlreadyLive`: tear it down first so the planner
            // replaces it cleanly.
            if authority.is_explicit_operator()
                && matches!(
                    self.agent.check_harness_input_health(&sid),
                    Some(
                        nexus_contracts::InputHealth::Dead
                            | nexus_contracts::InputHealth::Unresponsive(_)
                    )
                )
            {
                self.record_termination_mark_before_signal(
                    &row.session_id,
                    row.agent_id.as_deref(),
                    nexus_store::repos::daemon_state::TerminationReason::Restart,
                    None,
                )
                .await;
                self.teardown_harness_row(&row).await;
                if let Some(w) = &self.loop_wiring {
                    w.teardown_session_transports(&sid);
                }
            }
            let reason = match Box::pin(self.build_revive_plan_locked_with_key_and_authority(
                &lease,
                &row,
                requested_key,
                authority,
            ))
            .await
            {
                Ok(RevivePlan::AlreadyLive) => {
                    if matches!(authority, EnsureAuthority::ConditionalRecovery(_)) {
                        return Err(pty_err("conditional recovery found a live native owner"));
                    }
                    let watch_active = self.startup_revive.has_active_post_publish_watch(&sid.0);
                    let stopped = self
                        .is_stopped_checked(&sid.0, row.agent_id.as_deref().unwrap_or_default())
                        .await
                        .map_err(|e| e.to_contract_error())?;
                    if authority.is_explicit_operator() && (!watch_active || stopped) {
                        self.clear_operator_stop_under_lease(
                            &lease,
                            &sid.0,
                            row.agent_id.as_deref(),
                        )
                        .await?;
                    }
                    if !watch_active || stopped {
                        self.enroll_supervision_locked(
                            &row,
                            authority.is_explicit_operator(),
                        )
                        .await
                        .map_err(|e| e.to_contract_error())?;
                    }
                    return Ok((sid, EnsureOutcome::AlreadyLive));
                }
                Ok(plan) => {
                    if matches!(authority, EnsureAuthority::ConditionalRecovery(_))
                        && matches!(plan, RevivePlan::AdoptMux(_))
                    {
                        return Err(pty_err(
                            "conditional recovery found an existing native owner",
                        ));
                    }
                    // A failed ACP load must leave a stopped conversation protected from
                    // automatic wakes, which can otherwise fall back to session/new.
                    let deferred_stop_clear = authority.is_explicit_operator()
                        && matches!(&plan, RevivePlan::Acp(..))
                        && self
                            .is_stopped_checked(&sid.0, row.agent_id.as_deref().unwrap_or_default())
                            .await
                            .map_err(|e| e.to_contract_error())?;
                    if authority.is_explicit_operator() && !deferred_stop_clear {
                        self.clear_operator_stop_under_lease(
                            &lease,
                            &sid.0,
                            row.agent_id.as_deref(),
                        )
                        .await?;
                        self.stage_operator_supervision_retry_locked(&row)
                            .await
                            .map_err(|e| e.to_contract_error())?;
                        revocation_epoch = lease.revocation_epoch();
                    }
                    break (plan, permit, deferred_stop_clear);
                }
                Err(PlanRejection::ReadinessHold(reason)) => {
                    if authority.is_explicit_operator() {
                        tracing::warn!(
                            target: "nexus::revive",
                            event = "agent.resume.readiness_blocked",
                            outcome = "held",
                            runtime_id = %sid.0,
                            reason,
                            "explicit operator resume refused: revive readiness prerequisite unavailable"
                        );
                        return Err(PlanRejection::ReadinessHold(reason).into_contract_error());
                    }
                    reason
                }
                Err(error) => return Err(error.into_contract_error()),
            };
            drop(permit);
            drop(lease);
            if !hold_logged {
                tracing::warn!(
                    target: "nexus::revive",
                    runtime_id = %sid.0,
                    reason,
                    "revive waiting for desktop readiness prerequisite"
                );
                hold_logged = true;
            }
            tokio::select! {
                biased;
                _ = self.startup_revive.shutdown.cancelled() => return Err(pty_err(OPERATOR_STOPPED_REVIVE_MESSAGE)),
                _ = tokio::time::sleep(self.readiness_poll_interval()) => {}
            }
            lease = self.acquire_revive_gate(&row).await;
        };
        let absence_binding_epoch = if matches!(authority, EnsureAuthority::ConditionalRecovery(_))
        {
            Some(
                self.ds()
                    .runtime_binding_epoch(&sid.0)
                    .await
                    .map_err(|e| e.to_contract_error())?,
            )
        } else {
            None
        };
        let cancel = lease.arm_attempt_cancel();
        drop(lease);
        let trigger = match authority {
            EnsureAuthority::ExplicitOperatorResume | EnsureAuthority::ExplicitOperatorTakeover => "manual",
            EnsureAuthority::AutomaticWake => "dm_or_wake",
            EnsureAuthority::ConditionalRecovery(_) => "recovery",
        };
        let agent_name = row.display_name();
        let resume_started = std::time::Instant::now();
        tracing::info!(
            target: nexus_common::STRUCTURED_EVENT_TARGET,
            event = "agent.resume.start",
            agent = %agent_name,
            agent_id = ?row.agent_id,
            session_id = %sid.0,
            trigger = trigger,
            attempt = 1_u32,
            max_attempts = 1_u32,
            "agent resume started"
        );
        let tools_started = std::time::Instant::now();
        let pre_issued_token = match self.prepare_revive_mcp_hub(&mut plan).await {
            Ok(tok) => tok,
            Err(error) => {
                tracing::warn!(
                    target: nexus_common::STRUCTURED_EVENT_TARGET,
                    event = "agent.resume.failed",
                    agent = %agent_name,
                    agent_id = ?row.agent_id,
                    session_id = %sid.0,
                    trigger = trigger,
                    attempt = 1_u32,
                    max_attempts = 1_u32,
                    tools_check_ms = tools_started.elapsed().as_millis() as u64,
                    program_start_ms = 0_u64,
                    chat_load_ms = 0_u64,
                    total_ms = resume_started.elapsed().as_millis() as u64,
                    reason = %error.message,
                    "agent resume failed during MCP hub token issuance"
                );
                return Err(error);
            }
        };
        let tools_check_ms = tools_started.elapsed().as_millis() as u64;
        let spawn_started = std::time::Instant::now();
        // ACP cancellation is handled inside Agent, where the exact opening
        // adapter is still owned and can be disposed before this ensure returns.
        // An outer select here would drop that cleanup along with the open future.
        let opened_result = if matches!(&plan, RevivePlan::Acp(..)) {
            self.spawn_unpublished_runtime_with_cancellation(
                plan,
                Some((self.startup_revive.shutdown.clone(), cancel.clone())),
            )
            .await
        } else {
            tokio::select! { biased;
                _ = self.startup_revive.shutdown.cancelled() => {
                    self.revoke_mcp_hub_token(pre_issued_token.as_deref()).await;
                    return Err(pty_err("daemon is shutting down"));
                }
                _ = cancel.cancelled() => {
                    self.revoke_mcp_hub_token(pre_issued_token.as_deref()).await;
                    return Err(pty_err(OPERATOR_STOPPED_REVIVE_MESSAGE));
                }
                result = Box::pin(self.spawn_unpublished_runtime(plan)) => {
                    result
                }
            }
        };
        let chat_load_ms = spawn_started.elapsed().as_millis() as u64;
        let opened = match opened_result {
            Ok(opened) => opened,
            Err(SpawnRuntimeError::NativeAbsent(error)) => {
                tracing::warn!(
                    target: nexus_common::STRUCTURED_EVENT_TARGET,
                    event = "agent.resume.failed",
                    agent = %agent_name,
                    agent_id = ?row.agent_id,
                    session_id = %sid.0,
                    trigger = trigger,
                    attempt = 1_u32,
                    max_attempts = 1_u32,
                    tools_check_ms = tools_check_ms,
                    program_start_ms = chat_load_ms,
                    chat_load_ms = chat_load_ms,
                    total_ms = resume_started.elapsed().as_millis() as u64,
                    reason = %error.message,
                    "agent resume failed"
                );
                if let (EnsureAuthority::ConditionalRecovery(revision), Some(binding_epoch)) =
                    (authority, absence_binding_epoch.as_deref())
                {
                    self.attest_native_absence_after_cleanup(
                        &row,
                        revision,
                        binding_epoch,
                        revocation_epoch,
                    )
                    .await;
                }
                return Err(error);
            }
            Err(error) => {
                let err = error.into_contract_error();
                tracing::warn!(
                    target: nexus_common::STRUCTURED_EVENT_TARGET,
                    event = "agent.resume.failed",
                    agent = %agent_name,
                    agent_id = ?row.agent_id,
                    session_id = %sid.0,
                    trigger = trigger,
                    attempt = 1_u32,
                    max_attempts = 1_u32,
                    tools_check_ms = tools_check_ms,
                    program_start_ms = chat_load_ms,
                    chat_load_ms = chat_load_ms,
                    total_ms = resume_started.elapsed().as_millis() as u64,
                    reason = %err.message,
                    "agent resume failed"
                );
                return Err(err);
            }
        };
        let Some(u) = opened else {
            let lease = self.acquire_revive_gate(&row).await;
            self.check_revive_wait(&lease, &row, revocation_epoch, authority)
                .await?;
            if matches!(authority, EnsureAuthority::ConditionalRecovery(_)) {
                return Err(pty_err(
                    "conditional recovery lost native ownership admission",
                ));
            }
            self.complete_supervision_resume_locked(&row)
                .await
                .map_err(|e| e.to_contract_error())?;
            self.clear_launch_state(&sid, row.agent_id.as_deref(), row.name.as_deref());
            tracing::info!(
                target: nexus_common::STRUCTURED_EVENT_TARGET,
                event = "agent.resume.ok",
                agent = %agent_name,
                agent_id = ?row.agent_id,
                session_id = %sid.0,
                trigger = trigger,
                attempt = 1_u32,
                max_attempts = 1_u32,
                tools_check_ms = tools_check_ms,
                program_start_ms = chat_load_ms,
                chat_load_ms = chat_load_ms,
                total_ms = resume_started.elapsed().as_millis() as u64,
                "agent resume succeeded"
            );
            return Ok((sid, EnsureOutcome::AlreadyLive));
        };
        if cancel.is_cancelled() || self.startup_revive.shutdown.is_cancelled() {
            u.dispose_loser().await;
            tracing::warn!(
                target: nexus_common::STRUCTURED_EVENT_TARGET,
                event = "agent.resume.failed",
                agent = %agent_name,
                agent_id = ?row.agent_id,
                session_id = %sid.0,
                trigger = trigger,
                attempt = 1_u32,
                max_attempts = 1_u32,
                tools_check_ms = tools_check_ms,
                program_start_ms = chat_load_ms,
                chat_load_ms = chat_load_ms,
                total_ms = resume_started.elapsed().as_millis() as u64,
                reason = OPERATOR_STOPPED_REVIVE_MESSAGE,
                "agent resume cancelled before bind"
            );
            return Err(pty_err(OPERATOR_STOPPED_REVIVE_MESSAGE));
        }
        let lease = self.acquire_revive_gate(&row).await;
        // Only a successful, epoch-checked bind can lift the original stop.
        let finish_resume = || async {
            if deferred_stop_clear {
                self.clear_operator_stop_under_lease(&lease, &sid.0, row.agent_id.as_deref())
                    .await?;
                self.enroll_supervision_locked(&row, true)
                    .await
                    .map_err(|e| e.to_contract_error())?;
            }
            self.complete_supervision_resume_locked(&row)
                .await
                .map_err(|e| e.to_contract_error())
        };
        match Box::pin(self.bind_published_runtime_locked_tracked(
            &lease,
            u,
            PublicationFence::OrdinaryEnsure {
                revocation_epoch,
                authority,
            },
            signing_handled,
        ))
        .await
        {
            Ok(outcome) => {
                if let Err(err) = finish_resume().await {
                    self.teardown_failed_operator_stop_clear(&sid).await;
                    tracing::warn!(
                        target: nexus_common::STRUCTURED_EVENT_TARGET,
                        event = "agent.resume.failed",
                        agent = %agent_name,
                        agent_id = ?row.agent_id,
                        session_id = %sid.0,
                        trigger = trigger,
                        attempt = 1_u32,
                        max_attempts = 1_u32,
                        tools_check_ms = tools_check_ms,
                        program_start_ms = chat_load_ms,
                        chat_load_ms = chat_load_ms,
                        total_ms = resume_started.elapsed().as_millis() as u64,
                        reason = %err.message,
                        "agent resume failed completing supervision"
                    );
                    return Err(err);
                }
                self.clear_launch_state(&sid, row.agent_id.as_deref(), row.name.as_deref());
                tracing::info!(
                    target: nexus_common::STRUCTURED_EVENT_TARGET,
                    event = "agent.resume.ok",
                    agent = %agent_name,
                    agent_id = ?row.agent_id,
                    session_id = %sid.0,
                    trigger = trigger,
                    attempt = 1_u32,
                    max_attempts = 1_u32,
                    tools_check_ms = tools_check_ms,
                    program_start_ms = chat_load_ms,
                    chat_load_ms = chat_load_ms,
                    total_ms = resume_started.elapsed().as_millis() as u64,
                    "agent resume succeeded"
                );
                Ok((sid, outcome))
            }
            Err(BindFailure::Loser(loser, loss)) => {
                let conditional = matches!(authority, EnsureAuthority::ConditionalRecovery(_));
                let enrollment = if matches!(loss, BindLoss::AlreadyLive) && !conditional {
                    finish_resume().await
                } else {
                    Ok(())
                };
                drop(lease);
                loser.dispose_loser().await;
                enrollment?;
                match loss {
                    BindLoss::AlreadyLive if conditional => Err(pty_err(
                        "conditional recovery lost native ownership admission",
                    )),
                    BindLoss::AlreadyLive => Ok((sid, EnsureOutcome::AlreadyLive)),
                    BindLoss::Ineligible(msg) | BindLoss::LostRace(msg) => Err(pty_err(msg)),
                }
            }
            Err(BindFailure::Error(loser, err)) => {
                drop(lease);
                if let Some(loser) = loser {
                    loser.dispose_loser().await;
                }
                Err(err)
            }
        }
    }

    async fn check_revive_wait(
        &self,
        lease: &LifecycleLease,
        row: &SessionRow,
        epoch: u64,
        authority: EnsureAuthority,
    ) -> Result<(), ContractError> {
        let aid = row.agent_id.as_deref().unwrap_or_default();
        if let EnsureAuthority::ConditionalRecovery(revision) = authority {
            self.check_conditional_recovery_intent(row, revision)
                .await?;
        }
        if self.startup_revive.shutdown.is_cancelled()
            || lease.revocation_epoch() != epoch
            || (!authority.is_explicit_operator()
                && self
                    .is_stopped_checked(&row.session_id.0, aid)
                    .await
                    .map_err(|e| e.to_contract_error())?)
        {
            return Err(pty_err(OPERATOR_STOPPED_REVIVE_MESSAGE));
        }
        if self
            .is_runtime_replaced(aid, &row.session_id.0)
            .await
            .map_err(|e| e.to_contract_error())?
        {
            return Err(pty_err("runtime replaced during revive readiness wait"));
        }
        if row.agent_id.is_some() {
            if let Some(cur) = Sessions::new(&self.store)
                .find_by_session_id(&row.session_id)
                .await
                .map_err(|e| e.to_contract_error())?
            {
                if cur.agent_id != row.agent_id {
                    return Err(NexusError::Invalid(
                        "captured session and runtime agent bindings disagree".into(),
                    )
                    .to_contract_error());
                }
            }
        }
        if !self
            .is_agent_revive_eligible(aid)
            .await
            .map_err(|e| e.to_contract_error())?
        {
            return Err(pty_err("runtime is no longer eligible for revival"));
        }
        Ok(())
    }

    /// Probe before building any plan: a plan may commit model observers or launch sidecars.
    pub(super) async fn revive_readiness_for_row(
        &self,
        row: &SessionRow,
    ) -> Result<(), &'static str> {
        #[cfg(any(test, feature = "test-support"))]
        {
            let hook = self
                .startup_revive
                .readiness_hook_for_test
                .lock()
                .unwrap()
                .clone();
            if let Some(hook) = hook {
                return hook().await;
            }
        }
        #[cfg(any(test, feature = "test-support"))]
        if self
            .startup_revive
            .skip_readiness_for_test
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Ok(());
        }
        let kind = harness_from_token(row.agent.as_deref());
        tokio::time::timeout(
            std::time::Duration::from_secs(4),
            harness_registry_by_id(&kind).revive_readiness(),
        )
        .await
        .unwrap_or(Err("revive_prerequisite_unavailable"))?;
        Ok(())
    }

    pub(super) async fn commit_native_obs(
        &self,
        row: &SessionRow,
        profile: nexus_agent::adapter::NativeModelReportingProfile,
    ) -> Result<(String, NativeObservation), PlanRejection> {
        let rep = self
            .capture_model_reporting_agent(row)
            .await
            .map_err(PlanRejection::Ineligible)?;
        let obs = self
            .reserve_native_observation(&rep, &row.session_id, profile)
            .map_err(PlanRejection::Ineligible)?;
        obs.commit(self).await.map_err(PlanRejection::Ineligible)?;
        Ok((rep, obs))
    }

    pub(super) async fn build_revive_plan_locked_with_key(
        &self,
        lease: &LifecycleLease,
        row: &SessionRow,
        requested_key: Option<&str>,
    ) -> Result<RevivePlan, PlanRejection> {
        self.build_revive_plan_locked_with_key_and_authority(
            lease,
            row,
            requested_key,
            EnsureAuthority::AutomaticWake,
        )
        .await
    }

    pub(super) async fn build_revive_plan_locked_with_key_and_authority(
        &self,
        _lease: &LifecycleLease,
        row: &SessionRow,
        requested_key: Option<&str>,
        authority: EnsureAuthority,
    ) -> Result<RevivePlan, PlanRejection> {
        let name = row.name.clone().ok_or_else(|| {
            PlanRejection::Ineligible(
                NexusError::Invalid("unnamed session".into()).to_contract_error(),
            )
        })?;
        let (sid, kind) = (&row.session_id, harness_from_token(row.agent.as_deref()));
        let cap = self
            .find_identity_capsule(sid)
            .await
            .map_err(PlanRejection::Ineligible)?;
        let mk_cwd = || {
            let cwd = row
                .cwd
                .clone()
                .unwrap_or_else(|| default_agent_cwd_for(row.agent_id.as_deref(), &name));
            ensure_agent_launch_cwd(&cwd, row.cwd.is_none());
            cwd
        };
        let meta = |cwd, fallback| PlanMeta {
            row: row.clone(),
            kind: kind.clone(),
            cwd,
            fallback,
            acp_identity: None,
            #[cfg(target_os = "linux")]
            codex_generation: None,
            mcp_hub: None,
            mcp_hub_guard: None,
        };
        let effective_transport =
            crate::daemon::preferred_mode::resolve_effective_transport(
                std::path::Path::new(&self.nexus_home),
                row.agent_id.as_deref(),
                row.transport.as_deref(),
                row.agent.as_deref(),
            );
        match revive_route(effective_transport.as_deref()) {
            ReviveRoute::Acp => {
                // Reload compatibility row and identity capsule strictly UNDER the lifecycle
                // lease so a concurrent capsule/session rebind while waiting for the lease can
                // never slip past `requested_key` verification.
                let fresh_row = Sessions::new(&self.store)
                    .find_by_session_id(sid)
                    .await
                    .map_err(|e| PlanRejection::Ineligible(e.to_contract_error()))?
                    .unwrap_or_else(|| row.clone());
                if row.agent_id.is_some() && fresh_row.agent_id != row.agent_id {
                    return Err(PlanRejection::Ineligible(
                        NexusError::Invalid(
                            "captured session and runtime agent bindings disagree".into(),
                        )
                        .to_contract_error(),
                    ));
                }
                if revive_route(fresh_row.transport.as_deref()) != ReviveRoute::Acp {
                    return Err(PlanRejection::Ineligible(ContractError {
                        code: nexus_contracts::codes::INVALID_PARAMS,
                        message: format!(
                            "runtime {} transport changed to {:?}; refusing ACP revive",
                            sid, fresh_row.transport
                        ),
                    }));
                }
                let publication_capsule = self
                    .find_identity_capsule(sid)
                    .await
                    .map_err(PlanRejection::Ineligible)?;
                let native_root = selected_acp_resume_root(
                    &fresh_row,
                    publication_capsule
                        .as_ref()
                        .and_then(|c| c.native_resume_key.as_deref()),
                )
                .map_err(PlanRejection::Ineligible)?;
                let expected_key = requested_key.filter(|k| !k.is_empty()).map(str::to_owned);
                if let Some(expected) = expected_key.as_deref() {
                    if native_root.as_deref() != Some(expected) {
                        return Err(PlanRejection::Ineligible(ContractError {
                            code: nexus_contracts::codes::INVALID_PARAMS,
                            message: format!(
                                "requested ACP resume key {expected:?} does not match runtime {} stored native key {:?}",
                                sid, native_root
                            ),
                        }));
                    }
                }
                let Some(agent) = &self.agent_concrete else {
                    return Ok(RevivePlan::AlreadyLive);
                };
                if agent.is_live(sid) {
                    return Ok(RevivePlan::AlreadyLive);
                }
                let fresh_kind = harness_from_token(fresh_row.agent.as_deref());
                let fresh_name = fresh_row.name.as_deref().unwrap_or(&name);
                let fresh_ck_owned = self
                    .launch_client_key(sid)
                    .await
                    .map_err(|e| PlanRejection::Ineligible(e.to_contract_error()))?;
                let fresh_ck = fresh_ck_owned.as_str();
                self.revive_readiness_for_row(&fresh_row)
                    .await
                    .map_err(PlanRejection::ReadinessHold)?;
                let prep = agent
                    .prepare_adapter(&fresh_kind)
                    .map_err(PlanRejection::Ineligible)?;
                if native_root.is_none() {
                    if authority != EnsureAuthority::AutomaticWake {
                        return Err(PlanRejection::MissingNativeSessionId(pty_err(
                            "explicit ACP resume requires a stored native conversation; refusing session/new",
                        )));
                    }
                    // Distinct initial self-registration (no transport, no root, no durable step)
                    // still opens its first ACP session on automatic wake before failing closed.
                    let is_initial_unattached = if fresh_row.transport.is_none()
                        && expected_key.is_none()
                        && publication_capsule
                            .as_ref()
                            .and_then(|c| c.native_resume_key.as_deref())
                            .is_none()
                    {
                        nexus_store::repos::ConversationSteps::new(&self.store)
                            .list_steps(&sid.0, None, 0, 1)
                            .await
                            .map_err(|e| PlanRejection::Ineligible(e.to_contract_error()))?
                            .is_empty()
                    } else {
                        false
                    };
                    if !is_initial_unattached && self.store.has_split_authority() {
                        return Err(PlanRejection::MissingNativeSessionId(pty_err(
                            "explicit ACP resume requires a stored native conversation; refusing session/new",
                        )));
                    }
                }
                // Rootless cold registration uses the pre-existing ACP route only
                // when no native/configured history would be discarded.
                let stored = if native_root.is_none() {
                    nexus_store::repos::AgentRuntimes::new(&self.store)
                        .find_by_runtime_id(&sid.0)
                        .await
                        .map_err(|e| PlanRejection::Ineligible(e.to_contract_error()))?
                } else {
                    None
                };
                let codex_state = if fresh_kind.as_str() == "codex" && native_root.is_some() {
                    nexus_harness_codex::storage::CodexRuntimeStateRepo::new(&self.store)
                        .find_by_runtime_id(&fresh_row.session_id)
                        .await
                        .map_err(|e| PlanRejection::Ineligible(e.to_contract_error()))?
                } else {
                    None
                };
                let codex_rollout_homes: Vec<std::path::PathBuf> =
                    if fresh_kind.as_str() == "codex" && native_root.is_some() {
                        let mut homes = Vec::new();
                        if let Some(h) = codex_state.as_ref().and_then(|sc| sc.codex_home.clone()) {
                            homes.push(h);
                        }
                        if let Ok(env_home) = std::env::var("CODEX_HOME") {
                            let p = std::path::PathBuf::from(env_home.trim());
                            if !p.as_os_str().is_empty() && !homes.contains(&p) {
                                homes.push(p);
                            }
                        }
                        if let Some(user_home) = nexus_common::user_home_dir() {
                            let default_home = user_home.join(".codex");
                            if !homes.contains(&default_home) {
                                homes.push(default_home);
                            }
                        }
                        homes
                    } else {
                        Vec::new()
                    };
                let resume_model = if let Some(native_root) = native_root.as_deref() {
                    match prep.profile() {
                        Some(profile) if profile.restores_configured_model() => {
                            let explicit_model = codex_state
                                .as_ref()
                                .and_then(|sc| sc.explicit_model.as_deref());
                            explicit_acp_resume_model(native_root, profile, explicit_model)
                                .map_err(PlanRejection::Ineligible)?
                        }
                        _ => None,
                    }
                } else {
                    if !rootless_acp_open_allowed(&fresh_row, stored.as_ref(), prep.profile()) {
                        return Err(PlanRejection::Ineligible(pty_err(
                            "rootless ACP open cannot discard native or unconfirmed model history",
                        )));
                    }
                    None
                };
                if fresh_kind.as_str() == "codex" {
                    if let Some(tid) = native_root.as_deref() {
                        for home in &codex_rollout_homes {
                            if let Some(rollout_path) =
                                nexus_harness_codex::rollout_trim::find_codex_rollout_path(
                                    home, tid,
                                )
                            {
                                let _ = tokio::task::spawn_blocking(move || {
                                    nexus_harness_codex::rollout_trim::try_auto_trim_codex_rollout(
                                        &rollout_path,
                                    )
                                })
                                .await;
                                break;
                            }
                        }
                    }
                }
                let rep = self
                    .capture_adapter_reporting_agent(&fresh_row, prep.profile())
                    .await
                    .map_err(PlanRejection::Ineligible)?;
                let obs = self
                    .reserve_adapter_observation(
                        rep.as_deref().unwrap_or(""),
                        sid,
                        prep.profile(),
                        resume_model.is_some(),
                    )
                    .map_err(PlanRejection::Ineligible)?;
                if let Some(o) = &obs {
                    o.commit(self).await.map_err(PlanRejection::Ineligible)?;
                }
                let akey = rep
                    .as_deref()
                    .or(fresh_row.agent_id.as_deref())
                    .unwrap_or(fresh_name);
                let (cwd, mut env) = self.agent_launch_ctx(
                    sid,
                    akey,
                    Some(fresh_name),
                    &fresh_row.project,
                    fresh_kind.clone(),
                    fresh_ck,
                    fresh_row.cwd.clone(),
                );
                if fresh_kind.as_str() == "opencode" {
                    if let Some(sc) = OpenCodeRuntimeStateRepo::new(&self.store)
                        .find_by_runtime_id(&fresh_row.session_id)
                        .await
                        .map_err(|e| PlanRejection::Ineligible(e.to_contract_error()))?
                    {
                        if !sc.opencode_db_path.as_os_str().is_empty() {
                            env.retain(|(k, _)| k != "NEXUS_OPENCODE_DB_PATH");
                            env.push((
                                "NEXUS_OPENCODE_DB_PATH".into(),
                                sc.opencode_db_path.to_string_lossy().into_owned(),
                            ));
                        }
                    }
                }
                let (extra_workspace_dirs, initial_session_mode) = if fresh_kind.as_str() == "agy" {
                    self.cleanup_antigravity_managed_plugins(&fresh_row, cwd.as_deref())
                        .await;
                    let (_, dirs, mode) = self
                        .antigravity_sidecar_revive_spec(&fresh_row.session_id)
                        .await
                        .map_err(PlanRejection::Ineligible)?;
                    (dirs, mode)
                } else {
                    (Vec::new(), None)
                };
                // T-1234: the agent's default approval mode replaces a captured mode on resume.
                let initial_session_mode = self
                    .acp_initial_mode(
                        fresh_row.agent_id.as_deref(),
                        fresh_kind.as_str(),
                        initial_session_mode,
                    )
                    .await;
                let mut acp_meta = meta(cwd.clone().unwrap_or_default(), None);
                acp_meta.kind = fresh_kind;
                acp_meta.row = fresh_row.clone();
                acp_meta.row.harness_session_id = native_root;
                acp_meta.acp_identity = Some(AcpPublicationIdentity {
                    compatibility: fresh_row,
                    capsule: publication_capsule,
                    expected_key,
                });
                let fallback = match authority {
                    EnsureAuthority::ExplicitOperatorResume
                    | EnsureAuthority::ExplicitOperatorTakeover
                    | EnsureAuthority::ConditionalRecovery(_) => {
                        AcpResumeFallback::RefuseFreshSession
                    }
                    EnsureAuthority::AutomaticWake
                        if acp_meta.row.harness_session_id.is_some() =>
                    {
                        AcpResumeFallback::RefuseFreshSession
                    }
                    EnsureAuthority::AutomaticWake => AcpResumeFallback::AllowFreshSession,
                };
                Ok(RevivePlan::Acp(
                    acp_meta,
                    prep,
                    obs,
                    cwd,
                    env,
                    resume_model,
                    fallback,
                    extra_workspace_dirs,
                    initial_session_mode,
                ))
            }
            ReviveRoute::CodexAppServer => {
                let Some(sup) = &self.pty else {
                    return Ok(RevivePlan::AlreadyLive);
                };
                let tr = sup.codex_transport();
                // Release the exited server and its viewer before reusing the session socket.
                if tr.owned_process_alive(sid) == Some(false) {
                    sup.kill_and_wait(sid).await;
                }
                let bound = tr.bound_thread_id(sid);
                if tr.is_bound(sid)
                    && requested_key.map_or(bound.is_some(), |r| bound.as_deref() == Some(r))
                {
                    return Ok(RevivePlan::AlreadyLive);
                }
                let (verified_upstream_sock, stale_v2_viewer) = match sup.probe_mux_owner(sid).await
                {
                    nexus_mux::MuxOwnerProbe::LiveVerified { manifest, .. } => {
                        let (codex_sock, recorded_pid) = self
                            .codex_upstream_socket_and_pid(sid)
                            .await
                            .map_err(PlanRejection::Ineligible)?;
                        let scope_detail = manifest.scope_unit.as_deref().unwrap_or("<none>");
                        let (probe_state, live_peer_pid) =
                            nexus_harness_codex::CodexAppServer::probe_socket_state_with_peer_pid(
                                &codex_sock,
                            )
                            .await;
                        match probe_state {
                            nexus_harness_codex::SocketProbeState::Live => {
                                let shared_replaced =
                                    nexus_harness_codex::is_shared_app_server_socket(&codex_sock)
                                        && matches!(
                                            (recorded_pid, live_peer_pid),
                                            (Some(old_pid), Some(new_pid)) if old_pid != new_pid
                                        );
                                if shared_replaced {
                                    let old_pid = recorded_pid.expect("checked above");
                                    let is_current_mux_protocol =
                                        manifest.protocol_version == nexus_mux::PROTOCOL_VERSION;
                                    let old_proven_dead = matches!(
                                        nexus_common::process_ids::probe_process_identity(old_pid),
                                        nexus_common::process_ids::ProcessIdentityProbe::NotFound
                                    );
                                    if !is_current_mux_protocol || !old_proven_dead {
                                        return Err(PlanRejection::LiveMuxOwnerMissingUpstream(format!(
                                            "live mux-host viewer holds session {} (pid={}, scope_unit={}, socket_path={}, protocol_version={}) from previous shared codex app-server pid={} while socket {} is now served by pid={:?}; stop the stale viewer before resuming",
                                            sid,
                                            manifest.pid,
                                            scope_detail,
                                            manifest.socket_path,
                                            manifest.protocol_version,
                                            old_pid,
                                            codex_sock.display(),
                                            live_peer_pid,
                                        )));
                                    }
                                    (
                                        None,
                                        Some((
                                            manifest,
                                            codex_sock,
                                            StaleCodexUpstreamProof::ReplacedSharedServer {
                                                dead_recorded_pid: old_pid,
                                            },
                                        )),
                                    )
                                } else {
                                    (Some(codex_sock), None)
                                }
                            }
                            nexus_harness_codex::SocketProbeState::Uncertain(reason) => {
                                return Err(PlanRejection::LiveMuxOwnerMissingUpstream(format!(
                                    "live mux-host viewer holds session {} (pid={}, scope_unit={}, socket_path={}, protocol_version={}) while upstream codex app-server socket {} probe is uncertain ({reason}); stop the stale viewer or restore the app-server before resuming",
                                    sid,
                                    manifest.pid,
                                    scope_detail,
                                    manifest.socket_path,
                                    manifest.protocol_version,
                                    codex_sock.display(),
                                )));
                            }
                            nexus_harness_codex::SocketProbeState::AbsentOrRefused => {
                                let is_current_mux_protocol =
                                    manifest.protocol_version == nexus_mux::PROTOCOL_VERSION;
                                if !is_current_mux_protocol {
                                    return Err(PlanRejection::LiveMuxOwnerMissingUpstream(format!(
                                        "live mux-host viewer holds session {} (pid={}, scope_unit={}, socket_path={}, protocol_version={}) while upstream codex app-server socket {} is absent or unreachable; stop the stale viewer or restore the app-server before resuming",
                                        sid,
                                        manifest.pid,
                                        scope_detail,
                                        manifest.socket_path,
                                        manifest.protocol_version,
                                        codex_sock.display(),
                                    )));
                                }
                                let witness = match nexus_harness_codex::CodexAppServer::recorded_process_status(&codex_sock) {
                                    nexus_harness_codex::RecordedProcessStatus::ProvenDead(witness) => witness,
                                    nexus_harness_codex::RecordedProcessStatus::Alive(ids) => {
                                        return Err(PlanRejection::LiveMuxOwnerMissingUpstream(format!(
                                            "live mux-host viewer holds session {} (pid={}, scope_unit={}, socket_path={}, protocol_version={}) while upstream codex app-server socket {} is absent or refused and recorded process (pid={}, pgid={}) is still alive",
                                            sid,
                                            manifest.pid,
                                            scope_detail,
                                            manifest.socket_path,
                                            manifest.protocol_version,
                                            codex_sock.display(),
                                            ids.os_pid,
                                            ids.os_pgid,
                                        )));
                                    }
                                    nexus_harness_codex::RecordedProcessStatus::Unknown(reason) => {
                                        return Err(PlanRejection::LiveMuxOwnerMissingUpstream(format!(
                                            "live mux-host viewer holds session {} (pid={}, scope_unit={}, socket_path={}, protocol_version={}) while upstream codex app-server socket {} is absent or refused and upstream ownership is unknown ({reason}); stop the stale viewer or restore the app-server before resuming",
                                            sid,
                                            manifest.pid,
                                            scope_detail,
                                            manifest.socket_path,
                                            manifest.protocol_version,
                                            codex_sock.display(),
                                        )));
                                    }
                                };
                                (
                                    None,
                                    Some((
                                        manifest,
                                        codex_sock,
                                        StaleCodexUpstreamProof::DeadWitness(witness),
                                    )),
                                )
                            }
                        }
                    }
                    nexus_mux::MuxOwnerProbe::LiveUnresponsive {
                        socket_path,
                        manifest,
                        peer_pid,
                        reason,
                    } => {
                        return Err(PlanRejection::LiveMuxOwnerUnresponsive(
                            format_unresponsive_mux_owner(
                                sid,
                                &socket_path,
                                &manifest,
                                peer_pid,
                                &reason,
                            ),
                        ));
                    }
                    nexus_mux::MuxOwnerProbe::LiveUnverified {
                        socket_path,
                        manifest,
                        reason,
                    } => {
                        return Err(PlanRejection::LiveMuxOwnerUnverified(
                            format_unverified_mux_owner(
                                sid,
                                &socket_path,
                                manifest.as_ref(),
                                &reason,
                            ),
                        ));
                    }
                    nexus_mux::MuxOwnerProbe::NoOwner { stale_manifest } => {
                        if stale_manifest {
                            sup.remove_stale_mux_manifest(sid);
                        }
                        (None, None)
                    }
                };
                // An already-owned server/viewer is inspected before cold-revive evidence.
                // Only a cold explicit resume forbids the historical latest-rollout fallback.
                let explicit_key = if authority != EnsureAuthority::AutomaticWake
                    && verified_upstream_sock.is_none()
                {
                    Some(
                        self.explicit_headed_resume_key(row, &kind, cap.as_ref(), requested_key)
                            .await
                            .map_err(PlanRejection::MissingNativeSessionId)?,
                    )
                } else {
                    None
                };
                let requested_key = explicit_key.as_deref().or(requested_key);
                self.revive_readiness_for_row(row)
                    .await
                    .map_err(PlanRejection::ReadinessHold)?;
                let (mut sdir, tid, homes, fb) = self
                    .resolve_codex_revive_seed(row, requested_key)
                    .await
                    .map_err(PlanRejection::MissingNativeSessionId)?;
                if let Some((ref manifest, ref upstream_sock, ref proof)) = stale_v2_viewer {
                    // When the stale viewer was attached to a shared socket and the revive seed
                    // points to a different shared state_dir socket, verify the seed socket is not
                    // still live under an unverified owner. When migrating off a proven-dead legacy
                    // per-session socket (`codex-sessions/<sid>/codex.sock`) onto the shared server,
                    // the shared server may already be live for sibling agents.
                    if matches!(proof, StaleCodexUpstreamProof::DeadWitness(_))
                        && nexus_harness_codex::is_shared_app_server_socket(upstream_sock)
                    {
                        let seed_sock =
                            nexus_harness_codex::CodexAppServer::shared_socket_path_for_state_dir(
                                std::path::Path::new(&sdir),
                            );
                        if seed_sock != *upstream_sock {
                            let probe_ok = matches!(
                                nexus_harness_codex::CodexAppServer::probe_socket_state(&seed_sock)
                                    .await,
                                nexus_harness_codex::SocketProbeState::AbsentOrRefused
                            );
                            let status_ok = matches!(
                                nexus_harness_codex::CodexAppServer::recorded_process_status(
                                    &seed_sock
                                ),
                                nexus_harness_codex::RecordedProcessStatus::ProvenDead(_)
                            );
                            if !probe_ok || !status_ok {
                                let scope_detail =
                                    manifest.scope_unit.as_deref().unwrap_or("<none>");
                                return Err(PlanRejection::LiveMuxOwnerMissingUpstream(format!(
                                    "live mux-host viewer holds session {} (pid={}, scope_unit={}, socket_path={}, protocol_version={}) while upstream codex app-server socket {} is not proven dead",
                                    sid,
                                    manifest.pid,
                                    scope_detail,
                                    manifest.socket_path,
                                    manifest.protocol_version,
                                    seed_sock.display(),
                                )));
                            }
                        }
                    }
                }
                let mut adopt_existing_mux = verified_upstream_sock.is_some();
                let mut adopt_server_dir = verified_upstream_sock
                    .as_ref()
                    .and_then(|sock| sock.parent().map(std::path::Path::to_path_buf));
                if adopt_existing_mux
                    && crate::daemon::proxy_control::codex_route::has_persisted_codex_proxy_route(
                        self.nexus_home(),
                        &sid.0,
                    )
                {
                    let codex_agent_id = row.agent_id.as_deref().unwrap_or(&sid.0);
                    if !self
                        .adopted_headed_proxy_route_is_live("codex", codex_agent_id, sid)
                        .await
                    {
                        // Killing the viewer does not change a surviving server's
                        // proxy URL. Preserve the route record for the next retry.
                        if verified_upstream_sock.as_deref().is_some_and(|socket| {
                            !nexus_harness_codex::is_shared_app_server_socket(socket)
                        }) {
                            return Err(PlanRejection::Ineligible(pty_err(
                                "proxy_unavailable: cannot restore surviving Codex server route",
                            )));
                        }
                        self.retire_dead_port_headed_mux("codex", sid).await;
                        adopt_existing_mux = false;
                        adopt_server_dir = None;
                    }
                }
                if adopt_existing_mux {
                    if let Some(codex_sock) = verified_upstream_sock {
                        if let Some(derived_sdir) =
                            derive_codex_state_dir_from_socket(&codex_sock, sid)
                        {
                            sdir = derived_sdir.to_string_lossy().into_owned();
                        }
                    }
                }
                let (rep, obs) = self
                    .commit_native_obs(row, Self::codex_revive_model_profile())
                    .await?;
                Ok(RevivePlan::CodexAppServer(
                    meta(mk_cwd(), fb),
                    rep,
                    sdir,
                    tid,
                    homes,
                    obs,
                    adopt_existing_mux,
                    adopt_server_dir,
                    stale_v2_viewer,
                ))
            }
            ReviveRoute::OpenCodePlugin => {
                let Some(sup) = &self.pty else {
                    return Ok(RevivePlan::AlreadyLive);
                };
                if headed_runtime_kind(&kind) != HeadedRuntimeKind::OpenCodePlugin {
                    return Err(PlanRejection::Ineligible(
                        NexusError::Invalid(format!(
                            "cannot revive runtime {sid}: harness metadata does not match plugin transport"
                        ))
                        .to_contract_error(),
                    ));
                }
                self.revive_readiness_for_row(row)
                    .await
                    .map_err(PlanRejection::ReadinessHold)?;
                let rep = self
                    .capture_model_reporting_agent(row)
                    .await
                    .map_err(PlanRejection::Ineligible)?;
                let sc = OpenCodeRuntimeStateRepo::new(&self.store)
                    .find_by_runtime_id(sid)
                    .await
                    .map_err(|e| PlanRejection::Ineligible(e.to_contract_error()))?;
                let res = self
                    .native_resume_plan_for_row(
                        row,
                        harness_registry_by_id(&kind),
                        &rep,
                        cap.as_ref(),
                        sc.as_ref().and_then(|s| s.opencode_session_id.as_deref()),
                        requested_key,
                    )
                    .await
                    .map_err(PlanRejection::MissingNativeSessionId)?;
                if sup.has_opencode_plugin(sid)
                    && sup.transport().is_harness_alive(sid) == Some(true)
                {
                    return Ok(RevivePlan::AlreadyLive);
                }
                match sup.probe_mux_owner(sid).await {
                    nexus_mux::MuxOwnerProbe::LiveVerified { manifest, .. } => {
                        let scope_detail = manifest.scope_unit.as_deref().unwrap_or("<none>");
                        return Err(PlanRejection::LiveMuxOwnerMissingUpstream(format!(
                            "live mux-host viewer holds opencode-plugin session {} (pid={}, scope_unit={}, socket_path={}, protocol_version={}) without an active in-daemon plugin HTTP bridge; stop the stale viewer before resuming",
                            sid,
                            manifest.pid,
                            scope_detail,
                            manifest.socket_path,
                            manifest.protocol_version
                        )));
                    }
                    nexus_mux::MuxOwnerProbe::LiveUnresponsive {
                        socket_path,
                        manifest,
                        peer_pid,
                        reason,
                    } => {
                        return Err(PlanRejection::LiveMuxOwnerUnresponsive(
                            format_unresponsive_mux_owner(
                                sid,
                                &socket_path,
                                &manifest,
                                peer_pid,
                                &reason,
                            ),
                        ));
                    }
                    nexus_mux::MuxOwnerProbe::LiveUnverified {
                        socket_path,
                        manifest,
                        reason,
                    } => {
                        return Err(PlanRejection::LiveMuxOwnerUnverified(
                            format_unverified_mux_owner(
                                sid,
                                &socket_path,
                                manifest.as_ref(),
                                &reason,
                            ),
                        ));
                    }
                    nexus_mux::MuxOwnerProbe::NoOwner { stale_manifest } => {
                        if stale_manifest {
                            sup.remove_stale_mux_manifest(sid);
                        }
                    }
                }
                let persisted = sc
                    .as_ref()
                    .map(|s| s.viewer_backend.as_str())
                    .or_else(|| cap.as_ref().and_then(|c| c.backend.as_deref()))
                    .unwrap_or("mux");
                let (_, obs) = self
                    .commit_native_obs(row, Self::opencode_revive_model_profile())
                    .await?;
                let fb = (persisted == "tmux").then_some("legacy_backend_fallback_to_pty");
                let sdir = nexus_common::resolve_nexus_home()
                    .to_string_lossy()
                    .into_owned();
                Ok(RevivePlan::OpenCodePlugin(
                    meta(mk_cwd(), fb),
                    sdir,
                    res.argv,
                    res.native_key,
                    res.store == nexus_harness_core::NativeResumeStore::OriginalRuntime,
                    obs,
                ))
            }
            ReviveRoute::Pty => {
                let Some(sup) = &self.pty else {
                    return Ok(RevivePlan::AlreadyLive);
                };
                if self.agent.is_harness_alive(sid) != Some(false) {
                    return Ok(RevivePlan::AlreadyLive);
                }
                self.revive_readiness_for_row(row)
                    .await
                    .map_err(PlanRejection::ReadinessHold)?;
                if harness_registry_by_id(&kind).program().is_empty() {
                    return Err(PlanRejection::Ineligible(ContractError {
                        code: nexus_contracts::codes::INVALID_PARAMS,
                        message: format!("harness {kind:?} has no headed TUI program"),
                    }));
                }
                let (cwd, priv_cwd, extra) =
                    self.resolve_headed_revive_cwd_and_extra_args(&kind, row, &name);
                ensure_agent_launch_cwd(&cwd, priv_cwd);
                let backend = self
                    .resolve_headed_revive_viewer_backend(
                        &kind,
                        sid,
                        cap.as_ref().and_then(|c| c.backend.as_deref()),
                    )
                    .await
                    .map_err(PlanRejection::Ineligible)?;
                match sup.probe_mux_owner(sid).await {
                    nexus_mux::MuxOwnerProbe::LiveVerified { .. } => {
                        let m = meta(cwd.clone(), None);
                        if self
                            .adopted_headed_proxy_route_is_live(kind.as_str(), m.agent_id(), sid)
                            .await
                        {
                            return Ok(RevivePlan::AdoptMux(m));
                        }
                        self.retire_dead_port_headed_mux(kind.as_str(), sid).await;
                    }
                    nexus_mux::MuxOwnerProbe::LiveUnresponsive {
                        socket_path,
                        manifest,
                        peer_pid,
                        reason,
                    } => {
                        return Err(PlanRejection::LiveMuxOwnerUnresponsive(
                            format_unresponsive_mux_owner(
                                sid,
                                &socket_path,
                                &manifest,
                                peer_pid,
                                &reason,
                            ),
                        ));
                    }
                    nexus_mux::MuxOwnerProbe::LiveUnverified {
                        socket_path,
                        manifest,
                        reason,
                    } => {
                        if manifest.as_ref().is_some_and(|m| m.session_id != sid.0) {
                            return Err(PlanRejection::AmbiguousBackendProvenance(reason));
                        }
                        return Err(PlanRejection::LiveMuxOwnerUnverified(
                            format_unverified_mux_owner(
                                sid,
                                &socket_path,
                                manifest.as_ref(),
                                &reason,
                            ),
                        ));
                    }
                    nexus_mux::MuxOwnerProbe::NoOwner { stale_manifest } => {
                        if stale_manifest {
                            sup.remove_stale_mux_manifest(sid);
                        }
                    }
                }
                // Live-owner adoption and unsupported headed programs retain their existing
                // decisions. A cold explicit spawn alone requires exact stored native evidence.
                let explicit_key = if authority != EnsureAuthority::AutomaticWake {
                    Some(
                        self.explicit_headed_resume_key(row, &kind, cap.as_ref(), requested_key)
                            .await
                            .map_err(PlanRejection::MissingNativeSessionId)?,
                    )
                } else {
                    None
                };
                let gw = if headed_runtime_kind(&kind) == HeadedRuntimeKind::HermesGateway {
                    Some(
                        self.prepare_gateway_resume(
                            row,
                            Self::hermes_revive_model_profile(),
                            explicit_key.as_deref(),
                        )
                        .await
                        .map_err(PlanRejection::Ineligible)?,
                    )
                } else {
                    None
                };
                let mut tail = if gw.is_some() {
                    Vec::new()
                } else {
                    self.headed_revive_tail_for_row_with_key(row, &kind, explicit_key.as_deref())
                        .await
                        .map_err(PlanRejection::MissingNativeSessionId)?
                };
                for pair in extra.chunks(2) {
                    if pair.len() == 2 && pair[0] == "--add-dir" {
                        if !tail
                            .windows(2)
                            .any(|w| w[0] == "--add-dir" && w[1] == pair[1])
                        {
                            tail.extend_from_slice(pair);
                        }
                    } else {
                        tail.extend(pair.iter().cloned());
                    }
                }
                // T-1234: reapply the agent's default approval mode on every headed resume.
                let tail = self
                    .revive_tail_with_default_mode(row.agent_id.as_deref(), kind.as_str(), &tail)
                    .await;
                let fb = (backend == "tmux").then_some("legacy_backend_fallback_to_pty");
                Ok(RevivePlan::HeadedPty(meta(cwd, fb), tail, gw))
            }
        }
    }

    pub(super) async fn codex_upstream_socket_and_pid(
        &self,
        sid: &SessionId,
    ) -> Result<(std::path::PathBuf, Option<u32>), ContractError> {
        let state = nexus_harness_codex::storage::CodexRuntimeStateRepo::new(&self.store)
            .find_by_runtime_id(sid)
            .await
            .map_err(|e| e.to_contract_error())?;
        let recorded_pid = state
            .as_ref()
            .and_then(|s| s.app_server_pid)
            .and_then(|p| u32::try_from(p).ok())
            .filter(|&p| p > 0);
        if let Some(sock) = state.and_then(|s| s.app_server_sock) {
            return Ok((sock, recorded_pid));
        }
        let shared_sock = nexus_harness_codex::CodexAppServer::shared_socket_path_for_state_dir(
            &nexus_common::resolve_nexus_home(),
        );
        Ok((shared_sock, recorded_pid))
    }

    #[allow(dead_code)]
    pub(super) async fn codex_upstream_socket_path(
        &self,
        sid: &SessionId,
    ) -> Result<std::path::PathBuf, ContractError> {
        self.codex_upstream_socket_and_pid(sid)
            .await
            .map(|(sock, _)| sock)
    }

    /// Effective startup-revive attempt timeout for a headless ACP runtime.
    /// Default startup-revive attempt timeout is 30 s, whereas a cold ACP harness
    /// initialize + large session/resume can legitimately take up to ~120 s.
    /// Only extends when running with a >= 10 s production budget so explicit
    /// short test timeouts (< 10 s) remain exact.
    pub(super) fn acp_revive_attempt_timeout(base: std::time::Duration) -> std::time::Duration {
        if base >= std::time::Duration::from_secs(10) {
            base.max(std::time::Duration::from_secs(120))
        } else {
            base
        }
    }

    pub(super) fn revive_attempt_timeout_for_plan(&self, plan: &RevivePlan) -> std::time::Duration {
        let base = std::time::Duration::from_millis(self.startup_revive.attempt_timeout_ms);
        match plan {
            RevivePlan::Acp(..) => Self::acp_revive_attempt_timeout(base),
            RevivePlan::CodexAppServer(m, _, sdir, tid, homes, _, _, _, _) => self
                .pty
                .as_ref()
                .map(|sup| {
                    sup.recommended_appserver_revive_timeout(
                        base,
                        sdir,
                        &m.row.session_id,
                        tid,
                        homes,
                    )
                })
                .unwrap_or(base),
            _ => base,
        }
    }

    // The viewer and the dedicated server can outlive the daemon independently.
    // Decide which server owns the credential before preparing any launch token.
    #[cfg(target_os = "linux")]
    pub(super) async fn codex_survivor(
        &self,
        sid: &SessionId,
        socket: &std::path::Path,
    ) -> Result<Option<(u32, u64)>, ContractError> {
        let (recorded, pid) = self.codex_upstream_socket_and_pid(sid).await?;
        let expected = (socket == recorded).then_some(pid).flatten();
        nexus_harness_codex::CodexAppServer::surviving_generation(socket, expected)
            .await
            .map_err(pty_err)
    }

    pub(super) async fn prepare_revive_mcp_hub(
        &self,
        plan: &mut RevivePlan,
    ) -> Result<Option<String>, ContractError> {
        #[cfg(target_os = "linux")]
        if let RevivePlan::CodexAppServer(m, _, state_dir, _, _, _, mux, dir, _) = plan {
            let sid = &m.row.session_id;
            let dedicated = std::path::Path::new(state_dir).join("codex-sessions").join(&sid.0);
            let server_dir = dir.as_ref().unwrap_or(&dedicated);
            if !nexus_harness_codex::is_shared_app_server_dir(server_dir) {
                let socket = server_dir.join("codex.sock");
                let generation = self.codex_survivor(sid, &socket).await?;
                if (*mux || dir.is_some()) && generation.is_none()
                    || m.codex_generation.is_some() && m.codex_generation != generation
                {
                    return Err(pty_err("Codex server changed during adoption"));
                }
                if let Some(generation) = generation {
                    if !m.row.client_key.as_deref().is_some_and(nexus_store::client_key::is_stored) {
                        return Err(pty_err("Codex session launch key revoked or missing"));
                    }
                    m.codex_generation = Some(generation);
                    *dir = Some(server_dir.clone());
                    return Ok(None);
                }
            }
        }
        // A respawn hands the new process a handle this daemon can still produce in plaintext
        // (the store keeps only its hash); adopted live processes keep theirs.
        if let RevivePlan::Acp(m, ..)
        | RevivePlan::CodexAppServer(m, _, _, _, _, _, false, ..)
        | RevivePlan::OpenCodePlugin(m, ..)
        | RevivePlan::HeadedPty(m, ..) = plan
        {
            let key = self
                .launch_client_key(&m.row.session_id)
                .await
                .map_err(|error| error.to_contract_error())?;
            if key == m.row.session_id.0 || key.is_empty() {
                return Err(pty_err("session launch key revoked or missing"));
            }
            m.row.client_key = Some(key);
        }
        let meta = match plan {
            RevivePlan::AlreadyLive | RevivePlan::AdoptMux(_) => return Ok(None),
            RevivePlan::CodexAppServer(_, _, _, _, _, _, true, ..) => return Ok(None),
            RevivePlan::Acp(m, ..)
            | RevivePlan::CodexAppServer(m, _, _, _, _, _, false, ..)
            | RevivePlan::OpenCodePlugin(m, ..)
            | RevivePlan::HeadedPty(m, ..) => m,
        };
        if meta.mcp_hub.is_none() {
            meta.mcp_hub = self
                .issue_mcp_hub_launch_config(
                    meta.agent_id(),
                    &meta.row.session_id,
                    &nexus_common::new_binding_id(),
                    meta.name(),
                    &meta.row.project,
                    meta.row.role.clone(),
                    meta.kind.as_str(),
                    Some(meta.client_key()),
                    Some(std::path::Path::new(&meta.cwd)),
                )
                .await?;
            meta.mcp_hub_guard = Some(self.guard_issued_mcp_hub_token(meta.mcp_hub.as_ref()));
        }
        Ok(meta.mcp_hub.as_ref().map(|h| h.token.clone()))
    }

    pub(super) async fn spawn_unpublished_runtime(
        &self,
        plan: RevivePlan,
    ) -> Result<Option<UnpublishedRuntime>, SpawnRuntimeError> {
        self.spawn_unpublished_runtime_with_cancellation(plan, None)
            .await
    }

    async fn spawn_unpublished_runtime_with_cancellation(
        &self,
        mut plan: RevivePlan,
        cancellation: Option<(
            tokio_util::sync::CancellationToken,
            tokio_util::sync::CancellationToken,
        )>,
    ) -> Result<Option<UnpublishedRuntime>, SpawnRuntimeError> {
        let _ = self
            .prepare_revive_mcp_hub(&mut plan)
            .await
            .map_err(SpawnRuntimeError::Other)?;
        // T-1864: detect non-Nexus processes holding the native conversation before spawning.
        // Registered identities are Nexus-owned (automatic takeover with warn log); unregistered
        // active interactive holders hold deliveries until operator takeover or holder exit.
        let holder_check_target: Option<(&SessionRow, &str)> = match &plan {
            RevivePlan::Acp(m, ..)
            | RevivePlan::CodexAppServer(m, ..)
            | RevivePlan::OpenCodePlugin(m, ..)
            | RevivePlan::HeadedPty(m, ..) => Some((&m.row, m.kind.as_str())),
            RevivePlan::AlreadyLive | RevivePlan::AdoptMux(_) => None,
        };
        if let Some((row, harness)) = holder_check_target {
            if let Err(err) =
                crate::daemon::external_holder::resolve_external_holders_before_revive(
                    self, row, harness, false,
                )
                .await
            {
                return Err(SpawnRuntimeError::Other(err));
            }
        }
        let size = portable_pty::PtySize {
            rows: nexus_pty::DEFAULT_UNATTACHED_PTY_ROWS,
            cols: nexus_pty::DEFAULT_UNATTACHED_PTY_COLS,
            pixel_width: 0,
            pixel_height: 0,
        };
        let exe = std::env::current_exe()
            .ok()
            .and_then(|p| p.to_str().map(String::from))
            .unwrap_or_else(|| "nexus".into());
        let sup = || {
            self.pty
                .as_ref()
                .ok_or_else(|| SpawnRuntimeError::Other(pty_err("missing supervisor")))
        };
        let evs = || {
            self.loop_wiring
                .as_ref()
                .map(|w| w.events.clone())
                .ok_or_else(|| SpawnRuntimeError::Other(pty_err("missing loop wiring")))
        };
        match plan {
            RevivePlan::AlreadyLive => Ok(None),
            RevivePlan::Acp(
                mut m,
                prep,
                obs,
                cwd,
                mut env,
                resume_model,
                fallback,
                extra_workspace_dirs,
                initial_session_mode,
            ) => {
                let agent = self
                    .agent_concrete
                    .as_ref()
                    .ok_or_else(|| SpawnRuntimeError::Other(pty_err("missing concrete agent")))?;
                let mcp_hub = m.mcp_hub.clone();
                let headless_proxy_attached = match self
                    .prepare_headless_proxy_env_with_resume_key(
                        &m.kind,
                        m.agent_id(),
                        &m.row.session_id,
                        &mut env,
                        m.row.harness_session_id.as_deref(),
                    )
                    .await
                {
                    Ok(attached) => attached,
                    Err(error) => {
                        m.revoke_mcp_hub_now().await;
                        return Err(SpawnRuntimeError::Other(error));
                    }
                };
                let res = agent
                    .spawn_unpublished_session_with_cleanup_evidence(
                        m.row.session_id.clone(),
                        m.name(),
                        &m.row.project,
                        prep,
                        cwd,
                        env,
                        m.row.harness_session_id.as_deref(),
                        obs.as_ref().map(|o| o.sink()),
                        resume_model,
                        fallback,
                        cancellation,
                        mcp_hub,
                        extra_workspace_dirs,
                        initial_session_mode,
                    )
                    .await;
                match res {
                    Ok(u) => Ok(Some(UnpublishedRuntime::Acp(m, u, obs))),
                    Err(failure) => {
                        if headless_proxy_attached {
                            self.detach_headless_proxy_route(m.kind.as_str(), &m.row.session_id)
                                .await;
                        }
                        m.revoke_mcp_hub_now().await;
                        if failure.native_owner_absent {
                            Err(SpawnRuntimeError::NativeAbsent(failure.error))
                        } else {
                            Err(SpawnRuntimeError::Other(failure.error))
                        }
                    }
                }
            }
            RevivePlan::CodexAppServer(
                mut m,
                rep,
                sdir,
                tid,
                homes,
                obs,
                adopt_existing_mux,
                adopt_server_dir,
                stale_v2_viewer,
            ) => {
                let supervisor = sup()?;
                if let Some((stale_manifest, upstream_sock, proof)) = stale_v2_viewer {
                    supervisor
                        .stop_verified_stale_mux_owner_with_proof(
                            &m.row.session_id,
                            &stale_manifest,
                            &upstream_sock,
                            &proof,
                        )
                        .await
                        .map_err(|msg| SpawnRuntimeError::HostConflict(pty_err(msg)))?;
                }
                let base_timeout =
                    std::time::Duration::from_millis(self.startup_revive.attempt_timeout_ms);
                let adopt_server = adopt_existing_mux || adopt_server_dir.is_some();
                let mcp_hub = if adopt_server {
                    // The existing process already has its launch configuration.
                    m.revoke_mcp_hub_now().await;
                    None
                } else {
                    m.mcp_hub.clone()
                };
                let mut codex_proxy_attached = false;
                if !adopt_server {
                    let codex_proxy_enabled = match self
                        .resolve_and_validate_agent_proxy_enabled(m.agent_id(), "codex")
                        .await
                    {
                        Ok(enabled) => enabled,
                        Err(error) => {
                            m.revoke_mcp_hub_now().await;
                            return Err(SpawnRuntimeError::Other(error));
                        }
                    };
                    match crate::daemon::proxy_control::policy::try_prepare_route_for_agent(
                        "codex",
                        m.agent_id(),
                        &m.row.session_id.0,
                        codex_proxy_enabled,
                        || {
                            crate::daemon::proxy_control::codex_route::prepare_codex_proxy_route(
                                self,
                                m.agent_id(),
                                &m.row.session_id.0,
                                &m.row.session_id.0,
                            )
                        },
                    )
                    .await
                    {
                        Ok(Some(route)) => {
                            // T-1864: Record explicit native store binding and migrate any legacy
                            // Codex thread to `nexus_proxy` with a backup before cold resume — or
                            // fail explicitly, never silently stay direct.
                            if !tid.trim().is_empty() {
                                let source_codex_home = homes
                                    .iter()
                                    .find(|home| {
                                        nexus_harness_codex::rollout_trim::find_codex_rollout_path(
                                            home, &tid,
                                        )
                                        .is_some()
                                    })
                                    .cloned()
                                    .or_else(|| homes.first().cloned());
                                if let Some(store_home) = source_codex_home.as_deref() {
                                    let _ =
                                        nexus_harness_codex::storage::CodexRuntimeStateRepo::new(
                                            &self.store,
                                        )
                                        .upsert_native_store_binding(
                                            &m.row.session_id,
                                            Some(&tid),
                                            store_home,
                                        )
                                        .await;
                                    match nexus_harness_codex::rollout_trim::migrate_codex_thread_to_nexus_proxy(
                                        store_home,
                                        &tid,
                                    )
                                    .await
                                    {
                                        Ok(
                                            nexus_harness_codex::rollout_trim::CodexProviderMigrationOutcome::Migrated {
                                                from_provider,
                                                rollout_path,
                                                rollout_backup_path,
                                                updated_sqlite_dbs,
                                                ..
                                            },
                                        ) => {
                                            tracing::info!(
                                                target: "nexus::proxy",
                                                event = "proxy.codex.legacy_provider_migrated",
                                                harness = "codex",
                                                agent_id = %m.agent_id(),
                                                session_id = %m.row.session_id.0,
                                                thread_id = %tid,
                                                from_provider = %from_provider,
                                                to_provider = "nexus_proxy",
                                                rollout_path = %rollout_path.display(),
                                                backup_path = %rollout_backup_path
                                                    .as_ref()
                                                    .map(|p| p.display().to_string())
                                                    .unwrap_or_default(),
                                                updated_sqlite_count = updated_sqlite_dbs.len(),
                                                "migrated legacy headed Codex thread to nexus_proxy with backup before resume"
                                            );
                                        }
                                        Ok(_) => {}
                                        Err(err) => {
                                            let _ = route.retire().await;
                                            m.revoke_mcp_hub_now().await;
                                            tracing::error!(
                                                target: "nexus::proxy",
                                                event = "proxy.codex.legacy_provider_migration_failed",
                                                harness = "codex",
                                                agent_id = %m.agent_id(),
                                                session_id = %m.row.session_id.0,
                                                thread_id = %tid,
                                                codex_home = %store_home.display(),
                                                error = %err,
                                                "failed to migrate legacy headed Codex thread to nexus_proxy; refusing silent direct fallback"
                                            );
                                            self.clear_session_proxy_slot(&m.row.session_id);
                                            self.delivery_confirmation
                                                .set_session_proxy_routed(&m.row.session_id.0, false);
                                            return Err(SpawnRuntimeError::Other(
                                                nexus_contracts::ContractError {
                                                    code: -32004,
                                                    message: format!(
                                                        "codex legacy model_provider migration to nexus_proxy failed (refusing silent direct fallback): {err}"
                                                    ),
                                                },
                                            ));
                                        }
                                    }
                                }
                            }
                            supervisor.attach_codex_proxy_route(m.row.session_id.clone(), route);
                            self.delivery_confirmation
                                .set_session_proxy_routed(&m.row.session_id.0, true);
                            codex_proxy_attached = true;
                        }
                        Ok(None) => {
                            self.clear_session_proxy_slot(&m.row.session_id);
                            self.delivery_confirmation
                                .set_session_proxy_routed(&m.row.session_id.0, false);
                        }
                        Err(error) => {
                            m.revoke_mcp_hub_now().await;
                            return Err(SpawnRuntimeError::Other(error));
                        }
                    }
                } else if crate::daemon::proxy_control::codex_route::has_persisted_codex_proxy_route(
                    self.nexus_home(),
                    &m.row.session_id.0,
                ) {
                    let codex_proxy_enabled = self.agent_proxy_enabled(m.agent_id()).await;
                    match crate::daemon::proxy_control::policy::try_prepare_route_for_agent(
                        "codex",
                        m.agent_id(),
                        &m.row.session_id.0,
                        codex_proxy_enabled,
                        || {
                            crate::daemon::proxy_control::codex_route::restore_codex_proxy_route(
                                self,
                                m.agent_id(),
                                &m.row.session_id.0,
                                &m.row.session_id.0,
                            )
                        },
                    )
                    .await
                    {
                        Ok(Some(route)) => {
                            supervisor.attach_codex_proxy_route(m.row.session_id.clone(), route);
                            codex_proxy_attached = true;
                        }
                        // Auto mode may fall back to direct for a fresh launch.
                        // A running server cannot change its inherited endpoint.
                        Ok(None) => return Err(SpawnRuntimeError::Other(pty_err(
                            "proxy_unavailable: cannot restore surviving Codex server route",
                        ))),
                        Err(error) => {
                            m.revoke_mcp_hub_now().await;
                            return Err(SpawnRuntimeError::Other(error));
                        }
                    }
                }
                match supervisor
                    .spawn_unpublished_codex_appserver_with_mcp_hub(
                        m.target(&rep, size),
                        &exe,
                        evs()?,
                        &sdir,
                        tid,
                        homes,
                        Some(self.codex_thread_persistence_callback()),
                        Some(obs.reporting()),
                        base_timeout,
                        adopt_existing_mux,
                        adopt_server_dir.as_deref(),
                        mcp_hub,
                    )
                    .await
                {
                    Ok(u) => Ok(Some(UnpublishedRuntime::CodexAppServer(m, u, obs))),
                    Err(err) => {
                        if codex_proxy_attached {
                            if let Some(route) =
                                supervisor.detach_codex_proxy_route(&m.row.session_id)
                            {
                                if !adopt_server {
                                    let _ = route.retire().await;
                                }
                            }
                        }
                        m.revoke_mcp_hub_now().await;
                        Err(map_pty_spawn_error(err))
                    }
                }
            }
            RevivePlan::OpenCodePlugin(mut m, sdir, argv, nkey, iso, obs) => {
                let mcp_hub = m.mcp_hub.clone();
                let supervisor = sup()?;
                let mut opencode_proxy_attached = false;
                let opencode_proxy_enabled = match self
                    .resolve_and_validate_agent_proxy_enabled(m.agent_id(), "opencode")
                    .await
                {
                    Ok(enabled) => enabled,
                    Err(error) => {
                        m.revoke_mcp_hub_now().await;
                        return Err(SpawnRuntimeError::Other(error));
                    }
                };
                match crate::daemon::proxy_control::policy::try_prepare_route_for_agent(
                    "opencode",
                    m.agent_id(),
                    &m.row.session_id.0,
                    opencode_proxy_enabled,
                    || {
                        crate::daemon::proxy_control::opencode_route::prepare_opencode_proxy_route(
                            self,
                            m.agent_id(),
                            &m.row.session_id.0,
                            &m.row.session_id.0,
                        )
                    },
                )
                .await
                {
                    Ok(Some(route)) => {
                        supervisor.attach_opencode_proxy_route(m.row.session_id.clone(), route);
                        opencode_proxy_attached = true;
                    }
                    Ok(None) => {}
                    Err(error) => {
                        m.revoke_mcp_hub_now().await;
                        return Err(SpawnRuntimeError::Other(error));
                    }
                }
                match supervisor
                    .spawn_unpublished_opencode_plugin_with_mcp_hub(
                        m.target(m.agent_id(), size),
                        evs()?,
                        &sdir,
                        &argv,
                        Some(&nkey),
                        iso,
                        "mux",
                        Some(obs.reporting()),
                        mcp_hub,
                    )
                    .await
                {
                    Ok(u) => Ok(Some(UnpublishedRuntime::OpenCodePlugin(m, u, obs))),
                    Err(err) => {
                        if opencode_proxy_attached {
                            if let Some(route) =
                                supervisor.detach_opencode_proxy_route(&m.row.session_id)
                            {
                                let _ = route.retire().await;
                            }
                        }
                        m.revoke_mcp_hub_now().await;
                        Err(map_pty_spawn_error(err))
                    }
                }
            }
            RevivePlan::HeadedPty(mut m, tail, gw) => {
                let (e, b) = (
                    self.loop_wiring.as_ref().map(|w| w.events()),
                    self.loop_wiring.as_ref().map(|w| w.bell()),
                );
                let mcp_hub = m.mcp_hub.clone();
                let supervisor = sup()?;
                let mut claude_proxy_attached = false;
                let mut agy_proxy_attached = false;
                let mut codex_proxy_attached = false;
                let mut hermes_proxy_attached = false;
                let mut pi_proxy_attached = false;
                let headed_proxy_enabled = match self
                    .resolve_and_validate_agent_proxy_enabled(m.agent_id(), m.kind.as_str())
                    .await
                {
                    Ok(enabled) => enabled,
                    Err(error) => {
                        m.revoke_mcp_hub_now().await;
                        return Err(SpawnRuntimeError::Other(error));
                    }
                };
                if m.kind.as_str() == "claude" {
                    match crate::daemon::proxy_control::policy::try_prepare_route_for_agent(
                        "claude",
                        m.agent_id(),
                        &m.row.session_id.0,
                        headed_proxy_enabled,
                        || {
                            crate::daemon::proxy_control::claude_route::prepare_claude_proxy_route(
                                self,
                                m.agent_id(),
                                &m.row.session_id.0,
                                &m.row.session_id.0,
                            )
                        },
                    )
                    .await
                    {
                        Ok(Some(route)) => {
                            supervisor.attach_claude_proxy_route(m.row.session_id.clone(), route);
                            claude_proxy_attached = true;
                        }
                        Ok(None) => {}
                        Err(error) => {
                            m.revoke_mcp_hub_now().await;
                            return Err(SpawnRuntimeError::Other(error));
                        }
                    }
                }
                if m.kind.as_str() == "agy" {
                    match crate::daemon::proxy_control::policy::try_prepare_route_for_agent(
                        "agy",
                        m.agent_id(),
                        &m.row.session_id.0,
                        headed_proxy_enabled,
                        || {
                            crate::daemon::proxy_control::agy_route::prepare_agy_proxy_route(
                                self,
                                m.agent_id(),
                                &m.row.session_id.0,
                                &m.row.session_id.0,
                            )
                        },
                    )
                    .await
                    {
                        Ok(Some(route)) => {
                            supervisor.attach_agy_proxy_route(m.row.session_id.clone(), route);
                            agy_proxy_attached = true;
                        }
                        Ok(None) => {}
                        Err(error) => {
                            m.revoke_mcp_hub_now().await;
                            return Err(SpawnRuntimeError::Other(error));
                        }
                    }
                }
                if m.kind.as_str() == "codex" {
                    match crate::daemon::proxy_control::policy::try_prepare_route_for_agent(
                        "codex",
                        m.agent_id(),
                        &m.row.session_id.0,
                        headed_proxy_enabled,
                        || {
                            crate::daemon::proxy_control::codex_route::prepare_codex_proxy_route(
                                self,
                                m.agent_id(),
                                &m.row.session_id.0,
                                &m.row.session_id.0,
                            )
                        },
                    )
                    .await
                    {
                        Ok(Some(route)) => {
                            supervisor.attach_codex_proxy_route(m.row.session_id.clone(), route);
                            codex_proxy_attached = true;
                        }
                        Ok(None) => {}
                        Err(error) => {
                            m.revoke_mcp_hub_now().await;
                            return Err(SpawnRuntimeError::Other(error));
                        }
                    }
                }
                if m.kind.as_str() == "hermes" {
                    match crate::daemon::proxy_control::policy::try_prepare_route_for_agent(
                        "hermes",
                        m.agent_id(),
                        &m.row.session_id.0,
                        headed_proxy_enabled,
                        || {
                            crate::daemon::proxy_control::hermes_route::prepare_hermes_proxy_route(
                                self,
                                m.agent_id(),
                                &m.row.session_id.0,
                                &m.row.session_id.0,
                            )
                        },
                    )
                    .await
                    {
                        Ok(Some(route)) => {
                            supervisor.attach_hermes_proxy_route(m.row.session_id.clone(), route);
                            hermes_proxy_attached = true;
                        }
                        Ok(None) => {}
                        Err(error) => {
                            m.revoke_mcp_hub_now().await;
                            return Err(SpawnRuntimeError::Other(error));
                        }
                    }
                }
                if m.kind.as_str() == "pi" {
                    match crate::daemon::proxy_control::policy::try_prepare_route_for_agent(
                        "pi",
                        m.agent_id(),
                        &m.row.session_id.0,
                        headed_proxy_enabled,
                        || {
                            crate::daemon::proxy_control::pi_route::prepare_pi_proxy_route(
                                self,
                                m.agent_id(),
                                &m.row.session_id.0,
                                &m.row.session_id.0,
                            )
                        },
                    )
                    .await
                    {
                        Ok(Some(route)) => {
                            supervisor.attach_pi_proxy_route(m.row.session_id.clone(), route);
                            pi_proxy_attached = true;
                        }
                        Ok(None) => {}
                        Err(error) => {
                            m.revoke_mcp_hub_now().await;
                            return Err(SpawnRuntimeError::Other(error));
                        }
                    }
                }
                match supervisor
                    .spawn_unpublished_mux_with_mcp_hub(
                        m.target(m.agent_id(), size),
                        &m.kind,
                        &exe,
                        &tail,
                        e,
                        b,
                        gw.as_ref().map(|o| o.reporting()),
                        mcp_hub,
                    )
                    .await
                {
                    Ok(u) => Ok(Some(UnpublishedRuntime::HeadedPty(m, u, gw))),
                    Err(err) => {
                        if claude_proxy_attached {
                            if let Some(route) =
                                supervisor.detach_claude_proxy_route(&m.row.session_id)
                            {
                                let _ = route.retire().await;
                            }
                        }
                        if agy_proxy_attached {
                            if let Some(route) =
                                supervisor.detach_agy_proxy_route(&m.row.session_id)
                            {
                                let _ = route.retire().await;
                            }
                        }
                        if codex_proxy_attached {
                            if let Some(route) =
                                supervisor.detach_codex_proxy_route(&m.row.session_id)
                            {
                                let _ = route.retire().await;
                            }
                        }
                        if hermes_proxy_attached {
                            if let Some(route) =
                                supervisor.detach_hermes_proxy_route(&m.row.session_id)
                            {
                                let _ = route.retire().await;
                            }
                        }
                        if pi_proxy_attached {
                            if let Some(route) =
                                supervisor.detach_pi_proxy_route(&m.row.session_id)
                            {
                                let _ = route.retire().await;
                            }
                        }
                        m.revoke_mcp_hub_now().await;
                        Err(map_pty_spawn_error(err))
                    }
                }
            }
            RevivePlan::AdoptMux(m) => {
                let supervisor = sup()?;
                let mut claude_proxy_attached = false;
                let mut agy_proxy_attached = false;
                let mut codex_proxy_attached = false;
                let mut hermes_proxy_attached = false;
                let mut pi_proxy_attached = false;
                let adopt_proxy_enabled = self.agent_proxy_enabled(m.agent_id()).await;
                if m.kind.as_str() == "claude"
                    && crate::daemon::proxy_control::claude_route::has_persisted_claude_proxy_route(
                        self.nexus_home(),
                        &m.row.session_id.0,
                    )
                {
                    match crate::daemon::proxy_control::policy::try_prepare_route_for_agent(
                        "claude",
                        m.agent_id(),
                        &m.row.session_id.0,
                        adopt_proxy_enabled,
                        || {
                            crate::daemon::proxy_control::claude_route::restore_proxy_route(
                                self,
                                m.agent_id(),
                                &m.row.session_id.0,
                                &m.row.session_id.0,
                            )
                        },
                    )
                    .await
                    {
                        Ok(Some(route)) => {
                            supervisor.attach_claude_proxy_route(m.row.session_id.clone(), route);
                            claude_proxy_attached = true;
                        }
                        Ok(None) => {}
                        Err(error) => {
                            return Err(SpawnRuntimeError::Other(error));
                        }
                    }
                }
                if m.kind.as_str() == "agy"
                    && crate::daemon::proxy_control::agy_route::has_persisted_agy_proxy_route(
                        self.nexus_home(),
                        &m.row.session_id.0,
                    )
                {
                    match crate::daemon::proxy_control::policy::try_prepare_route_for_agent(
                        "agy",
                        m.agent_id(),
                        &m.row.session_id.0,
                        adopt_proxy_enabled,
                        || {
                            crate::daemon::proxy_control::agy_route::restore_agy_proxy_route(
                                self,
                                m.agent_id(),
                                &m.row.session_id.0,
                                &m.row.session_id.0,
                            )
                        },
                    )
                    .await
                    {
                        Ok(Some(route)) => {
                            supervisor.attach_agy_proxy_route(m.row.session_id.clone(), route);
                            agy_proxy_attached = true;
                        }
                        Ok(None) => {}
                        Err(error) => {
                            return Err(SpawnRuntimeError::Other(error));
                        }
                    }
                }
                if m.kind.as_str() == "codex"
                    && crate::daemon::proxy_control::codex_route::has_persisted_codex_proxy_route(
                        self.nexus_home(),
                        &m.row.session_id.0,
                    )
                {
                    match crate::daemon::proxy_control::policy::try_prepare_route_for_agent(
                        "codex",
                        m.agent_id(),
                        &m.row.session_id.0,
                        adopt_proxy_enabled,
                        || {
                            crate::daemon::proxy_control::codex_route::restore_codex_proxy_route(
                                self,
                                m.agent_id(),
                                &m.row.session_id.0,
                                &m.row.session_id.0,
                            )
                        },
                    )
                    .await
                    {
                        Ok(Some(route)) => {
                            supervisor.attach_codex_proxy_route(m.row.session_id.clone(), route);
                            codex_proxy_attached = true;
                        }
                        Ok(None) => {}
                        Err(error) => {
                            return Err(SpawnRuntimeError::Other(error));
                        }
                    }
                }
                if m.kind.as_str() == "hermes"
                    && crate::daemon::proxy_control::hermes_route::has_persisted_hermes_proxy_route(
                        self.nexus_home(),
                        &m.row.session_id.0,
                    )
                {
                    match crate::daemon::proxy_control::policy::try_prepare_route_for_agent(
                        "hermes",
                        m.agent_id(),
                        &m.row.session_id.0,
                        adopt_proxy_enabled,
                        || {
                            crate::daemon::proxy_control::hermes_route::restore_hermes_proxy_route(
                                self,
                                m.agent_id(),
                                &m.row.session_id.0,
                                &m.row.session_id.0,
                            )
                        },
                    )
                    .await
                    {
                        Ok(Some(route)) => {
                            supervisor.attach_hermes_proxy_route(m.row.session_id.clone(), route);
                            hermes_proxy_attached = true;
                        }
                        Ok(None) => {}
                        Err(error) => {
                            return Err(SpawnRuntimeError::Other(error));
                        }
                    }
                }
                if m.kind.as_str() == "pi"
                    && crate::daemon::proxy_control::pi_route::has_persisted_pi_proxy_route(
                        self.nexus_home(),
                        &m.row.session_id.0,
                    )
                {
                    match crate::daemon::proxy_control::policy::try_prepare_route_for_agent(
                        "pi",
                        m.agent_id(),
                        &m.row.session_id.0,
                        adopt_proxy_enabled,
                        || {
                            crate::daemon::proxy_control::pi_route::restore_pi_proxy_route(
                                self,
                                m.agent_id(),
                                &m.row.session_id.0,
                                &m.row.session_id.0,
                            )
                        },
                    )
                    .await
                    {
                        Ok(Some(route)) => {
                            supervisor.attach_pi_proxy_route(m.row.session_id.clone(), route);
                            pi_proxy_attached = true;
                        }
                        Ok(None) => {}
                        Err(error) => {
                            return Err(SpawnRuntimeError::Other(error));
                        }
                    }
                }
                match supervisor
                    .prepare_adopted_mux(
                        &m.row.session_id,
                        headed_runtime_kind(&m.kind),
                        Some(m.kind.as_str()),
                    )
                    .await
                {
                    Ok(u) => Ok(Some(UnpublishedRuntime::AdoptedMux(m, u))),
                    Err(err) => {
                        if claude_proxy_attached {
                            let _ = supervisor.detach_claude_proxy_route(&m.row.session_id);
                        }
                        if agy_proxy_attached {
                            let _ = supervisor.detach_agy_proxy_route(&m.row.session_id);
                        }
                        if codex_proxy_attached {
                            let _ = supervisor.detach_codex_proxy_route(&m.row.session_id);
                        }
                        if hermes_proxy_attached {
                            let _ = supervisor.detach_hermes_proxy_route(&m.row.session_id);
                        }
                        if pi_proxy_attached {
                            let _ = supervisor.detach_pi_proxy_route(&m.row.session_id);
                        }
                        Err(map_pty_spawn_error(err))
                    }
                }
            }
        }
    }

    fn unpublished_can_bind(&self, u: &UnpublishedRuntime) -> bool {
        match u {
            UnpublishedRuntime::Acp(m, _, _) => self
                .agent_concrete
                .as_ref()
                .is_some_and(|a| !a.is_live(&m.row.session_id)),
            UnpublishedRuntime::CodexAppServer(m, _, _) => self
                .pty
                .as_ref()
                .is_some_and(|s| !s.codex_transport().is_bound(&m.row.session_id)),
            UnpublishedRuntime::OpenCodePlugin(m, _, _) => self.pty.as_ref().is_some_and(|s| {
                !(s.has_opencode_plugin(&m.row.session_id)
                    && s.transport().is_harness_alive(&m.row.session_id) == Some(true))
            }),
            UnpublishedRuntime::HeadedPty(m, _, _) | UnpublishedRuntime::AdoptedMux(m, _) => {
                self.pty.is_some() && self.agent.is_harness_alive(&m.row.session_id) != Some(true)
            }
        }
    }

    /// Commit identity while the adapter is still unpublished, before binding or
    /// fleet success. Prior capsule/root comes from planning, before observer claim.
    async fn establish_owned_acp_identity(
        &self,
        meta: &PlanMeta,
        unpublished: &UnpublishedAcpSession,
        observation: Option<&AdapterObservation>,
    ) -> Result<(), ContractError> {
        if unpublished.session_id() != &meta.row.session_id {
            tracing::warn!(
                session_id = %meta.row.session_id.0,
                unpublished_session_id = %unpublished.session_id().0,
                reason = "session_id_mismatch",
                "owned native ACP identity publication refused"
            );
            return Err(pty_err(
                "Resumed session ID did not match the agent being brought back.",
            ));
        }
        let Some(native_root) = unpublished.native_root() else {
            // Explicit requested-key publications must confirm the selected native root; an
            // unobserved/rootless adapter cannot bypass expected-key verification.
            if let Some(expected) = meta
                .acp_identity
                .as_ref()
                .and_then(|prior| prior.expected_key.as_deref())
            {
                return Err(ContractError {
                    code: nexus_contracts::codes::INVALID_PARAMS,
                    message: format!(
                        "ACP adapter did not report a native root to confirm requested key {expected:?}"
                    ),
                });
            }
            // Legacy unobserved adapters without an explicit requested key acquire no new authority.
            return if observation.is_none() {
                Ok(())
            } else {
                Err(pty_err(
                    "opened adapter supplied no native root for owned native ACP identity publication",
                ))
            };
        };
        let Some(prior) = meta.acp_identity.as_ref() else {
            tracing::warn!(
                session_id = %meta.row.session_id.0,
                reason = "missing_acp_identity_plan",
                "owned native ACP identity publication refused"
            );
            return Err(pty_err(
                "Resume plan did not capture the agent's ACP identity; try resuming again or start a new conversation.",
            ));
        };
        if let Some(expected) = prior.expected_key.as_deref() {
            if native_root != expected {
                return Err(ContractError {
                    code: nexus_contracts::codes::INVALID_PARAMS,
                    message: format!(
                        "published ACP native root {native_root:?} does not match requested key {expected:?}"
                    ),
                });
            }
        }
        let _transition = self.store.lock_presence_transition().await;
        let mut prior_capsule = prior.capsule.clone();
        for attempt in 0..2 {
            let current_row = Sessions::new(&self.store)
                .find_by_session_id(&meta.row.session_id)
                .await
                .map_err(|e| e.to_contract_error())?
                .ok_or_else(|| {
                    tracing::warn!(
                        session_id = %meta.row.session_id.0,
                        reason = "session_row_missing",
                        "owned native ACP identity publication refused"
                    );
                    pty_err("Agent session record disappeared while resuming.")
                })?;
            if current_row.agent_id != prior.compatibility.agent_id
                || current_row.agent != prior.compatibility.agent
                || current_row.project != prior.compatibility.project
                || current_row.cwd != prior.compatibility.cwd
                || current_row.transport != prior.compatibility.transport
                || current_row.harness_session_id != prior.compatibility.harness_session_id
                || self
                    .agent_concrete
                    .as_ref()
                    .is_some_and(|agent| agent.is_live(&meta.row.session_id))
            {
                tracing::warn!(
                    session_id = %meta.row.session_id.0,
                    reason = "session_row_compatibility_changed",
                    "owned native ACP identity publication refused"
                );
                return Err(pty_err(
                    "Agent settings or conversation ID changed while resuming; try again.",
                ));
            }
            let runtime = AgentRuntimes::new(&self.store)
                .find_by_runtime_id(&meta.row.session_id.0)
                .await
                .map_err(|e| e.to_contract_error())?
                .ok_or_else(|| {
                    tracing::warn!(
                        session_id = %meta.row.session_id.0,
                        reason = "runtime_row_missing",
                        "owned native ACP identity publication refused"
                    );
                    pty_err("Agent runtime record disappeared while resuming.")
                })?;
            if observation.is_some_and(|observed| !observed.owns_runtime_observer(&runtime))
                || (observation.is_none() && runtime.model_observer_token.is_some())
            {
                tracing::warn!(
                    session_id = %meta.row.session_id.0,
                    reason = "observer_ownership_mismatch",
                    "owned native ACP identity publication refused"
                );
                return Err(pty_err(
                    "Another process took over this agent while resuming.",
                ));
            }
            let outcome = AgentRuntimes::new(&self.store)
                .commit_owned_acp_identity_detailed(
                    &runtime,
                    prior_capsule.as_ref(),
                    &current_row,
                    native_root,
                    unpublished.used_fresh_fallback(),
                )
                .await
                .map_err(|e| e.to_contract_error())?;
            if outcome.is_committed()
                && !observation.is_some_and(|observed| !observed.owns_runtime_observer(&runtime))
            {
                return Ok(());
            }
            if attempt == 0 && observation.is_some() {
                if let Some(fresh) = AgentRuntimes::new(&self.store)
                    .find_by_runtime_id(&meta.row.session_id.0)
                    .await
                    .map_err(|e| e.to_contract_error())?
                {
                    let same_owner =
                        observation.is_some_and(|observed| observed.owns_runtime_observer(&fresh));
                    let telemetry_bumped = fresh.model_report_revision != runtime.model_report_revision
                        || fresh.model_observer_sequence != runtime.model_observer_sequence;
                    if same_owner && telemetry_bumped {
                        if let Some(fc) = nexus_store::repos::IdentitySessions::new(&self.store)
                            .find(&meta.row.session_id.0)
                            .await
                            .map_err(|e| e.to_contract_error())?
                        {
                            if fc.native_resume_key.as_deref() == Some(native_root)
                                && fc.agent_id == fresh.agent_id
                                && fc.harness == fresh.harness
                                && fc.cwd == fresh.cwd
                                && fc.project == current_row.project
                            {
                                prior_capsule = Some(fc);
                            }
                        }
                        tracing::info!(
                            session_id = %meta.row.session_id.0,
                            prev_rev = runtime.model_report_revision,
                            next_rev = fresh.model_report_revision,
                            prev_seq = runtime.model_observer_sequence,
                            next_seq = fresh.model_observer_sequence,
                            "retrying owned ACP identity publication after same-owner telemetry bump"
                        );
                        continue;
                    }
                }
            }
            let (reason, detail) = match outcome {
                nexus_store::repos::agent_runtimes::AcpIdentityCommitOutcome::Refused {
                    reason,
                    detail,
                } => (reason, detail),
                nexus_store::repos::agent_runtimes::AcpIdentityCommitOutcome::Committed => (
                    "observer_ownership_lost_after_commit",
                    "Another process took over this agent while resuming.".to_string(),
                ),
            };
            tracing::warn!(
                session_id = %meta.row.session_id.0,
                reason,
                attempt,
                model_report_revision = runtime.model_report_revision,
                model_observer_sequence = runtime.model_observer_sequence,
                "owned native ACP identity publication refused"
            );
            return Err(pty_err(&detail));
        }
        Err(pty_err(
            "Agent resume could not be confirmed after retry; try again.",
        ))
    }

    pub(super) async fn bind_published_runtime_locked(
        &self,
        lease: &LifecycleLease,
        unpublished: UnpublishedRuntime,
        fence: PublicationFence,
    ) -> Result<EnsureOutcome, BindFailure> {
        self.bind_published_runtime_locked_tracked(lease, unpublished, fence, None)
            .await
    }

    pub(super) async fn bind_published_runtime_locked_tracked(
        &self,
        lease: &LifecycleLease,
        unpublished: UnpublishedRuntime,
        fence: PublicationFence,
        signing_handled: Option<&std::sync::atomic::AtomicBool>,
    ) -> Result<EnsureOutcome, BindFailure> {
        let (sid, expected_aid) = {
            let m = unpublished.meta();
            (m.row.session_id.clone(), m.row.agent_id.clone())
        };
        let aid = expected_aid.as_deref().unwrap_or_default();
        if self.startup_revive.shutdown.is_cancelled()
            || self.presence.is_background_offline_fenced()
        {
            return Err(BindFailure::Loser(
                unpublished,
                BindLoss::LostRace("daemon is shutting down"),
            ));
        }
        match fence {
            PublicationFence::Coordinator { still_owner } => {
                if !still_owner {
                    return Err(BindFailure::Loser(
                        unpublished,
                        BindLoss::LostRace("revive attempt was cancelled or superseded"),
                    ));
                }
                match self.is_stopped_checked(&sid.0, aid).await {
                    Ok(true) => {
                        return Err(BindFailure::Loser(
                            unpublished,
                            BindLoss::LostRace("runtime was stopped by operator"),
                        ));
                    }
                    Ok(false) => {}
                    Err(err) => {
                        return Err(BindFailure::Error(
                            Some(unpublished),
                            err.to_contract_error(),
                        ));
                    }
                }
            }
            PublicationFence::OrdinaryEnsure {
                revocation_epoch,
                authority,
            } => {
                if lease.revocation_epoch() != revocation_epoch {
                    return Err(BindFailure::Loser(
                        unpublished,
                        BindLoss::LostRace(
                            "runtime lifecycle was stopped or replaced during revive",
                        ),
                    ));
                }
                if let EnsureAuthority::ConditionalRecovery(revision) = authority {
                    if let Err(error) = self
                        .check_conditional_recovery_intent(&unpublished.meta().row, revision)
                        .await
                    {
                        return Err(BindFailure::Error(Some(unpublished), error));
                    }
                }
                if !authority.is_explicit_operator() {
                    match self.is_stopped_checked(&sid.0, aid).await {
                        Ok(true) => {
                            return Err(BindFailure::Loser(
                                unpublished,
                                BindLoss::LostRace("runtime was stopped by operator during revive"),
                            ));
                        }
                        Ok(false) => {}
                        Err(err) => {
                            return Err(BindFailure::Error(
                                Some(unpublished),
                                err.to_contract_error(),
                            ));
                        }
                    }
                }
            }
        }
        let current_key = match Sessions::new(&self.store).find_by_session_id(&sid).await {
            Ok(Some(cur)) => {
                if expected_aid.is_some() && cur.agent_id != expected_aid {
                    return Err(BindFailure::Loser(
                        unpublished,
                        BindLoss::LostRace("session identity binding changed during revive"),
                    ));
                }
                cur.client_key
            }
            Ok(None) => {
                return Err(BindFailure::Loser(
                    unpublished,
                    BindLoss::LostRace("session was deleted during revive"),
                ));
            }
            Err(err) => {
                return Err(BindFailure::Error(
                    Some(unpublished),
                    err.to_contract_error(),
                ));
            }
        };
        if !aid.is_empty() {
            match self.is_agent_revive_eligible(aid).await {
                Ok(true) => {}
                Ok(false) => {
                    return Err(BindFailure::Loser(
                        unpublished,
                        BindLoss::Ineligible("agent is disabled or dead"),
                    ));
                }
                Err(err) => {
                    return Err(BindFailure::Error(
                        Some(unpublished),
                        err.to_contract_error(),
                    ));
                }
            }
            match self.is_runtime_replaced(aid, &sid.0).await {
                Ok(true) => {
                    return Err(BindFailure::Loser(
                        unpublished,
                        BindLoss::LostRace("agent was replaced by a newer active runtime"),
                    ));
                }
                Ok(false) => {}
                Err(err) => {
                    return Err(BindFailure::Error(
                        Some(unpublished),
                        err.to_contract_error(),
                    ));
                }
            }
        }
        if !self.unpublished_can_bind(&unpublished) {
            return Err(BindFailure::Loser(unpublished, BindLoss::AlreadyLive));
        }
        let initial_mint_reason = match fence {
            PublicationFence::OrdinaryEnsure { authority, .. } => authority.initial_mint_reason(),
            PublicationFence::Coordinator { .. } => nexus_store::repos::MintReason::Resume,
        };
        let fail = |e: ContractError| BindFailure::Error(None, e);
        // All respawn paths meet here after ownership checks. The launch key
        // belongs to the winning plan, not the row read before the restart.
        // A surviving mux or app-server keeps its original ticket.
        #[cfg(target_os = "linux")]
        let survivor = if let UnpublishedRuntime::CodexAppServer(m, u, _) = &unpublished {
            match (m.codex_generation, u.adopted_exclusive()) {
                (Some(pin), Some((socket, pid))) if pid == pin.0
                    && self.codex_survivor(&sid, socket).await.ok().flatten() == Some(pin) => Some(pin),
                (None, None) => None,
                _ => return Err(BindFailure::Error(
                    Some(unpublished), pty_err("unverified Codex server at publication"),
                )),
            }
        } else {
            None
        };
        #[cfg(not(target_os = "linux"))]
        let survivor: Option<(u32, u64)> = None;
        let respawn = match &unpublished {
            UnpublishedRuntime::Acp(_, u, _) => Some(u.process_ids().map(|ids| ids.os_pid)),
            UnpublishedRuntime::CodexAppServer(_, u, _) if survivor.is_none() && !u.both_adopted() => {
                Some(u.root_os_pid())
            }
            UnpublishedRuntime::OpenCodePlugin(_, u, _) => Some(u.root_os_pid()),
            _ => None,
        };
        let mut respawn_guard = RootProcessGuard::enter(&self.session_key_proofs, &sid.0);
        if let Some((pid, ticks)) = survivor {
            let meta = unpublished.meta();
            let Some(key) = current_key.as_deref().filter(|key| {
                nexus_store::client_key::is_stored(key) && Some(*key) == meta.row.client_key.as_deref()
            }) else {
                return Err(BindFailure::Error(
                    Some(unpublished), pty_err("Codex session launch key revoked or replaced"),
                ));
            };
            self.session_key_proofs.restore_root_process(&sid.0, Some((pid, Some(ticks))));
            let home = std::path::Path::new(self.nexus_home());
            if self.session_key_proofs.adopt_session_key_if_present(home, &sid.0, key).is_none()
                && !matches!(self.session_key_proofs.mint_session_key_from_stored_handle(
                    home, &sid.0, key,
                ), Ok(Some(_)))
            {
                return Err(BindFailure::Error(
                    Some(unpublished), pty_err("unable to restore Codex session proof"),
                ));
            }
            if let Err(err) = self.ensure_signed_session_mint(
                &sid.0, meta.agent_id(), "codex", "", Some(initial_mint_reason),
            ).await {
                return Err(BindFailure::Error(Some(unpublished), err.to_contract_error()));
            }
            if let Some(handled) = signing_handled {
                handled.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        } else if let Some(pid) = respawn {
            let meta = unpublished.meta();
            let Some(key) = meta.row.client_key.as_deref()
                .filter(|key| {
                    !key.is_empty()
                        && *key != sid.0.as_str()
                        && !nexus_store::client_key::is_stored(key)
                        && current_key.as_deref().is_some_and(|stored| {
                            nexus_store::client_key::matches(stored, key)
                        })
                })
            else {
                return Err(BindFailure::Error(
                    Some(unpublished), pty_err("session launch key revoked, missing or changed during respawn"),
                ));
            };
            let root = pid.and_then(|pid| {
                let identity = nexus_common::process_ids::process_identity_for_pid(pid)?;
                Some((pid, identity.start_time_ticks))
            });
            self.session_key_proofs.restore_root_process(&sid.0, root);
            if let Err(err) = self.ensure_signed_session_mint(
                &sid.0,
                meta.row.agent_id.as_deref().unwrap_or(&sid.0),
                meta.row.agent.as_deref().unwrap_or(meta.row.kind.as_str()),
                key,
                Some(initial_mint_reason),
            ).await {
                return Err(BindFailure::Error(Some(unpublished), err.to_contract_error()));
            }
            if let Some(handled) = signing_handled {
                handled.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        } else {
            respawn_guard.commit();
        }
        match unpublished {
            UnpublishedRuntime::Acp(mut m, u, mut obs) => {
                let agent = self.agent_concrete.as_ref().expect("checked");
                let binding_fence = agent.capture_session_publication(&u);
                if let Err(error) = self
                    .establish_owned_acp_identity(&m, &u, obs.as_ref())
                    .await
                {
                    u.dispose_loser().await;
                    m.revoke_mcp_hub_now().await;
                    return Err(fail(error));
                }
                // Root + transport are committed before a usable binding or success event.
                let receipt = match agent
                    .publish_session_after_identity_commit(u, &binding_fence)
                    .await
                {
                    Ok(receipt) => receipt,
                    Err(unpublished) => {
                        unpublished.dispose_loser().await;
                        m.revoke_mcp_hub_now().await;
                        return Err(fail(pty_err(
                            "ACP binding replaced after native identity commit",
                        )));
                    }
                };
                respawn_guard.commit();
                let publication = async {
                    if let Some(entry) = receipt.process_ids() {
                        self.set_runtime_process_ledger_best_effort(
                            &m.row.session_id,
                            entry,
                            "startup revive",
                        )
                        .await;
                    }
                    self.mark_rebound_agent_live(&m.row.session_id).await?;
                    if let Some(o) = obs.as_mut() {
                        o.activate_receipt(self, agent, &receipt).await?;
                    }
                    Ok::<(), ContractError>(())
                }
                .await;
                if let Err(error) = publication {
                    // No SID/name-based cleanup: an old receipt cannot remove or
                    // kill a replacement that won while the store was awaited.
                    agent.detach_opened_session(&receipt, true).await;
                    m.revoke_mcp_hub_now().await;
                    return Err(fail(error));
                }
                self.make_live_agent_wakeable(&m.row.session_id, &m.row.project, m.row.paused)
                    .await;
                crate::daemon::external_holder::emit_runtime_revived_cleanup(
                    self,
                    &m.row.session_id,
                    m.row.agent_id.as_deref(),
                )
                .await;
                let _ = self
                    .append_agent_lifecycle_for_session(&m.row.session_id, "resume")
                    .await;
                m.disarm_mcp_hub_guard();
                Ok(EnsureOutcome::Respawned {
                    fallback_reason: None,
                })
            }
            UnpublishedRuntime::CodexAppServer(mut m, u, mut obs) => {
                let sup = self.pty.as_ref().expect("checked");
                let adopted = survivor.is_some() || u.both_adopted();
                if let Err(err) = sup.publish_codex_appserver(u).await {
                    m.revoke_mcp_hub_now().await;
                    return Err(fail(pty_err(err)));
                }
                respawn_guard.commit();
                let _ = sup
                    .stamp_codex_appserver_process_ledger(&m.row.session_id)
                    .await;
                if let Err(err) = self
                    .finish_codex_appserver_resume(
                        m.name(),
                        &m.row.session_id,
                        &m.row.project,
                        m.row.paused,
                    )
                    .await
                {
                    m.revoke_mcp_hub_now().await;
                    return Err(fail(err));
                }
                if adopted {
                    self.reconcile_adopted_turn_presence(&m.row.session_id)
                        .await;
                }
                if let Err(err) = obs.activate_codex(self, &sup.codex_transport()).await {
                    m.revoke_mcp_hub_now().await;
                    return Err(fail(err));
                }
                crate::daemon::external_holder::emit_runtime_revived_cleanup(
                    self,
                    &m.row.session_id,
                    m.row.agent_id.as_deref(),
                )
                .await;
                self.upgrade_legacy_tmux_capsule_backend(&m.row.session_id)
                    .await;
                self.kick_setup_monitor();
                m.disarm_mcp_hub_guard();
                if adopted {
                    Ok(EnsureOutcome::Adopted)
                } else {
                    Ok(EnsureOutcome::Respawned {
                        fallback_reason: m.fallback,
                    })
                }
            }
            UnpublishedRuntime::OpenCodePlugin(mut m, u, mut obs) => {
                let sup = self.pty.as_ref().expect("checked");
                if let Err(err) = sup.publish_opencode_plugin(u).await {
                    m.revoke_mcp_hub_now().await;
                    return Err(fail(pty_err(err)));
                }
                respawn_guard.commit();
                let _ = sup.stamp_bound_process_ledger(&m.row.session_id).await;
                if let Err(err) = self
                    .attach_opencode_plugin_session_machinery(&m.row.session_id, &m.row.project)
                    .await
                {
                    m.revoke_mcp_hub_now().await;
                    return Err(fail(err));
                }
                if let Err(err) = obs.activate_plugin(self, sup).await {
                    m.revoke_mcp_hub_now().await;
                    return Err(fail(err));
                }
                crate::daemon::external_holder::emit_runtime_revived_cleanup(
                    self,
                    &m.row.session_id,
                    m.row.agent_id.as_deref(),
                )
                .await;
                self.upgrade_legacy_tmux_capsule_backend(&m.row.session_id)
                    .await;
                m.disarm_mcp_hub_guard();
                Ok(EnsureOutcome::Respawned {
                    fallback_reason: m.fallback,
                })
            }
            UnpublishedRuntime::HeadedPty(mut m, u, mut gw) => {
                let sup = self.pty.as_ref().expect("checked");
                let defer_online = matches!(fence, PublicationFence::Coordinator { .. });
                // Sign before publishing the mux binding or stamping the ledger so an enforced
                // mint failure cleanly disposes the unpublished runtime without leaving a live
                // binding behind.
                {
                    let revived_agent_id = m
                        .row
                        .agent_id
                        .as_deref()
                        .unwrap_or(m.row.session_id.0.as_str());
                    let revived_harness = m.row.agent.as_deref().unwrap_or(m.row.kind.as_str());
                    // Never hash a stored `sha256:<hex>` handle as if it were a plaintext client key.
                    let mint_client_key = m
                        .row
                        .client_key
                        .as_deref()
                        .filter(|k| !k.starts_with("sha256:"))
                        .unwrap_or("");
                    let mut root_guard = RootProcessGuard::enter(
                        &self.session_key_proofs,
                        &m.row.session_id.0,
                    );
                    sup.set_unpublished_root_pid(&m.row.session_id, u.root_os_pid());
                    if let Err(err) = self
                        .ensure_signed_session_mint(
                            &m.row.session_id.0,
                            revived_agent_id,
                            revived_harness,
                            mint_client_key,
                            Some(initial_mint_reason),
                        )
                        .await
                    {
                        sup.detach_all_proxy_routes(&m.row.session_id).await;
                        u.dispose_loser();
                        m.revoke_mcp_hub_now().await;
                        return Err(fail(err.to_contract_error()));
                    }
                    if let Some(handled) = signing_handled {
                        handled.store(true, std::sync::atomic::Ordering::SeqCst);
                    }
                    if let Err(err) = sup.publish_mux(u).await {
                        sup.detach_all_proxy_routes(&m.row.session_id).await;
                        m.revoke_mcp_hub_now().await;
                        return Err(fail(pty_err(err)));
                    }
                    root_guard.commit();
                }
                let _ = sup.stamp_bound_process_ledger(&m.row.session_id).await;
                if let Some(o) = gw.as_mut() {
                    if let Err(err) = self
                        .attach_pty_session_machinery_with_online_mode(
                            sup,
                            &m.row.session_id,
                            &m.row.project,
                            m.row.agent.as_deref(),
                            m.row.paused,
                            defer_online,
                        )
                        .await
                    {
                        m.revoke_mcp_hub_now().await;
                        return Err(fail(err));
                    }
                    if let Err(err) = o.finish_gateway(self, sup).await {
                        m.revoke_mcp_hub_now().await;
                        return Err(fail(err));
                    }
                } else {
                    let _ = self
                        .attach_pty_session_machinery_with_online_mode(
                            sup,
                            &m.row.session_id,
                            &m.row.project,
                            m.row.agent.as_deref(),
                            m.row.paused,
                            defer_online,
                        )
                        .await;
                }
                crate::daemon::external_holder::emit_runtime_revived_cleanup(
                    self,
                    &m.row.session_id,
                    m.row.agent_id.as_deref(),
                )
                .await;
                self.upgrade_legacy_tmux_capsule_backend(&m.row.session_id)
                    .await;
                m.disarm_mcp_hub_guard();
                Ok(EnsureOutcome::Respawned {
                    fallback_reason: m.fallback,
                })
            }
            UnpublishedRuntime::AdoptedMux(mut m, u) => {
                let sup = self.pty.as_ref().expect("checked");
                // Verify key and sign before publishing the adopted mux binding or stamping the
                // ledger so an enforced mint failure cleanly disposes the unpublished runtime.
                let mut adopted_root_guard = RootProcessGuard::enter(
                    &self.session_key_proofs,
                    &m.row.session_id.0,
                );
                sup.set_unpublished_root_pid(&m.row.session_id, u.root_os_pid());
                if let Some(stored_key) = m.row.client_key.as_deref() {
                    let adopted_key = self
                        .session_key_proofs
                        .adopt_session_key_if_present(
                            std::path::Path::new(&self.nexus_home),
                            &m.row.session_id.0,
                            stored_key,
                        )
                        .is_some();
                    if !adopted_key {
                        if let Err(error) = self
                            .session_key_proofs
                            .mint_session_key_from_stored_handle(
                                std::path::Path::new(&self.nexus_home),
                                &m.row.session_id.0,
                                stored_key,
                            )
                        {
                            tracing::warn!(
                                target: "nexus::auth",
                                session = %m.row.session_id,
                                %error,
                                "failed to re-mint missing ephemeral session key during startup_revive mux adoption"
                            );
                        }
                    }
                    tracing::debug!(
                        target: "nexus::auth",
                        session = %m.row.session_id,
                        adopted_key,
                        "verified ephemeral session key during startup_revive mux adoption"
                    );
                }
                {
                    let revived_agent_id = m
                        .row
                        .agent_id
                        .as_deref()
                        .unwrap_or(m.row.session_id.0.as_str());
                    // Never hash a stored `sha256:<hex>` handle as if it were a plaintext client key.
                    let mint_client_key = m
                        .row
                        .client_key
                        .as_deref()
                        .filter(|k| !k.starts_with("sha256:"))
                        .unwrap_or("");
                    let revived_harness = m.row.agent.as_deref().unwrap_or(m.row.kind.as_str());
                    if let Err(err) = self
                        .ensure_signed_session_mint(
                            &m.row.session_id.0,
                            revived_agent_id,
                            revived_harness,
                            mint_client_key,
                            Some(initial_mint_reason),
                        )
                        .await
                    {
                        sup.detach_all_proxy_routes(&m.row.session_id).await;
                        u.dispose_loser();
                        m.revoke_mcp_hub_now().await;
                        return Err(fail(err.to_contract_error()));
                    }
                    if let Some(handled) = signing_handled {
                        handled.store(true, std::sync::atomic::Ordering::SeqCst);
                    }
                }
                if let Err(err) = sup.publish_adopted_mux(u) {
                    sup.detach_all_proxy_routes(&m.row.session_id).await;
                    m.revoke_mcp_hub_now().await;
                    return Err(fail(pty_err(err)));
                }
                adopted_root_guard.commit();
                let _ = sup.stamp_bound_process_ledger(&m.row.session_id).await;
                let mut health = sup
                    .transport()
                    .check_harness_input_health(&m.row.session_id);
                if matches!(health, Some(nexus_contracts::InputHealth::Unresponsive(_))) {
                    let deadline =
                        tokio::time::Instant::now() + std::time::Duration::from_millis(500);
                    while tokio::time::Instant::now() < deadline {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                        health = sup
                            .transport()
                            .check_harness_input_health(&m.row.session_id);
                        if !matches!(health, Some(nexus_contracts::InputHealth::Unresponsive(_))) {
                            break;
                        }
                    }
                }
                if let Some(
                    health @ (nexus_contracts::InputHealth::Dead
                    | nexus_contracts::InputHealth::Unresponsive(_)),
                ) = health
                {
                    tracing::warn!(
                        target: "nexus::revive",
                        session = %m.row.session_id,
                        health = ?health,
                        "adopted mux session failed post-publish input-health check; tearing down for resume"
                    );
                    sup.kill_and_wait(&m.row.session_id).await;
                    return Err(fail(pty_err(format!(
                        "adopted mux runtime failed input-health check: {health:?}"
                    ))));
                }
                self.attach_pty_session_machinery(
                    sup,
                    &m.row.session_id,
                    &m.row.project,
                    m.row.agent.as_deref(),
                    m.row.paused,
                )
                .await;
                self.upgrade_legacy_tmux_capsule_backend(&m.row.session_id)
                    .await;
                Ok(EnsureOutcome::Adopted)
            }
        }
    }

    #[doc(hidden)]
    pub fn resolve_headed_revive_cwd_and_extra_args(
        &self,
        kind: &HarnessId,
        row: &SessionRow,
        name: &str,
    ) -> (String, bool, Vec<String>) {
        if kind.as_str() == "agy" {
            let spec = harness_launch_spec(
                kind,
                row.agent_id.as_deref().unwrap_or(name),
                &row.session_id.0,
                row.cwd.clone(),
                true,
            );
            return (spec.cwd, spec.private_cwd, spec.extra_args);
        }
        let cwd = row
            .cwd
            .clone()
            .unwrap_or_else(|| default_agent_cwd_for(row.agent_id.as_deref(), name));
        (cwd, row.cwd.is_none(), Vec::new())
    }

    pub(super) async fn cleanup_antigravity_managed_plugins(
        &self,
        row: &SessionRow,
        extra_cwd: Option<&str>,
    ) {
        let mut dirs: Vec<std::path::PathBuf> = Vec::new();
        for candidate in [row.cwd.as_deref(), extra_cwd].into_iter().flatten() {
            let trimmed = candidate.trim();
            if !trimmed.is_empty() {
                let path = std::path::PathBuf::from(trimmed);
                if !dirs.contains(&path) {
                    dirs.push(path);
                }
            }
        }
        let kind = HarnessId::new("agy").expect("agy is a valid HarnessId");
        let name = row.name.as_deref().unwrap_or(&row.session_id.0);
        let (headed_cwd, _, _) = self.resolve_headed_revive_cwd_and_extra_args(&kind, row, name);
        let headed_trimmed = headed_cwd.trim();
        if !headed_trimmed.is_empty() {
            let path = std::path::PathBuf::from(headed_trimmed);
            if !dirs.contains(&path) {
                dirs.push(path);
            }
        }
        if let Ok(Some(state)) =
            nexus_harness_antigravity::storage::AntigravityRuntimeStateRepo::new(&self.store)
                .find_by_runtime_id(&row.session_id)
                .await
        {
            if let Some(launch_cwd) = state.launch_cwd {
                if !launch_cwd.as_os_str().is_empty() && !dirs.contains(&launch_cwd) {
                    dirs.push(launch_cwd);
                }
            }
        }
        for dir in dirs {
            let _ = nexus_harness_antigravity::native::bridge::remove_managed_plugins_for_session(
                &dir,
                Some(&row.session_id),
            );
        }
    }

    pub(super) async fn antigravity_sidecar_revive_spec(
        &self,
        session: &SessionId,
    ) -> Result<(Option<String>, Vec<String>, Option<String>), ContractError> {
        let dir = nexus_common::resolve_nexus_home();
        nexus_harness_antigravity::storage::AntigravityRuntimeStateRepo::new(&self.store)
            .find_revive_spec(session, Some(&dir))
            .await
            .map_err(|e| e.to_contract_error())
    }

    pub(super) async fn stored_native_resume_key_for_row(
        &self,
        row: &SessionRow,
        kind: &HarnessId,
    ) -> Result<Option<String>, ContractError> {
        let sidecar = match headed_runtime_kind(kind) {
            HeadedRuntimeKind::AntigravityNative => {
                self.antigravity_sidecar_revive_spec(&row.session_id)
                    .await?
                    .0
            }
            HeadedRuntimeKind::ClaudeNative => {
                nexus_harness_claude::storage::ClaudeRuntimeStateRepo::new(&self.store)
                    .find_by_runtime_id(&row.session_id)
                    .await
                    .map_err(|e| e.to_contract_error())?
                    .and_then(|s| s.claude_session_id)
            }
            _ => None,
        };
        let cap = self
            .find_identity_capsule(&row.session_id)
            .await?
            .and_then(|c| c.native_resume_key);
        Ok(cap
            .or(sidecar)
            .or_else(|| row.harness_session_id.clone())
            .filter(|id| !id.is_empty()))
    }

    pub(super) async fn validate_requested_native_key_for_row(
        &self,
        row: &SessionRow,
        requested_key: &str,
    ) -> Result<(), ContractError> {
        let stored = self
            .stored_native_resume_key_for_row(row, &harness_from_token(row.agent.as_deref()))
            .await?;
        if stored.as_deref() == Some(requested_key) {
            return Ok(());
        }
        Err(NexusError::Invalid(format!("native resume key {requested_key:?} does not match selected runtime {} (stored: {stored:?})", row.session_id.0)).to_contract_error())
    }

    /// T-1751: Check whether a surviving headed mux process with a persisted proxy route can be
    /// safely adopted without stranding it on a dead proxy port or unknown route (`409`).
    /// Returns `true` if the session has no persisted proxy route OR if rebind succeeds on the
    /// exact same loopback model port; returns `false` if rebind fails or the harness is now
    /// direct-routed so the caller can stop the stale mux and respawn cleanly.
    pub async fn adopted_headed_proxy_route_is_live(
        &self,
        harness: &str,
        agent_id: &str,
        sid: &SessionId,
    ) -> bool {
        use crate::daemon::proxy_control::{
            agy_route, claude_route, codex_route, hermes_route, pi_route, policy,
        };
        let home = self.nexus_home();
        let has_persisted = match harness {
            "claude" => claude_route::has_persisted_claude_proxy_route(home, &sid.0),
            "agy" => agy_route::has_persisted_agy_proxy_route(home, &sid.0),
            "codex" => codex_route::has_persisted_codex_proxy_route(home, &sid.0),
            "hermes" => hermes_route::has_persisted_hermes_proxy_route(home, &sid.0),
            "pi" => pi_route::has_persisted_pi_proxy_route(home, &sid.0),
            _ => false,
        };
        if !has_persisted {
            return true;
        }
        let agent_proxy_enabled = self.agent_proxy_enabled(agent_id).await;
        if !policy::should_attempt_proxy_route_for_agent(harness, agent_proxy_enabled) {
            tracing::warn!(
                target: "nexus::proxy",
                event = "proxy.route.adopt_restarted_dead_port",
                harness,
                agent_id,
                session_id = %sid.0,
                reason = if agent_proxy_enabled {
                    "proxy routing disabled for harness"
                } else {
                    "proxy routing disabled for agent"
                },
                "adopted headed session has a persisted proxy route but proxy routing is disabled; restarting session cleanly"
            );
            return false;
        }
        let rebind_err = match harness {
            "claude" => claude_route::restore_proxy_route(self, agent_id, &sid.0, &sid.0)
                .await
                .err(),
            "agy" => agy_route::restore_agy_proxy_route(self, agent_id, &sid.0, &sid.0)
                .await
                .err(),
            "codex" => codex_route::restore_codex_proxy_route(self, agent_id, &sid.0, &sid.0)
                .await
                .err(),
            "hermes" => hermes_route::restore_hermes_proxy_route(self, agent_id, &sid.0, &sid.0)
                .await
                .err(),
            "pi" => pi_route::restore_pi_proxy_route(self, agent_id, &sid.0, &sid.0)
                .await
                .err(),
            _ => None,
        };
        if let Some(err) = rebind_err {
            tracing::warn!(
                target: "nexus::proxy",
                event = "proxy.route.adopt_restarted_dead_port",
                harness,
                session_id = %sid.0,
                reason = %err.message,
                "adopted headed session failed proxy route rebind; stopping stale mux to respawn on fresh route"
            );
            return false;
        }
        true
    }

    pub(crate) async fn retire_dead_port_headed_mux(&self, harness: &str, sid: &SessionId) {
        use crate::daemon::proxy_control::{
            agy_route, claude_route, codex_route, hermes_route, pi_route,
        };
        let home = self.nexus_home();
        if let Ok(mux) = nexus_pty::MuxHarness::adopt(std::path::Path::new(home), &sid.0).await {
            if let Err(err) = mux.kill() {
                tracing::warn!(
                    target: "nexus::proxy",
                    event = "proxy.route.adopt_kill_failed",
                    harness,
                    session_id = %sid.0,
                    error = %err,
                    "failed to stop stale dead-port mux child before respawn"
                );
            }
        }
        match harness {
            "claude" => claude_route::clear_persisted_claude_proxy_route(home, &sid.0),
            "agy" => agy_route::clear_persisted_agy_proxy_route(home, &sid.0),
            "codex" => codex_route::clear_persisted_codex_proxy_route(home, &sid.0),
            "hermes" => hermes_route::clear_persisted_hermes_proxy_route(home, &sid.0),
            "pi" => pi_route::clear_persisted_pi_proxy_route(home, &sid.0),
            _ => {}
        }
    }
}

#[path = "../../../tests/unit/configured_model_resume.rs"]
mod configured_resume_tests;
struct RootProcessGuard<'a> {
    registry: &'a crate::daemon::session_key_proof::SessionKeyProofRegistry,
    session_id: String,
    prev: Option<(u32, Option<u64>)>,
    committed: bool,
}

impl<'a> RootProcessGuard<'a> {
    fn enter(
        registry: &'a crate::daemon::session_key_proof::SessionKeyProofRegistry,
        session_id: &str,
    ) -> Self {
        let prev = registry.root_process(session_id);
        Self {
            registry,
            session_id: session_id.to_string(),
            prev,
            committed: false,
        }
    }

    fn commit(&mut self) {
        self.committed = true;
    }
}

impl Drop for RootProcessGuard<'_> {
    fn drop(&mut self) {
        if !self.committed {
            self.registry
                .restore_root_process(&self.session_id, self.prev);
        }
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/takeover_mint.rs"]
mod takeover_mint_tests;
