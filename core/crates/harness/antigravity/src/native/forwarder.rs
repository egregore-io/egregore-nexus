//! Antigravity native bridge forwarder.
//!
//! Reads append-only hook JSONL (`hooks.jsonl`) and Antigravity's `transcript_full.jsonl` from
//! their persisted byte cursors via bounded seeked reads off Tokio worker threads, correlates
//! output and turn boundaries per native turn, tags uncorrelated background output explicitly,
//! reports model & token usage observations, detects file truncation/replacement via file
//! identity, and checkpoints independently published sources into `antigravity_runtime_state`.

use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use nexus_common::NexusError;
use nexus_contracts::events::WsEvent;
use nexus_contracts::ids::SessionId;
use nexus_contracts::ports::EventSink;
use nexus_store::Store;
use nexus_transcript::ToolCallObservation;
use serde_json::Value;

use crate::native::bridge::AntigravityNativeBridgePaths;
use crate::native::codec::{
    text_event_with_item_id, thinking_event_with_item_id, tool_event_correlated, tool_observation,
    turn_boundary_event_correlated, user_input_event_correlated, AntigravityNativeEvent,
};
use crate::native::compaction::settle as settle_compaction;
use crate::native::model_reporting::{
    parse_response_model, AntigravityResponseModel, AntigravityTranscriptRead,
};
use crate::native::transcript::{
    parse_hook_record, parse_transcript_value, prompt_matches_hook_record, prompt_trimmed_sha256,
    AntigravityHookRecord, AntigravityToolUpdate, AntigravityTranscriptRecord,
};
use crate::storage::{AntigravityRuntimeState, AntigravityRuntimeStateRepo};

/// Maximum bytes read per file in a single forwarder poll pass so large logs drain boundedly.
pub const MAX_FORWARDER_PASS_BYTES: usize = 256 * 1024;

/// Maximum JSON records parsed per file in a single forwarder poll pass.
pub const MAX_FORWARDER_PASS_RECORDS: usize = 128;

/// Upper bound when a single valid JSON line exceeds [`MAX_FORWARDER_PASS_BYTES`].
const MAX_SINGLE_RECORD_BYTES: usize = 4 * 1024 * 1024;

/// Counts returned from one forwarder pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AntigravityForwarderStats {
    pub session_start_events: usize,
    pub user_input_events: usize,
    pub thinking_events: usize,
    pub text_events: usize,
    pub tool_call_events: usize,
    /// Subset of `tool_call_events` that represent completed tools (`PostToolUse`), excluding
    /// `PreToolUse` starts so concurrent subagent starts never prematurely dismiss active prompts.
    pub tool_completion_events: usize,
    pub turn_end_events: usize,
}

/// Ephemeral observation-only sink for Antigravity native tool-call phases.
pub trait AntigravityToolObservationSink: Send + Sync {
    fn publish_tool_call(&self, session: &SessionId, observation: ToolCallObservation);
}

/// One `USER_INPUT` row read from Antigravity's `transcript_full.jsonl` with native provenance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AntigravityTranscriptUserInputRow {
    pub prompt: String,
    pub step_index: Option<u64>,
    pub raw_timestamp: Option<String>,
    pub timestamp: Option<nexus_common::input_receipt::RowTimestamp>,
    pub end_offset: u64,
}

/// Binding-owned hook and model observation sink invoked synchronously inside the forwarder pass.
#[async_trait::async_trait]
pub trait AntigravityHookObservationSink: Send + Sync {
    fn observe_hooks(
        &self,
        records: &[AntigravityHookRecord],
        file_len: Option<u64>,
        complete: bool,
    );

    fn model_byte_floor(&self, _path: &Path) -> Option<u64> {
        None
    }

    fn observe_models(
        &self,
        _path: &Path,
        _records: &[(AntigravityResponseModel, u64)],
        _source: Option<&AntigravityTranscriptRead>,
        _complete: bool,
    ) {
    }

    async fn accept_input(&self, _record: &AntigravityHookRecord) -> bool {
        false
    }

    /// Report the live `transcript.jsonl` path, file identity, and byte length on every pass
    /// (including unchanged passes) so pending inputs can snapshot the pre-paste byte offset.
    fn observe_transcript_source(&self, _path: &Path, _file_id: Option<&str>, _file_len: u64) {}

    /// Accept any transcript-credited pending inputs matching `prompt` at the prompt's
    /// chronological position. When `before_stop_offset` is `Some(offset)`, only pending inputs
    /// registered strictly before that `Stop` hook offset may be accepted.
    async fn accept_transcript_user_input(&self, _prompt: &str, _before_stop_offset: Option<u64>) {}

    /// All projected output for this pass is published. The observer may now resolve a late
    /// transcript receipt whose own native Stop already arrived.
    async fn finish_transcript_pass(&self) {}

    /// Antigravity's own transcript `USER_INPUT` prompts newly read in this pass, in order: the
    /// agent's record that an input entered its context.
    fn observe_transcript_user_inputs(&self, _prompts: &[String]) {}

    /// [`observe_transcript_user_inputs`](Self::observe_transcript_user_inputs) with each row's
    /// own `created_at` (Unix milliseconds, second precision), so a row written before an input
    /// registered never credits it.
    fn observe_transcript_user_input_rows(&self, rows: &[(String, Option<u64>)]) {
        let prompts: Vec<String> = rows.iter().map(|(prompt, _)| prompt.clone()).collect();
        self.observe_transcript_user_inputs(&prompts);
    }

    /// [`observe_transcript_user_input_rows`](Self::observe_transcript_user_input_rows) with each
    /// row's byte end offset in `transcript.jsonl`.
    fn observe_transcript_user_input_rows_with_offsets(&self, rows: &[(String, Option<u64>, u64)]) {
        let legacy: Vec<(String, Option<u64>)> = rows
            .iter()
            .map(|(prompt, at, _)| (prompt.clone(), *at))
            .collect();
        self.observe_transcript_user_input_rows(&legacy);
    }

    /// Variant carrying `step_index`, raw RFC 3339 timestamp string, and parsed [`RowTimestamp`]
    /// for rotation freshness and single-consumption checks.
    fn observe_transcript_user_input_entries(&self, rows: &[AntigravityTranscriptUserInputRow]) {
        let legacy: Vec<(String, Option<u64>, u64)> = rows
            .iter()
            .map(|row| {
                let at_ms = row
                    .timestamp
                    .map(|ts| (ts.unix_ns / 1_000_000).max(0) as u64);
                (row.prompt.clone(), at_ms, row.end_offset)
            })
            .collect();
        self.observe_transcript_user_input_rows_with_offsets(&legacy);
    }

    /// Seed already-retired root conversation IDs loaded from persisted state so late hooks from
    /// retired roots never rotate the runtime back after a daemon restart.
    fn seed_retired_roots(&self, _retired_roots: &[String]) {}

    /// Resolve any deferred/pending model-reporting source asynchronously off any activity mutex
    /// before the forwarder queries `model_byte_floor` and reads `transcript_full.jsonl`.
    async fn resolve_pending_model_source(&self, _brain_root: Option<&Path>) {}

    /// Observe the launch-local `statusline.json` fallback snapshot written by `agy`'s `statusLine`.
    fn observe_statusline(&self, _snapshot: &crate::native::statusline::AntigravityStatuslineSnapshot) {}

    /// Whether the currently bound root conversation is idle and eligible to rotate to a new
    /// verified root `SessionStart`. Returns `false` while the active root has an open foreground
    /// turn or non-idle background work so nested/auxiliary `agy` calls cannot hijack the root
    /// (`T-1763`).
    fn can_rotate_root(&self) -> bool {
        true
    }
}

/// Forward newly appended Antigravity native bridge records once (without optional observers).
pub async fn forward_once(
    store: Arc<Store>,
    session: SessionId,
    paths: AntigravityNativeBridgePaths,
    events: Arc<dyn EventSink>,
) -> Result<AntigravityForwarderStats, NexusError> {
    forward_once_with_observations(store, session, paths, events, None, None).await
}

/// Forward newly appended Antigravity native bridge records once with optional tool & hook sinks,
/// pinning transcript access under `$HOME/.gemini/antigravity-cli/brain/<conversation_id>/...`.
pub async fn forward_once_with_observations(
    store: Arc<Store>,
    session: SessionId,
    paths: AntigravityNativeBridgePaths,
    events: Arc<dyn EventSink>,
    tool_observations: Option<Arc<dyn AntigravityToolObservationSink>>,
    hooks: Option<Arc<dyn AntigravityHookObservationSink>>,
) -> Result<AntigravityForwarderStats, NexusError> {
    let default_root = crate::native::bridge::default_brain_root();
    forward_once_with_observations_in_brain_root(
        store,
        session,
        paths,
        events,
        tool_observations,
        hooks,
        default_root.as_deref(),
    )
    .await
}

/// Result of draining unread native bridge records after headed process teardown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TeardownDrainReport {
    pub passes: usize,
    pub verified_eof: bool,
}

/// Hard upper bound on post-teardown drain passes so a broken/growing file cannot spin forever.
const MAX_TEARDOWN_DRAIN_PASSES: usize = 1024;

/// Drain any unread native hook and transcript records after a headed process has exited
/// and its live forwarder task has been stopped, preserving completed replies written right
/// before teardown while advancing persisted cursors to a verified EOF cutoff so the fresh
/// incarnation never replays killed-turn bytes.
pub async fn drain_after_teardown(
    store: Arc<Store>,
    session: SessionId,
    state_dir: &Path,
    events: Arc<dyn EventSink>,
) -> Result<TeardownDrainReport, NexusError> {
    let default_root = crate::native::bridge::default_brain_root();
    drain_after_teardown_in_brain_root(store, session, state_dir, events, default_root.as_deref())
        .await
}

/// Same as [`drain_after_teardown`] with an explicit brain root for tests.
pub async fn drain_after_teardown_in_brain_root(
    store: Arc<Store>,
    session: SessionId,
    state_dir: &Path,
    events: Arc<dyn EventSink>,
    brain_root: Option<&Path>,
) -> Result<TeardownDrainReport, NexusError> {
    let repo = AntigravityRuntimeStateRepo::new(&store);
    let Some(row) = repo.find_by_runtime_id(&session).await? else {
        return Ok(TeardownDrainReport {
            passes: 0,
            verified_eof: true,
        });
    };
    let paths = match row.bridge_dir {
        Some(dir) => AntigravityNativeBridgePaths::from_bridge_dir(dir),
        None => AntigravityNativeBridgePaths::new(state_dir, &session),
    };
    for pass in 1..=MAX_TEARDOWN_DRAIN_PASSES {
        let before = repo.find_by_runtime_id(&session).await?.map(|s| {
            (
                s.hook_cursor,
                s.transcript_cursor,
                s.antigravity_session_id,
                s.transcript_path,
            )
        });
        let (_stats, all_files_at_eof) = forward_once_with_observations_in_brain_root_inner(
            store.clone(),
            session.clone(),
            paths.clone(),
            events.clone(),
            None,
            None,
            brain_root,
            true,
        )
        .await?;
        if all_files_at_eof {
            return Ok(TeardownDrainReport {
                passes: pass,
                verified_eof: true,
            });
        }
        let after = repo.find_by_runtime_id(&session).await?.map(|s| {
            (
                s.hook_cursor,
                s.transcript_cursor,
                s.antigravity_session_id,
                s.transcript_path,
            )
        });
        if after == before {
            return Err(NexusError::Internal(format!(
                "post-teardown native bridge drain stalled before EOF for session {session} after {pass} pass(es)"
            )));
        }
    }
    Err(NexusError::Internal(format!(
        "post-teardown native bridge drain exceeded {MAX_TEARDOWN_DRAIN_PASSES} passes without reaching verified EOF for session {session}"
    )))
}

/// Forward newly appended Antigravity native bridge records once, pinning transcript files
/// strictly beneath `brain_root/<conversation_id>/...`.
pub async fn forward_once_with_observations_in_brain_root(
    store: Arc<Store>,
    session: SessionId,
    paths: AntigravityNativeBridgePaths,
    events: Arc<dyn EventSink>,
    tool_observations: Option<Arc<dyn AntigravityToolObservationSink>>,
    hooks: Option<Arc<dyn AntigravityHookObservationSink>>,
    brain_root: Option<&Path>,
) -> Result<AntigravityForwarderStats, NexusError> {
    let (stats, _) = forward_once_with_observations_in_brain_root_inner(
        store,
        session,
        paths,
        events,
        tool_observations,
        hooks,
        brain_root,
        false,
    )
    .await?;
    Ok(stats)
}

#[allow(clippy::too_many_arguments)]
async fn forward_once_with_observations_in_brain_root_inner(
    store: Arc<Store>,
    session: SessionId,
    paths: AntigravityNativeBridgePaths,
    events: Arc<dyn EventSink>,
    tool_observations: Option<Arc<dyn AntigravityToolObservationSink>>,
    hooks: Option<Arc<dyn AntigravityHookObservationSink>>,
    brain_root: Option<&Path>,
    strict_drain: bool,
) -> Result<(AntigravityForwarderStats, bool), NexusError> {
    let repo = AntigravityRuntimeStateRepo::new(&store);
    let state = repo.find_by_runtime_id(&session).await?;
    let state_ref = state.as_ref();
    let mut stats = AntigravityForwarderStats::default();

    let hook_start = state_ref.map_or(0, |s| s.hook_cursor.max(0));
    let stored_hook_file_id = state_ref.and_then(|s| s.hook_file_id.clone());
    let hook_path = paths.hook_log_path.clone();
    let hook_read = tokio::task::spawn_blocking(move || {
        read_json_records_bounded(
            &hook_path,
            hook_start,
            stored_hook_file_id.as_deref(),
            MAX_FORWARDER_PASS_BYTES,
            MAX_FORWARDER_PASS_RECORDS,
        )
    })
    .await
    .map_err(|error| NexusError::Internal(format!("hook read task failed: {error}")))?;
    let hook_read = match hook_read {
        Ok(read) => read,
        Err(error) => {
            if let Some(hooks) = &hooks {
                hooks.observe_hooks(&[], None, false);
            }
            return Err(error);
        }
    };
    let hook_cursor = hook_read.cursor;
    let hook_reset = hook_read.reset;
    let hook_complete = hook_read.complete;
    let hook_file_id = hook_read.file_id.clone();
    let hook_records: Vec<_> = hook_read
        .values
        .iter()
        .map(|(value, offset)| parse_hook_record(value, *offset))
        .collect();
    // If this poll sees a verified root `SessionStart` for a different conversation while a
    // previous root is still bound, drain the previous root's unread hooks and transcript tail
    // within the per-poll work budget (MAX_FORWARDER_PASS_BYTES / MAX_FORWARDER_PASS_RECORDS).
    // If more than one bounded page remains on the old root, checkpoint the old transcript cursor
    // and the hook cursor right before the rotation boundary and return early so subsequent polls
    // finish draining before binding the new root.
    let stored_retired: &[String] = state_ref
        .map(|s| s.retired_roots.as_slice())
        .unwrap_or(&[]);
    let initial_root_busy = hooks.as_ref().is_some_and(|h| !h.can_rotate_root());
    let mut final_old_drain: Option<(&str, Vec<&AntigravityHookRecord>, Vec<AntigravityTranscriptRecord>)> =
        None;
    let mut old_root_complete = true;
    if let Some(old_conv) = state_ref
        .and_then(|s| s.antigravity_session_id.as_deref())
        .filter(|id| crate::native::bridge::validate_conversation_id(id))
    {
        if first_legitimate_root_rotation(&hook_records, old_conv, stored_retired, initial_root_busy)
            .is_some()
        {
            // Collect all valid hooks for the outgoing root in this batch (including any late
            // Stop arriving after the new root's first hook) so its final drain settles turn-end
            // and receipts cleanly before we switch to the new root.
            let old_root_hooks: Vec<&AntigravityHookRecord> = hook_records
                .iter()
                .filter(|r| r.valid && r.conversation_id.as_deref() == Some(old_conv))
                .collect();
            let placeholder_path = paths.bridge_dir.join("transcript.jsonl");
            let old_candidate: Option<PathBuf> = old_root_hooks
                .iter()
                .rev()
                .find_map(|r| r.transcript_path.as_deref().map(PathBuf::from))
                .or_else(|| {
                    state_ref
                        .and_then(|s| s.transcript_path.as_deref())
                        .filter(|p| *p != placeholder_path.as_path())
                        .map(Path::to_path_buf)
                });
            let old_tpath = brain_root.and_then(|root| {
                old_candidate.as_deref().and_then(|p| {
                    crate::native::bridge::validate_transcript_path_under_brain_root(
                        root, old_conv, p,
                    )
                })
            });
            if let Some(tpath_for_drain) = old_tpath {
                let old_cursor = state_ref.map_or(0, |s| s.transcript_cursor.max(0));
                let old_fid = state_ref.and_then(|s| s.transcript_file_id.clone());
                let tpath_blocking = tpath_for_drain.clone();
                let read_res = tokio::task::spawn_blocking(move || {
                    read_transcript_records_bounded(
                        &tpath_blocking,
                        old_cursor,
                        old_fid.as_deref(),
                        None,
                        false,
                        MAX_FORWARDER_PASS_BYTES,
                        MAX_FORWARDER_PASS_RECORDS,
                    )
                })
                .await
                .map_err(|error| {
                    NexusError::Internal(format!("drain old transcript task failed: {error}"))
                })?;
                match read_res {
                    Ok(read) => {
                        let had_values = !read.values.is_empty();
                        let old_transcript_records: Vec<AntigravityTranscriptRecord> = read
                            .values
                            .iter()
                            .filter_map(|(value, _)| parse_transcript_value(value))
                            .collect();
                        let made_progress = read.cursor > old_cursor
                            || (read.reset && (read.cursor > 0 || had_values));
                        if !read.complete && made_progress {
                            // Defer rotation and hold all unread hooks (including the previous
                            // root's Stop) until the final page (`read.complete`) so the old
                            // active turn stays open for every drained page before TurnEnd fires.
                            if state_ref.and_then(|s| s.transcript_path.as_deref())
                                != Some(tpath_for_drain.as_path())
                            {
                                repo.bind_session_transcript_and_cursor(
                                    &session,
                                    old_conv,
                                    Some(tpath_for_drain),
                                    read.cursor,
                                )
                                .await?;
                            }
                            let (next_active, next_prompt, next_prompt_sha256) =
                                emit_correlated_pass(
                                    &session,
                                    Some(old_conv),
                                    state_ref.and_then(|s| s.active_turn_id.clone()),
                                    state_ref.and_then(|s| s.active_turn_prompt.clone()),
                                    state_ref.and_then(|s| s.active_turn_prompt_sha256.clone()),
                                    &[],
                                    &old_transcript_records,
                                    events.as_ref(),
                                    tool_observations.as_deref(),
                                    hooks.as_deref(),
                                    &mut stats,
                                )
                                .await;
                            repo.set_cursors_with_tracking(
                                &session,
                                None,
                                false,
                                None,
                                Some(read.cursor),
                                read.reset,
                                read.file_id.as_deref(),
                                Some(next_active.as_deref()),
                                Some(next_prompt.as_deref()),
                                Some(next_prompt_sha256.as_deref()),
                            )
                            .await?;
                            return Ok((stats, false));
                        }
                        if !read.complete {
                            if strict_drain {
                                return Err(NexusError::Internal(format!(
                                    "outgoing root {old_conv} transcript tail stalled before EOF during rotation"
                                )));
                            }
                            old_root_complete = false;
                        }
                        if !old_root_hooks.is_empty() || !old_transcript_records.is_empty() {
                            final_old_drain =
                                Some((old_conv, old_root_hooks, old_transcript_records));
                        }
                    }
                    Err(error) => {
                        if strict_drain {
                            return Err(error);
                        }
                        old_root_complete = false;
                        tracing::debug!(
                            target: "nexus::antigravity_native_forwarder",
                            session = %session,
                            old_conversation_id = old_conv,
                            error = %error,
                            "failed to drain previous root transcript tail before rotation"
                        );
                        if !old_root_hooks.is_empty() {
                            final_old_drain = Some((old_conv, old_root_hooks, Vec::new()));
                        }
                    }
                }
            } else {
                if old_candidate.is_some() && brain_root.is_some() {
                    if strict_drain {
                        return Err(NexusError::Internal(format!(
                            "outgoing root {old_conv} transcript path is invalid or unreadable during rotation"
                        )));
                    }
                    old_root_complete = false;
                }
                if !old_root_hooks.is_empty() {
                    final_old_drain = Some((old_conv, old_root_hooks, Vec::new()));
                }
            }
        }
    }

    if let Some(hooks) = &hooks {
        hooks.seed_retired_roots(stored_retired);
        hooks.observe_hooks(&hook_records, hook_read.file_len, hook_read.complete);
        hooks.resolve_pending_model_source(brain_root).await;
    }

    if let Some((old_conv, old_root_hooks, old_transcript_records)) = final_old_drain {
        let _ = emit_correlated_pass(
            &session,
            Some(old_conv),
            state_ref.and_then(|s| s.active_turn_id.clone()),
            state_ref.and_then(|s| s.active_turn_prompt.clone()),
            state_ref.and_then(|s| s.active_turn_prompt_sha256.clone()),
            &old_root_hooks,
            &old_transcript_records,
            events.as_ref(),
            tool_observations.as_deref(),
            hooks.as_deref(),
            &mut stats,
        )
        .await;
    }

    let ResolvedTail {
        conversation_id,
        transcript_path,
        start_cursor: transcript_start_cursor,
        stored_file_id: stored_transcript_file_id,
        rotated,
    } = resolve_transcript_tail(
        &repo,
        &session,
        state_ref,
        &paths,
        &hook_records,
        brain_root,
        initial_root_busy,
        strict_drain,
    )
    .await?;

    // Filter hooks strictly to valid records belonging to the pinned root conversation.
    let root_hooks: Vec<&AntigravityHookRecord> = hook_records
        .iter()
        .filter(|record| {
            if !record.valid {
                return false;
            }
            if let Some(root_conv) = conversation_id.as_deref() {
                if record.conversation_id.as_deref() != Some(root_conv) {
                    tracing::debug!(
                        target: "nexus::antigravity_native_forwarder",
                        session = %session,
                        pinned_conversation_id = root_conv,
                        hook_conversation_id = ?record.conversation_id,
                        event = ?record.event,
                        "ignoring foreign/subagent Antigravity hook record"
                    );
                    return false;
                }
            }
            true
        })
        .collect();

    // Read transcript BEFORE emitting events so multi-turn output can be interleaved in exact
    // chronological turn order. If transcript reading fails, emit & checkpoint hooks independently
    // before returning the error so retries never republish already-published hook events.
    let transcript_result = if let Some(tpath) = transcript_path.clone() {
        let model_floor = hooks.as_deref().and_then(|h| h.model_byte_floor(&tpath));
        let has_model_observer = hooks.is_some() && conversation_id.is_some();
        let tpath_blocking = tpath.clone();
        let stored_tid = stored_transcript_file_id.clone();
        let read_res = tokio::task::spawn_blocking(move || {
            read_transcript_records_bounded(
                &tpath_blocking,
                transcript_start_cursor,
                stored_tid.as_deref(),
                model_floor,
                has_model_observer,
                MAX_FORWARDER_PASS_BYTES,
                MAX_FORWARDER_PASS_RECORDS,
            )
        })
        .await
        .map_err(|error| NexusError::Internal(format!("transcript read task failed: {error}")))?;
        Some((tpath, read_res))
    } else {
        None
    };

    let (initial_active_turn, initial_active_prompt, initial_active_prompt_sha256) = if rotated {
        (None, None, None)
    } else {
        (
            state_ref.and_then(|s| s.active_turn_id.clone()),
            state_ref.and_then(|s| s.active_turn_prompt.clone()),
            state_ref.and_then(|s| s.active_turn_prompt_sha256.clone()),
        )
    };

    let transcript_complete = match transcript_result {
        Some((tpath, Err(error))) => {
            // Transcript read failed: publish the valid hook events from this pass and checkpoint
            // `hook_cursor` independently so retrying after transcript recovery never republishes.
            let (next_active, next_prompt, next_prompt_sha256) = emit_correlated_pass(
                &session,
                conversation_id.as_deref(),
                initial_active_turn,
                initial_active_prompt,
                initial_active_prompt_sha256,
                &root_hooks,
                &[],
                events.as_ref(),
                tool_observations.as_deref(),
                hooks.as_deref(),
                &mut stats,
            )
            .await;
            repo.set_cursors_with_tracking(
                &session,
                Some(hook_cursor),
                hook_reset,
                hook_file_id.as_deref(),
                None,
                false,
                None,
                Some(next_active.as_deref()),
                Some(next_prompt.as_deref()),
                Some(next_prompt_sha256.as_deref()),
            )
            .await?;
            if let Some(hooks) = &hooks {
                hooks.observe_models(&tpath, &[], None, false);
            }
            return Err(error);
        }
        Some((tpath, Ok(transcript_read))) => {
            if !transcript_read.unchanged {
                if let Some((hooks, conv_id)) = hooks.as_deref().zip(conversation_id.as_deref()) {
                    let models = if let Some((source, floor)) = transcript_read
                        .source
                        .as_ref()
                        .zip(hooks.model_byte_floor(&tpath))
                    {
                        source.response_models_after(conv_id, floor)
                    } else {
                        transcript_read
                            .values
                            .iter()
                            .filter_map(|(value, offset)| {
                                parse_response_model(value, conv_id).map(|m| (m, *offset))
                            })
                            .collect()
                    };
                    hooks.observe_models(
                        &tpath,
                        &models,
                        transcript_read.source.as_ref(),
                        transcript_read.complete,
                    );
                }
            }
            let transcript_records: Vec<AntigravityTranscriptRecord> = transcript_read
                .values
                .iter()
                .filter_map(|(value, _)| parse_transcript_value(value))
                .collect();
            if let Some(hooks) = hooks.as_deref() {
                hooks.observe_transcript_source(
                    &tpath,
                    transcript_read.file_id.as_deref(),
                    transcript_read.file_len,
                );
                let rows: Vec<AntigravityTranscriptUserInputRow> = transcript_read
                    .values
                    .iter()
                    .filter_map(|(value, end_offset)| {
                        let record = parse_transcript_value(value)?;
                        if record.record_type.as_deref() != Some("USER_INPUT") {
                            return None;
                        }
                        let raw_timestamp = record.created_at;
                        let timestamp = raw_timestamp
                            .as_deref()
                            .and_then(nexus_common::input_receipt::parse_rfc3339_timestamp);
                        record
                            .user_prompt
                            .map(|prompt| AntigravityTranscriptUserInputRow {
                                prompt,
                                step_index: record.step_index,
                                raw_timestamp,
                                timestamp,
                                end_offset: *end_offset,
                            })
                    })
                    .collect();
                if !rows.is_empty() {
                    hooks.observe_transcript_user_input_entries(&rows);
                }
            }
            let (next_active, next_prompt, next_prompt_sha256) = emit_correlated_pass(
                &session,
                conversation_id.as_deref(),
                initial_active_turn,
                initial_active_prompt,
                initial_active_prompt_sha256,
                &root_hooks,
                &transcript_records,
                events.as_ref(),
                tool_observations.as_deref(),
                hooks.as_deref(),
                &mut stats,
            )
            .await;
            // T-395: keyed compaction episodes from `/compact` and transcript CHECKPOINT records.
            for event in settle_compaction(
                &paths.bridge_dir,
                conversation_id.as_deref(),
                &root_hooks,
                &transcript_records,
            ) {
                emit_event(&session, events.as_ref(), event).await;
            }
            repo.set_cursors_with_tracking(
                &session,
                Some(hook_cursor),
                hook_reset,
                hook_file_id.as_deref(),
                Some(transcript_read.cursor),
                transcript_read.reset,
                transcript_read.file_id.as_deref(),
                Some(next_active.as_deref()),
                Some(next_prompt.as_deref()),
                Some(next_prompt_sha256.as_deref()),
            )
            .await?;
            transcript_read.complete
        }
        None => {
            let (next_active, next_prompt, next_prompt_sha256) = emit_correlated_pass(
                &session,
                conversation_id.as_deref(),
                initial_active_turn,
                initial_active_prompt,
                initial_active_prompt_sha256,
                &root_hooks,
                &[],
                events.as_ref(),
                tool_observations.as_deref(),
                hooks.as_deref(),
                &mut stats,
            )
            .await;
            for event in settle_compaction(
                &paths.bridge_dir,
                conversation_id.as_deref(),
                &root_hooks,
                &[],
            ) {
                emit_event(&session, events.as_ref(), event).await;
            }
            repo.set_cursors_with_tracking(
                &session,
                Some(hook_cursor),
                hook_reset,
                hook_file_id.as_deref(),
                None,
                false,
                None,
                Some(next_active.as_deref()),
                Some(next_prompt.as_deref()),
                Some(next_prompt_sha256.as_deref()),
            )
            .await?;
            true
        }
    };

    if let Some(hooks) = hooks.as_deref() {
        let statusline_path = paths.statusline_path.clone();
        if let Ok(Ok(Some(snapshot))) = tokio::task::spawn_blocking(move || {
            crate::native::statusline::read_snapshot(&statusline_path)
        })
        .await
        {
            hooks.observe_statusline(&snapshot);
        }
    }

    Ok((stats, hook_complete && transcript_complete && old_root_complete))
}

struct HookTurnSegment<'a> {
    turn_id: String,
    prompt_id: String,
    prompt_record: &'a AntigravityHookRecord,
    drained: Vec<&'a AntigravityHookRecord>,
    tools: Vec<&'a AntigravityHookRecord>,
    stop: Option<&'a AntigravityHookRecord>,
}

enum TrailingHook<'a> {
    Tool(&'a AntigravityHookRecord),
    Drained(&'a AntigravityHookRecord),
    Stop(&'a AntigravityHookRecord),
}

struct TranscriptTurnSegment<'a> {
    user_prompt: Option<String>,
    responses: Vec<&'a AntigravityTranscriptRecord>,
}

fn is_drained_pre_invocation(record: &AntigravityHookRecord) -> bool {
    record.valid
        && record.event.as_deref() == Some("PreInvocation")
        && record.invocation_num.is_some_and(|n| n > 0)
        && record.has_prompt_identity()
}

fn transcript_prompt_matches_hook_ids(prompt: &str, record: &AntigravityHookRecord) -> bool {
    let hook_ids = record.receipt_ids();
    if hook_ids.is_empty() {
        return false;
    }
    let prompt_ids = nexus_common::input_receipt::record_ids(prompt);
    prompt_ids.iter().any(|id| hook_ids.contains(id))
}

fn transcript_prompt_matches_hook(
    prompt: &str,
    record: &AntigravityHookRecord,
    ids_only: bool,
) -> bool {
    if transcript_prompt_matches_hook_ids(prompt, record) {
        return true;
    }
    !ids_only && prompt_matches_hook_record(prompt, record)
}

async fn accept_transcript_segment(
    hooks: Option<&dyn AntigravityHookObservationSink>,
    transcript_turns: &[TranscriptTurnSegment<'_>],
    accepted: &mut [bool],
    idx: usize,
    before_stop_offset: Option<u64>,
) {
    if accepted[idx] {
        return;
    }
    accepted[idx] = true;
    if let (Some(hooks), Some(prompt)) = (hooks, transcript_turns[idx].user_prompt.as_deref()) {
        hooks
            .accept_transcript_user_input(prompt, before_stop_offset)
            .await;
    }
}

async fn accept_transcript_matching_hook(
    hooks: Option<&dyn AntigravityHookObservationSink>,
    record: &AntigravityHookRecord,
    transcript_turns: &[TranscriptTurnSegment<'_>],
    accepted: &mut [bool],
    ids_only: bool,
    before_stop_offset: Option<u64>,
) {
    for (idx, seg) in transcript_turns.iter().enumerate() {
        if accepted[idx] {
            continue;
        }
        let Some(prompt) = seg.user_prompt.as_deref() else {
            continue;
        };
        if transcript_prompt_matches_hook(prompt, record, ids_only) {
            accept_transcript_segment(hooks, transcript_turns, accepted, idx, before_stop_offset)
                .await;
        }
    }
}

/// Emit hook and transcript events correlated per native turn so multi-turn polls never mix
/// Turn B's prompt ahead of Turn A's answer, and post-Stop / autonomous output without an open
/// turn is tagged explicitly as uncorrelated background output.
#[allow(clippy::too_many_arguments)]
async fn emit_correlated_pass(
    session: &SessionId,
    conversation_id: Option<&str>,
    initial_active_turn: Option<String>,
    initial_active_prompt: Option<String>,
    initial_active_prompt_sha256: Option<String>,
    root_hooks: &[&AntigravityHookRecord],
    transcript_records: &[AntigravityTranscriptRecord],
    events: &dyn EventSink,
    tool_observations: Option<&dyn AntigravityToolObservationSink>,
    hooks: Option<&dyn AntigravityHookObservationSink>,
    stats: &mut AntigravityForwarderStats,
) -> (Option<String>, Option<String>, Option<String>) {
    // 1. Segment hook records into an optional leading continuation (for an already-open turn)
    //    plus zero or more complete/in-progress HookTurnSegments.
    let mut leading_drained: Vec<&AntigravityHookRecord> = Vec::new();
    let mut leading_tools: Vec<&AntigravityHookRecord> = Vec::new();
    let mut leading_stop: Option<&AntigravityHookRecord> = None;
    let mut hook_turns: Vec<HookTurnSegment<'_>> = Vec::new();
    let mut trailing_hooks: Vec<TrailingHook<'_>> = Vec::new();

    for &record in root_hooks {
        if record.event.as_deref() == Some("SessionStart") {
            stats.session_start_events += 1;
        }
        if record.is_turn_start() {
            let turn_id = make_native_turn_id(conversation_id, record.end_offset);
            let prompt_id = format!("agy-prompt-{}", record.end_offset);
            hook_turns.push(HookTurnSegment {
                turn_id,
                prompt_id,
                prompt_record: record,
                drained: Vec::new(),
                tools: Vec::new(),
                stop: None,
            });
            continue;
        }
        if is_drained_pre_invocation(record) {
            if let Some(current) = hook_turns.last_mut().filter(|t| t.stop.is_none()) {
                current.drained.push(record);
            } else if hook_turns.is_empty() && leading_stop.is_none() {
                leading_drained.push(record);
            } else {
                trailing_hooks.push(TrailingHook::Drained(record));
            }
            continue;
        }
        if record.tool_update.is_some() {
            if let Some(current) = hook_turns.last_mut().filter(|t| t.stop.is_none()) {
                current.tools.push(record);
            } else if hook_turns.is_empty() && leading_stop.is_none() {
                leading_tools.push(record);
            } else {
                trailing_hooks.push(TrailingHook::Tool(record));
            }
            continue;
        }
        if record.is_turn_stop() {
            if let Some(current) = hook_turns.last_mut().filter(|t| t.stop.is_none()) {
                current.stop = Some(record);
            } else if hook_turns.is_empty() && leading_stop.is_none() {
                leading_stop = Some(record);
            } else {
                trailing_hooks.push(TrailingHook::Stop(record));
            }
        }
    }

    // 2. Segment transcript records by USER_INPUT boundaries into leading responses + per-turn
    //    response groups.
    let mut leading_responses: Vec<&AntigravityTranscriptRecord> = Vec::new();
    let mut transcript_turns: Vec<TranscriptTurnSegment<'_>> = Vec::new();
    for record in transcript_records {
        if record.record_type.as_deref() == Some("USER_INPUT") {
            transcript_turns.push(TranscriptTurnSegment {
                user_prompt: record.user_prompt.clone(),
                responses: Vec::new(),
            });
            continue;
        }
        if record.thinking.is_some() || record.content.is_some() {
            if let Some(current) = transcript_turns.last_mut() {
                current.responses.push(record);
            } else {
                leading_responses.push(record);
            }
        }
    }

    // 3. Emit leading continuation (if an earlier turn was still open or leading hooks arrived).
    let mut current_active_turn = initial_active_turn;
    let mut active_turn_prompt: Option<String> = current_active_turn.as_ref().and_then(|_| {
        initial_active_prompt
            .as_deref()
            .map(str::trim)
            .filter(|p| !p.is_empty())
            .map(str::to_string)
    });
    let mut active_turn_prompt_sha256: Option<String> =
        current_active_turn.as_ref().and_then(|_| {
            initial_active_prompt_sha256
                .as_deref()
                .filter(|s| crate::native::transcript::is_valid_sha256_hex(s))
                .map(str::to_string)
        });
    let mut accepted_transcript = vec![false; transcript_turns.len()];
    if let Some(hooks) = hooks {
        for drained_rec in &leading_drained {
            hooks.accept_input(drained_rec).await;
            accept_transcript_matching_hook(
                Some(hooks),
                drained_rec,
                &transcript_turns,
                &mut accepted_transcript,
                !drained_rec.truncated,
                Some(drained_rec.end_offset),
            )
            .await;
        }
    }
    for tool_rec in &leading_tools {
        emit_hook_tool(
            session,
            tool_rec,
            current_active_turn.as_deref(),
            events,
            tool_observations,
            stats,
        )
        .await;
    }

    // If leading responses exist, decide whether they belong to an open prior turn, to the first
    // hook turn (when USER_INPUT wasn't present in the transcript slice), or are uncorrelated
    // background output (no open turn and no hook turn).
    let leading_belongs_to_prior =
        current_active_turn.is_some() || leading_stop.is_some() || !leading_tools.is_empty();
    let leading_for_first_hook =
        !leading_belongs_to_prior && !hook_turns.is_empty() && transcript_turns.is_empty();
    if !leading_responses.is_empty() && !leading_for_first_hook {
        let (turn_id, background) = if leading_belongs_to_prior {
            (current_active_turn.as_deref(), false)
        } else {
            (None, true)
        };
        emit_transcript_responses(
            session,
            &leading_responses,
            turn_id,
            background,
            events,
            stats,
        )
        .await;
        leading_responses.clear();
    }

    if let Some(stop_rec) = leading_stop {
        // If `leading_stop` ends an already-open prior turn with the same prompt text, bare text
        // equality cannot distinguish that prior turn from a later transcript-only prompt carrying
        // identical text (e.g. two `"continue"` prompts). Only explicit unique delivery IDs prove
        // pre-Stop chronology in that case; otherwise wait until after `leading_stop` emits.
        let stop_matches_open_prompt = current_active_turn.is_some()
            && stop_rec
                .last_user_input
                .as_deref()
                .map(str::trim)
                .filter(|p| !p.is_empty())
                .is_some_and(|stop_p| {
                    if let Some(expected_sha) = active_turn_prompt_sha256.as_deref() {
                        prompt_trimmed_sha256(stop_p) == expected_sha
                    } else {
                        active_turn_prompt.as_deref() == Some(stop_p)
                    }
                });
        accept_transcript_matching_hook(
            hooks,
            stop_rec,
            &transcript_turns,
            &mut accepted_transcript,
            stop_matches_open_prompt,
            Some(stop_rec.end_offset),
        )
        .await;
        if let Some(boundary) = stop_rec.foreground_turn_boundary() {
            emit_event(
                session,
                events,
                turn_boundary_event_correlated(&boundary, current_active_turn.as_deref()),
            )
            .await;
            stats.turn_end_events += 1;
        }
        current_active_turn = None;
        active_turn_prompt = None;
        active_turn_prompt_sha256 = None;
    }

    // 4. Match each HookTurnSegment with its corresponding TranscriptTurnSegment and emit in
    //    strict chronological per-turn order: Prompt -> Drained -> Tools -> Thinking/Text -> TurnEnd.
    let mut consumed_transcript = vec![false; transcript_turns.len()];
    for (idx, turn) in hook_turns.iter().enumerate() {
        let prompt_text = turn
            .prompt_record
            .last_user_input
            .as_deref()
            .filter(|text| !text.is_empty());
        if prompt_text.is_some() || turn.prompt_record.has_prompt_identity() {
            let suppressed = if let Some(hooks) = hooks {
                hooks.accept_input(turn.prompt_record).await
            } else {
                false
            };
            if !suppressed {
                let display_prompt = prompt_text.unwrap_or("[truncated]");
                emit_event(
                    session,
                    events,
                    user_input_event_correlated(
                        display_prompt,
                        Some(&turn.turn_id),
                        Some(&turn.prompt_id),
                    )
                    .with_created_at(turn.prompt_record.hook_at_ms),
                )
                .await;
            }
            stats.user_input_events += 1;
        }
        if let Some(hooks) = hooks {
            for drained_rec in &turn.drained {
                hooks.accept_input(drained_rec).await;
                accept_transcript_matching_hook(
                    Some(hooks),
                    drained_rec,
                    &transcript_turns,
                    &mut accepted_transcript,
                    !drained_rec.truncated,
                    Some(drained_rec.end_offset),
                )
                .await;
            }
        }
        for tool_rec in &turn.tools {
            emit_hook_tool(
                session,
                tool_rec,
                Some(&turn.turn_id),
                events,
                tool_observations,
                stats,
            )
            .await;
        }

        if idx == 0 && !leading_responses.is_empty() {
            emit_transcript_responses(
                session,
                &leading_responses,
                Some(&turn.turn_id),
                false,
                events,
                stats,
            )
            .await;
            leading_responses.clear();
        } else if let Some(t_idx) =
            match_transcript_turn(turn.prompt_record, &transcript_turns, &consumed_transcript)
        {
            consumed_transcript[t_idx] = true;
            if turn.prompt_record.truncated
                || transcript_turns[t_idx]
                    .user_prompt
                    .as_deref()
                    .is_some_and(|p| transcript_prompt_matches_hook_ids(p, turn.prompt_record))
            {
                accept_transcript_segment(
                    hooks,
                    &transcript_turns,
                    &mut accepted_transcript,
                    t_idx,
                    Some(turn.prompt_record.end_offset),
                )
                .await;
            }
            emit_transcript_responses(
                session,
                &transcript_turns[t_idx].responses,
                Some(&turn.turn_id),
                false,
                events,
                stats,
            )
            .await;
        }

        if let Some(stop_rec) = turn.stop {
            let stop_matches_turn_prompt = stop_rec
                .last_user_input
                .as_deref()
                .is_some_and(|stop_p| prompt_matches_hook_record(stop_p, turn.prompt_record));
            accept_transcript_matching_hook(
                hooks,
                stop_rec,
                &transcript_turns,
                &mut accepted_transcript,
                stop_matches_turn_prompt,
                Some(stop_rec.end_offset),
            )
            .await;
            if let Some(boundary) = stop_rec.foreground_turn_boundary() {
                emit_event(
                    session,
                    events,
                    turn_boundary_event_correlated(&boundary, Some(&turn.turn_id)),
                )
                .await;
                stats.turn_end_events += 1;
            }
            current_active_turn = None;
            active_turn_prompt = None;
            active_turn_prompt_sha256 = None;
        } else {
            current_active_turn = Some(turn.turn_id.clone());
            if turn.prompt_record.truncated {
                active_turn_prompt = None;
                active_turn_prompt_sha256 = turn
                    .prompt_record
                    .last_user_input_sha256
                    .clone()
                    .filter(|_| turn.prompt_record.last_user_input_len != Some(0));
            } else {
                active_turn_prompt = prompt_text
                    .map(str::trim)
                    .filter(|p| !p.is_empty())
                    .map(str::to_string);
                active_turn_prompt_sha256 = None;
            }
        }
    }

    // 5. Emit any trailing tools/drained inputs/stops that arrived outside a HookTurn, preserving
    //    their hook-log order so drained/transcript receipts settle before their own Stop TurnEnd.
    for trailing in &trailing_hooks {
        match trailing {
            TrailingHook::Tool(tool_rec) => {
                emit_hook_tool(session, tool_rec, None, events, tool_observations, stats).await;
            }
            TrailingHook::Drained(drained_rec) => {
                if let Some(hooks) = hooks {
                    hooks.accept_input(drained_rec).await;
                    accept_transcript_matching_hook(
                        Some(hooks),
                        drained_rec,
                        &transcript_turns,
                        &mut accepted_transcript,
                        !drained_rec.truncated,
                        Some(drained_rec.end_offset),
                    )
                    .await;
                }
            }
            TrailingHook::Stop(stop_rec) => {
                accept_transcript_matching_hook(
                    hooks,
                    stop_rec,
                    &transcript_turns,
                    &mut accepted_transcript,
                    false,
                    Some(stop_rec.end_offset),
                )
                .await;
                if let Some(boundary) = stop_rec.foreground_turn_boundary() {
                    emit_event(
                        session,
                        events,
                        turn_boundary_event_correlated(&boundary, None),
                    )
                    .await;
                    stats.turn_end_events += 1;
                }
                current_active_turn = None;
                active_turn_prompt = None;
                active_turn_prompt_sha256 = None;
            }
        }
    }

    // 6. Emit any remaining unmatched transcript turns (accepting any remaining transcript-only
    //    inputs strictly after all earlier stops in this pass).
    //    Fail-closed rule: an explicit `USER_INPUT` segment correlates to an open `active_turn_id`
    //    ONLY when full-content prompt identity (exact `active_turn_prompt` or canonical
    //    `active_turn_prompt_sha256` for compacted hooks) is present and matches the segment's
    //    normalized prompt. Unknown/legacy or mismatched explicit prompts emit honestly as
    //    uncorrelated background output; continuation segments without an explicit `USER_INPUT`
    //    prompt remain correlated to `current_active_turn`.
    for (t_idx, seg) in transcript_turns.iter().enumerate() {
        accept_transcript_segment(
            hooks,
            &transcript_turns,
            &mut accepted_transcript,
            t_idx,
            None,
        )
        .await;
        if consumed_transcript[t_idx] || seg.responses.is_empty() {
            continue;
        }
        let seg_prompt = seg
            .user_prompt
            .as_deref()
            .map(str::trim)
            .filter(|p| !p.is_empty());
        let active_prompt = active_turn_prompt
            .as_deref()
            .map(str::trim)
            .filter(|p| !p.is_empty());
        let active_sha = active_turn_prompt_sha256.as_deref();
        let prompt_matches_active = |seg_p: &str| {
            if let Some(expected_sha) = active_sha {
                prompt_trimmed_sha256(seg_p) == expected_sha
            } else {
                active_prompt == Some(seg_p)
            }
        };
        let (turn_id, background) = match (current_active_turn.as_deref(), seg_prompt) {
            (Some(active), Some(seg_p)) if prompt_matches_active(seg_p) => (Some(active), false),
            (_, Some(_)) => (None, true),
            (Some(active), None) => (Some(active), false),
            (None, None) => (None, true),
        };
        emit_transcript_responses(session, &seg.responses, turn_id, background, events, stats)
            .await;
    }

    if let Some(hooks) = hooks {
        hooks.finish_transcript_pass().await;
    }

    (
        current_active_turn,
        active_turn_prompt,
        active_turn_prompt_sha256,
    )
}

fn match_transcript_turn(
    prompt_record: &AntigravityHookRecord,
    transcript_turns: &[TranscriptTurnSegment<'_>],
    consumed: &[bool],
) -> Option<usize> {
    if prompt_record.has_prompt_identity() {
        if let Some(idx) = transcript_turns.iter().enumerate().find_map(|(i, seg)| {
            let seg_prompt = seg
                .user_prompt
                .as_deref()
                .map(str::trim)
                .filter(|p| !p.is_empty())?;
            (!consumed[i] && prompt_matches_hook_record(seg_prompt, prompt_record)).then_some(i)
        }) {
            return Some(idx);
        }
        // Never invent correlation when an unconsumed transcript turn carries an explicit
        // `USER_INPUT` prompt that disagrees with this hook turn's prompt. Only fall back to an
        // unconsumed segment that lacks explicit prompt text.
        return transcript_turns.iter().enumerate().find_map(|(i, seg)| {
            let seg_prompt = seg
                .user_prompt
                .as_deref()
                .map(str::trim)
                .filter(|p| !p.is_empty());
            (!consumed[i] && seg_prompt.is_none()).then_some(i)
        });
    }
    if prompt_record.truncated {
        // Fail closed when a truncated/compacted hook lacks a full-content SHA-256 witness:
        // never attach it to a transcript turn carrying an explicit USER_INPUT prompt.
        return transcript_turns.iter().enumerate().find_map(|(i, seg)| {
            let seg_prompt = seg
                .user_prompt
                .as_deref()
                .map(str::trim)
                .filter(|p| !p.is_empty());
            (!consumed[i] && seg_prompt.is_none()).then_some(i)
        });
    }
    transcript_turns
        .iter()
        .enumerate()
        .find_map(|(i, _)| (!consumed[i]).then_some(i))
}

async fn emit_hook_tool(
    session: &SessionId,
    record: &AntigravityHookRecord,
    native_turn_id: Option<&str>,
    events: &dyn EventSink,
    tool_observations: Option<&dyn AntigravityToolObservationSink>,
    stats: &mut AntigravityForwarderStats,
) {
    if let Some(tool) = &record.tool_update {
        if let Some(sink) = tool_observations {
            sink.publish_tool_call(session, tool_observation(tool));
        }
        emit_event(
            session,
            events,
            tool_event_correlated(tool, native_turn_id).with_created_at(record.hook_at_ms),
        )
        .await;
        stats.tool_call_events += 1;
        if matches!(tool, AntigravityToolUpdate::Result { .. }) {
            stats.tool_completion_events += 1;
        }
    }
}

static UNINDEXED_TRANSCRIPT_INCARNATION: std::sync::OnceLock<String> =
    std::sync::OnceLock::new();
static NEXT_UNINDEXED_TRANSCRIPT_SEQ: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(1);

fn unindexed_transcript_step(incarnation: &str, seq: u64) -> String {
    format!("r{incarnation}-{seq}")
}

fn next_unindexed_transcript_step() -> String {
    let incarnation = UNINDEXED_TRANSCRIPT_INCARNATION
        .get_or_init(nexus_common::ids::new_binding_id);
    let seq = NEXT_UNINDEXED_TRANSCRIPT_SEQ
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    unindexed_transcript_step(incarnation, seq)
}

async fn emit_transcript_responses(
    session: &SessionId,
    responses: &[&AntigravityTranscriptRecord],
    native_turn_id: Option<&str>,
    background: bool,
    events: &dyn EventSink,
    stats: &mut AntigravityForwarderStats,
) {
    let scope = native_turn_id.unwrap_or(if background { "bg" } else { "unscoped" });
    for record in responses {
        let created_at_ms = record
            .created_at
            .as_deref()
            .and_then(nexus_common::input_receipt::parse_rfc3339_timestamp)
            .and_then(|ts| u64::try_from(ts.unix_ns / 1_000_000).ok())
            .filter(|&ms| ms > 0);
        let step = record
            .step_index
            .map(|s| format!("s{s}"))
            .unwrap_or_else(next_unindexed_transcript_step);
        if let Some(thinking) = record.thinking.as_deref().filter(|t| !t.is_empty()) {
            let item_id = format!("agy_thought:{scope}:{step}");
            emit_event(
                session,
                events,
                thinking_event_with_item_id(thinking, native_turn_id, background, Some(&item_id))
                    .with_created_at(created_at_ms),
            )
            .await;
            stats.thinking_events += 1;
        }
        if let Some(content) = record.content.as_deref().filter(|c| !c.is_empty()) {
            let item_id = format!("agy_msg:{scope}:{step}");
            emit_event(
                session,
                events,
                text_event_with_item_id(content, native_turn_id, background, Some(&item_id))
                    .with_created_at(created_at_ms),
            )
            .await;
            stats.text_events += 1;
        }
    }
}

fn make_native_turn_id(conversation_id: Option<&str>, offset: u64) -> String {
    match conversation_id {
        Some(conv) if !conv.is_empty() => format!("agy-turn-{conv}-{offset}"),
        _ => format!("agy-turn-{offset}"),
    }
}

struct ResolvedTail {
    conversation_id: Option<String>,
    transcript_path: Option<PathBuf>,
    start_cursor: i64,
    stored_file_id: Option<String>,
    rotated: bool,
}

fn verified_root_conversation_id(record: &AntigravityHookRecord) -> Option<&str> {
    if !record.valid {
        return None;
    }
    let conv_id = record.conversation_id.as_deref()?;
    if !crate::native::bridge::validate_conversation_id(conv_id) {
        return None;
    }
    (record.root_conversation_id.as_deref() == Some(conv_id)).then_some(conv_id)
}

fn update_root_busy_from_hook(record: &AntigravityHookRecord, root_busy: &mut bool) {
    match record.event.as_deref() {
        Some("PreInvocation") => *root_busy = true,
        Some("Stop") => *root_busy = record.fully_idle == Some(false),
        _ => {}
    }
}

/// Returns `true` when the currently active root (`root_id`) has a same-batch teardown
/// `Stop(fullyIdle != Some(false))` after `after_idx` with no subsequent activity on `root_id`,
/// AND `candidate_id` did not already finish (`Stop`) before that teardown (which would indicate
/// a nested auxiliary invocation that ran entirely inside `root_id`'s open turn).
pub fn root_tears_down_idle_later_in_batch(
    hook_records: &[AntigravityHookRecord],
    after_idx: usize,
    root_id: &str,
    candidate_id: &str,
) -> bool {
    let mut final_idle_stop_idx: Option<usize> = None;
    for (idx, r) in hook_records.iter().enumerate().skip(after_idx + 1) {
        if !r.valid || r.conversation_id.as_deref() != Some(root_id) {
            continue;
        }
        match r.event.as_deref() {
            Some("Stop") if r.fully_idle != Some(false) => {
                final_idle_stop_idx = Some(idx);
            }
            Some("Stop") | Some("PreInvocation") | Some("SessionStart") => {
                final_idle_stop_idx = None;
            }
            _ => {}
        }
    }
    let Some(stop_idx) = final_idle_stop_idx else {
        return false;
    };
    let candidate_stopped_before_teardown = hook_records[after_idx..stop_idx].iter().any(|r| {
        r.valid
            && r.conversation_id.as_deref() == Some(candidate_id)
            && r.event.as_deref() == Some("Stop")
    });
    !candidate_stopped_before_teardown
}

fn first_legitimate_root_rotation<'a>(
    hook_records: &'a [AntigravityHookRecord],
    old_conv: &str,
    stored_retired: &[String],
    initial_root_busy: bool,
) -> Option<(usize, &'a str)> {
    let mut root_busy = initial_root_busy;
    for (idx, r) in hook_records.iter().enumerate() {
        if !r.valid {
            continue;
        }
        if r.conversation_id.as_deref() == Some(old_conv) {
            update_root_busy_from_hook(r, &mut root_busy);
            continue;
        }
        if let Some(cid) = verified_root_conversation_id(r) {
            if cid != old_conv
                && !stored_retired.iter().any(|retired| retired == cid)
                && (!root_busy
                    || root_tears_down_idle_later_in_batch(hook_records, idx, old_conv, cid))
            {
                return Some((idx, cid));
            }
        }
    }
    None
}

#[allow(clippy::too_many_arguments)]
async fn resolve_transcript_tail(
    repo: &AntigravityRuntimeStateRepo<'_>,
    session: &SessionId,
    state: Option<&AntigravityRuntimeState>,
    paths: &AntigravityNativeBridgePaths,
    hook_records: &[AntigravityHookRecord],
    brain_root: Option<&Path>,
    initial_root_busy: bool,
    strict_drain: bool,
) -> Result<ResolvedTail, NexusError> {
    let placeholder_path = paths.bridge_dir.join("transcript.jsonl");
    let stored_session = state
        .and_then(|s| s.antigravity_session_id.clone())
        .filter(|id| crate::native::bridge::validate_conversation_id(id));
    let stored_path = state.and_then(|s| s.transcript_path.clone());
    let stored_cursor = state.map_or(0, |s| s.transcript_cursor.max(0));
    let stored_file_id = state.and_then(|s| s.transcript_file_id.clone());

    // Once a root conversation is bound (explicit `--conversation` or first valid root hook),
    // keep it pinned so subagents firing hooks with foreign conversationIds cannot hijack it.
    // Any verified root hook (`rootConversationId == conversationId`) rotates the active root
    // conversation forward (e.g. account switch, `/new`, fresh conversation after a 429, or
    // recovering after a daemon upgrade where `hook_cursor` was already past the new root's
    // `SessionStart`), EXCEPT when the active root is currently busy (open turn or
    // `fullyIdle == false`), in which case a foreign `SessionStart` is a nested/auxiliary call
    // (`T-1763`). Once rotated away from, a root is added to `retired_roots` and can never
    // become current again.
    let mut current_root = stored_session.clone();
    let mut retired_roots = state.map(|s| s.retired_roots.clone()).unwrap_or_default();
    let mut rotated = false;
    let mut root_busy = current_root.is_some() && initial_root_busy;
    for (idx, record) in hook_records.iter().enumerate() {
        if !record.valid {
            continue;
        }
        if current_root.is_some() && record.conversation_id.as_deref() == current_root.as_deref() {
            update_root_busy_from_hook(record, &mut root_busy);
            continue;
        }
        if let Some(cid) = verified_root_conversation_id(record) {
            if current_root.as_deref() != Some(cid)
                && !retired_roots.iter().any(|retired| retired == cid)
            {
                if let Some(active_root) = current_root.as_deref() {
                    if root_busy
                        && !root_tears_down_idle_later_in_batch(
                            hook_records,
                            idx,
                            active_root,
                            cid,
                        )
                    {
                        continue;
                    }
                }
                if let Some(prev) = current_root.replace(cid.to_owned()) {
                    crate::storage::record_retired_root(&mut retired_roots, &prev);
                    rotated = true;
                }
                root_busy = false;
                update_root_busy_from_hook(record, &mut root_busy);
            }
        }
    }
    let first_hook_session = hook_records
        .iter()
        .find(|r| r.valid)
        .and_then(|r| r.conversation_id.clone());
    let current_session = current_root.or(first_hook_session);

    let Some(conv_id) = current_session.as_deref() else {
        return Ok(ResolvedTail {
            conversation_id: None,
            transcript_path: None,
            start_cursor: 0,
            stored_file_id: None,
            rotated: false,
        });
    };

    // Only accept a transcriptPath from a valid hook record belonging to THIS pinned conversation
    // AND validated as a regular, non-symlink file beneath `<brain_root>/<conv_id>/...`.
    let hook_transcript_candidate: Option<&str> = hook_records
        .iter()
        .rev()
        .filter(|r| r.valid && r.conversation_id.as_deref() == Some(conv_id))
        .find_map(|r| r.transcript_path.as_deref());
    let discovered_path = brain_root.and_then(|root| {
        hook_records
            .iter()
            .rev()
            .filter(|r| r.valid && r.conversation_id.as_deref() == Some(conv_id))
            .find_map(|r| {
                let raw = r.transcript_path.as_deref()?;
                crate::native::bridge::validate_transcript_path_under_brain_root(
                    root,
                    conv_id,
                    Path::new(raw),
                )
            })
    });

    // Re-validate any previously stored path against the pinned conversation & brain root.
    let stored_transcript_candidate = stored_path
        .as_deref()
        .filter(|p| *p != placeholder_path.as_path());
    let validated_stored_path = stored_transcript_candidate.and_then(|p| {
        brain_root.and_then(|root| {
            crate::native::bridge::validate_transcript_path_under_brain_root(root, conv_id, p)
        })
    });

    if strict_drain && brain_root.is_some() && discovered_path.is_none() {
        if hook_transcript_candidate.is_some() {
            return Err(NexusError::Internal(format!(
                "transcript path for conversation {conv_id} is invalid or unreadable during drain"
            )));
        }
        if stored_session.as_deref() == Some(conv_id)
            && stored_transcript_candidate.is_some()
            && validated_stored_path.is_none()
        {
            return Err(NexusError::Internal(format!(
                "pinned transcript path for conversation {conv_id} is invalid or unreadable during drain"
            )));
        }
    }

    let Some(discovered_path) = discovered_path else {
        if stored_session.as_deref() != Some(conv_id) {
            if rotated {
                repo.rotate_session_transcript_and_cursor_with_retired(
                    session,
                    conv_id,
                    None,
                    0,
                    &retired_roots,
                )
                .await?;
            } else {
                repo.bind_session_transcript_and_cursor(session, conv_id, None, 0)
                    .await?;
            }
            return Ok(ResolvedTail {
                conversation_id: current_session,
                transcript_path: None,
                start_cursor: 0,
                stored_file_id: None,
                rotated,
            });
        }
        return Ok(ResolvedTail {
            conversation_id: current_session,
            transcript_path: validated_stored_path,
            start_cursor: stored_cursor,
            stored_file_id,
            rotated: false,
        });
    };

    if validated_stored_path.as_ref() == Some(&discovered_path)
        && stored_session.as_deref() == Some(conv_id)
    {
        return Ok(ResolvedTail {
            conversation_id: current_session,
            transcript_path: Some(discovered_path),
            start_cursor: stored_cursor,
            stored_file_id,
            rotated: false,
        });
    }

    // First discovery of the real `transcript_full.jsonl` for a fresh session (or a freshly rotated
    // root conversation via `SessionStart`) starts at byte 0 so Turn 1's response is never dropped
    // even if written before Poll 1 or discovered in Poll 2+ after `SessionStart` already recorded
    // `conversation_id`. When resuming an external conversation or adopting after restart
    // (`resumed_origin == Some(true)`), start at EOF so prior history is never replayed.
    let discovered_for_stat = discovered_path.clone();
    let (end_offset, discovered_file_id) =
        tokio::task::spawn_blocking(move || file_end_offset_and_id(&discovered_for_stat))
            .await
            .map_err(|error| {
                NexusError::Internal(format!("stat transcript task failed: {error}"))
            })??;
    let seed_eof = if rotated {
        false
    } else {
        state
            .and_then(|s| s.resumed_origin)
            .unwrap_or(stored_session.is_some())
    };
    let start_cursor = if seed_eof { end_offset } else { 0 };
    if rotated {
        repo.rotate_session_transcript_and_cursor_with_retired(
            session,
            conv_id,
            Some(discovered_path.clone()),
            start_cursor,
            &retired_roots,
        )
        .await?;
    } else {
        repo.bind_session_transcript_and_cursor(
            session,
            conv_id,
            Some(discovered_path.clone()),
            start_cursor,
        )
        .await?;
    }
    Ok(ResolvedTail {
        conversation_id: current_session,
        transcript_path: Some(discovered_path),
        start_cursor,
        stored_file_id: discovered_file_id,
        rotated,
    })
}

async fn emit_event(session: &SessionId, events: &dyn EventSink, event: AntigravityNativeEvent) {
    events
        .emit(WsEvent::AgentUpdate {
            session_id: session.clone(),
            kind: event.kind,
            data: event.data,
        })
        .await;
}

struct JsonRead {
    values: Vec<(Value, u64)>,
    cursor: i64,
    file_len: Option<u64>,
    file_id: Option<String>,
    reset: bool,
    complete: bool,
}

struct TranscriptJsonRead {
    values: Vec<(Value, u64)>,
    cursor: i64,
    source: Option<AntigravityTranscriptRead>,
    file_id: Option<String>,
    file_len: u64,
    reset: bool,
    unchanged: bool,
    complete: bool,
}

fn read_json_records_bounded(
    path: &Path,
    start_cursor: i64,
    stored_file_id: Option<&str>,
    max_bytes: usize,
    max_records: usize,
) -> Result<JsonRead, NexusError> {
    let meta = match std::fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(JsonRead {
                values: Vec::new(),
                cursor: start_cursor.max(0),
                file_len: None,
                file_id: None,
                reset: false,
                complete: true,
            });
        }
        Err(error) => {
            return Err(NexusError::Internal(format!(
                "stat {}: {error}",
                path.display()
            )));
        }
    };
    if !meta.file_type().is_file() {
        return Err(NexusError::Internal(format!(
            "refusing non-regular hook log {}",
            path.display()
        )));
    }
    let current_file_id = file_identity(&meta);
    let file_len = meta.len();
    let start_u64 = u64::try_from(start_cursor.max(0)).unwrap_or(0);
    let replaced_or_truncated =
        stored_file_id.is_some_and(|id| id != current_file_id) || file_len < start_u64;
    let effective_start = if replaced_or_truncated { 0 } else { start_u64 };

    // Fast metadata skip: unchanged file at EOF requires zero read/parse work.
    if !replaced_or_truncated && effective_start >= file_len {
        return Ok(JsonRead {
            values: Vec::new(),
            cursor: i64::try_from(file_len).unwrap_or(start_cursor),
            file_len: Some(file_len),
            file_id: Some(current_file_id),
            reset: false,
            complete: true,
        });
    }

    let bytes = read_bounded_slice(path, effective_start, max_bytes)?;
    let (mut values, mut consumed, mut complete) =
        parse_json_stream_bounded(&bytes, effective_start, max_records);
    // If a single valid JSON object exceeded `max_bytes`, allow one bounded expansion so it can
    // still be parsed without stalling the stream.
    if values.is_empty()
        && !complete
        && bytes.len() >= max_bytes
        && max_bytes < MAX_SINGLE_RECORD_BYTES
    {
        let wider = read_bounded_slice(path, effective_start, MAX_SINGLE_RECORD_BYTES)?;
        let (v, c, done) = parse_json_stream_bounded(&wider, effective_start, 1);
        values = v;
        consumed = c;
        complete = done && effective_start + consumed as u64 >= file_len;
    } else {
        complete = complete && effective_start + consumed as u64 >= file_len;
    }

    Ok(JsonRead {
        values,
        cursor: i64::try_from(effective_start + consumed as u64).unwrap_or(start_cursor),
        file_len: Some(file_len),
        file_id: Some(current_file_id),
        reset: replaced_or_truncated,
        complete,
    })
}

#[allow(clippy::too_many_arguments)]
fn read_transcript_records_bounded(
    path: &Path,
    start_cursor: i64,
    stored_file_id: Option<&str>,
    model_byte_floor: Option<u64>,
    has_model_observer: bool,
    max_bytes: usize,
    max_records: usize,
) -> Result<TranscriptJsonRead, NexusError> {
    let meta = match std::fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(TranscriptJsonRead {
                values: Vec::new(),
                cursor: start_cursor.max(0),
                source: None,
                file_id: None,
                file_len: 0,
                reset: false,
                unchanged: false,
                complete: true,
            });
        }
        Err(error) => {
            return Err(NexusError::Internal(format!(
                "stat {}: {error}",
                path.display()
            )));
        }
    };
    if !meta.file_type().is_file() {
        return Err(NexusError::Internal(format!(
            "refusing non-regular transcript file {}",
            path.display()
        )));
    }
    let current_file_id = file_identity(&meta);
    let file_len = meta.len();
    let start_u64 = u64::try_from(start_cursor.max(0)).unwrap_or(0);
    let replaced_or_truncated =
        stored_file_id.is_some_and(|id| id != current_file_id) || file_len < start_u64;
    let effective_start = if replaced_or_truncated { 0 } else { start_u64 };

    // Fast metadata skip: when both the stream cursor and the model floor are already at EOF on
    // the exact same file identity, avoid opening, reading, parsing, or hashing the transcript.
    let model_needs_read = has_model_observer
        && match model_byte_floor {
            Some(floor) => floor < file_len,
            None => file_len > 0 && effective_start == 0,
        };
    if !replaced_or_truncated && effective_start >= file_len && !model_needs_read {
        return Ok(TranscriptJsonRead {
            values: Vec::new(),
            cursor: i64::try_from(file_len).unwrap_or(start_cursor),
            source: None,
            file_id: Some(current_file_id),
            file_len,
            reset: false,
            unchanged: true,
            complete: true,
        });
    }

    // Start the tail read at the earlier of `effective_start` and `model_byte_floor` so model
    // reporting never misses bytes behind the stream cursor while still seeking past prior history.
    let read_start = match model_byte_floor {
        Some(floor) if !replaced_or_truncated && floor < effective_start => floor,
        _ => effective_start,
    };
    let mut source = AntigravityTranscriptRead::open_tail(path, read_start, max_bytes)
        .map_err(|error| NexusError::Internal(format!("read {}: {error}", path.display())))?;
    let stream_rel_start = (effective_start - read_start) as usize;
    let bytes = source.bytes();
    let (mut values, mut consumed, mut complete) = if stream_rel_start < bytes.len() {
        parse_json_stream_bounded(&bytes[stream_rel_start..], effective_start, max_records)
    } else {
        (Vec::new(), 0, true)
    };
    if values.is_empty()
        && !complete
        && bytes.len() >= max_bytes
        && max_bytes < MAX_SINGLE_RECORD_BYTES
    {
        source = AntigravityTranscriptRead::open_tail(path, read_start, MAX_SINGLE_RECORD_BYTES)
            .map_err(|error| NexusError::Internal(format!("read {}: {error}", path.display())))?;
        let wider = source.bytes();
        if stream_rel_start < wider.len() {
            let (v, c, done) =
                parse_json_stream_bounded(&wider[stream_rel_start..], effective_start, 1);
            values = v;
            consumed = c;
            complete = done && effective_start + consumed as u64 >= source.file_len();
        }
    } else {
        complete = complete && effective_start + consumed as u64 >= source.file_len();
    }

    Ok(TranscriptJsonRead {
        values,
        cursor: i64::try_from(effective_start + consumed as u64).unwrap_or(start_cursor),
        source: Some(source),
        file_id: Some(current_file_id),
        file_len,
        reset: replaced_or_truncated,
        unchanged: false,
        complete,
    })
}

fn read_bounded_slice(path: &Path, start: u64, max_bytes: usize) -> Result<Vec<u8>, NexusError> {
    let mut opts = std::fs::OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW);
    }
    let mut file = opts
        .open(path)
        .map_err(|error| NexusError::Internal(format!("open {}: {error}", path.display())))?;
    if start > 0 {
        file.seek(SeekFrom::Start(start))
            .map_err(|error| NexusError::Internal(format!("seek {}: {error}", path.display())))?;
    }
    let mut buf = Vec::new();
    file.take(max_bytes as u64)
        .read_to_end(&mut buf)
        .map_err(|error| NexusError::Internal(format!("read {}: {error}", path.display())))?;
    Ok(buf)
}

/// Parse up to `max_records` complete JSON objects from `slice`, preserving absolute byte offsets
/// across malformed-line skips and refusing to advance past a partial trailing object (EOF).
fn parse_json_stream_bounded(
    slice: &[u8],
    base_offset: u64,
    max_records: usize,
) -> (Vec<(Value, u64)>, usize, bool) {
    let mut values = Vec::new();
    let mut consumed = 0usize;
    let mut subslice_base = 0usize;
    let mut stream = serde_json::Deserializer::from_slice(slice).into_iter::<Value>();
    while values.len() < max_records {
        let Some(item) = stream.next() else {
            while consumed < slice.len() && slice[consumed].is_ascii_whitespace() {
                consumed += 1;
            }
            return (values, consumed, true);
        };
        match item {
            Ok(value) => {
                consumed = subslice_base + stream.byte_offset();
                values.push((value, base_offset + consumed as u64));
            }
            Err(error) if error.is_eof() => {
                return (values, consumed, false);
            }
            Err(_) => {
                // Skip past a malformed line while keeping `subslice_base` aligned to absolute
                // slice coordinates so subsequent `stream.byte_offset()` values never regress.
                if let Some(nl) = slice[consumed..].iter().position(|&b| b == b'\n') {
                    consumed += nl + 1;
                    subslice_base = consumed;
                    stream = serde_json::Deserializer::from_slice(&slice[subslice_base..])
                        .into_iter::<Value>();
                } else {
                    return (values, consumed, false);
                }
            }
        }
    }
    while consumed < slice.len() && slice[consumed].is_ascii_whitespace() {
        consumed += 1;
    }
    (values, consumed, consumed >= slice.len())
}

fn file_end_offset_and_id(path: &Path) -> Result<(i64, Option<String>), NexusError> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) => Ok((
            i64::try_from(meta.len()).unwrap_or(i64::MAX),
            Some(file_identity(&meta)),
        )),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok((0, None)),
        Err(error) => Err(NexusError::Internal(format!(
            "stat {}: {error}",
            path.display()
        ))),
    }
}

pub fn file_identity(meta: &std::fs::Metadata) -> String {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        format!("unix:{}:{}", meta.dev(), meta.ino())
    }
    #[cfg(not(unix))]
    {
        format!("generic:{:?}", meta.created().ok())
    }
}
