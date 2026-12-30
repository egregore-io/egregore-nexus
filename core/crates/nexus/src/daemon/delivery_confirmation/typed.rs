//! What Nexus typed into a harness terminal, and which sign says that the harness has it.
//!
//! The terminal driver asks here before it types or submits anything a second time, so its own
//! view of the screen is never the only witness. Signs are asked in one order: the proxy, the
//! harness's own file, the recording.
use super::{correlation::fingerprint, DeliveryConfirmationSource, DeliveryConfirmationTracker};

/// The tracker as one terminal session sees it. It can be attached after the session started.
#[derive(Default)]
pub(crate) struct TypedInputs(std::sync::Mutex<Option<(String, SharedTracker)>>);

pub(crate) type SharedTracker =
    std::sync::Arc<std::sync::OnceLock<std::sync::Arc<DeliveryConfirmationTracker>>>;

impl TypedInputs {
    pub(crate) fn attach(&self, session: &str, tracker: SharedTracker) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) = Some((session.to_owned(), tracker));
    }

    fn with<T>(&self, ask: impl FnOnce(&str, &DeliveryConfirmationTracker) -> Option<T>) -> Option<T> {
        let bound = self.0.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let (session, tracker) = bound?;
        ask(&session, tracker.get()?)
    }

    pub(crate) fn begin(&self, text: &str) -> Option<u64> {
        self.with(|session, tracker| tracker.begin_typed(session, text))
    }

    pub(crate) fn claim_native_row(&self, text: &str) -> Option<String> {
        self.with(|session, tracker| tracker.claim_native_row(session, text))
    }

    pub(crate) fn seen(&self, serial: u64) -> Option<&'static str> {
        self.with(|_, tracker| tracker.typed_seen(serial))
    }
}

const MAX_TYPED: usize = 512;

pub(super) struct TypedInput {
    serial: u64,
    session: String,
    digest: String,
    ids: Vec<String>,
    begun: bool,
    in_request: bool,
    in_file: bool,
}

/// The newest input position the proxy reported for a session, with that input's digest. A
/// harness repeats its last input with every request of a turn; only a new position is a new
/// input, so the same words sent twice stay two messages.
#[derive(Clone, PartialEq, Eq)]
pub(super) struct Sighting {
    digest: String,
    index: Option<u64>,
}

/// The message ids inside a bus envelope, as the recording names them.
fn bus_ids(text: &str) -> Vec<String> {
    if !text.trim_start().starts_with("<nexus") {
        return Vec::new();
    }
    text.split("<nexus id=\"")
        .skip(1)
        .filter_map(|rest| rest.split_once('"'))
        .map(|(id, _)| format!("bus:{id}"))
        .collect()
}

impl DeliveryConfirmationTracker {
    /// `text` is about to be handed to the terminal of `session` as the message `id`.
    pub(crate) fn expect_typed(&self, session: &str, text: &str, id: Option<&str>) {
        let Some(id) = id.map(str::trim).filter(|id| !id.is_empty()) else {
            return;
        };
        self.push_typed(session, text, vec![id.to_owned()], false);
    }

    fn push_typed(&self, session: &str, text: &str, ids: Vec<String>, begun: bool) -> Option<u64> {
        let digest = fingerprint(text)?;
        let serial = self
            .typed_serial
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut typed = self.typed.lock().unwrap_or_else(|e| e.into_inner());
        // A message tried again keeps the sign that its first try already had.
        let in_request = typed
            .iter()
            .position(|t| t.session == session && t.ids == ids)
            .and_then(|at| typed.remove(at))
            .is_some_and(|earlier| earlier.in_request);
        if typed.len() >= MAX_TYPED {
            typed.pop_front();
        }
        typed.push_back(TypedInput {
            serial,
            session: session.to_owned(),
            digest,
            ids,
            begun,
            in_request,
            in_file: false,
        });
        Some(serial)
    }

    /// The driver is about to type `text`: the oldest expected message with these words, or a
    /// bus batch that names its own messages.
    pub(crate) fn begin_typed(&self, session: &str, text: &str) -> Option<u64> {
        let digest = fingerprint(text)?;
        {
            let mut typed = self.typed.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(expected) = typed
                .iter_mut()
                .find(|t| !t.begun && t.session == session && t.digest == digest)
            {
                expected.begun = true;
                return Some(expected.serial);
            }
        }
        let ids = bus_ids(text);
        if ids.is_empty() {
            return None;
        }
        self.push_typed(session, text, ids, true)
    }

    /// The harness's own file or hook shows `text` as a prompt: the message that Nexus typed
    /// with these words, each message once and in order.
    pub(crate) fn claim_native_row(&self, session: &str, text: &str) -> Option<String> {
        let digest = fingerprint(text)?;
        let mut typed = self.typed.lock().unwrap_or_else(|e| e.into_inner());
        let entry = typed.iter_mut().find(|t| {
            t.begun && !t.in_file && t.session == session && t.digest == digest
        })?;
        entry.in_file = true;
        match entry.ids.as_slice() {
            [id] if !id.starts_with("bus:") => Some(id.clone()),
            _ => None,
        }
    }

    /// Which sign, if any, says that the harness already has this typed input.
    pub(crate) fn typed_seen(&self, serial: u64) -> Option<&'static str> {
        let (session, ids) = {
            let typed = self.typed.lock().unwrap_or_else(|e| e.into_inner());
            let entry = typed.iter().find(|t| t.serial == serial)?;
            if entry.in_request {
                return Some("proxy");
            }
            (entry.session.clone(), entry.ids.clone())
        };
        ids.iter()
            .find_map(|id| self.confirmed_source(&session, id))
            .map(DeliveryConfirmationSource::as_str)
            .or_else(|| {
                ids.iter()
                    .any(|id| self.was_recorded(&session, id))
                    .then_some("recording")
            })
    }

    /// Mark the typed input carrying `id` (or matching embedded bus ID) as seen in a forwarded
    /// proxy request so the terminal driver never re-types it.
    pub(super) fn mark_typed_in_request_for_id(&self, session: &str, id: &str) {
        let mut typed = self.typed.lock().unwrap_or_else(|e| e.into_inner());
        let bus_key = format!("bus:{id}");
        for entry in typed.iter_mut() {
            if entry.session == session
                && entry
                    .ids
                    .iter()
                    .any(|entry_id| entry_id == id || entry_id == &bus_key)
            {
                entry.in_request = true;
            }
        }
    }

    /// Join one proxy sighting to the oldest typed input with its words. Returns whether this
    /// sighting is a new input at all.
    pub(super) fn sight_typed(&self, session: &str, digest: &str, index: Option<u64>) -> bool {
        let sighting = Sighting {
            digest: digest.to_owned(),
            index,
        };
        {
            let mut last = self.sightings.lock().unwrap_or_else(|e| e.into_inner());
            if last.len() >= super::MAX_TRACKED_SESSIONS && !last.contains_key(session) {
                last.clear();
            }
            if last.insert(session.to_owned(), sighting.clone()) == Some(sighting) {
                // Without a position a repeat and the same words again look alike: that never
                // counts as a sign for what was typed, and the caller judges by time.
                return index.is_none();
            }
        }
        let mut typed = self.typed.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = typed
            .iter_mut()
            .find(|t| t.begun && !t.in_request && t.session == session && t.digest == digest)
        {
            entry.in_request = true;
        }
        true
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/typed_inputs.rs"]
mod tests;
