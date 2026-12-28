//! Persistent ownership tracking for an unsubmitted paste across failed, deferred, or
//! aborted headed composer deliveries.
//!
//! Ownership is recorded synchronously under the terminal's key fence right before a paste
//! write begins, and is retired only when:
//! 1. A pre-entry host rejection proves zero bytes reached the PTY,
//! 2. The paste is observed painted on screen (`late_paint_possible == false`) and the
//!    composer is subsequently verified `Empty`,
//! 3. The exact paste attempt is accepted (or queued) by the harness, or
//! 4. Post-paste human keystrokes advance `key_seq` and transfer ownership to the operator.

/// Active unsubmitted paste owned by the headed composer driver.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct UnsubmittedPasteRecord {
    pub(crate) written_text: String,
    pub(crate) key_seq: u64,
    pub(crate) late_paint_possible: bool,
    /// We began to take the paste back out: without a keystroke since, whatever is left in the
    /// composer is a rest of it, however little that looks like the whole text.
    pub(crate) clearing: bool,
}

/// Per-session tracker for an owned unsubmitted paste.
#[derive(Default, Debug)]
pub(crate) struct UnsubmittedPasteTracker {
    active: Option<UnsubmittedPasteRecord>,
}

impl UnsubmittedPasteTracker {
    /// Record a paste synchronously under the key fence immediately before writing it.
    pub(crate) fn record(&mut self, written_text: &str, key_seq: u64, late_paint_possible: bool) {
        self.active = Some(UnsubmittedPasteRecord {
            written_text: written_text.to_owned(),
            key_seq,
            late_paint_possible,
            clearing: false,
        });
    }

    /// The first key that takes the tracked paste apart is about to be written.
    pub(crate) fn mark_clearing(&mut self, key_seq: u64) {
        if let Some(record) = self.active.as_mut().filter(|r| r.key_seq == key_seq) {
            record.clearing = true;
        }
    }

    /// Mark that the tracked paste has painted on screen (so a later verified empty check
    /// need not wait for a late PTY echo).
    pub(crate) fn mark_painted(&mut self, written_text: &str, key_seq: u64) {
        if let Some(record) = self.active.as_mut() {
            if record.key_seq == key_seq && record.written_text == written_text {
                record.late_paint_possible = false;
            }
        }
    }

    /// Retire the record ONLY when a pre-entry host rejection proved zero bytes reached the PTY.
    pub(crate) fn retire_pre_entry_rejected(&mut self, written_text: &str, key_seq: u64) {
        if self
            .active
            .as_ref()
            .is_some_and(|r| r.key_seq == key_seq && r.written_text == written_text)
        {
            self.active = None;
        }
    }

    /// Retire the record ONLY if it was already observed painted (`!late_paint_possible`) and
    /// matches `(written_text, key_seq)`. Fail-closed: never retires while `late_paint_possible`
    /// is still `true`.
    pub(crate) fn retire_if_painted_and_matches(&mut self, written_text: &str, key_seq: u64) {
        if self.active.as_ref().is_some_and(|r| {
            r.key_seq == key_seq && r.written_text == written_text && !r.late_paint_possible
        }) {
            self.active = None;
        }
    }

    /// Retire the record on a verified-empty composer ONLY if it was already observed painted
    /// (`!late_paint_possible`) or if `key_seq` already advanced (human takeover). Never retires
    /// an active record at unchanged `key_seq` while `late_paint_possible` is `true`.
    pub(crate) fn retire_if_painted(&mut self, key_seq: u64) {
        if self
            .active
            .as_ref()
            .is_some_and(|r| r.key_seq != key_seq || !r.late_paint_possible)
        {
            self.active = None;
        }
    }

    /// Retire the record ONLY when the exact paste attempt was accepted or queued.
    pub(crate) fn retire_on_accepted(&mut self, written_text: &str) {
        if self
            .active
            .as_ref()
            .is_some_and(|r| r.written_text == written_text)
        {
            self.active = None;
        }
    }

    /// Return `(written_text, late_paint_possible)` if the active record still owns `key_seq`.
    /// If `key_seq` advanced past the recorded `key_seq`, human keystrokes transferred ownership
    /// to the operator and the record is retired immediately.
    pub(crate) fn at_key_seq(&mut self, key_seq: u64) -> Option<(String, bool)> {
        let record = self.active.as_ref()?;
        if record.key_seq != key_seq {
            self.active = None;
            return None;
        }
        Some((record.written_text.clone(), record.late_paint_possible))
    }

    /// Match readable composer text against an owned unsubmitted paste at unchanged `key_seq`.
    /// Retires stale ownership if human keystrokes moved `key_seq`.
    pub(crate) fn match_readable(
        &mut self,
        box_text: &str,
        key_seq: u64,
        matcher: fn(&str, &str) -> bool,
    ) -> Option<String> {
        let record = self.active.as_mut()?;
        if record.key_seq != key_seq {
            self.active = None;
            return None;
        }
        if record.clearing || matcher(&record.written_text, box_text) {
            record.late_paint_possible = false;
            Some(record.written_text.clone())
        } else {
            None
        }
    }

    /// Match a collapsed paste placeholder or uncertain owned paste at unchanged `key_seq`.
    /// Retires stale ownership if human keystrokes moved `key_seq`.
    pub(crate) fn match_placeholder(&mut self, key_seq: u64) -> Option<String> {
        let record = self.active.as_mut()?;
        if record.key_seq != key_seq {
            self.active = None;
            return None;
        }
        record.late_paint_possible = false;
        Some(record.written_text.clone())
    }
}
