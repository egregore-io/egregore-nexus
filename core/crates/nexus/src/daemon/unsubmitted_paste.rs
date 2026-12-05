//! Persistent ownership tracking for an unsubmitted paste across failed, deferred, or
//! aborted headed composer deliveries.
//!
//! Ownership is recorded synchronously under the terminal's key fence right before a paste
//! write begins, and is retired only when the composer settles empty, a pre-entry host
//! rejection proves zero bytes reached the PTY, or post-paste human keystrokes advance
//! `key_seq` and transfer ownership to the operator.

/// Active unsubmitted paste owned by the headed composer driver.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct UnsubmittedPasteRecord {
    pub(crate) written_text: String,
    pub(crate) key_seq: u64,
    pub(crate) late_paint_possible: bool,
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
        });
    }

    /// Mark that the tracked paste has painted on screen (so an empty check need not wait
    /// for a late PTY echo).
    pub(crate) fn mark_painted(&mut self, written_text: &str, key_seq: u64) {
        if let Some(record) = self.active.as_mut() {
            if record.key_seq == key_seq && record.written_text == written_text {
                record.late_paint_possible = false;
            }
        }
    }

    /// Retire any tracked unsubmitted paste ownership record.
    pub(crate) fn retire(&mut self) {
        self.active = None;
    }

    /// Retire the record only if it still matches `(written_text, key_seq)`.
    pub(crate) fn retire_if_matches(&mut self, written_text: &str, key_seq: u64) {
        if self
            .active
            .as_ref()
            .is_some_and(|r| r.key_seq == key_seq && r.written_text == written_text)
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
        if matcher(&record.written_text, box_text) {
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
