//! Native harness policy for continuing an owned queue entry after a turn stops.
//! Terminal sampling, receipt ownership and the final write fence remain caller-owned.

/// Composer contents sampled from one terminal view.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StopQueueDraft {
    Empty,
    Readable(String),
    Uncertain,
}

/// Transport-neutral terminal facts supplied to a harness's native queue policy.
pub struct StopQueueScreen<'a> {
    pub output_coherent: bool,
    pub full: String,
    pub blocking_dialog: bool,
    pub prompt_rendered: bool,
    pub draft: StopQueueDraft,
    /// Probe focus only after the policy has established the applicable queue/draft branch.
    pub composer_has_focus: Box<dyn Fn() -> bool + 'a>,
    pub owns_text: bool,
}

/// The native policy's decision; this does not grant authority to write the returned key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StopQueueView {
    Ready(&'static [u8]),
    WaitForRedraw,
    Refuse,
}

/// Harness-owned queue parsing and continuation rules over caller-supplied screen facts.
pub trait NativeStopQueuePolicy {
    type Row: ?Sized;
    type CapturedRow;

    fn capture(&self, screen: &StopQueueScreen<'_>) -> Option<Self::CapturedRow>;

    fn continuation(
        &self,
        screen: &StopQueueScreen<'_>,
        text: &str,
        row: &Self::Row,
    ) -> StopQueueView;
}
