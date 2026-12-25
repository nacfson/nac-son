mod cards;
mod controller;
mod mentions;
mod view;

#[cfg(test)]
mod tests;
#[cfg(test)]
mod tests_regression;

pub use controller::{
    DriverFamily, GateResolution, NoticeSeverity, TimelineController, UiNotice, UserThreadAction,
};
pub use mentions::{
    COMPOSER_SHORTCUT_HINT, ComposerCommand, MentionCandidate, THREAD_REFERENCE_VERSION,
    TextSegment, ThreadReferencePayload, ThreadReferenceRecord, ThreadReferenceSource,
    apply_mention_selection, copy_thread_reference, extract_active_at_query,
    format_token_progress, parse_composer_input, resolve_at_query, resolve_at_query_with_prs,
    split_prose_and_callouts,
};
pub use view::{
    ActiveInputField, TIMELINE_BADGE_FONT_PX, TIMELINE_BODY_FONT_PX, TIMELINE_CALLOUT_FONT_PX,
    TIMELINE_HEADER_FONT_PX, TIMELINE_META_FONT_PX, TimelineChromeTokens, TimelineDraftState,
    TimelineView, TimelineViewEvent,
};
